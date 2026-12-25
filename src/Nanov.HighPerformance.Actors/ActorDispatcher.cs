namespace Nanov.HighPerformance.Actors;

using System.Runtime.CompilerServices;
using Internal;
using Nanov.HighPerformance.Threading.Workers;

/// <summary>A message for actor <see cref="Key" />, as <see cref="ActorDispatcher{TKey, TMsg, TState, TActor}.TellBatch" /> takes it.</summary>
public readonly struct ActorMessage<TKey, TMsg> {
	public readonly TKey Key;
	internal readonly EnvelopeKind Kind;
	public readonly TMsg Msg;

	public ActorMessage(TKey key, TMsg msg) : this(key, EnvelopeKind.Message, msg) { }

	internal ActorMessage(TKey key, EnvelopeKind kind, TMsg msg) {
		Key = key;
		Kind = kind;
		Msg = msg;
	}
}

/// <summary>
///   Multi-producer front for a <see cref="BalancedActorHost{TKey, TMsg, TState, TActor}" />: any number of
///   threads (consume loops, request handlers) may <see cref="Tell" /> concurrently. Their messages go
///   through one <see cref="MpWorker{T, THandler}" /> to a dispatcher thread, the host's only sender, so
///   placement stays single-threaded and lock-free. Each producer's messages to a key stay in order;
///   messages from different producers interleave.
///   <para>
///     Producers should send batches (<see cref="TellBatch" />, e.g. one per poll): a batch costs one
///     claim on the dispatcher's ring and reaches the host as one run, published to the workers in one
///     flush. More producers help while their own per-message work (deserialization) costs more
///     than the dispatcher's placement.
///   </para>
///   <para>
///     BACK-PRESSURE is per actor. The dispatcher never waits for one worker: when a worker is full (stuck
///     in a long hook, or behind on a hot actor), messages for the actors it holds are parked, and
///     everything else goes on. An actor has a budget of parked messages; once it is used up, the threads
///     that send to that actor wait in <see cref="Tell" />, and only those. A source that must not wait
///     (one consume loop reading several partitions) uses <see cref="TryTell" />. Everyone waits only when
///     every worker is full.
///   </para>
///   <para>
///     The dispatcher owns the host: <see cref="Start" />, <see cref="TryComplete" /> and
///     <see cref="Dispose" /> cover both. Don't call the host's sender methods directly.
///   </para>
/// </summary>
public sealed class ActorDispatcher<TKey, TMsg, TState, TActor> : IDisposable
	where TKey : notnull, IEquatable<TKey>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly BalancedActorHost<TKey, TMsg, TState, TActor> _host;
	private readonly MpWorker<ActorMessage<TKey, TMsg>, DispatchHandler> _inbox;
	private const int CheckEvery = 256; // messages of a batch sent per look at the actors' budgets
	private readonly ParkingLot<TMsg> _parked;
	private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
	private CancellationTokenSource? _stop; // null: not started; s_disposed: disposed
	// Never cancelled or disposed: marks a disposed dispatcher, so a Start after Dispose fails its CAS.
	private static readonly CancellationTokenSource s_disposed = new();

	/// <param name="host">The host to feed; the dispatcher takes ownership.</param>
	/// <param name="capacity">
	///   Dispatcher ring capacity (rounded up to a power of two); producers block while it is full. Size it
	///   for a few producer batches.
	/// </param>
	/// <param name="maxParked">
	///   The most messages that may wait outside the rings for actors on full workers. 0: enough that one
	///   stuck actor can't use it up. At the limit every producer waits. See <see cref="MaxQueued" />.
	/// </param>
	public ActorDispatcher(BalancedActorHost<TKey, TMsg, TState, TActor> host, int capacity, int maxParked = 0) {
		ArgumentOutOfRangeException.ThrowIfNegative(maxParked);
		_host = host;
		var ring = Math.Max(capacity, 2);
		if (maxParked == 0) maxParked = host.MaxInWorkers + 2 * ring + 4 * CheckEvery;
		_parked = host.EnableParking(RequestPump, maxParked);
		_inbox = new(new(host, _parked), ring, "actor-dispatcher", releaseEvery: ring / 2);
		// A slot can be free again while its message is still being handled: one more per thread.
		MaxQueued = _inbox.Capacity + 1 + host.MaxInWorkers + host.WorkerCount + maxParked;
	}

	// A full worker has room again, or a stall check is due: the dispatcher sees to it at its next run end.
	private void RequestPump() => _inbox.RequestBatchEnd();

	/// <summary>
	///   The most messages this dispatcher and its host hold at any time, in every queue together: the
	///   dispatcher's ring, the workers' rings, parked messages, those held back for merging and those being handled. Fixed at
	///   construction, so queue memory is at most this times the size of a message (for merging actors: of a
	///   merged message, whose size is up to the actor). Not included: messages in the hands of producers
	///   that wait, and the state of loaded actors.
	/// </summary>
	public int MaxQueued { get; }

	/// <summary>The host behind the dispatcher (for its read-only counters).</summary>
	public BalancedActorHost<TKey, TMsg, TState, TActor> Host => _host;

	/// <summary>Completes once the dispatcher has drained, then the host has drained and unloaded.</summary>
	public Task Completion => _completion.Task;

	public void Start(CancellationToken ct = default) {
		// One token for both: Dispose cancels it to stop the inbox and the host together, so a dispatcher
		// thread parked on a full worker mailbox wakes before the inbox waits for it to exit.
		var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
		var token = stop.Token; // read before publishing: a racing Dispose may dispose stop
		var prior = Interlocked.CompareExchange(ref _stop, stop, null);
		if (prior is not null) {
			stop.Dispose();
			ObjectDisposedException.ThrowIf(prior == s_disposed, this);
			throw new InvalidOperationException("The dispatcher is already started.");
		}

		// The host's workers see the linked token; Completion reports the caller's own token when it was the
		// caller who cancelled, and no token for a Dispose.
		_host.Completion.ContinueWith(static (host, state) => {
			var (completion, token) = ((TaskCompletionSource, CancellationToken))state!;
			if (host.IsCanceled)
				completion.TrySetCanceled(token.IsCancellationRequested ? token : default);
			else if (host.Exception is { } error)
				completion.TrySetException(error.InnerExceptions);
			else
				completion.TrySetResult();
		}, (_completion, ct), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
		_host.StartPosting(token);
		_inbox.Start(token);
	}

	/// <summary>
	///   Send <paramref name="msg" /> to actor <paramref name="key" />. Any thread. Blocks while that actor is
	///   congested or the dispatcher is full. False once completed or disposed.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Tell(TKey key, TMsg msg) => Dispatch(new(key, msg));

	/// <summary>
	///   <see cref="Tell" /> that never waits. False if the actor is congested or the dispatcher is full, and
	///   once completed or disposed. To keep the order of one actor's messages, a source holds back the later
	///   ones for that actor (e.g. pauses its partition) until the refused one is accepted.
	/// </summary>
	public bool TryTell(TKey key, TMsg msg) =>
		(_parked.Quiet || !_parked.IsCongested(key.GetHashCode())) && _inbox.TryDispatch(new(key, msg));

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool Dispatch(in ActorMessage<TKey, TMsg> message) {
		if (!_parked.Quiet) _parked.WaitWhileCongested(message.Key.GetHashCode());
		return _inbox.Dispatch(message);
	}

	/// <summary>
	///   Send <paramref name="messages" /> in order, in runs of up to 256. Any thread.
	///   Blocks like <see cref="Tell" />: at a congested actor's message, the ones before it are sent first.
	///   False once completed or disposed (runs already claimed are still delivered).
	/// </summary>
	public bool TellBatch(ReadOnlySpan<ActorMessage<TKey, TMsg>> messages) {
		for (; messages.Length > CheckEvery; messages = messages[CheckEvery..])
			if (!TellRun(messages[..CheckEvery])) return false;
		return TellRun(messages);
	}

	private bool TellRun(ReadOnlySpan<ActorMessage<TKey, TMsg>> messages) {
		if (_parked.Quiet) return _inbox.DispatchBatch(messages);
		var sent = 0;
		for (var i = 0; i < messages.Length; i++) {
			var hash = messages[i].Key.GetHashCode();
			if (!_parked.IsCongested(hash)) continue;
			if (!_inbox.DispatchBatch(messages[sent..i])) return false;
			sent = i;
			_parked.WaitWhileCongested(hash);
		}

		return _inbox.DispatchBatch(messages[sent..]);
	}

	/// <summary>Bring actor <paramref name="key" /> into memory, in order with this producer's messages.</summary>
	public bool Load(TKey key) => Dispatch(new(key, EnvelopeKind.Load, default!));

	/// <summary>Have actor <paramref name="key" /> persist its state, in order with this producer's messages.</summary>
	public bool Save(TKey key) => Dispatch(new(key, EnvelopeKind.Save, default!));

	/// <summary>Unload actor <paramref name="key" /> (see <see cref="BalancedActorHost{TKey, TMsg, TState, TActor}.Unload" />).</summary>
	public bool Unload(TKey key) => Dispatch(new(key, EnvelopeKind.Unload, default!));

	/// <summary>
	///   No more messages. Any thread, concurrent sends included: each is delivered or returns false. The
	///   dispatcher drains, then completes the host (workers drain, resident actors unload).
	/// </summary>
	public bool TryComplete() {
		if (!_inbox.TryComplete()) return false;
		_parked.Close(); // producers waiting on a congested actor get false now, not once it recovers
		return true;
	}

	/// <summary>Hard stop: queued messages and in-memory state are dropped without <c>Unload</c>.</summary>
	public void Dispose() {
		var stop = Interlocked.Exchange(ref _stop, s_disposed);
		if (stop == s_disposed) return;
		stop?.Cancel();
		_parked.Close();
		_inbox.Dispose();
		_host.Dispose();
		if (stop is null) _completion.TrySetCanceled(); // never started: nothing else resolves it
		stop?.Dispose();
	}

	// Runs on the dispatcher thread, the host's only sender.
	private readonly struct DispatchHandler : IWorkerHandler<ActorMessage<TKey, TMsg>> {
		private readonly BalancedActorHost<TKey, TMsg, TState, TActor> _host;
		private readonly ParkingLot<TMsg> _parked;

		public DispatchHandler(BalancedActorHost<TKey, TMsg, TState, TActor> host, ParkingLot<TMsg> parked) {
			_host = host;
			_parked = parked;
		}

		public void Handle(ActorMessage<TKey, TMsg> item) => _host.Post(item.Key, item.Kind, in item.Msg);

		// End of run, or a worker has room again: move parked messages, then publish everything staged before
		// the dispatcher waits.
		public void OnBatchEnd() => _host.FlushPosted();

		public void OnError(Exception error) { }

		// Drained after TryComplete: complete the host from its sender thread. A hard stop (cancel, Dispose)
		// leaves the host to its own token or Dispose.
		public void OnCompleted(Exception? error) {
			_parked.Close(); // a cancelled token stops the dispatcher without TryComplete or Dispose
			if (error is null && _host.DrainParked()) _host.TryComplete();
			_host.StopChecks();
		}
	}
}
