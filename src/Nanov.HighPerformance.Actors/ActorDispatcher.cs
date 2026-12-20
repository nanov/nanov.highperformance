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
///     flush. The dispatcher places about one message per 80 ns (M4, measured): more producers help
///     while their own per-message work (deserialization) costs more than that.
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
	private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
	private CancellationTokenSource? _stop; // null: not started; s_disposed: disposed
	// Never cancelled or disposed: marks a disposed dispatcher, so a Start after Dispose fails its CAS.
	private static readonly CancellationTokenSource s_disposed = new();

	/// <param name="host">The host to feed; the dispatcher takes ownership.</param>
	/// <param name="capacity">
	///   Dispatcher ring capacity (rounded up to a power of two); producers block while it is full. Size it
	///   for a few producer batches.
	/// </param>
	public ActorDispatcher(BalancedActorHost<TKey, TMsg, TState, TActor> host, int capacity) {
		_host = host;
		var ring = Math.Max(capacity, 2);
		_inbox = new(new(host), ring, "actor-dispatcher", releaseEvery: ring / 2);
	}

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
		_host.Start(token);
		_inbox.Start(token);
	}

	/// <summary>Send <paramref name="msg" /> to actor <paramref name="key" />. Any thread. Blocks while the dispatcher is full.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Tell(TKey key, TMsg msg) => _inbox.Dispatch(new(key, msg));

	/// <summary>
	///   Send <paramref name="messages" /> in order, as one run per dispatcher-ring capacity. Any thread.
	///   False once completed or disposed (runs already claimed are still delivered).
	/// </summary>
	public bool TellBatch(ReadOnlySpan<ActorMessage<TKey, TMsg>> messages) => _inbox.DispatchBatch(messages);

	/// <summary>Bring actor <paramref name="key" /> into memory, in order with this producer's messages.</summary>
	public bool Load(TKey key) => _inbox.Dispatch(new(key, EnvelopeKind.Load, default!));

	/// <summary>Have actor <paramref name="key" /> persist its state, in order with this producer's messages.</summary>
	public bool Save(TKey key) => _inbox.Dispatch(new(key, EnvelopeKind.Save, default!));

	/// <summary>Unload actor <paramref name="key" /> (see <see cref="BalancedActorHost{TKey, TMsg, TState, TActor}.Unload" />).</summary>
	public bool Unload(TKey key) => _inbox.Dispatch(new(key, EnvelopeKind.Unload, default!));

	/// <summary>
	///   No more messages. Any thread, concurrent sends included: each is delivered or returns false. The
	///   dispatcher drains, then completes the host (workers drain, resident actors unload).
	/// </summary>
	public bool TryComplete() => _inbox.TryComplete();

	/// <summary>Hard stop: queued messages and in-memory state are dropped without <c>Unload</c>.</summary>
	public void Dispose() {
		var stop = Interlocked.Exchange(ref _stop, s_disposed);
		if (stop == s_disposed) return;
		stop?.Cancel();
		_inbox.Dispose();
		_host.Dispose();
		stop?.Dispose();
	}

	// Runs on the dispatcher thread, the host's only sender.
	private readonly struct DispatchHandler : IWorkerHandler<ActorMessage<TKey, TMsg>> {
		private readonly BalancedActorHost<TKey, TMsg, TState, TActor> _host;

		public DispatchHandler(BalancedActorHost<TKey, TMsg, TState, TActor> host) => _host = host;

		public void Handle(ActorMessage<TKey, TMsg> item) {
			switch (item.Kind) {
				case EnvelopeKind.Message:
					_host.TellDeferred(item.Key, item.Msg);
					break;
				case EnvelopeKind.Load:
					_host.Load(item.Key);
					break;
				case EnvelopeKind.Save:
					_host.Save(item.Key);
					break;
				default:
					_host.Unload(item.Key);
					break;
			}
		}

		// End of run: publish what this run staged before the dispatcher waits.
		public void OnBatchEnd() => _host.Flush();

		public void OnError(Exception error) { }

		// Drained after TryComplete: complete the host from its sender thread. A hard stop (cancel, Dispose)
		// leaves the host to its own token or Dispose.
		public void OnCompleted(Exception? error) {
			if (error is null) _host.TryComplete();
		}
	}
}
