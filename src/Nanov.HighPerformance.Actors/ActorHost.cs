namespace Nanov.HighPerformance.Actors;

using System.Runtime.CompilerServices;
using Internal;
using Nanov.HighPerformance.Threading.Workers;

/// <summary>
///   Hosts every actor of one type on N workers. A key hashes to one worker; that worker's ring is the
///   mailbox for all the actors it hosts, and it keeps their state in a map. Because a key always lands on
///   the same worker, each actor is single-writer and its messages stay in order, with no locks.
///   <para>
///     Back-pressure is the worker's ring: <see cref="Tell" /> blocks while the target worker is full.
///   </para>
///   <para>
///     State lives in memory between the actor's <c>Load</c> and <c>Unload</c> hooks; where it comes from
///     and goes is the actor implementation's business (see <see cref="IActor{TKey, TMsg, TState}" />).
///     <see cref="Load" />, <see cref="Save" /> and <see cref="Unload" /> let code outside the host drive
///     those hooks.
///   </para>
///   <para>
///     <b>Single producer.</b> <see cref="Tell" /> and the state commands must not be called
///     concurrently (same contract as the workers; serial calls from different threads are fine). DEBUG
///     builds detect overlapping producers per worker.
///   </para>
/// </summary>
public sealed class ActorHost<TKey, TMsg, TState, TActor> : IDisposable
	where TKey : struct, IEquatable<TKey>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly SpWorker<Envelope<TKey, TMsg>, HostHandler<TKey, TMsg, TState, TActor>>[] _workers;
	private readonly ActorTable<TKey, TMsg, TState, TActor>[] _tables;
	private readonly Task _completion;
	private int _completed;

	/// <param name="actor">The actor behaviour; copied into every worker.</param>
	/// <param name="workerCount">Number of workers (threads). Typically the container CPU quota.</param>
	/// <param name="capacity">
	///   Mailbox capacity per worker (rounded up to a power of two). Workers run batched release and publish
	///   freed slots every capacity/2 messages and at every run end: rare releases measured up to 2× faster
	///   than per-32 at 8 workers.
	/// </param>
	public ActorHost(TActor actor, int workerCount, int capacity) {
		ArgumentOutOfRangeException.ThrowIfLessThan(workerCount, 1);
		_workers = new SpWorker<Envelope<TKey, TMsg>, HostHandler<TKey, TMsg, TState, TActor>>[workerCount];
		_tables = new ActorTable<TKey, TMsg, TState, TActor>[workerCount];
		var completions = new Task[workerCount];
		for (var i = 0; i < workerCount; i++) {
			var table = new ActorTable<TKey, TMsg, TState, TActor>(actor);
			_tables[i] = table;
			_workers[i] = new(new(table), capacity, $"actor-worker-{i}", ProducerRelease.Batched,
				Math.Max(1, capacity / 2));
			completions[i] = _workers[i].Completion;
		}

		_completion = Task.WhenAll(completions);
	}

	/// <summary>Number of workers.</summary>
	public int WorkerCount => _workers.Length;

	/// <summary>Completes when every worker has drained and exited.</summary>
	public Task Completion => _completion;

	/// <summary>Actors currently holding state in memory, across all workers. Racy by a few.</summary>
	public int ResidentCount {
		get {
			var total = 0;
			foreach (var table in _tables)
				total += table.Count;
			return total;
		}
	}

	/// <summary>
	///   The worker hosting <paramref name="key" />. Stable for the lifetime of the host. Fibonacci hashing
	///   spreads sequential keys (e.g. small ints, whose hash is the value) before the range reduction.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public int WorkerOf(TKey key) {
		var mixed = (uint)key.GetHashCode() * 0x9E3779B9u;
		return (int)(((ulong)mixed * (uint)_workers.Length) >> 32);
	}

	public void Start(CancellationToken ct = default) {
		foreach (var worker in _workers)
			worker.Start(ct);
	}

	/// <summary>
	///   Send <paramref name="msg" /> to the actor <paramref name="key" />. Blocks while that actor's worker
	///   is full. Returns false once the host is completed or disposed.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Tell(TKey key, in TMsg msg) => Send(new(key, EnvelopeKind.Message, msg), deferred: false);

	/// <summary>
	///   Like <see cref="Tell" />, but the message is staged in its worker's ring and published later, as part
	///   of a run: on <see cref="Flush" />, automatically after a few staged messages per worker, or before
	///   the producer would block on any worker (every worker's staged messages then go out). Workers then drain a run per wake instead of one message per wake. Call
	///   <see cref="Flush" /> at the end of each batch (e.g. each bounded poll of the source).
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool TellDeferred(TKey key, in TMsg msg) => Send(new(key, EnvelopeKind.Message, msg), deferred: true);

	/// <summary>Publish every message staged by <see cref="TellDeferred" />, on every worker.</summary>
	public void Flush() {
		foreach (var worker in _workers)
			worker.Flush();
	}

	/// <summary>
	///   Bring actor <paramref name="key" /> into memory now (the actor's <c>Load</c>), if it isn't already.
	///   In order with its messages. Returns false once the host is completed or disposed.
	/// </summary>
	public bool Load(TKey key) => Command(key, EnvelopeKind.Load);

	/// <summary>
	///   Ask actor <paramref name="key" /> to persist its state (the actor's <c>Save</c>), if it is in memory.
	///   It stays in memory. In order with its messages: the saved state reflects every message told before.
	///   Returns false once the host is completed or disposed.
	/// </summary>
	public bool Save(TKey key) => Command(key, EnvelopeKind.Save);

	/// <summary>
	///   Drop actor <paramref name="key" /> from memory (the actor's <c>Unload</c>, then the state is
	///   released), if it is in memory. In order with its messages: messages told after this load it again.
	///   Returns false once the host is completed or disposed.
	/// </summary>
	public bool Unload(TKey key) => Command(key, EnvelopeKind.Unload);

	private bool Command(TKey key, EnvelopeKind kind) => Send(new(key, kind, default!), deferred: false);

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool Send(in Envelope<TKey, TMsg> envelope, bool deferred) {
		var worker = _workers[WorkerOf(envelope.Key)];
		// About to wait on a full worker: publish what is staged for the others first (see Flush).
		if (!worker.HasRoom()) Flush();
		return deferred ? worker.DispatchDeferred(envelope) : worker.Dispatch(envelope);
	}

	/// <summary>
	///   No more messages. Call on the producer thread. Publishes staged messages, then every worker drains what it has, hands every actor still in memory to the actor's
	///   <c>Unload</c>, then exits. Returns true on the first call. (Dispose / cancellation is a hard stop:
	///   queued messages and in-memory state are dropped without <c>Unload</c>.)
	/// </summary>
	public bool TryComplete() {
		if (Interlocked.Exchange(ref _completed, 1) != 0) return false;
		foreach (var worker in _workers)
			worker.Flush(); // staged messages are not part of the drain until published
		foreach (var worker in _workers)
			worker.TryComplete();
		return true;
	}

	public void Dispose() {
		foreach (var worker in _workers)
			worker.Dispose();
	}
}
