namespace Nanov.HighPerformance.Actors;

using System.Runtime.CompilerServices;
using Internal;
using Nanov.HighPerformance.Threading.Workers;

/// <summary>
///   Hosts every actor of one type on N workers, placing keys like a load balancer: a key whose messages
///   are still in flight goes to the worker that has them (so it stays ordered and single-writer); an idle
///   key goes to the next worker in turn whose queue is at or below the average. Hot workers stop
///   collecting new keys. (Measured against static hashing, "power of two choices", round-robin and a
///   sticky variant: this one won or tied everywhere — see memory.md.)
///   <para>
///     The sender decides alone, from two counters per worker: how many envelopes it sent there, and how
///     many that worker has finished (published by the worker after handling). A key is idle once its
///     worker finished past the position of the key's last envelope. No messages back, no locks.
///   </para>
///   <para>
///     State lives in one store shared by all workers, indexed by a slot the sender assigns per key; the
///     worker never looks a key up. Same <see cref="IActor{TKey, TMsg, TState}" /> contract and the same
///     single-producer rule as <see cref="ActorHost{TKey, TMsg, TState, TActor}" />.
///   </para>
///   <para>
///     A key the host knows costs one route entry and one state slot. Both are released once the key is
///     unloaded (<see cref="Unload" /> succeeded) and idle; its next message makes it a new key, loaded
///     again. There is no fixed limit on actors; memory is the limit, and deciding what to unload
///     (eviction) is up to the caller for now.
///   </para>
/// </summary>
public sealed class BalancedActorHost<TKey, TMsg, TState, TActor> : IDisposable
	where TKey : notnull, IEquatable<TKey>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly SpWorker<SlotEnvelope<TMsg>, BalancedHandler<TKey, TMsg, TState, TActor>>[] _workers;
	private readonly BalancedWorker<TKey, TMsg, TState, TActor>[] _sides;
	private readonly SlotStore<TKey, TState> _store;
	private readonly BalancedShared _shared = new();
	private readonly RouteTable<TKey> _routes;
	private readonly List<TKey> _unloading = new(); // keys sent an Unload, not yet released
	private readonly Task _completion;

	// Sender-only.
	private readonly int[] _sent;
	private readonly int[] _knownDone;
	private int _nextWorker;
	private int _totalSent; // sum of _sent
	private int _totalKnownDone; // sum of _knownDone
	private int _completed;

	/// <param name="actor">The actor behaviour; copied into every worker.</param>
	/// <param name="workerCount">Number of workers (threads).</param>
	/// <param name="capacity">Mailbox capacity per worker (rounded up to a power of two).</param>
	/// <param name="expectedActors">
	///   Optional sizing hint: keys expected at once. Avoids growing (and the key map's rehash pauses)
	///   while running; not a limit.
	/// </param>
	/// <param name="release">How workers free slots for a sender waiting on a full ring.</param>
	/// <param name="overflow">
	///   Sender-side backlog per worker, in messages (0 = none): a full mailbox queues messages there instead
	///   of blocking the sender; only a full backlog blocks. It drains on the sender's calls, so keep calling
	///   <see cref="Flush" /> (every poll does).
	/// </param>
	/// <param name="releaseEvery">
	///   Worker release step: freed mailbox slots are published every this-many messages and at every run
	///   end (0 = half the capacity). Rare releases measured up to 2× faster than per-32 at 8 workers.
	/// </param>
	public BalancedActorHost(TActor actor, int workerCount, int capacity, int expectedActors = 0,
		ProducerRelease release = ProducerRelease.Batched, int overflow = 0, int releaseEvery = 0) {
		ArgumentOutOfRangeException.ThrowIfNegative(expectedActors);
		ArgumentOutOfRangeException.ThrowIfLessThan(workerCount, 1);
		_store = new(expectedActors);
		_routes = new(expectedActors);
		_sent = new int[workerCount];
		_knownDone = new int[workerCount];
		_shared.Running = workerCount;
		_workers = new SpWorker<SlotEnvelope<TMsg>, BalancedHandler<TKey, TMsg, TState, TActor>>[workerCount];
		_sides = new BalancedWorker<TKey, TMsg, TState, TActor>[workerCount];
		var completions = new Task[workerCount];
		for (var i = 0; i < workerCount; i++) {
			_sides[i] = new(actor, _store, _shared);
			_workers[i] = new(new(_sides[i]), capacity, $"actor-worker-{i}", release, overflow,
				releaseEvery > 0 ? releaseEvery : Math.Max(1, capacity / 2));
			completions[i] = _workers[i].Completion;
		}

		_completion = Task.WhenAll(completions);
	}

#if WORKER_DIAGNOSTICS
	/// <summary>Diagnostic builds only: each worker's ring counters.</summary>
	public RingDiagnostics[] Diagnostics() =>
		Array.ConvertAll(_workers, static w => w.Diagnostics);

#endif
	/// <summary>Number of workers.</summary>
	public int WorkerCount => _workers.Length;

	/// <summary>Completes when every worker has drained and exited.</summary>
	public Task Completion => _completion;

	/// <summary>Actors currently holding state in memory. Racy by a few.</summary>
	public int ResidentCount => Volatile.Read(ref _shared.Resident);

	/// <summary>Start the workers. Cancelling <paramref name="ct" /> is a hard stop, like <see cref="Dispose" />.</summary>
	public void Start(CancellationToken ct = default) {
		foreach (var worker in _workers)
			worker.Start(ct);
	}

	/// <summary>Send a message to actor <paramref name="key" />. Blocks while its worker is full.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Tell(TKey key, in TMsg msg) => Send(key, EnvelopeKind.Message, msg, deferred: false);

	/// <summary>Like <see cref="Tell" />, but staged until <see cref="Flush" /> (or auto-publish).</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool TellDeferred(TKey key, in TMsg msg) => Send(key, EnvelopeKind.Message, msg, deferred: true);

	/// <summary>Publish everything staged by <see cref="TellDeferred" />, on every worker.</summary>
	public void Flush() {
		foreach (var worker in _workers)
			worker.Flush();
		for (var w = 0; w < _workers.Length; w++) Refresh(w);
		if (_unloading.Count != 0) ReleaseUnloaded();
	}

	// Forget keys whose Unload has run and that have nothing in flight. Still in flight: check again
	// later. Idle but loaded: the Unload failed, or a later message loaded it again — it stays, resident.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private void ReleaseUnloaded() {
		var kept = 0;
		for (var i = 0; i < _unloading.Count; i++) {
			var key = _unloading[i];
			ref var route = ref _routes.Find(key);
			if (Unsafe.IsNullRef(ref route)) continue; // already released (unloaded twice)
			if (!IsIdle(route.Worker, route.End)) {
				_unloading[kept++] = key;
				continue;
			}

			if (_store.IsLoaded(route.Slot)) continue;
			_store.Release(route.Slot);
			_routes.Remove(key);
		}

		_unloading.RemoveRange(kept, _unloading.Count - kept);
	}

	/// <summary>Keys the host currently knows (resident, or unloaded but not yet released).</summary>
	public int KnownCount => _routes.Count;

	// Highest slot ever handed out + 1 (tests: slot reuse).
	internal int SlotsAllocated => _store.Count;

	/// <summary>
	///   Sender thread only: publish anything staged, then wait until every envelope sent so far has been
	///   handled. False if <paramref name="timeout" /> elapsed first.
	/// </summary>
	public bool WaitUntilIdle(TimeSpan timeout) {
		Flush();
		var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
		var spin = new SpinWait();
		for (var w = 0; w < _workers.Length; w++) {
			while (_sides[w].Done - _sent[w] < 0) {
				if (Environment.TickCount64 > deadline) return false;
				_workers[w].Flush(); // moves backlog into the ring as it frees up
				spin.SpinOnce(sleep1Threshold: -1);
			}
		}

		Flush(); // everything is idle now: release what was unloaded
		return true;
	}

	/// <summary>Bring actor <paramref name="key" /> into memory now, in order with its messages.</summary>
	public bool Load(TKey key) => Send(key, EnvelopeKind.Load, default!, deferred: false);

	/// <summary>Have actor <paramref name="key" /> persist its state, in order with its messages.</summary>
	public bool Save(TKey key) => Send(key, EnvelopeKind.Save, default!, deferred: false);

	/// <summary>
	///   Hand actor <paramref name="key" />'s state to its <c>Unload</c> hook and drop it from memory. Once
	///   that has run and the key has nothing else in flight, the host forgets the key (checked on
	///   <see cref="Flush" /> and <see cref="WaitUntilIdle" />). A failed <c>Unload</c> keeps it resident.
	/// </summary>
	public bool Unload(TKey key) {
		if (!Send(key, EnvelopeKind.Unload, default!, deferred: false)) return false;
		_unloading.Add(key);
		return true;
	}

	/// <summary>No more messages. Publishes staged ones; workers drain; resident actors are unloaded.</summary>
	public bool TryComplete() {
		if (Interlocked.Exchange(ref _completed, 1) != 0) return false;
		foreach (var worker in _workers)
			worker.FlushAll();
		foreach (var worker in _workers)
			worker.TryComplete();
		return true;
	}

	/// <summary>Hard stop: queued messages and in-memory state are dropped without <c>Unload</c>.</summary>
	public void Dispose() {
		foreach (var worker in _workers)
			worker.Dispose();
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool Send(TKey key, EnvelopeKind kind, TMsg msg, bool deferred) {
		ref var route = ref _routes.GetOrAdd(key, out var exists);
		if (!exists) route.Slot = _store.Add(key);

		var w = route.Worker;
		if (w < 0 || IsIdle(w, route.End)) w = Place();

		var worker = _workers[w];
		var envelope = new SlotEnvelope<TMsg>(route.Slot, kind, msg);
		if (!(deferred ? worker.DispatchDeferred(envelope) : worker.Dispatch(envelope))) return false;

		route.Worker = w;
		route.End = ++_sent[w];
		_totalSent++;
		return true;
	}

	// Everything the key sent to worker w is finished? The cached count only ever lags, so a "yes" from
	// it is final; on "no" refresh it once (acquire: the worker's state writes for those envelopes are
	// then visible to whoever gets the key next, through this thread's next ring publish).
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool IsIdle(int w, int end) {
		if (_knownDone[w] - end >= 0) return true;
		Refresh(w);
		return _knownDone[w] - end >= 0;
	}

	// Acquire the worker's done count (see IsIdle) and keep the running total in step.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void Refresh(int w) {
		var done = _sides[w].Done;
		_totalKnownDone += done - _knownDone[w];
		_knownDone[w] = done;
	}

	// An idle key goes to the next worker in turn at or below the average. At most one re-read of a
	// worker's progress per placement: when the sender outruns the workers, every queue looks loaded in its
	// view, and re-reading each would cost a cache miss per worker per message.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private int Place() {
		if (_workers.Length == 1) return 0;
		var mayRefresh = true;
		return NextAtOrBelowAverage(ref mayRefresh);
	}

	// Next in turn at or below the average; one always exists in a fresh view, but the view may be stale,
	// so fall back to the least loaded in it.
	private int NextAtOrBelowAverage(ref bool mayRefresh) {
		var best = -1;
		for (var i = 0; i < _workers.Length; i++) {
			var w = NextInTurn();
			if (AtOrBelowAverage(w, ref mayRefresh)) return w;
			if (best < 0 || Backlog(w) < Backlog(best)) best = w;
		}

		return best;
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private int Backlog(int w) => _sent[w] - _knownDone[w];

	// backlog(w) <= total / n, in integers. The sender's view only over-estimates a backlog (finished work
	// it hasn't read yet), so a worker that looks loaded is re-read before it is skipped — once per
	// placement (mayRefresh).
	private bool AtOrBelowAverage(int w, ref bool mayRefresh) {
		var n = _workers.Length;
		if ((long)Backlog(w) * n <= _totalSent - _totalKnownDone) return true;
		if (!mayRefresh) return false;
		mayRefresh = false;
		Refresh(w);
		return (long)Backlog(w) * n <= _totalSent - _totalKnownDone;
	}

	private int NextInTurn() {
		var next = _nextWorker;
		_nextWorker = next + 1 == _workers.Length ? 0 : next + 1;
		return next;
	}
}
