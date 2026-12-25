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
	private const int StallAfter = 64; // above the workers' done-publish step (32)
	private const int CheckEveryMs = 5; // a rescue costs about 0.2 ms: it interrupts every core of the process
	private const int ChecksBetweenRescues = 10;

	private readonly SpWorker<SlotEnvelope<TMsg>, BalancedHandler<TKey, TMsg, TState, TActor>>[] _workers;
	private readonly BalancedWorker<TKey, TMsg, TState, TActor>[] _sides;
	private readonly SlotStore<TKey, TState> _store;
	private readonly BalancedShared _shared;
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

	// Stall detection (Stalled): each worker's done count when it last moved, and everyone's at that time.
	private readonly int[] _movedAt;
	private readonly int[] _totalWhenMoved;

	// Dispatcher only (Post).
	private ParkingLot<TMsg>? _parked;
	private CancellationToken _stop;
	private Timer? _checkTimer; // one-shot, armed at a run end while work is unfinished (CheckStalls)
	private bool _checkArmed;
	private int _checkDue; // set by the timer
	private readonly int[] _doneAtCheck; // per worker: its done count at the last check
	private readonly int[] _sentAtCheck; // and its sent count: it had work then if they differ
	private readonly int[] _checksToSkip; // per worker: checks left before a rescue; -1 while it moves

	/// <param name="actor">The actor behaviour; copied into every worker.</param>
	/// <param name="workerCount">Number of workers (threads).</param>
	/// <param name="capacity">
	///   Mailbox capacity per worker (rounded up to a power of two). Workers run batched release and publish
	///   freed slots every capacity/2 messages and at every run end: rare releases measured up to 2× faster
	///   than per-32 at 8 workers.
	/// </param>
	/// <param name="expectedActors">
	///   Optional sizing hint: keys expected at once. Avoids growing (and the key map's rehash pauses)
	///   while running; not a limit.
	/// </param>
	public BalancedActorHost(TActor actor, int workerCount, int capacity, int expectedActors = 0) {
		ArgumentOutOfRangeException.ThrowIfNegative(expectedActors);
		ArgumentOutOfRangeException.ThrowIfLessThan(workerCount, 1);
		_store = new(expectedActors);
		_routes = new(expectedActors);
		_sent = new int[workerCount];
		_knownDone = new int[workerCount];
		_movedAt = new int[workerCount];
		_totalWhenMoved = new int[workerCount];
		_doneAtCheck = new int[workerCount];
		_sentAtCheck = new int[workerCount];
		_checksToSkip = new int[workerCount];
		_shared = new(workerCount) { Running = workerCount };
		_workers = new SpWorker<SlotEnvelope<TMsg>, BalancedHandler<TKey, TMsg, TState, TActor>>[workerCount];
		_sides = new BalancedWorker<TKey, TMsg, TState, TActor>[workerCount];
		var completions = new Task[workerCount];
		for (var i = 0; i < workerCount; i++) {
			_sides[i] = new(actor, _store, _shared, i);
			_workers[i] = new(new(_sides[i]), capacity, $"actor-worker-{i}", ProducerRelease.Batched,
				Math.Max(1, capacity / 2));
			completions[i] = _workers[i].Completion;
		}

		_completion = Task.WhenAll(completions);
	}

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

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void FlushStaged() {
		foreach (var worker in _workers)
			worker.Flush();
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
			worker.Flush();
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
		// Refuse before touching the store: after TryComplete the last worker's completion sweep reads it
		// from its own thread, and a new key's Add (or Grow) would race that read.
		if (Volatile.Read(ref _completed) != 0) return false;
		ref var route = ref _routes.GetOrAdd(key, out var exists);
		if (!exists) route.Slot = _store.Add(key);

		var w = route.Worker;
		if (w < 0 || IsIdle(w, route.End)) w = Place();

		var worker = _workers[w];
		// About to wait on a full worker: publish what is staged for the others first, or they sit idle
		// with messages in their own rings for as long as this thread waits.
		if (!worker.HasRoom()) FlushStaged();
		var envelope = new SlotEnvelope<TMsg>(route.Slot, kind, msg);
		if (!(deferred ? worker.DispatchDeferred(envelope) : worker.Dispatch(envelope))) return false;

		route.Worker = w;
		route.End = ++_sent[w];
		_totalSent++;
		return true;
	}

	// --- sending without waiting on one worker (ActorDispatcher) --------------------------------------

	/// <summary>
	///   Switch to <see cref="Post" />, before <see cref="Start" />: the caller is a dispatcher that many
	///   producers depend on. <paramref name="wake" /> makes the caller run <see cref="FlushPosted" /> soon; it is
	///   called from other threads, when a full worker that has parked messages gets room and for stall checks.
	/// </summary>
	internal ParkingLot<TMsg> EnableParking(Action wake, int maxParked) {
		MaxParked = maxParked;
		_shared.OnRoom = wake;
		_checkTimer = new(_ => {
			Volatile.Write(ref _checkDue, 1);
			wake();
		}, null, Timeout.Infinite, Timeout.Infinite);
		return _parked = new(_workers.Length, maxParked, TActor.Merges);
	}

	/// <summary>The most messages that may be parked, for all workers together.</summary>
	internal int MaxParked { get; private set; }

	/// <summary>The most messages the workers can hold: their rings, and those held back for merging.</summary>
	internal int MaxInWorkers =>
		_workers.Length * (_workers[0].Capacity + (TActor.Merges ? BalancedWorker<TKey, TMsg, TState, TActor>.MergeWindow : 0));

	/// <summary>Start for a dispatcher: <paramref name="stop" /> also ends its waits for room.</summary>
	internal void StartPosting(CancellationToken stop) {
		_stop = stop;
		Start(stop);
	}

	/// <summary>
	///   Like <see cref="TellDeferred" />, for any kind, but never waits for one particular worker: a message
	///   for a key pinned to a full worker is parked behind that worker's ring, an idle key goes to a worker
	///   that has room. Waits only while NO worker has room (the host as a whole is saturated).
	///   <para>
	///     A parked message is already part of its worker's sequence: it takes the next sent position, as if
	///     the ring were longer. So the idle test, the backlogs and eviction need no special case: a key with a
	///     parked message can't look idle, since its worker's done count can't have reached it. Order holds
	///     because while anything is parked for a worker, everything new for it parks behind that.
	///   </para>
	/// </summary>
	internal bool Post(TKey key, EnvelopeKind kind, in TMsg msg) {
		if (Volatile.Read(ref _completed) != 0) return false;
		if (Volatile.Read(ref _shared.RoomSignalled.Value) != 0) PumpParked();
		ref var route = ref _routes.GetOrAdd(key, out var exists);
		if (!exists) route.Slot = _store.Add(key);

		var w = route.Worker;
		var idle = w < 0 || IsIdle(w, route.End);
		if (idle) w = Place();
		var envelope = new SlotEnvelope<TMsg>(route.Slot, kind, msg);
		if (!(CanSend(w) ? Stage(ref route, w, in envelope) : PostSlow(key, ref route, w, idle, in envelope)))
			return false;
		if (kind == EnvelopeKind.Unload) _unloading.Add(key);
		return true;
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool CanSend(int w) => _parked!.CountOf(w) == 0 && _workers[w].HasRoom();

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool Stage(ref Route route, int w, in SlotEnvelope<TMsg> envelope) {
		if (!_workers[w].DispatchDeferred(envelope)) return false;
		Sent(ref route, w);
		return true;
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void Sent(ref Route route, int w) {
		route.Worker = w;
		route.End = ++_sent[w];
		_totalSent++;
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool PostSlow(TKey key, ref Route route, int w, bool idle, in SlotEnvelope<TMsg> envelope) {
		while (true) {
			if (_parked!.CountOf(w) != 0) PumpParked();
			var stalled = Stalled(w);
			if (CanSend(w) && !(idle && stalled && AnyHealthy())) return Stage(ref route, w, in envelope);
			var other = LeastLoadedWithRoom(healthyOnly: AnyHealthy()); // all stalled: any room will do
			if (other >= 0) {
				if (idle) return Stage(ref route, other, in envelope);
				if (TryPark(key, ref route, w, in envelope)) return true;
				// At the limit. Producers are held back long before, so this takes many stuck actors at once, or a
				// flood of new keys. Bounded memory comes first: everyone waits until a parked message leaves.
				if (!WaitForRoom(parkedOnly: true)) return false;
				PumpParked();
				continue;
			}

			// Saturated: every healthy worker's ring is full, so waiting holds up nobody who could be served.
			// Parking here would only turn the inbox into a longer queue.
			if (!WaitForRoom(parkedOnly: false)) return false;
			PumpParked();
		}
	}

	// Worker w is stuck in one actor. The messages it holds for other actors would wait for it, and pin those
	// actors to it: move them to other workers. Order per actor holds because ALL of an actor's messages on w
	// move, oldest first (held back for merging, then in the ring, then parked), to one worker, and they are
	// staged there before anything sent later. An emptied ring slot keeps its place as a Moved envelope, so
	// positions, counts and slot release are untouched. Two actors stay: the one w is in, and the one whose
	// envelope w is handling.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private void Rescue(int w) {
		if (LeastLoaded(except: w) < 0) return;
		_workers[w].Flush();
		var side = _sides[w];
		if (!side.TryBeginTakeBack()) return;
		try {
			var parked = _parked!.CountOf(w);
			var taken = side.Taken;
			var tail = _sent[w] - parked; // positions up to here are in the ring or taken from it
			// What moves may have to be parked elsewhere: only within the limit.
			if (_parked.Total + (tail - taken) + side.HeldCount > MaxParked) return;

			var stuck = side.Stuck;
			var current = side.Current;
			// Everything taken is finished or moves now, except the stuck actor's messages: a merging worker may
			// be delivering one from long ago. Keep that actor pinned until the current position is done.
			ref var stuckRoute = ref RouteOf(stuck, out _);
			if (taken - stuckRoute.End > 0) stuckRoute.End = taken;
			Finished(w, taken - 1);
			_movedAt[w] = _doneAtCheck[w] = _knownDone[w]; // news to the sender, not a move: w stays stalled

			for (var k = 0; k < side.HeldCount; k++)
				if (side.TryTakeHeld(k, out var held)) Move(w, in held);

			var ring = _workers[w].Core;
			for (var i = taken; i != tail; i++) {
				ref var envelope = ref ring.GetSlotRef(i); // position i + 1
				if (envelope.Slot == stuck || envelope.Slot == current || envelope.Kind == EnvelopeKind.Moved) continue;
				Move(w, in envelope);
				envelope = new(stuck, EnvelopeKind.Moved, default!);
			}

			// Parked messages have the positions after the ring's: hand out new ones to those that stay.
			_sent[w] -= parked;
			_totalSent -= parked;
			for (; parked > 0; parked--) {
				var envelope = _parked.Unpark(w);
				if (envelope.Slot != stuck && envelope.Slot != current) {
					Move(w, in envelope);
					continue;
				}

				ref var route = ref RouteOf(envelope.Slot, out var hash);
				_parked.Park(w, in envelope, hash);
				Sent(ref route, w);
			}
		}
		finally {
			side.EndTakeBack();
		}

		_parked.Released();
	}

	// To the worker the actor already moved to, or to a new one if this is its first message to move.
	private void Move(int from, in SlotEnvelope<TMsg> envelope) {
		ref var route = ref RouteOf(envelope.Slot, out var hash);
		var w = route.Worker;
		if (w == from) w = LeastLoaded(except: from);
		if (w < 0) w = from == 0 ? 1 : 0; // the last healthy worker stalled meanwhile: any other will do
		if (CanSend(w)) {
			Stage(ref route, w, in envelope);
			return;
		}

		_parked!.Park(w, in envelope, hash);
		Sent(ref route, w);
		AwaitRoom(w); // room already: the next Post to w, or this run's end, pumps
	}

	private ref Route RouteOf(int slot, out int hash) {
		var key = _store.KeyOf(slot);
		hash = key.GetHashCode();
		return ref _routes.Find(key);
	}

	// The healthy worker with the shortest queue, or -1.
	private int LeastLoaded(int except) {
		var best = -1;
		for (var w = 0; w < _workers.Length; w++)
			if (w != except && !Stalled(w) && (best < 0 || Backlog(w) < Backlog(best))) best = w;
		return best;
	}

	private int LeastLoadedWithRoom(bool healthyOnly) {
		var best = -1;
		for (var w = 0; w < _workers.Length; w++)
			if (CanSend(w) && (!healthyOnly || !Stalled(w)) && (best < 0 || Backlog(w) < Backlog(best))) best = w;
		return best;
	}

	private bool AnyHealthy() => LeastLoaded(except: -1) >= 0;

	private bool TryPark(TKey key, ref Route route, int w, in SlotEnvelope<TMsg> envelope) {
		if (TActor.Merges && envelope.Kind == EnvelopeKind.Message) {
			ref var pending = ref _parked!.Foldable(envelope.Slot);
			if (!Unsafe.IsNullRef(ref pending) && TryFold(key, ref pending, in envelope.Msg)) return true;
		}

		if (_parked!.Total >= MaxParked) return false;
		_parked!.Park(w, in envelope, key.GetHashCode());
		Sent(ref route, w);
		if (AwaitRoom(w)) PumpParked();
		return true;
	}

	private static bool TryFold(TKey key, ref TMsg pending, in TMsg next) {
		try {
			return TActor.TryMerge(key, ref pending, in next);
		}
		catch {
			return false; // kept apart; the worker's own TryMerge reports it if it throws there too
		}
	}

	// Ask worker w to signal room. True if there is some already (then nothing may signal it).
	private bool AwaitRoom(int w) {
		Volatile.Write(ref _shared.RoomAwaited[w].Value, 1);
		Interlocked.MemoryBarrier(); // the flag before the ring's head: see BalancedWorker.OnBatchEnd
		return _workers[w].HasRoom();
	}

	// Move parked messages into their workers' rings as far as those have room.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private void PumpParked() {
		Volatile.Write(ref _shared.RoomSignalled.Value, 0); // before looking: a later signal is a new one
		if (_parked!.Total == 0) return;
		var moved = false;
		for (var w = 0; w < _workers.Length; w++) {
			if (_parked.CountOf(w) == 0) continue;
			var worker = _workers[w];
			do {
				while (_parked.CountOf(w) != 0 && worker.HasRoom()) {
					worker.DispatchDeferred(_parked.Unpark(w)); // false only on a hard stop, which drops it anyway
					moved = true;
				}

				worker.Flush();
			} while (_parked.CountOf(w) != 0 && AwaitRoom(w));
		}

		if (moved) _parked.Released();
	}

	// Wait until a worker has room: a healthy one (any, if none is), or one with parked messages. A stalled
	// worker's room doesn't count, but its next signal does: it moves again. False on a hard stop.
	private bool WaitForRoom(bool parkedOnly) {
		FlushStaged();
		for (var spins = 0; spins < 100; spins++) {
			if (AnyRoom(parkedOnly, arm: false)) return true;
			if (_stop.IsCancellationRequested) return false;
			Thread.SpinWait(10);
		}

		while (true) {
			_shared.Room.Reset(); // before arming: a signal that this erases is seen by the recheck
			if (AnyRoom(parkedOnly, arm: true)) return true;
			try {
				_shared.Room.Wait(_stop);
			}
			catch (OperationCanceledException) {
				return false;
			}
		}
	}

	private bool AnyRoom(bool parkedOnly, bool arm) {
		var healthyOnly = !parkedOnly && AnyHealthy();
		var found = false;
		for (var w = 0; w < _workers.Length; w++) {
			if (parkedOnly && _parked!.CountOf(w) == 0) continue;
			if ((arm ? AwaitRoom(w) : _workers[w].HasRoom()) && !(healthyOnly && Stalled(w))) found = true;
		}

		return found;
	}

	/// <summary>End of a dispatcher run: move what can move, then <see cref="Flush" />.</summary>
	internal void FlushPosted() {
		if (Volatile.Read(ref _checkDue) != 0 || RescueAlways) CheckStalls();
		if (_parked!.Total != 0) PumpParked();
		Flush();
		if (!_checkArmed && _totalSent != _totalKnownDone) {
			_checkArmed = true;
			_checkTimer!.Change(CheckEveryMs, Timeout.Infinite);
		}
	}

	/// <summary>
	///   Tests: rescue from every worker at every run end, stuck or not. Moving workers are what a rescue
	///   must recognise and leave alone, and in normal use it hardly ever meets one.
	/// </summary>
	internal bool RescueAlways { get; init; }

	/// <summary>Dispatcher thread, after its last run: no more stall checks.</summary>
	internal void StopChecks() => _checkTimer!.Dispose();

	// Every CheckEveryMs while work is unfinished: a worker that finished nothing since the last check is
	// stuck. Placement passes over it from now on (Stalled), and what waits behind its current message goes
	// to the others. By time, not by the others' progress: when traffic stops, nothing else would free the
	// messages behind a stuck one. All are marked before any rescue, so that none is rescued onto another
	// stuck worker.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private void CheckStalls() {
		Volatile.Write(ref _checkDue, 0);
		_checkArmed = false;
		for (var w = 0; w < _workers.Length; w++) {
			Refresh(w);
			if (_sentAtCheck[w] != _knownDone[w] && _knownDone[w] == _doneAtCheck[w]) {
				_movedAt[w] = _knownDone[w];
				_totalWhenMoved[w] = _totalKnownDone - StallAfter * _workers.Length;
				if (_checksToSkip[w] < 0) _checksToSkip[w] = 0;
			} else {
				_checksToSkip[w] = -1;
			}

			_doneAtCheck[w] = _knownDone[w];
			_sentAtCheck[w] = _sent[w];
		}

		for (var w = 0; w < _workers.Length; w++) {
			if (_checksToSkip[w] < 0 && !RescueAlways) continue;
			if (_checksToSkip[w] > 0 && !RescueAlways) {
				_checksToSkip[w]--;
				continue;
			}

			// Look again now and then: a key may have been placed here while every worker was stalled.
			_checksToSkip[w] = ChecksBetweenRescues;
			Rescue(w);
		}
	}

	/// <summary>Before <see cref="TryComplete" />: wait until nothing is parked. False on a hard stop.</summary>
	internal bool DrainParked() {
		while (_parked!.Total != 0) {
			PumpParked();
			if (_parked.Total != 0 && !WaitForRoom(parkedOnly: true)) return false;
		}

		return true;
	}

	/// <summary>Messages parked right now. Racy off the dispatcher thread (tests, probes).</summary>
	internal int ParkedCount => _parked?.Total ?? 0;

	// --- placement ------------------------------------------------------------------------------------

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
		Finished(w, _sides[w].Done);
	}

	// Never back: Rescue may know of more finished messages than the worker has published.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void Finished(int w, int done) {
		if (done - _knownDone[w] <= 0) return;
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
	// so fall back to the least loaded in it. A worker that has stopped moving is passed over: a long hook
	// holds one message, so its queue looks short, and every key placed there would wait for it.
	private int NextAtOrBelowAverage(ref bool mayRefresh) {
		var best = -1;
		for (var i = 0; i < _workers.Length; i++) {
			var w = NextInTurn();
			if (AtOrBelowAverage(w, ref mayRefresh) && !Stalled(w)) return w;
			if (best < 0 || Backlog(w) < Backlog(best)) best = w;
		}

		return Stalled(best) && LeastLoaded(except: best) is var healthy and >= 0 ? healthy : best;
	}

	// Has worker w, with work waiting, finished nothing while the host finished StallAfter messages per
	// worker? Counted in the others' progress, not in time: no clock on this path, and it scales with load.
	private bool Stalled(int w) {
		if (Backlog(w) != 0 && _knownDone[w] == _movedAt[w]) {
			if (_totalKnownDone - _totalWhenMoved[w] < StallAfter * _workers.Length) return false;
			Refresh(w);
			if (_knownDone[w] == _movedAt[w]) return true;
		}

		_movedAt[w] = _knownDone[w];
		_totalWhenMoved[w] = _totalKnownDone;
		return false;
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
