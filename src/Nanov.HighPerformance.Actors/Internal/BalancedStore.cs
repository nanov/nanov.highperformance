namespace Nanov.HighPerformance.Actors.Internal;

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Nanov.HighPerformance.Threading.Workers;

/// <summary>
///   What travels through a worker's ring in the balanced host: the actor's state slot (assigned by the
///   sender), the kind, and the message. Slot, Kind, Msg packs to 16 B for an 8 B message.
/// </summary>
internal readonly struct SlotEnvelope<TMsg> {
	public readonly int Slot;
	public readonly EnvelopeKind Kind;
	public readonly TMsg Msg;

	public SlotEnvelope(int slot, EnvelopeKind kind, TMsg msg) {
		Slot = slot;
		Kind = kind;
		Msg = msg;
	}
}

/// <summary>
///   Actor state by slot, shared by all workers. No locks: the sender assigns slots (it is the only one
///   that maps keys), and a key's messages are only ever in flight on one worker at a time, so a slot is
///   touched by one thread at a time. Hand-over between workers is ordered by the done-cursor release /
///   acquire and the ring publish (see <see cref="BalancedWorker{TKey, TMsg, TState, TActor}" />).
///   Storage is fixed-size chunks that never move. The sender grows the chunk directory by publishing a
///   bigger copy of it (pointers only); a worker reading an older directory still finds the same chunks,
///   and a slot in a new chunk only arrives in a message published after the new directory, so the ring's
///   publish / read ordering makes the worker see it.
/// </summary>
internal sealed class SlotStore<TKey, TState> {
	internal const int ChunkShift = 10;
	internal const int ChunkSize = 1 << ChunkShift;
	internal const int ChunkMask = ChunkSize - 1;

	internal sealed class Chunk {
		public readonly TKey[] Keys = new TKey[ChunkSize];
		public readonly TState[] States = new TState[ChunkSize];
		public readonly bool[] Loaded = new bool[ChunkSize];

		// Merging actors: index + 1 of the slot's held-back message in its worker's merge window, 0 if none.
		// Only the worker that has the slot in flight touches it, and it is back to 0 before that worker
		// publishes its done count, so the next worker to get the key starts from 0.
		public readonly int[] Pending = new int[ChunkSize];
	}

	private Chunk?[] _chunks;
	private readonly Stack<int> _free = new(); // released slots, reused first; sender only
	private int _count; // highest slot handed out + 1; written by the sender only

	public SlotStore(int initialCapacity = ChunkSize) =>
		_chunks = new Chunk?[Math.Max(1, (initialCapacity + ChunkMask) >> ChunkShift)];

	/// <summary>Sender only: hand out a slot for <paramref name="key" />, a released one first.</summary>
	public int Add(TKey key) {
		if (!_free.TryPop(out var slot)) {
			slot = _count;
			if (slot >> ChunkShift == _chunks.Length) Grow();
			_count = slot + 1;
		}

		var chunk = _chunks[slot >> ChunkShift] ??= new();
		chunk.Keys[slot & ChunkMask] = key;
		return slot;
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void Grow() {
		var bigger = new Chunk?[_chunks.Length * 2];
		Array.Copy(_chunks, bigger, _chunks.Length);
		Volatile.Write(ref _chunks, bigger);
	}

	/// <summary>
	///   Sender only: give back the slot of an idle, unloaded key. Its state was cleared by the worker that
	///   unloaded it (Drop), before that worker's done count — which the sender has seen — was published.
	/// </summary>
	public void Release(int slot) {
		ChunkOf(slot).Keys[slot & ChunkMask] = default!;
		_free.Push(slot);
	}

	/// <summary>Sender only: the key that has <paramref name="slot" />.</summary>
	public TKey KeyOf(int slot) => ChunkOf(slot).Keys[slot & ChunkMask];

	/// <summary>Sender only, once the key is idle (its worker's done count, acquired, covers it).</summary>
	public bool IsLoaded(int slot) => ChunkOf(slot).Loaded[slot & ChunkMask];

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public Chunk ChunkOf(int slot) => Volatile.Read(ref _chunks)[slot >> ChunkShift]!;

	/// <summary>Every chunk handed out so far. Only for shutdown, after all workers stopped.</summary>
	public int Count => _count;
}

[StructLayout(LayoutKind.Explicit, Size = 256)]
internal struct PaddedCursor {
	[FieldOffset(128)] public int Value;
}

/// <summary>
///   One worker's side of the balanced host: its own copy of the actor (a mutable struct), the shared slot
///   store, and the DONE cursor — how many envelopes this worker has finished. The sender compares it with
///   the position of a key's last message to decide whether the key is idle and may move; it is published
///   only after the handling (never before, unlike the ring's head, which frees a slot before its item is
///   handled), at the end of each run and every <see cref="PublishEvery" /> envelopes.
/// </summary>
internal sealed class BalancedWorker<TKey, TMsg, TState, TActor>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private const int PublishEvery = 32;
	internal const int MergeWindow = 64; // merging actors: held-back messages (distinct actors) per worker

	// Merging actors only (TActor.Merges): the held-back messages, in first-seen order. A slot of -1 marks
	// an entry already delivered early (by a command for its actor).
	private readonly int[] _pendingSlots = TActor.Merges ? new int[MergeWindow] : [];
	private readonly TMsg[] _pendingMsgs = TActor.Merges ? new TMsg[MergeWindow] : [];
	private int _pendingCount;

	private readonly SlotStore<TKey, TState> _store;
	private readonly BalancedShared _shared;
	private readonly int _index;
	private TActor _actor;
	private int _handled;
	private int _published;
	private PaddedCursor _done;
	private int _taken;
	private int _stuck; // the sender's: see TryBeginTakeBack
	private int _current = -1;
	private PaddedCursor _inActor; // slot + 1 while in that actor's code (TryBeginTakeBack)
	private PaddedCursor _halt; // written by the sender

	public BalancedWorker(TActor actor, SlotStore<TKey, TState> store, BalancedShared shared, int index) {
		_actor = actor;
		_index = index;
		_store = store;
		_shared = shared;
	}

	// --- taking messages back from a stuck worker (the sender's thread) ---------------------------------
	//
	// The worker owns its window, its counters and the ring slots it hasn't taken. While it is inside an
	// actor's code it touches none of them, so the sender may, provided the worker can't come back unnoticed:
	// - the worker leaves the actor's code by clearing _inActor, then reads _halt, and waits while it is up;
	// - the sender raises _halt, then reads _inActor. Set: the worker is still inside, or will wait on its way
	//   out. Clear: it is running the library's code, so it isn't stuck, and nothing may be touched.
	// Both sides store, then load the other's flag, which needs a fence on each. The worker's would be paid per
	// message, so the sender pays for both with a process-wide barrier.

	/// <summary>
	///   Freeze the worker if it is inside an actor's code. True: everything it holds, except that actor's
	///   and <see cref="Current" />'s messages, may be taken until <see cref="EndTakeBack" />.
	/// </summary>
	public bool TryBeginTakeBack() {
		Volatile.Write(ref _halt.Value, 1);
		Interlocked.MemoryBarrierProcessWide();
		_stuck = Volatile.Read(ref _inActor.Value) - 1; // read once: the worker may leave, and wait, from here on
		if (_stuck >= 0) return true;
		EndTakeBack();
		return false;
	}

	public void EndTakeBack() => Volatile.Write(ref _halt.Value, 0);

	/// <summary>Frozen only: envelopes taken from the ring so far, the current one included.</summary>
	public int Taken => _taken;

	/// <summary>Frozen only: the slot whose actor the worker is in.</summary>
	public int Stuck => _stuck;

	/// <summary>
	///   Frozen only: the slot of the envelope being handled, -1 between envelopes. It differs from
	///   <see cref="Stuck" /> when a merging worker empties its window to make place for it.
	/// </summary>
	public int Current => _current;

	/// <summary>Frozen only: held-back messages, delivered ones included (<see cref="TryTakeHeld" />).</summary>
	public int HeldCount => _pendingCount;

	/// <summary>Frozen only: take over held-back message <paramref name="k" />, unless it must stay.</summary>
	public bool TryTakeHeld(int k, out SlotEnvelope<TMsg> envelope) {
		var slot = _pendingSlots[k];
		if (slot < 0 || slot == Stuck || slot == _current) {
			envelope = default;
			return false;
		}

		envelope = new(slot, EnvelopeKind.Message, _pendingMsgs[k]);
		_pendingSlots[k] = -1;
		_pendingMsgs[k] = default!;
		_store.ChunkOf(slot).Pending[slot & SlotStore<TKey, TState>.ChunkMask] = 0;
		return true;
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void EnterActor(int slot) => Volatile.Write(ref _inActor.Value, slot + 1);

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void LeaveActor() {
		Volatile.Write(ref _inActor.Value, 0);
		if (Volatile.Read(ref _halt.Value) != 0) WaitForTakeBack();
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void WaitForTakeBack() {
		var spin = new SpinWait();
		while (Volatile.Read(ref _halt.Value) != 0) spin.SpinOnce();
	}

	/// <summary>Envelopes finished by this worker, as last published. Read by the sender.</summary>
	public int Done => Volatile.Read(ref _done.Value);

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public void Handle(in SlotEnvelope<TMsg> envelope) {
		if (TActor.Merges) {
			HandleMerging(in envelope);
			return;
		}

		_taken = _handled + 1;
		if (envelope.Kind == EnvelopeKind.Message)
			Receive(envelope.Slot, in envelope.Msg);
		else if (envelope.Kind != EnvelopeKind.Moved)
			Command(envelope.Slot, envelope.Kind);

		if (++_handled - _published >= PublishEvery) Publish();
	}

	public void OnBatchEnd() {
		if (TActor.Merges) {
			_current = -1;
			DeliverPending();
		}

		if (_handled != _published) Publish();
		// The ring's head was published (and fenced) before this run end, so either this read sees the
		// dispatcher waiting for room, or its recheck after raising the flag sees the room.
		SignalRoomIfAwaited();
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void SignalRoomIfAwaited() {
		if (Volatile.Read(ref _shared.RoomAwaited[_index].Value) != 0) _shared.SignalRoom(_index);
	}

	// Merging: a message is held back until the run ends (or the window fills), and later messages for the
	// same actor fold into it. The done count is published only after every held-back message is received
	// (DeliverPending), so the sender can't see the key idle, and move it, while this worker still holds
	// one of its messages. Per-actor order: a message that won't merge, or a command, first delivers the
	// held-back one.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void HandleMerging(in SlotEnvelope<TMsg> envelope) {
		_taken++;
		if (envelope.Kind == EnvelopeKind.Moved) {
			_handled++;
			return;
		}

		var slot = envelope.Slot;
		_current = slot;
		var chunk = _store.ChunkOf(slot);
		var i = slot & SlotStore<TKey, TState>.ChunkMask;
		var at = chunk.Pending[i];
		// A new entry into a full window: empty it (which publishes Done) BEFORE counting this envelope, so
		// the published count never covers a message still held back.
		if (at == 0 && envelope.Kind == EnvelopeKind.Message && _pendingCount == MergeWindow) DeliverPending();
		_handled++;
		if (envelope.Kind != EnvelopeKind.Message) {
			if (at != 0) DeliverOne(at - 1, chunk, i);
			Command(slot, envelope.Kind);
			return;
		}

		if (at != 0) {
			if (TryMerge(chunk.Keys[i], ref _pendingMsgs[at - 1], in envelope.Msg)) return;
			Receive(slot, in _pendingMsgs[at - 1]); // won't merge: the older one goes first
			_pendingMsgs[at - 1] = envelope.Msg;
			return;
		}

		_pendingSlots[_pendingCount] = slot;
		_pendingMsgs[_pendingCount] = envelope.Msg;
		chunk.Pending[i] = ++_pendingCount;
	}

	private bool TryMerge(TKey key, ref TMsg pending, in TMsg next) {
		try {
			return TActor.TryMerge(key, ref pending, in next);
		}
		catch (Exception ex) {
			Report(key, ex);
			return false;
		}
	}

	// A command for an actor with a held-back message: receive that message first.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private void DeliverOne(int index, SlotStore<TKey, TState>.Chunk chunk, int i) {
		chunk.Pending[i] = 0;
		var slot = _pendingSlots[index];
		_pendingSlots[index] = -1;
		Receive(slot, in _pendingMsgs[index]);
		_pendingMsgs[index] = default!;
	}

	// Receive every held-back message in first-seen order, empty the window, publish the done count.
	private void DeliverPending() {
		for (var k = 0; k < _pendingCount; k++) {
			var slot = _pendingSlots[k];
			if (slot < 0) continue;
			_pendingSlots[k] = -1; // delivered: not to be taken back
			_store.ChunkOf(slot).Pending[slot & SlotStore<TKey, TState>.ChunkMask] = 0;
			Receive(slot, in _pendingMsgs[k]);
			_pendingMsgs[k] = default!;
		}

		_pendingCount = 0;
		Publish();
	}

	// Release: every state write for the envelopes counted here happens-before a sender that reads it.
	private void Publish() {
		_published = _handled;
		Volatile.Write(ref _done.Value, _handled);
		SignalRoomIfAwaited(); // a long run of slow messages frees slots before it ends
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void Receive(int slot, in TMsg msg) {
		var chunk = _store.ChunkOf(slot);
		var i = slot & SlotStore<TKey, TState>.ChunkMask;
		ref var state = ref chunk.States[i];
		EnterActor(slot);
		try {
			if (chunk.Loaded[i] || Activate(chunk, i)) // else Load failed: reported, message skipped
				_actor.Receive(chunk.Keys[i], ref state, in msg);
		}
		catch (Exception ex) {
			// Fail-stop: the state may be half-updated, so drop it without Save/Unload.
			Drop(chunk, i);
			Report(chunk.Keys[i], ex);
		}

		LeaveActor();
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool Activate(SlotStore<TKey, TState>.Chunk chunk, int i) {
		try {
			_actor.Load(chunk.Keys[i], out chunk.States[i]);
		}
		catch (Exception ex) {
			chunk.States[i] = default!;
			Report(chunk.Keys[i], ex);
			return false;
		}

		chunk.Loaded[i] = true;
		Interlocked.Increment(ref _shared.Resident);
		return true;
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void Command(int slot, EnvelopeKind kind) {
		var chunk = _store.ChunkOf(slot);
		var i = slot & SlotStore<TKey, TState>.ChunkMask;
		EnterActor(slot);
		try {
			switch (kind) {
				case EnvelopeKind.Load:
					if (!chunk.Loaded[i]) Activate(chunk, i);
					break;
				case EnvelopeKind.Save:
					if (chunk.Loaded[i]) _actor.Save(chunk.Keys[i], in chunk.States[i]);
					break;
				case EnvelopeKind.Unload:
					if (!chunk.Loaded[i]) break;
					_actor.Unload(chunk.Keys[i], ref chunk.States[i]);
					Drop(chunk, i); // only after Unload succeeded: a failed Unload keeps the state
					break;
			}
		}
		catch (Exception ex) {
			Report(chunk.Keys[i], ex);
		}

		LeaveActor();
	}

	private void Drop(SlotStore<TKey, TState>.Chunk chunk, int i) {
		chunk.States[i] = default!;
		if (!chunk.Loaded[i]) return;
		chunk.Loaded[i] = false;
		Interlocked.Decrement(ref _shared.Resident);
	}

	private void Report(TKey key, Exception error) {
		try {
			_actor.OnError(key, error);
		}
		catch {
			// OnError must not take the worker (and every actor it hosts) down.
		}
	}

	// Graceful completion: the last worker to finish unloads every resident actor. By then every worker
	// has stopped (the countdown's full fence orders their writes before this), so any thread may touch
	// any slot. A hard stop on any worker skips it: state is dropped, as in ActorHost.
	public void OnCompleted(Exception? error) {
		if (error is not null) Volatile.Write(ref _shared.Aborted, true);
		if (Interlocked.Decrement(ref _shared.Running) != 0 || Volatile.Read(ref _shared.Aborted)) return;
		for (var slot = 0; slot < _store.Count; slot++)
			Command(slot, EnvelopeKind.Unload);
	}
}

/// <summary>Counters shared by the balanced host's workers (cold paths only).</summary>
internal sealed class BalancedShared {
	public BalancedShared(int workers) => RoomAwaited = new PaddedCursor[workers];

	/// <summary>Per worker, 1 while the dispatcher wants to hear about room in its ring; the worker clears it.</summary>
	public readonly PaddedCursor[] RoomAwaited;

	/// <summary>A worker signalled room since the dispatcher last looked.</summary>
	public PaddedCursor RoomSignalled;

	/// <summary>The dispatcher waits here when no worker has room.</summary>
	public readonly ManualResetEventSlim Room = new(false);

	/// <summary>Wakes the dispatcher when it waits for messages instead.</summary>
	public Action? OnRoom;

	[MethodImpl(MethodImplOptions.NoInlining)]
	public void SignalRoom(int worker) {
		if (Interlocked.Exchange(ref RoomAwaited[worker].Value, 0) == 0) return;
		Volatile.Write(ref RoomSignalled.Value, 1);
		Room.Set();
		OnRoom?.Invoke();
	}

	public int Resident;
	public int Running;
	public bool Aborted;
}

/// <summary>Adapts a <see cref="BalancedWorker{TKey, TMsg, TState, TActor}" /> to the worker's struct-handler contract.</summary>
internal readonly struct BalancedHandler<TKey, TMsg, TState, TActor> : IWorkerHandler<SlotEnvelope<TMsg>>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly BalancedWorker<TKey, TMsg, TState, TActor> _worker;

	public BalancedHandler(BalancedWorker<TKey, TMsg, TState, TActor> worker) => _worker = worker;

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public void Handle(SlotEnvelope<TMsg> item) => _worker.Handle(in item);

	public void OnBatchEnd() => _worker.OnBatchEnd();

	// BalancedWorker catches and reports every actor failure itself; nothing reaches here.
	public void OnError(Exception error) { }

	public void OnCompleted(Exception? error) => _worker.OnCompleted(error);
}
