namespace Nanov.HighPerformance.Actors.Internal;

using System.Runtime.CompilerServices;

/// <summary>
///   Messages the dispatcher accepted for a worker whose ring is full: one FIFO per worker, the tail of
///   that worker's ring. The dispatcher parks here instead of waiting, so one stuck worker doesn't hold up
///   the messages for the others.
///   <para>
///     WHO WAITS INSTEAD. Every parked message is counted against its key's bucket (a hash of the key).
///     A producer checks its key's bucket before it sends and waits while the bucket is at the budget, so
///     back-pressure reaches exactly the producers that send to a congested actor (or, rarely, to one that
///     shares its bucket); everyone else passes. While nothing is parked the check is one read of a line
///     nobody writes.
///   </para>
///   <para>
///     BOUND. The budget shrinks as the total grows: halved for every <c>softLimit</c> parked messages,
///     never below one. At one, only keys with nothing parked still pass. So the total is at most about
///     <c>softLimit * log2(KeyBudget)</c>, plus one per bucket, plus what producers had already sent when
///     the budget was reached (the dispatcher's inbox, and one message per waiting thread).
///   </para>
///   <para>
///     THREADS. The dispatcher thread parks and unparks. Producers read the budget and the counts, and
///     wait on the gate. The dispatcher lowers a count, fences, then reads the waiter count; a producer
///     raises the waiter count, fences, then rechecks its bucket. One of the two sees the other (Dekker),
///     so no waiter sleeps past its release.
///   </para>
/// </summary>
internal sealed class ParkingLot<TMsg> {
	internal const int KeyBudget = 64;
	private const int BucketBits = 10;
	private const int Open = int.MaxValue; // the budget while nothing is parked
	private const int SpinsBeforeWait = 50;

	private struct Node {
		public SlotEnvelope<TMsg> Envelope;
		public int Bucket; // -1: not counted
		public int Next; // index + 1; 0 ends the list
	}

	private struct Queue {
		public int Head; // index + 1; 0 when empty
		public int Tail;
		public int Count;
	}

	// Dispatcher only.
	private readonly Queue[] _queues;
	private readonly int _softLimit;
	private readonly Dictionary<int, int>? _foldable; // merging actors: slot → its parked message's node
	private Node[] _nodes = []; // grows on the first stalls, then is reused
	private int _free; // index + 1
	private int _used;
	private int _total;

	// Shared with the producers.
	private readonly int[] _buckets = new int[1 << BucketBits];
	private readonly object _gate = new();
	private int _waiters;
	private volatile bool _closed;
	private PaddedCursor _budget;

	public ParkingLot(int workers, int softLimit, bool merges) {
		_queues = new Queue[workers];
		_softLimit = Math.Max(1, softLimit);
		_foldable = merges ? new() : null;
		_budget.Value = Open;
	}

	/// <summary>Messages parked for all workers.</summary>
	public int Total => _total;

	/// <summary>Messages parked for <paramref name="worker" />.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public int CountOf(int worker) => _queues[worker].Count;

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private static int BucketOf(int hash) => (int)(((uint)hash * 0x9E3779B9u) >> (32 - BucketBits));

	// --- dispatcher thread ---------------------------------------------------------------------------

	/// <summary>
	///   The parked message of the actor in <paramref name="slot" /> that a newer one may fold into, or a
	///   null ref. Merging actors only.
	/// </summary>
	public ref TMsg Foldable(int slot) {
		if (_foldable is null || !_foldable.TryGetValue(slot, out var node)) return ref Unsafe.NullRef<TMsg>();
		return ref Unsafe.AsRef(in _nodes[node].Envelope.Msg);
	}

	/// <summary>Append to <paramref name="worker" />'s queue.</summary>
	public void Park(int worker, in SlotEnvelope<TMsg> envelope, int hash) {
		var i = Rent();
		ref var node = ref _nodes[i];
		node.Envelope = envelope;
		node.Next = 0;
		node.Bucket = BucketOf(hash);
		if (_foldable is not null) {
			// A merging actor's first parked message takes every later one: it is not counted, so its
			// producers never wait for it. A command ends the fold (order) and is counted.
			if (envelope.Kind != EnvelopeKind.Message) _foldable.Remove(envelope.Slot);
			else if (_foldable.TryAdd(envelope.Slot, i)) node.Bucket = -1;
			else _foldable[envelope.Slot] = i;
		}

		ref var queue = ref _queues[worker];
		if (queue.Tail == 0) queue.Head = i + 1;
		else _nodes[queue.Tail - 1].Next = i + 1;
		queue.Tail = i + 1;
		queue.Count++;
		_total++;
		if (node.Bucket >= 0) Volatile.Write(ref _buckets[node.Bucket], _buckets[node.Bucket] + 1);
		SetBudget();
	}

	/// <summary>
	///   Take the oldest message parked for <paramref name="worker" /> (there must be one). Call
	///   <see cref="Released" /> after the last of a series.
	/// </summary>
	public SlotEnvelope<TMsg> Unpark(int worker) {
		ref var queue = ref _queues[worker];
		var i = queue.Head - 1;
		ref var node = ref _nodes[i];
		var envelope = node.Envelope;
		queue.Head = node.Next;
		if (queue.Head == 0) queue.Tail = 0;
		queue.Count--;
		_total--;
		if (_foldable is not null && _foldable.TryGetValue(envelope.Slot, out var foldable) && foldable == i)
			_foldable.Remove(envelope.Slot);
		if (node.Bucket >= 0) Volatile.Write(ref _buckets[node.Bucket], _buckets[node.Bucket] - 1);
		node.Envelope = default;
		node.Next = _free;
		_free = i + 1;
		return envelope;
	}

	/// <summary>Let the producers see what <see cref="Unpark" /> freed.</summary>
	public void Released() {
		SetBudget();
		Interlocked.MemoryBarrier(); // counts and budget before the waiter count (see THREADS)
		if (Volatile.Read(ref _waiters) != 0) WakeWaiters();
	}

	private void SetBudget() {
		var budget = _total == 0 ? Open : Math.Max(1, KeyBudget >> Math.Min(_total / _softLimit, 30));
		if (budget != _budget.Value) Volatile.Write(ref _budget.Value, budget);
	}

	private int Rent() {
		if (_free != 0) {
			var i = _free - 1;
			_free = _nodes[i].Next;
			return i;
		}

		if (_used == _nodes.Length) Array.Resize(ref _nodes, Math.Max(256, _nodes.Length * 2));
		return _used++;
	}

	// --- producers (any thread) ----------------------------------------------------------------------

	/// <summary>Is anything parked at all? While not, no key is congested.</summary>
	public bool Quiet {
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		get => Volatile.Read(ref _budget.Value) == Open;
	}

	public bool IsCongested(int hash) =>
		Volatile.Read(ref _buckets[BucketOf(hash)]) >= Volatile.Read(ref _budget.Value);

	/// <summary>Wait until the key's bucket is under the budget, or the dispatcher has closed.</summary>
	[MethodImpl(MethodImplOptions.NoInlining)]
	public void WaitWhileCongested(int hash) {
		for (var spins = 0; spins < SpinsBeforeWait; spins++) {
			if (_closed || !IsCongested(hash)) return;
			Thread.SpinWait(10);
		}

		lock (_gate) {
			_waiters++;
			try {
				Interlocked.MemoryBarrier(); // see THREADS
				while (!_closed && IsCongested(hash)) Monitor.Wait(_gate);
			}
			finally {
				_waiters--;
			}
		}
	}

	/// <summary>No more messages are accepted: release every waiting producer, for good. Any thread.</summary>
	public void Close() {
		_closed = true;
		WakeWaiters();
	}

	private void WakeWaiters() {
		lock (_gate) Monitor.PulseAll(_gate);
	}
}
