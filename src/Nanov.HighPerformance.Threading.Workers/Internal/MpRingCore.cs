namespace Nanov.HighPerformance.Threading.Workers.Internal;

using System;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;

/// <summary>
///   Multi-producer / single-consumer ring with a dedicated consumer thread: the Disruptor multi-producer
///   sequencer, with one published mark per claim instead of one per slot. Not part of the public API;
///   <see cref="MpWorker{T, THandler}" /> owns one.
///   <para>
///     PRODUCERS claim a range of sequences <c>[seq, end)</c> with one CAS on <c>Tail</c> (one item, or a
///     whole batch), write their slots, then publish the whole claim with ONE store: <c>end</c> goes into
///     the mark of the claim's first slot (<c>_published[seq &amp; mask]</c>). Claims are ordered by the CAS;
///     publishes are not. A claim is made only after the space check passes, so a producer never blocks
///     between claim and publish: a claim is published within a slot copy (unless the producer's thread
///     is preempted there; the consumer then spins, yields, and finally polls with a 1 ms sleep).
///   </para>
///   <para>
///     The CONSUMER follows the marks. Standing at <c>head</c>, always the start of a claim (it takes
///     claims whole, and the claims tile the sequence space), it reads that slot's mark and takes the
///     claim once the mark is past <c>head</c>. It reads <c>Tail</c> only on the way to a park, so the
///     claim line stays with the producers.
///   </para>
///   <para>
///     WHY THE MARK IS UNAMBIGUOUS. The mark of slot <c>head &amp; mask</c> holds one of: zero (never
///     written); the end of an older claim that started a whole number of laps earlier, at
///     <c>head - k * capacity</c>, which is at most <c>head - k * capacity + capacity &lt;= head</c> because
///     a claim is at most one capacity long; or the end of the claim that starts at <c>head</c>, which is
///     greater than <c>head</c>. A claim that starts one lap AHEAD, at <c>head + capacity</c>, passes its
///     space check only once <c>Head &gt; head</c>, so it has not been made yet. So <c>mark &gt; head</c>
///     holds exactly when the claim at <c>head</c> is published. Marks are full <see cref="long" />
///     sequences: a slot that is not a claim start for a long time keeps its old mark, and a 32-bit mark
///     could alias after 2^32 sequences.
///   </para>
///   <para>
///     SIGNALING. Same "a wake may be spurious, never lost" rule as <see cref="SpRingCore{T}" />. Each
///     direction is a store / full fence / load on both sides (Dekker), so at least one side sees the
///     other's store:
///     <list type="bullet">
///       <item>
///         Consumer park (<see cref="WaitForClaim" />): after its spin phase the consumer raises
///         <c>ConsumerParked</c>, fences, and waits only if <c>Tail</c> still equals its head (nothing
///         claimed). A producer moves <c>Tail</c> with its claim CAS (an interlocked operation: a full
///         fence) and reads the flag after publishing. So either the consumer's recheck sees the new
///         <c>Tail</c> and it does not wait, or the producer sees the flag and sets the event, with its
///         mark already stored. While something is claimed but not yet published the consumer never
///         parks; it yields. The flag is up only around the park, not during the spin phase, so producers
///         do not pay an event Set per publish while the consumer merely spins. The event latches: a Set
///         that lands after the consumer stopped waiting makes the next park return at once, and a Set
///         erased by the consumer's Reset came from a claim made before the Reset, which the
///         <c>Tail</c> recheck that follows every Reset sees.
///       </item>
///       <item>
///         Producer park (<see cref="WaitForSpaceSlow" />): after its spin phase a producer takes
///         <c>_spaceGate</c>, lowers <c>WakeAt</c> to the <c>Head</c> value it needs, fences, rechecks
///         <c>Head</c> and waits on the gate's monitor. The consumer stores <c>Head</c>, fences, reads
///         <c>WakeAt</c> and, when <c>Head</c> has reached it, takes the gate, resets <c>WakeAt</c> and
///         pulses all. So either the producer's recheck sees the new <c>Head</c>, or the consumer sees a
///         <c>WakeAt</c> at or below that producer's target (<c>WakeAt</c> is raised only by a gate
///         holder that also pulses) and pulses under the gate, which it can take only once the producer is
///         in the wait queue. Producers that wake short of space register again. The consumer takes the
///         gate only when the space one of them waits for is there, not on every release step.
///       </item>
///     </list>
///     Shutdown is never gated: <c>SignalStop</c> / <c>TryComplete</c> publish their flag, then set the
///     event and pulse under the gate unconditionally; both slow paths check the flags before every wait.
///   </para>
///   <para>
///     COMPLETION. When the consumer finds nothing published at its head after <c>TryComplete</c>, it
///     swaps <c>Tail</c> for a negative "closed" mark with a CAS from its head. A producer racing
///     completion either claimed before the swap (the CAS fails, and its items are drained) or fails its
///     claim CAS and then sees the mark (its dispatch returns false). Sequences are <see cref="long" />,
///     so they never wrap and the sign is free for the mark.
///   </para>
/// </summary>
internal sealed class MpRingCore<T> : IDisposable {
	private const int SpinThreshold = 200;
	private const int ClaimBackoff = 32; // SpinWait iterations after a lost claim CAS
	private const int YieldsBeforeSleep = 64; // claimed-but-unpublished: yields before polling with Sleep(1)

	private readonly T[] _buffer;
	// Per claim, in the mark of the claim's first slot: the claim's end sequence (see the class doc).
	// Zero-initialized: no sequence is below zero, so every slot starts unpublished.
	private readonly long[] _published;
	private readonly int _mask;
	private readonly int _releaseStep;
	private readonly ManualResetEventSlim _itemEvt = new(false); // consumer park; only the consumer resets it
	private readonly object _spaceGate = new(); // producers park on its monitor; guards WakeAt writes
	private readonly TaskCompletionSource _completionTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
	private readonly Thread _thread;
	private volatile bool _completed;
	private volatile bool _stop;
	private volatile bool _batchEndRequested; // see RequestBatchEnd
	private int _completeClaimed; // 0/1: the first TryComplete wins
	private Exception? _completeException;
	private CancellationToken _ct;
	private CancellationTokenRegistration _ctRegistration;
	private bool _disposed;
	private MpIndices _idx;

	internal MpRingCore(int capacity, string threadName, ThreadStart runLoop, int releaseStep) {
		capacity = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(capacity, 1));
		_buffer = new T[capacity];
		_published = new long[capacity];
		_mask = capacity - 1;
		_releaseStep = releaseStep > 0 ? Math.Min(releaseStep, capacity) : Math.Max(1, Math.Min(32, capacity >> 2));
		_idx.WakeAt = long.MaxValue;
		_thread = new Thread(runLoop) { IsBackground = true, Name = threadName };
	}

	internal Task Completion => _completionTcs.Task;
	internal int Capacity => _buffer.Length;
	internal int ReleaseStep => _releaseStep;

	internal bool IsStopped {
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		get => _stop;
	}

	internal int QueuedApprox {
		get {
			var tail = Volatile.Read(ref _idx.Tail);
			return tail < 0 ? 0 : (int)(tail - Volatile.Read(ref _idx.Head));
		}
	}

	internal void Start(CancellationToken ct) {
		_ct = ct;
		if (ct.CanBeCanceled)
			_ctRegistration = ct.Register(static s => ((MpRingCore<T>)s!).SignalStop(), this);
		_thread.Start();
	}

	/// <summary>Hard stop: wake every waiter; queued items are dropped.</summary>
	internal void SignalStop() {
		_stop = true;
		_itemEvt.Set();
		WakeProducers();
	}

	internal bool TryComplete(Exception? exception) {
		// Callers race here (any producer may complete): exactly one wins and publishes its exception.
		if (Interlocked.CompareExchange(ref _completeClaimed, 1, 0) != 0) return false;
		_completeException = exception;
		_completed = true;
		_itemEvt.Set();
		WakeProducers(); // producers parked on a full ring observe _completed and refuse
		return true;
	}

	internal Exception? CompletionException() =>
		_completeException ?? (_stop || _ct.IsCancellationRequested ? new OperationCanceledException(_ct) : null);

	internal void SetCompletion(Exception? exception) {
		if (exception is OperationCanceledException)
			_completionTcs.TrySetCanceled(_ct);
		else if (exception is not null)
			_completionTcs.TrySetException(exception);
		else
			_completionTcs.TrySetResult();
		_ctRegistration.Dispose();
	}

	public void Dispose() {
		if (_disposed) return;
		_disposed = true;
		SignalStop();
		// As SpRingCore.Shutdown: never started, resolve Completion here; on the worker thread, don't wait for
		// itself; a consumer that doesn't exit may still use the event, and must not look like a clean stop.
		if ((_thread.ThreadState & ThreadState.Unstarted) != 0)
			SetCompletion(CompletionException());
		else if (_thread == Thread.CurrentThread)
			return;
		else if (!_thread.Join(SpRingCore<T>.ShutdownTimeoutMs)) {
			_completionTcs.TrySetException(SpRingCore<T>.StuckConsumer(_thread.Name!, QueuedApprox));
			return;
		}

		_itemEvt.Dispose();
	}

	// --- producers (any thread, concurrently) ---------------------------------------------------------

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryEnqueue(T item) {
		if (!TryClaim(1, out var seq)) return false;
		SlotRef(seq) = item;
		Publish(seq, seq + 1);
		return true;
	}

	/// <summary><see cref="TryEnqueue" /> that never waits: false if the ring is full, or once closing.</summary>
	internal bool TryEnqueueNow(T item) {
		while (true) {
			var tail = Volatile.Read(ref _idx.Tail);
			if (_completed || _stop || tail < 0) return false;
			var wrap = tail + 1 - _buffer.Length;
			if (wrap > Volatile.Read(ref _idx.CachedHead) && !HasSpace(wrap)) return false;
			if (Interlocked.CompareExchange(ref _idx.Tail, tail + 1, tail) == tail) {
				SlotRef(tail) = item;
				Publish(tail, tail + 1);
				return true;
			}

			Thread.SpinWait(ClaimBackoff);
		}
	}

	internal bool BatchEndRequested => _batchEndRequested;

	/// <summary>
	///   Consumer, right before it runs the batch end: requests from here on are new ones. A full fence after
	///   the clear: the batch end's reads must not run ahead of it, or a request made in between is wiped out
	///   by the clear although its batch end read the state from before the request.
	/// </summary>
	internal void AcknowledgeBatchEnd() {
		if (!_batchEndRequested) return;
		_batchEndRequested = false;
		Interlocked.MemoryBarrier();
	}

	/// <summary>
	///   Any thread: make the consumer leave its wait once with an empty claim. Signalled like shutdown:
	///   flag, then an unconditional Set; the wait loop reads the flag after every Reset.
	/// </summary>
	internal void RequestBatchEnd() {
		_batchEndRequested = true;
		_itemEvt.Set();
	}

	/// <summary>
	///   Enqueue <paramref name="items" /> as runs of at most <see cref="Capacity" />, one claim and one
	///   publish per run. Each run is contiguous in the ring; another producer's items may land between
	///   runs. False once the worker stops accepting: runs already claimed are enqueued, the rest are not.
	/// </summary>
	internal bool TryEnqueueBatch(ReadOnlySpan<T> items) {
		while (!items.IsEmpty) {
			var n = Math.Min(items.Length, _buffer.Length);
			if (!TryClaim(n, out var seq)) return false;
			// Block copies (one bulk write barrier for references), split where the claim wraps the array.
			var start = (int)seq & _mask;
			var first = Math.Min(n, _buffer.Length - start);
			ref var origin = ref MemoryMarshal.GetArrayDataReference(_buffer);
			items[..first].CopyTo(MemoryMarshal.CreateSpan(ref Unsafe.Add(ref origin, (nint)(uint)start), first));
			if (first < n) items[first..n].CopyTo(MemoryMarshal.CreateSpan(ref origin, n - first));
			Publish(seq, seq + n);
			items = items[n..];
		}

		return true;
	}

	// Claim [seq, seq + n). The space check comes first, so a claimed range is never waited on.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool TryClaim(int n, out long seq) {
		while (true) {
			var tail = Volatile.Read(ref _idx.Tail);
			if (_completed || _stop || tail < 0) break;
			var wrap = tail + n - _buffer.Length; // Head must reach this for the range to be free
			if (wrap > Volatile.Read(ref _idx.CachedHead) && !HasSpace(wrap)) {
				if (!WaitForSpaceSlow(wrap)) break;
				continue;
			}

			if (Interlocked.CompareExchange(ref _idx.Tail, tail + n, tail) == tail) {
				seq = tail;
				return true;
			}

			// Lost the claim to another producer. Retrying at once makes the contenders trade the Tail
			// line (and the slot and mark lines behind it) on every attempt; a short pause lets the
			// winner run on. Only contended claims pay it.
			Thread.SpinWait(ClaimBackoff);
		}

		seq = 0;
		return false;
	}

	// The shared cache only lags Head (a racing producer may store an older value), so a "full" from it
	// is rechecked against Head and a "free" is final. Stored once per failed fast check, not from the
	// wait loop: spinning producers would trade the line on every poll.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private bool HasSpace(long wrap) {
		var head = Volatile.Read(ref _idx.Head);
		Volatile.Write(ref _idx.CachedHead, head);
		return wrap <= head;
	}

	// Publish the claim [seq, end) with one store, then wake the consumer if it is parking. The claim CAS
	// fenced Tail before this flag read (see SIGNALING).
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void Publish(long seq, long end) {
		Volatile.Write(ref PublishedRef(seq), end);
		if (Volatile.Read(ref _idx.ConsumerParked) != 0)
			_itemEvt.Set();
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool WaitForSpaceSlow(long wrap) {
		var spins = 0;
		while (true) {
			if (_stop || _completed) return false;
			if (wrap <= Volatile.Read(ref _idx.Head)) return true;
			if (spins++ < SpinThreshold) {
				Thread.SpinWait(10);
				continue;
			}

			lock (_spaceGate) {
				// Register, fence, recheck, wait: see SIGNALING. WakeAt is only written under the gate, so
				// the plain read-compare-store keeps it the minimum over the registered producers.
				if (wrap < _idx.WakeAt) Volatile.Write(ref _idx.WakeAt, wrap);
				Interlocked.MemoryBarrier();
				if (!_stop && !_completed && wrap > Volatile.Read(ref _idx.Head))
					Monitor.Wait(_spaceGate);
			}

			spins = 0;
		}
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void WakeProducers() {
		lock (_spaceGate) {
			Volatile.Write(ref _idx.WakeAt, long.MaxValue); // the woken register again if still short of space
			Monitor.PulseAll(_spaceGate);
		}
	}

	// --- consumer (the worker thread only) ------------------------------------------------------------

	/// <summary>
	///   Is the claim that starts at <paramref name="head" /> published? Then every slot in
	///   <c>[head, end)</c> is written and readable with <see cref="Take" />. One mark read per claim, and
	///   no read of <c>Tail</c>: the consumer follows the marks and stays off the producers' claim line.
	///   False when it is not (claimed or not), and on hard stop: flush the head, then
	///   <see cref="WaitForClaim" />.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryClaimPublished(long head, out long end) {
		end = Volatile.Read(ref PublishedRef(head));
		return end > head && !_stop;
	}

	/// <summary>Copy out and clear slot <paramref name="seq" /> of a published claim.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal T Take(long seq) {
		ref var slot = ref SlotRef(seq);
		var item = slot;
		if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
			slot = default!;
		return item;
	}

	/// <summary>
	///   Publish the consumer's head (every slot below it is copied out) and wake parked producers once the
	///   space one of them waits for is free. The fence orders the Head store before the WakeAt read (see
	///   SIGNALING); it is paid once per release step, not per item.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void PublishHead(long nextHead) {
		Volatile.Write(ref _idx.Head, nextHead);
		Interlocked.MemoryBarrier();
		if (nextHead >= Volatile.Read(ref _idx.WakeAt))
			WakeProducers();
	}

	/// <summary>
	///   Wait until the claim that starts at <paramref name="head" /> is published: spin, then park while
	///   the ring is empty. <paramref name="head" /> must be published (<see cref="PublishHead" />) first.
	///   False to exit: hard stop, or soft complete with the ring drained and closed. True with
	///   <paramref name="end" /> equal to <paramref name="head" />: nothing published, but
	///   <see cref="RequestBatchEnd" /> was called.
	/// </summary>
	[MethodImpl(MethodImplOptions.NoInlining)]
	internal bool WaitForClaim(long head, out long end) {
		var spins = 0;
		var yields = 0;
		while (true) {
			if (_stop) {
				end = 0;
				return false;
			}

			end = Volatile.Read(ref PublishedRef(head));
			if (end > head) return true;
			if (_batchEndRequested) {
				// Left up: the caller acknowledges it right before the batch end.
				end = head;
				return true;
			}

			if (_completed) {
				// Drained after TryComplete: close the ring. A producer that claimed first makes the CAS
				// fail; its claim is published shortly and drained.
				if (Interlocked.CompareExchange(ref _idx.Tail, -1 - head, head) == head) return false;
			}

			if (spins++ < SpinThreshold) {
				Thread.SpinWait(10);
				continue;
			}

			if (Volatile.Read(ref _idx.Tail) != head) {
				// Claimed, mark not stored yet: the producer is a slot copy away, unless its thread was
				// preempted between claim and publish. Yield the core to it. If it stays preempted (an
				// oversubscribed machine), poll with a 1 ms sleep instead of burning this core for its whole
				// time slice. Never park: a publish doesn't fence before reading the flag, so nothing would
				// wake us; polling can't miss it.
				if (yields++ < YieldsBeforeSleep)
					Thread.Yield();
				else
					Thread.Sleep(1);
				continue;
			}

			// Empty. Raise the flag, fence, recheck, wait: see SIGNALING. _stop / _completed need no
			// recheck here: their setters Set the event unconditionally after publishing the flag, and the
			// loop reads both after every Reset.
			Volatile.Write(ref _idx.ConsumerParked, 1);
			Interlocked.MemoryBarrier();
			if (Volatile.Read(ref _idx.Tail) == head)
				_itemEvt.Wait();
			_itemEvt.Reset();
			Volatile.Write(ref _idx.ConsumerParked, 0);
			spins = 0;
		}
	}

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private ref T SlotRef(long seq) =>
		ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_buffer), (nint)(uint)((int)seq & _mask));

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private ref long PublishedRef(long seq) =>
		ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_published), (nint)(uint)((int)seq & _mask));
}

/// <summary>
///   <see cref="MpRingCore{T}" />'s shared cursors, each on its own 128-byte stride (see
///   <see cref="PaddedIndices" />).
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 768)]
internal struct MpIndices {
	[FieldOffset(128)] public long Head; // consumer
	[FieldOffset(256)] public long Tail; // claim cursor, CAS'd by producers; negative once closed
	[FieldOffset(384)] public int ConsumerParked; // up only around the consumer's park
	[FieldOffset(512)] public long WakeAt; // lowest Head a parked producer waits for; MaxValue when none
	[FieldOffset(640)] public long CachedHead; // producers' shared lower bound on Head
}
