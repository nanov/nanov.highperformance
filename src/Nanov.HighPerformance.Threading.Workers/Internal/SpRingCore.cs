namespace Nanov.HighPerformance.Threading.Workers.Internal;

using System;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;

/// <summary>
///   Internal single-producer / single-consumer ring buffer core, shared (by composition) across the
///   whole SPSC worker family: the power-of-two ring, the parked-flag wake signaling, the dedicated
///   worker thread, the lifecycle (<see cref="Start" />/<see cref="Dispose" />/<see cref="TryComplete" />/
///   cancellation/completion), and the producer/consumer wait + signal primitives. The public workers
///   own one of these and forward to it; the public scopes hold one to reach the slot. Not part of the
///   public API.
///   <para>
///     The producer/consumer FAST paths (the empty/full index checks, slot write/read, and the
///     parked-flag-gated <c>Set()</c>) are <see cref="MethodImplOptions.AggressiveInlining" /> so they
///     inline into the callers' hot loops; only the COLD parking loops
///     (<see cref="WaitForSpaceSlow" />/<see cref="WaitForItemSlow" />) are
///     <see cref="MethodImplOptions.NoInlining" />, keeping the hot frame tight.
///   </para>
///   <para>
///     SIGNALING INVARIANT (strict SPSC, parked-flag protocol). Exactly one producer thread
///     reserves+commits slots; the single consumer is the only writer of <c>_idx.Head</c>. Wakeups
///     are gated by parked-waiter flags, not by re-deriving the empty/full edge from the other
///     side's index: a waiter raises its flag (<c>_idx.ConsumerParked</c> / <c>_idx.ProducerParked</c>)
///     on its way to a park and clears it when it leaves its slow path; the opposite side signals only
///     when the flag is up. A signal may be SPURIOUS, never LOST: the flag goes up before the waiter's
///     final recheck of the other index, and that recheck sees every commit whose flag read missed the
///     flag.
///   </para>
///   <para>
///     SYNC WAITERS (<see cref="WaitForItemSlow" />, <see cref="WaitForSpaceSlow" />) spin in two
///     phases. The first <c>SpinThreshold - GuardSpins</c> polls are QUIET: flag down, so the other side
///     pays no event <c>Set</c> and no flag-line miss for a waiter that is only spinning (a consumer
///     that keeps up with its producer, a producer that waits for the next release step). Then the
///     waiter raises its flag and runs <c>GuardSpins</c> GUARD polls, each re-reading the index, then a
///     full fence, a final recheck, and the kernel park. The committer (<c>CommitTail</c> /
///     <c>PublishHead</c>) stores its index, runs a full fence, then reads the flag. That is a Dekker
///     pair with the waiter's flag store, fence, recheck: either the committer's read sees the flag and
///     Sets (possibly spuriously, while the waiter is still in its guard phase: the events latch), or
///     the waiter's final recheck sees the new index and it does not park. The proof does not depend on
///     how long anyone spins; the two phases are a throughput choice (measured, see memory.md), and
///     the guard phase only decides how early the other side starts paying Sets (and, with
///     <see cref="ProducerRelease.Eager" />, per-item releases). The flag stays up across a kernel
///     wake that finds nothing (a latched or shutdown Set): the waiter redoes the guard phase only.
///     <c>CommitTail</c> pays one fence per commit (per item for <c>Dispatch</c>, per run for
///     <c>Flush</c>); <c>PublishHead</c> one per release step. (<c>Volatile</c> release/acquire does not
///     order a store before a later load of a different location on ARM64, hence the full fence.)
///   </para>
///   <para>
///     The ASYNC consumer has no spin phase: it raises its flag and its <c>WaitAsync</c> CAS is the
///     fence before the recheck (arm-then-recheck), against the same fenced <c>CommitTail</c>. The
///     waiter-side fence before each sync kernel park stays. Shutdown rides <c>volatile _stop</c> /
///     <c>_completed</c>; <c>SignalStop</c>/<c>TryComplete</c> Set every event UNCONDITIONALLY (never
///     flag-gated) and both slow paths recheck them before every park. WARNING: a second concurrent
///     producer, or advancing <c>_idx.Head</c> off the worker thread, breaks this and hangs silently.
///   </para>
/// </summary>
internal sealed class SpRingCore<T> : IDisposable {
	/// <summary>
	///   SpinWait iterations before falling back to manual reset event wait.
	///   Reduces syscall overhead for bursty traffic at the cost of CPU during idle.
	/// </summary>
	private const int SpinThreshold = 200;

	/// <summary>
	///   The last this-many of the <see cref="SpinThreshold" /> polls run with the waiter's parked flag
	///   up (the guard phase of SIGNALING INVARIANT); the polls before them run with it down. A throughput
	///   choice, not part of the wake proof (the committers fence): it sets how early the other side
	///   starts paying Sets. 100 x <c>Thread.SpinWait(10)</c> is about 37 us.
	/// </summary>
	private const int GuardSpins = 100;

	internal readonly T[] _buffer;
	internal readonly int _mask;
	// Bound by the value workers to run their handler's Clear(ref T) on a slot at release (see
	// ClearAndAdvanceHead); the copy-based workers, which never create a HandleScope, get SlotCleaner<T>.NoOp.
	private SlotCleaner<T> _cleaner;
	private readonly ManualResetEventSlim _itemEvt = new(false); // set when items available (dedicated-thread consumers)
	private readonly ManualResetEventSlim _spaceEvt = new(false); // set when space freed
	private readonly AsyncAutoResetEvent? _itemReadyAsync; // async item signal (ThreadPool-async consumers); null on the dedicated-thread path
	private readonly TaskCompletionSource _completionTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
	private readonly Thread? _thread; // null in ThreadPool-async mode (the worker drives an async loop instead)
	private volatile bool _completed; // soft stop (Complete) — drain remaining
	private int _completeClaimed; // TryComplete's CAS: exactly one caller wins
	private Exception? _completeException;
	private CancellationToken _ct;
	private CancellationTokenRegistration _ctRegistration;
	private bool _disposed;
	private Task? _loopTask; // ThreadPool-async mode only: the worker's consume loop (see StartLoop)
	private volatile bool _stop; // hard stop (Dispose / cancel) — drop remaining
	private int _halt; // HaltStop | HaltRecall: what TryTake must look at before it takes a slot
	private const int HaltStop = 1;
	private const int HaltRecall = 2;
	// Consumer index (Head) and producer index (Tail) on separate cache lines: each is written every
	// item by a different core, so co-locating them ping-pongs the line. 128-byte stride covers Apple
	// Silicon's 128-byte cache lines as well as x64's 64-byte ones.
	private PaddedIndices _idx;
	// Producer-private cached lower bound on the consumer's Head (LMAX "gating sequence"). Read/written
	// ONLY by the single producer (TryReserve / WaitForSpaceSlow), so it needs no synchronization. Head
	// only advances, so _p.CachedHead ≤ real Head always — it can only make the producer believe the ring is
	// MORE full than it is (conservative: never overwrites a live slot). The producer re-reads the real
	// Head only when the cached value says "full"; while the ring isn't full it never touches the
	// consumer's cache line for the fullness check (mirrors the consumer's per-run Tail batching in
	// TryClaimRun). Stays 0 until the first wrap — with Tail also 0, Tail − _p.CachedHead = 0 ≠ capacity,
	// so the inert initial state is correct.
	// Producer-private count of slots written past _idx.Tail but not yet published (deferred publishing:
	// TryEnqueueDeferred / Flush). The producer's write cursor is _idx.Tail + _p.Staged. Kept next to
	// _p.CachedHead — both are producer-only, touched together.
	// The producer-private counters above live on their own padded line: _p.Staged is written per deferred
	// item, and a plain class field would share a line with fields the consumer reads per item (_mask,
	// _releaseStep).
	private ProducerCursors _p;
	// Batched-release flush threshold for the FIFO drain loops: publish Head every this-many deferred
	// releases (also always at run boundaries, and immediately when the producer is parked). max(1, …)
	// disables batching for tiny rings; capacity/4 keeps at least ~3/4 of a small ring usable while a
	// batch is pending; 32 caps the staleness for big rings.
	private readonly int _flushThreshold;

	// Eager (default): flush per item while the producer is parked. Set once, before the worker starts.
	internal bool BatchedRelease;
	// Consumer-side release step: publish Head every this-many taken items (plus every run end). Defaults
	// to _flushThreshold; SetReleaseStep changes it before the worker starts.
	private int _releaseStep;
#if DEBUG
	private int _producing; // 0/1 — debug-only re-entrancy flag for the producer overlap guard
#endif

	// Dedicated-thread mode (sync workers).
	internal SpRingCore(int capacity, string threadName, ThreadStart runLoop) : this(capacity, threadName, runLoop,
		SlotCleaner<T>.NoOp) {
	}

	internal SpRingCore(int capacity, string threadName, ThreadStart runLoop, SlotCleaner<T> cleaner)
		: this(capacity, cleaner, new Thread(runLoop) { IsBackground = true, Name = threadName }) {
	}

	// ThreadPool-async mode: no dedicated thread; the worker drives an async loop via Task and waits
	// for items through the async signal.
	internal SpRingCore(int capacity) : this(capacity, SlotCleaner<T>.NoOp) { }

	internal SpRingCore(int capacity, SlotCleaner<T> cleaner) : this(capacity, cleaner, null) { }

	private SpRingCore(int capacity, SlotCleaner<T> cleaner, Thread? thread) {
		capacity = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(capacity, 1));
		_buffer = new T[capacity];
		_mask = capacity - 1;
		_flushThreshold = Math.Max(1, Math.Min(32, capacity >> 2));
		_releaseStep = _flushThreshold;
		_thread = thread;
		_itemReadyAsync = thread is null ? new AsyncAutoResetEvent() : null;
		_cleaner = cleaner;
	}

	internal Task Completion => _completionTcs.Task;
	internal int QueuedApprox => _idx.Tail - _idx.Head;
	internal int Capacity => _buffer.Length;
	internal CancellationToken CancellationToken => _ct;

	internal bool IsStopped => _stop;

	internal void Start(CancellationToken ct) {
		_ct = ct;
		if (ct.CanBeCanceled)
			_ctRegistration = ct.Register(static s => ((SpRingCore<T>)s!).OnCancel(), this);
		_thread?.Start(); // ThreadPool-async workers launch their own loop after Start (StartLoop)
	}

	/// <summary>
	///   ThreadPool-async mode: run the worker's consume loop with ExecutionContext flow suppressed. The
	///   loop is decoupled infrastructure: an AsyncLocal / Activity.Current set by the caller of Start must
	///   NOT flow across the queue into the handler (per-item context belongs in the item), and a clean EC
	///   keeps the loop's awaits cheap. ConfigureAwait(false) only drops the SynchronizationContext, not EC.
	///   <see cref="Dispose" /> joins the loop.
	/// </summary>
	internal void StartLoop(Func<Task> runLoopAsync) {
		var suppressed = false;
		if (!ExecutionContext.IsFlowSuppressed()) {
			ExecutionContext.SuppressFlow();
			suppressed = true;
		}

		try {
			_loopTask = Task.Run(runLoopAsync);
		}
		finally {
			if (suppressed) ExecutionContext.RestoreFlow();
		}
	}

	private void OnCancel() => SignalStop();

	/// <summary>Set the hard-stop flag and wake every waiter (blocked producer, sync consumer, async consumer).</summary>
	internal void SignalStop() {
		_stop = true;
		Interlocked.Or(ref _halt, HaltStop);
		_itemEvt.Set();
		_spaceEvt.Set();
		_itemReadyAsync?.Set();
	}

	// One winner: concurrent callers race on the CAS, not on _completed.
	internal bool TryComplete(Exception? exception) {
		if (Interlocked.CompareExchange(ref _completeClaimed, 1, 0) != 0) return false;
		_completeException = exception;
		_completed = true;
		_itemEvt.Set();
		_spaceEvt.Set(); // wake a producer parked on a full ring so it observes _completed and stops
		_itemReadyAsync?.Set();
		return true;
	}

	/// <summary>The exception to complete with: the explicit one, else cancellation, else null.</summary>
	internal Exception? CompletionException() =>
		_completeException ?? (_stop || _ct.IsCancellationRequested ? new OperationCanceledException(_ct) : null);

	/// <summary>Resolve the completion task and tear down the cancellation registration. Call once, on exit.</summary>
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
		SignalStop(); // wake both sides so they observe _stop and exit
		var exited = false;
		try {
			exited = _thread is not null ? _thread.Join(1000) : _loopTask?.Wait(1000) ?? true;
		}
		catch {
			exited = true; // the loop task faulted: it has exited
		}

		// Free the events only once the consumer is gone: one still running (preempted past its _stop check)
		// would otherwise hit ObjectDisposedException in Wait/Reset, unhandled on its own thread.
		if (exited) {
			_itemEvt.Dispose();
			_spaceEvt.Dispose();
		}

		GC.SuppressFinalize(this);
	}

	/// <summary>
	///   Producer reservation. Fast-path inline fullness check; parks on the cold path. Returns false
	///   if the worker is no longer accepting. On true, <paramref name="tail" /> is the index to write
	///   (via <see cref="GetSlotRef" /> / <see cref="SlotRef" />); the caller writes it then calls <see cref="CommitTail" />.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryReserve(out int tail) {
		if (_completed || _stop) {
			tail = 0;
			return false;
		}

		// Fullness check against the cached Head first — no cross-core read while the ring isn't full. Only
		// when the cache says "full" do we refresh from the real Head (one acquire-read) and re-check; if
		// still full, park in WaitForSpaceSlow (which also refreshes _p.CachedHead on exit).
		if (_idx.Tail - _p.CachedHead == _buffer.Length) {
			_p.CachedHead = Volatile.Read(ref _idx.Head);
			if (_idx.Tail - _p.CachedHead == _buffer.Length && !WaitForSpaceSlow()) {
				tail = 0;
				return false;
			}
		}

		tail = _idx.Tail;
		return true;
	}

	/// <summary>Publish the slot at <paramref name="tail" /> and wake the consumer if it is parked.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void CommitTail(int tail) {
		Volatile.Write(ref _idx.Tail, tail + 1);
		// Parked-flag signaling: wake the consumer only when its parked flag is up, instead of
		// re-deriving the empty→non-empty edge from a per-commit cross-core read of _idx.Head. The
		// flag's line changes only when the consumer nears a park, so this read stays warm while the
		// consumer is running or in its quiet spin phase. The full fence orders the Tail store before
		// the flag read (StoreLoad; Volatile alone does not on ARM64). The consumer stores its flag,
		// fences, then rechecks Tail (WaitForItemSlow before the kernel park; WaitForItemAsync through
		// the WaitAsync CAS). So either this read sees the flag and Sets (possibly spuriously: the
		// events latch), or the consumer's recheck sees the new Tail and doesn't park. See SIGNALING
		// INVARIANT. One fence per commit: per item for Dispatch, per run for Flush.
		Interlocked.MemoryBarrier();
		if (Volatile.Read(ref _idx.ConsumerParked) == 0) return;
		if (_itemReadyAsync is null)
			_itemEvt.Set();
		else
			_itemReadyAsync.Set();
	}

	/// <summary>Reserve + write + commit in one shot (copy-based producers). False if not accepting.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryEnqueue(T item) {
		DebugBeginProduce();
		var accepted = TryEnqueueUnguarded(item);
		DebugEndProduce();
		return accepted;
	}

	/// <summary>
	///   <see cref="TryEnqueue" /> without the DEBUG overlap guard, for producers whose own transaction
	///   already holds it (the keyed workers guard their whole <c>Dispatch</c>).
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryEnqueueUnguarded(T item) {
		// Items staged by TryEnqueueDeferred go out first: the slot at _idx.Tail may hold one of them.
		if (_p.Staged != 0) FlushUnguarded();
		if (!TryReserve(out var tail))
			return false;

		SlotRef(tail) = item;
		CommitTail(tail);
		return true;
	}

	/// <summary>
	///   Deferred publishing: write the item into the next slot but don't publish it yet. Staged items
	///   become visible to the consumer together, with ONE Tail store, on <see cref="Flush" />, when
	///   <see cref="_flushThreshold" /> of them have accumulated, before the producer blocks on a full ring,
	///   or before the next plain <see cref="TryEnqueue" /> — the Disruptor batch publish. See
	///   <c>SpWorker.DispatchDeferred</c> for the caller contract. False if the worker is no longer
	///   accepting (staged-but-unflushed items are then dropped, like queued items on a hard stop).
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryEnqueueDeferred(T item) {
		DebugBeginProduce();
		if (_completed || _stop) {
			DebugEndProduce();
			return false;
		}

		if (_idx.Tail + _p.Staged - _p.CachedHead == _buffer.Length && !MakeRoomDeferred()) {
			DebugEndProduce();
			return false;
		}

		SlotRef(_idx.Tail + _p.Staged) = item;
		if (++_p.Staged >= _flushThreshold) FlushUnguarded();
		DebugEndProduce();
		return true;
	}

	/// <summary>Publish every staged item with one Tail store (and wake the consumer if it is parked).</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void Flush() {
		if (_p.Staged == 0) return;
		DebugBeginProduce();
		FlushUnguarded();
		DebugEndProduce();
	}

	/// <summary>
	///   Producer side: would the next enqueue (plain or deferred) find a free slot without waiting? Checks
	///   the cached Head first and refreshes it from the real Head only when the cache says "full", like
	///   <see cref="TryReserve" />.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool HasRoom() {
		if (_idx.Tail + _p.Staged - _p.CachedHead != _buffer.Length) return true;
		DebugBeginProduce();
		_p.CachedHead = Volatile.Read(ref _idx.Head);
		DebugEndProduce();
		return _idx.Tail + _p.Staged - _p.CachedHead != _buffer.Length;
	}

	// CommitTail(t) publishes Tail = t + 1 and runs the unchanged parked-flag signaling, so a batch is
	// published exactly like a single item — the SIGNALING INVARIANT is untouched.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void FlushUnguarded() {
		var last = _idx.Tail + _p.Staged - 1;
		_p.Staged = 0;
		CommitTail(last);
	}

	// Cold: the write cursor caught up with the cached Head. Refresh the cache; if the ring is really full,
	// publish what's staged BEFORE blocking (so the consumer can drain it — Disruptor's next() does the
	// same), then park as a plain producer would. After the flush _idx.Tail is the write cursor again.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool MakeRoomDeferred() {
		_p.CachedHead = Volatile.Read(ref _idx.Head);
		if (_idx.Tail + _p.Staged - _p.CachedHead != _buffer.Length) return true;
		if (_p.Staged != 0) FlushUnguarded();
		return WaitForSpaceSlow();
	}

	/// <summary>
	///   DEBUG-only producer overlap guard. SPSC requires the producer side to be non-concurrent —
	///   different threads may produce serially (with a happens-before edge between them), but two
	///   producers must never overlap. <see cref="DebugBeginProduce" /> marks a producer transaction
	///   in progress (the whole <see cref="TryEnqueue" />, or a <c>Publish()</c>→scope-<c>Dispose()</c>
	///   span) and throws if a second one starts before the first ends. Compiled out entirely in
	///   Release.
	/// </summary>
	[Conditional("DEBUG")]
	internal void DebugBeginProduce() {
#if DEBUG
		if (Interlocked.Exchange(ref _producing, 1) != 0)
			throw new InvalidOperationException(
				"Concurrent producer detected — SPSC workers require single-producer (non-overlapping) access.");
#endif
	}

	[Conditional("DEBUG")]
	internal void DebugEndProduce() {
#if DEBUG
		Volatile.Write(ref _producing, 0);
#endif
	}

	/// <summary>
	///   Ring slot ref without the array bounds check. The JIT can't prove
	///   <c>(index &amp; _mask) &lt; _buffer.Length</c> across fields, but it holds by construction:
	///   <c>_mask = Length − 1</c> with Length a power of two, so the masked index is always in range.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private ref T SlotRef(int index) =>
		ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_buffer), (nint)(uint)(index & _mask));

	/// <summary>Writable ref to slot <paramref name="head" /> — the scope reads/writes the slot through this.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal ref T GetSlotRef(int head) => ref SlotRef(head);

	/// <summary>
	///   Release-time fast path for the value scope: run the handler's <c>Clear(ref T)</c> on slot
	///   <paramref name="head" />, then <see cref="AdvanceHead" /> (advance + wake a parked producer)
	///   — one call from <see cref="HandleScope{T}.Release" />. The handler nulls the slot's
	///   reference fields / returns pooled buffers, so the ring doesn't pin them and the zero-copy slot is
	///   never overwritten with a full <c>default(T)</c>. <c>Clear</c> is a no-op when no cleaner is bound
	///   (copy workers don't use this path).
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void ClearAndAdvanceHead(int head) {
		_cleaner.Clear(ref SlotRef(head));
		AdvanceHead(head);
	}

	/// <summary>
	///   Batched-release twin of <see cref="TryTakeAndAdvance" />: hard-stop check + copy-out + slot
	///   clear, WITHOUT publishing <c>Head</c>. The FIFO drain loops batch the publishes through
	///   <see cref="PublishHead" /> per <see cref="ShouldFlush" /> — and ALWAYS flush at run
	///   boundaries, i.e. before every re-claim/park: an empty ring implies everything is published
	///   (the no-deadlock rule; see BATCHED HEAD PUBLISH in CLAUDE.md). The keyed workers keep the
	///   per-item <see cref="TryTakeAndAdvance" /> path. The clear is skipped for blittable
	///   <typeparamref name="T" />: <see cref="RuntimeHelpers.IsReferenceOrContainsReferences{T}" /> is a JIT
	///   intrinsic folded to a constant per closed generic; reference (or ref-containing)
	///   <typeparamref name="T" /> is still cleared so the ring doesn't pin it.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryTake(int head, out T item) {
		Volatile.Write(ref _idx.Taking, head + 1); // before the _halt read: see BeginRecall
		if (Volatile.Read(ref _halt) != 0 && !WaitForRecall()) {
			item = default!;
			return false;
		}

		ref var slot = ref SlotRef(head);
		item = slot;
		if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
			slot = default!;
		return true;
	}

	// A recall lasts as long as the producer needs to walk the ring; it never waits meanwhile.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool WaitForRecall() {
		var spin = new SpinWait();
		int halt;
		while ((halt = Volatile.Read(ref _halt)) == HaltRecall) spin.SpinOnce();
		return (halt & HaltStop) == 0;
	}

	/// <summary>
	///   Producer side: stop the consumer from taking more slots, so the producer may rewrite the ones it has
	///   not taken: <c>[from, to)</c>, through <see cref="GetSlotRef" />. The consumer may still be handling
	///   the item it took last, <c>from - 1</c>. End with <see cref="EndRecall" />. Copy workers only
	///   (<see cref="TryTake" />).
	///   <para>
	///     The consumer announces a slot (<c>Taking</c>), then reads <c>_halt</c>, with no fence between:
	///     this runs per item. The producer raises <c>_halt</c>, then reads <c>Taking</c>. The fence both need
	///     is all paid here, by <see cref="Interlocked.MemoryBarrierProcessWide" />: afterwards either the
	///     consumer's announcement is visible to this thread, or the consumer's next read sees the halt
	///     and it leaves the slot alone. Tens of microseconds, so only for a consumer that is stuck anyway.
	///   </para>
	/// </summary>
	internal void BeginRecall(out int from, out int to) {
		Flush();
		DebugBeginProduce();
		Interlocked.Or(ref _halt, HaltRecall);
		Interlocked.MemoryBarrierProcessWide();
		from = Volatile.Read(ref _idx.Taking);
		to = _idx.Tail;
	}

	internal void EndRecall() {
		Interlocked.And(ref _halt, ~HaltRecall); // releases the rewritten slots to the consumer
		DebugEndProduce();
	}

	/// <summary>
	///   Run the bound cleaner on slot <paramref name="head" /> without publishing — the deferred
	///   (auto-release) half of the value path; <see cref="HandleScope{T}.ReleaseDeferred" /> calls
	///   this, the loop publishes later per its flush policy.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void ClearSlot(int head) => _cleaner.Clear(ref SlotRef(head));

	/// <summary>
	///   Publish the consumer's head cursor (ABSOLUTE value, unlike <see cref="AdvanceHead" />'s
	///   item index) and wake the producer if it is parked. Every slot below
	///   <paramref name="nextHead" /> must already be cleared/copied out.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void PublishHead(int nextHead) {
		Volatile.Write(ref _idx.Head, nextHead);
		// Full fence: the Head store before the flag read, the mirror of CommitTail against the
		// producer's flag store, fence and recheck in WaitForSpaceSlow. Paid per release step.
		Interlocked.MemoryBarrier();
		if (Volatile.Read(ref _idx.ProducerParked) != 0)
			_spaceEvt.Set();
	}

	/// <summary>
	///   Flush policy for the batched release: publish every <c>_releaseStep</c> deferred items, or —
	///   with <see cref="ProducerRelease.Eager" /> — immediately when the producer's parked flag is up
	///   (warm-line read, checked per item), so a blocked producer waits on one handler, not the batch.
	///   The flag goes up after the producer's quiet spin phase (about 37 us, see SIGNALING INVARIANT):
	///   until then a waiting producer is released at the normal step, which is what keeps fast handlers
	///   out of the one-slot-at-a-time lock-step. With <see cref="ProducerRelease.Batched" /> the parked
	///   producer is still woken by the next flush (PublishHead reads the flag), at most
	///   <c>_releaseStep</c> items later or at the run end.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool ShouldFlush(int pending) =>
		pending >= _releaseStep || (!BatchedRelease && Volatile.Read(ref _idx.ProducerParked) != 0);

	/// <summary>
	///   Consumer release step (clamped to [1, capacity]); 0 keeps the default. Before Start. Any step is
	///   safe: the drain loops also publish at every run end, so an empty ring is always fully published.
	/// </summary>
	internal void SetReleaseStep(int step) {
		if (step > 0) _releaseStep = Math.Min(step, _buffer.Length);
	}

	/// <summary>Release the slot at <paramref name="head" /> and wake the producer if it is parked.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private void AdvanceHead(int head) => PublishHead(head + 1);

	/// <summary>
	///   Per-item run drain for the run-claim consumer: <see cref="TryTake" /> (hard-stop check, copy-out,
	///   clear), then advance + space-signal the ring (<see cref="AdvanceHead" />) — free the slot eagerly,
	///   before the handler runs, so a slow handler can never stall the producer (only one item is ever
	///   in-flight in the handler). False = the run is cut short by a hard stop; the loop exits.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryTakeAndAdvance(int head, out T item) {
		if (!TryTake(head, out item))
			return false;

		AdvanceHead(head);
		return true;
	}

	/// <summary>
	///   Consumer claim of the whole currently-available run <c>[head, available)</c>. One
	///   <c>_idx.Tail</c> read on the hot (non-empty) path — the caller then drains the run — keyed
	///   workers per item via <see cref="TryTakeAndAdvance" /> (head advances per item); the FIFO
	///   workers via <see cref="TryTake" /> with batched <see cref="PublishHead" /> flushes (always
	///   flushed at the run boundary) — and only re-claims (re-parking when truly empty) once the run
	///   is exhausted. This drops the per-item emptiness <c>_idx.Tail</c> read that a
	///   per-item claim would pay. Returns false to exit — hard stop (drops queued items) or soft
	///   complete with the ring drained. Single consumer only.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryClaimRun(out int head, out int available) {
		var tail = Volatile.Read(ref _idx.Tail);
		if (_idx.Head == tail) {
			if (!WaitForItemSlow()) {
				head = 0;
				available = 0;
				return false;
			}

			tail = Volatile.Read(ref _idx.Tail); // re-read the now-advanced tail after waking
		}

		// Hard stop drops items still in the ring; soft complete drains them (WaitForItemSlow exits
		// above only once the ring is empty).
		if (_stop) {
			head = 0;
			available = 0;
			return false;
		}

		head = _idx.Head;
		available = tail;
		return true;
	}

	// --- ThreadPool-async consumer path -----------------------------------------------------------

	/// <summary>
	///   Non-blocking consumer run-claim for the async loop — the no-park twin of
	///   <see cref="TryClaimRun" />. Returns false if the ring is empty or hard-stopped (the caller then
	///   calls <see cref="WaitForItemAsync" /> to distinguish wait from exit). On true, the caller drains
	///   <c>[head, available)</c> with <see cref="TryTake" /> (copy) / <see cref="HandleScope{T}" /> + deferred
	///   release (value) under the batched head publish, then re-claims — one <c>_idx.Tail</c> read per run instead of per item, matching
	///   the sync consumer. Single consumer only.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal bool TryClaimRunNow(out int head, out int available) {
		var tail = Volatile.Read(ref _idx.Tail);
		if (_idx.Head == tail || _stop) {
			head = 0;
			available = 0;
			return false;
		}

		head = _idx.Head;
		available = tail;
		return true;
	}

	/// <summary>
	///   Item wait for the ThreadPool-async loop when the ring is empty. Returns a
	///   <see cref="ValueTask{Boolean}" />: completed-<see langword="false" /> on hard stop or
	///   soft-complete-drained (caller exits); completed-<see langword="true" /> when an item is
	///   already available; otherwise the <see cref="AsyncAutoResetEvent" />'s pending wait (result
	///   <see langword="true" /> = "woke" — the caller re-checks via <see cref="TryClaimRunNow" /> on
	///   the next loop turn, after <see cref="AckWake" />). Deliberately NOT an <c>async</c> method, so
	///   an empty wait allocates nothing — the suspension reuses the caller's single (one-time)
	///   RunLoopAsync state machine. Hard stop is checked first, so queued items are dropped on stop.
	///   Single logical consumer only.
	/// </summary>
	internal ValueTask<bool> WaitForItemAsync() {
		if (_stop) return new ValueTask<bool>(false);
		if (_idx.Head != Volatile.Read(ref _idx.Tail)) return new ValueTask<bool>(true);
		if (_completed) return DrainedOnComplete();

		// Raise the parked flag BEFORE arming, then recheck. CommitTail's fenced flag read pairs with
		// this: either the producer sees the flag (and Sets), or this recheck — ordered after the flag
		// write by WaitAsync's Interlocked CAS (a full fence) — sees the fresh Tail and self-signals so
		// the loop drains instead of parking on a skipped edge. Also catches a late stop/complete. The
		// flag is cleared by the loop via AckWake once the wait completes, so it stays up while parked.
		Volatile.Write(ref _idx.ConsumerParked, 1);
		var vt = _itemReadyAsync!.WaitAsync();
		if (vt.IsCompleted) return vt; // a Set was latched between the empty check above and the arm
		if (_stop || _completed || _idx.Head != Volatile.Read(ref _idx.Tail))
			_itemReadyAsync.Set(); // self-signal: complete the armed wait so the loop re-evaluates
		return vt;
	}

	/// <summary>
	///   Clear the async consumer's parked flag — called by the async loops once per wake, before
	///   draining, so producers stop paying the (cheap, latching) spurious Set per commit while the
	///   consumer is running. Clearing an already-0 flag is a harmless consumer-owned-line write.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	internal void AckWake() => Volatile.Write(ref _idx.ConsumerParked, 0);

	// Soft-complete must drain everything already committed. _completed is published (release) AFTER the
	// producer's final commit, so re-reading the ring after observing _completed (acquire) sees the final
	// _idx.Tail — without this re-read a (possibly stale) empty check could abandon items committed right
	// before completion. Returns true (an item is available → drain it) or false (drained → exit).
	private ValueTask<bool> DrainedOnComplete() =>
		_idx.Head != Volatile.Read(ref _idx.Tail) ? new ValueTask<bool>(true) : new ValueTask<bool>(false);

	// Cold path: producer waits until space frees, or the worker stops/completes. Two-phase spin, then
	// park: see SYNC WAITERS in SIGNALING INVARIANT. Mirror of WaitForItemSlow.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool WaitForSpaceSlow() {
		var flagged = false;
		try {
			var spins = 0;
			int head;
			while (_idx.Tail - (head = Volatile.Read(ref _idx.Head)) == _buffer.Length) {
				if (_stop || _completed) return false;
				if (spins < SpinThreshold) {
					// Quiet phase over: raise the flag, so PublishHead Sets (and an Eager worker releases
					// per item) from here on. Every poll after this store is a guard poll.
					if (spins++ >= SpinThreshold - GuardSpins && !flagged) {
						flagged = true;
						Volatile.Write(ref _idx.ProducerParked, 1);
					}

					// The first poll is short: the worker stores Head once per release step, not per item,
					// so polling it early costs the worker nothing, and a producer that just missed a
					// release refills a small ring without sitting out a full SpinWait(10). The consumer's
					// polls stay coarse on purpose (WaitForItemSlow).
					Thread.SpinWait(spins == 1 ? 1 : 10);
					continue;
				}

				// About to kernel-park, GuardSpins polls after the flag went up: full fence + final
				// recheck, then park. The flag stays up over the park and over the guard polls that follow
				// a wake that freed nothing.
				Interlocked.MemoryBarrier();
				if (_idx.Tail - Volatile.Read(ref _idx.Head) != _buffer.Length) continue;
				_spaceEvt.Wait();
				_spaceEvt.Reset();
				spins = SpinThreshold - GuardSpins;
			}

			// Space freed — but re-check lifecycle even when a slot is now available: a producer woken by
			// TryComplete/SignalStop (or one that raced them to here) must refuse the reserve so a dispatch
			// racing soft-complete is rejected, never committed into a ring whose consumer has exited.
			if (_stop || _completed) return false;
			_p.CachedHead = head; // refresh the gating cache with the Head that proved there is space
			return true;
		}
		finally {
			if (flagged) Volatile.Write(ref _idx.ProducerParked, 0);
		}
	}

	// Cold path: consumer waits until an item arrives, or the worker stops/completes-drained.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private bool WaitForItemSlow() {
		// Two-phase spin, then park (SYNC WAITERS in SIGNALING INVARIANT). Quiet polls first, flag down:
		// a consumer that merely outruns its producer finds the next item here, and the producer never
		// pays a Set or a flag-line miss for it. Then flag up, GuardSpins guard polls, fence, recheck,
		// park. CommitTail may fire a spurious Set while the flag is up (harmless, the event latches),
		// but a commit can never find the flag down while we end up parked. Cleared on every exit.
		var flagged = false;
		try {
			var spins = 0;
			while (_idx.Head == Volatile.Read(ref _idx.Tail)) {
				if (_stop) return false;
				// Soft-complete drains: re-read _idx.Tail after observing _completed (acquire) so an item
				// committed right before completion — not yet visible to the empty check above — is still
				// drained.
				if (_completed) return _idx.Head != Volatile.Read(ref _idx.Tail);
				if (spins < SpinThreshold) {
					if (spins++ >= SpinThreshold - GuardSpins && !flagged) {
						flagged = true;
						Volatile.Write(ref _idx.ConsumerParked, 1);
					}

					// Every poll is a full SpinWait(10) (about 370 ns), the first one included. Each poll
					// takes the Tail line from the producer, whose next commit then pays a cross-core
					// miss: with a producer that commits per item, short polls drain runs of one or two
					// and the pair falls into lock-step (measured: one SpinWait(1) first poll gives back
					// the whole Dispatch gain of the quiet phase). Coarse polls let a run build up.
					Thread.SpinWait(10);
					continue;
				}

				// About to kernel-park, GuardSpins polls after the flag went up. One full fence per park
				// (cold), then the final emptiness recheck: a commit that missed the flag stored Tail
				// before the guard phase was over, so this read sees it. If an item slipped in, drain it
				// instead of parking.
				Interlocked.MemoryBarrier();
				if (_idx.Head != Volatile.Read(ref _idx.Tail)) return true;
				_itemEvt.Wait();
				_itemEvt.Reset();
				// Still empty after the wake (a latched Set from an earlier guard phase, or shutdown): the
				// flag is still up, so only the guard polls are redone before the next park.
				spins = SpinThreshold - GuardSpins;
			}

			return true;
		}
		finally {
			if (flagged) Volatile.Write(ref _idx.ConsumerParked, 0);
		}
	}
}

/// <summary>
///   Cache-line-separated SPSC ring indices + parked-waiter flags. Non-generic on purpose — generic
///   types can't have explicit layout. Each field sits on its own 128-byte stride (one full cache
///   line on Apple Silicon, two on x64) so no two of them — nor any neighboring class field — share
///   a line: <see cref="Head" /> is written per item by the consumer, <see cref="Tail" /> per item
///   by the producer, and the parked flags are written only around a park (guard phase entry, slow-path exit) but read per
///   item by the opposite side (see SIGNALING INVARIANT).
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 768)]
internal struct PaddedIndices {
	[FieldOffset(128)] public int Head;
	[FieldOffset(256)] public int Tail;
	[FieldOffset(384)] public int ConsumerParked; // 1 from WaitForItemSlow's guard phase to its exit / while armed via WaitForItemAsync
	[FieldOffset(512)] public int ProducerParked; // 1 from WaitForSpaceSlow's guard phase to its exit
	[FieldOffset(640)] public int Taking; // consumer: index after the slot it is taking or took last (see BeginRecall)
}

/// <summary>
///   The producer's private cursors, on their own 128-byte stride (see <see cref="PaddedIndices" />): written
///   by the producer only, some per item, never read by the consumer, so they must not share a line with
///   anything the consumer reads.
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 256)]
internal struct ProducerCursors {
	[FieldOffset(128)] public int CachedHead; // lower bound on the consumer's Head (gating sequence)
	[FieldOffset(132)] public int Staged; // written past _idx.Tail, not yet published
}
