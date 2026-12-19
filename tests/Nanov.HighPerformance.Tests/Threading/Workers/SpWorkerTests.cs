namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Linq;
using System.Runtime.CompilerServices;
using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

[TestFixture]
public class SpWorkerContractTests : DispatchWorkerContractTests {
	protected override IDispatchRecorder Create(int capacity, Action<int>? hook = null) =>
		new SpWorkerTests.Rec(capacity, hook: hook);
}

[TestFixture]
public class SpWorkerTests {
	[Test]
	public void Capacity_Rounds_Up_To_Power_Of_2() {
		using var w = new Rec(5);
		w.Start();
		// 5 -> 8; dispatch 8 items, 9th would block. Just verify 8 work.
		for (var i = 0; i < 8; i++) Assert.That(w.Dispatch(i), Is.True);
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Has.Count.EqualTo(8));
	}

	[Test]
	public async Task Dispatch_Blocks_When_Full_Until_Space() {
		using var w = new Rec(2, TimeSpan.FromMilliseconds(100));
		w.Start();

		// Fill enough to actually block: buffer cap=2 + one being processed = 3 in flight
		w.Dispatch(1);
		w.Dispatch(2);
		w.Dispatch(3);

		// This 4th dispatch must wait for Process to free space.
		var dispatchTask = Task.Run(() => w.Dispatch(4));
		var completedImmediately = dispatchTask.Wait(20);
		Assert.That(completedImmediately, Is.False, "dispatch should block until space");

		Assert.That(await dispatchTask, Is.True);

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1, 2, 3, 4 }));
	}

	[Test]
	public void TryComplete_Drains_Remaining_And_Completes_Normally() {
		using var w = new Rec(16);
		w.Start();
		for (var i = 0; i < 50; i++) w.Dispatch(i);
		Assert.That(w.TryComplete(), Is.True);
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Has.Count.EqualTo(50));
		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.Null);
	}

	[Test]
	public void Dispatch_After_Dispose_Returns_False() {
		var w = new Rec(8);
		w.Start();
		w.Dispose();
		Assert.That(w.Dispatch(42), Is.False);
	}

	[Test]
	public void Cancellation_Stops_Worker_And_Completion_Is_Cancelled() {
		using var w = new Rec(16, TimeSpan.FromMilliseconds(50));
		using var cts = new CancellationTokenSource();
		w.Start(cts.Token);
		for (var i = 0; i < 100; i++) w.Dispatch(i);

		Thread.Sleep(80); // let a couple finish
		cts.Cancel();

		var agg = Assert.Throws<AggregateException>(() => w.Completion.Wait(2000));
		Assert.That(agg!.InnerException, Is.InstanceOf<OperationCanceledException>());

		Assert.That(w.Processed, Has.Count.LessThan(100));
		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.InstanceOf<OperationCanceledException>());
	}

	// Gate the consumer inside item 0's hook while the ring fills to capacity, then release: the
	// consumer must drain the full backlog (items 1..15) in order with no lost wakeup.
	[Test]
	public void Drains_A_Full_Ring_Burst_In_Order() {
		var entered = new ManualResetEventSlim(false);
		var gate = new ManualResetEventSlim(false);
		using var w = new Rec(16, hook: i => {
			if (i == 0) {
				entered.Set();
				gate.Wait();
			}
		});
		w.Start();

		Assert.That(w.Dispatch(0), Is.True);
		Assert.That(entered.Wait(2000), Is.True, "consumer must enter item 0's hook (head still 0)");
		// Fill the rest of the cap-16 ring while the consumer is gated → items 1..15 sit committed.
		for (var i = 1; i < 16; i++) Assert.That(w.Dispatch(i), Is.True);

		gate.Set(); // release: consumer drains 1..15 in a single batch claim
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), 16);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, 16)));
	}

	// Reference-type T must still have its ring slot cleared after the item is dequeued (TryDequeue
	// clears when IsReferenceOrContainsReferences<T>), so a drained item is collectable and the ring
	// doesn't pin it. The int-based tests only cover the skip-clear (blittable) side; this covers the
	// clear side — the guard for the blittable-skip optimization.
	[Test]
	public void Ref_Type_Slots_Are_Cleared_After_Drain() {
		var w = new SpWorker<object, NoopObjHandler>(new NoopObjHandler(), 8);
		w.Start();

		var weak = DispatchTransient(w);
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);

		GC.Collect();
		GC.WaitForPendingFinalizers();
		GC.Collect();

		Assert.That(weak.TryGetTarget(out _), Is.False,
			"drained ring slot must be cleared so the item is collectable");
		GC.KeepAlive(w); // keep the buffer alive: proves the SLOT was cleared, not just the buffer freed
		w.Dispose();
	}

	// Object created and dispatched in a non-inlined frame so the only strong reference is the ring slot.
	[MethodImpl(MethodImplOptions.NoInlining)]
	// --- end of batch ------------------------------------------------------------------------------

	// Items queued before Start form one run: one OnBatchEnd, after all of them.
	[Test]
	public void OnBatchEnd_Fires_Once_After_A_Run() {
		using var w = new Rec(16);
		for (var i = 0; i < 5; i++) w.Dispatch(i);
		w.Start();
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.BatchEnds), 1);
		Assert.That(w.BatchEnds[0], Is.EqualTo(5), "one batch end, after the whole run");
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	// Every handled item is followed by a batch end before the worker waits again: the last batch end
	// always covers the last item, so a stage that flushes downstream on OnBatchEnd never strands anything.
	[Test]
	public void OnBatchEnd_Follows_The_Last_Item_Before_The_Worker_Waits() {
		using var w = new Rec(4);
		w.Start();
		for (var round = 1; round <= 3; round++) {
			for (var i = 0; i < 3; i++) w.Dispatch(i);
			var expected = round * 3;
			WorkerTestUtil.AwaitProgress(() => {
				lock (w.BatchEnds) return w.BatchEnds.Count == 0 ? 0 : w.BatchEnds[^1];
			}, expected);
			Thread.Sleep(20); // let the worker go idle between rounds
		}

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.BatchEnds[^1], Is.EqualTo(9));
	}

	// --- deferred publishing (DispatchDeferred + Flush) ---------------------------------------------

	[Test]
	public void Deferred_Items_Are_Not_Visible_Until_Flush() {
		using var w = new Rec(1024); // auto-publish threshold 32
		w.Start();
		for (var i = 0; i < 5; i++) Assert.That(w.DispatchDeferred(i), Is.True);
		Thread.Sleep(100);
		Assert.That(WorkerTestUtil.CountOf(w.Processed), Is.Zero, "staged, not yet published");

		w.Flush();
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 5);
		Assert.That(w.Processed, Is.EqualTo(new[] { 0, 1, 2, 3, 4 }));
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	[Test]
	public void Deferred_Items_Auto_Publish_At_The_Threshold() {
		using var w = new Rec(16); // threshold = capacity / 4 = 4
		w.Start();
		for (var i = 0; i < 4; i++) w.DispatchDeferred(i);
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 4); // no Flush
		Assert.That(w.Processed, Is.EqualTo(new[] { 0, 1, 2, 3 }));
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	// A plain Dispatch after staged items publishes them first: nothing is overwritten or reordered.
	[Test]
	public void Dispatch_After_Deferred_Publishes_Staged_Items_First() {
		using var w = new Rec(1024);
		w.Start();
		w.DispatchDeferred(1);
		w.DispatchDeferred(2);
		w.Dispatch(3);
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 3);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1, 2, 3 }));
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	// Staged items count against capacity; on a full ring the producer publishes what it staged before it
	// blocks (Disruptor's rule), so the consumer can always make progress. Tiny rings maximize full/empty
	// churn; a lost wakeup or a stranded staged item shows up as a stall.
	[TestCase(2)]
	[TestCase(8)]
	[TestCase(64)]
	public async Task Deferred_Churn_On_Small_Rings_Delivers_Everything_In_Order(int capacity) {
		using var w = new Rec(capacity, hook: i => { if (i % 1000 == 0) Thread.Sleep(1); });
		w.Start();

		const int n = 50_000;
		await Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.DispatchDeferred(i);
				if (i % 100 == 99) w.Flush(); // a bounded "poll batch"
			}

			w.Flush();
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);
		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	[Test]
	public void Flush_With_Nothing_Staged_Is_A_No_Op() {
		using var w = new Rec(8);
		w.Start();
		w.Flush();
		w.Dispatch(1);
		w.Flush();
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1 }));
	}

	[Test]
	public void DispatchDeferred_After_Complete_Returns_False() {
		using var w = new Rec(8);
		w.Start();
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.DispatchDeferred(1), Is.False);
	}

	private static WeakReference<object> DispatchTransient(SpWorker<object, NoopObjHandler> w) {
		var obj = new object();
		var weak = new WeakReference<object>(obj);
		Assert.That(w.Dispatch(obj), Is.True);
		return weak;
	}

	private readonly struct NoopObjHandler : IWorkerHandler<object> {
		public void OnBatchEnd() { }
		public void Handle(object item) { }
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	// Shared, observable state the struct handler writes through (the struct is copied into the worker;
	// the test reads results via this reference).
	private sealed class RecordingState {
		public readonly List<Exception?> CompletedWith = new();
		public readonly List<Exception> Errors = new();
		public readonly List<int> Processed = new();
		public readonly List<int> BatchEnds = new(); // Processed.Count at each OnBatchEnd
	}

	private readonly struct RecordingHandler : IWorkerHandler<int> {
		private readonly RecordingState _state;
		private readonly TimeSpan _processDelay;
		private readonly Action<int>? _hook;

		public RecordingHandler(RecordingState state, TimeSpan processDelay, Action<int>? hook) {
			_state = state;
			_processDelay = processDelay;
			_hook = hook;
		}

		public void Handle(int item) {
			_hook?.Invoke(item);
			if (_processDelay > TimeSpan.Zero) Thread.Sleep(_processDelay);
			lock (_state.Processed) _state.Processed.Add(item);
		}

		public void OnBatchEnd() {
			int processed;
			lock (_state.Processed) processed = _state.Processed.Count;
			lock (_state.BatchEnds) _state.BatchEnds.Add(processed);
		}

		public void OnError(Exception error) {
			lock (_state.Errors) _state.Errors.Add(error);
		}

		public void OnCompleted(Exception? error) {
			lock (_state.CompletedWith) _state.CompletedWith.Add(error);
		}
	}

	// Thin harness mirroring the old Recording surface so the test bodies stay close to the original.
	internal sealed class Rec : IDispatchRecorder {
		private readonly SpWorker<int, RecordingHandler> _worker;
		private readonly RecordingState _state = new();

		public Rec(int capacity, TimeSpan processDelay = default, Action<int>? hook = null) =>
			_worker = new SpWorker<int, RecordingHandler>(new RecordingHandler(_state, processDelay, hook), capacity);

		public List<int> BatchEnds => _state.BatchEnds;
		public List<int> Processed => _state.Processed;
		public List<Exception?> CompletedWith => _state.CompletedWith;
		public List<Exception> Errors => _state.Errors;
		public Task Completion => _worker.Completion;

		public void Start(CancellationToken ct = default) => _worker.Start(ct);
		public bool Dispatch(int item) => _worker.Dispatch(item);
		public bool DispatchDeferred(int item) => _worker.DispatchDeferred(item);
		public void Flush() => _worker.Flush();
		public bool TryComplete(Exception? exception = null) => _worker.TryComplete(exception);
		public void Dispose() => _worker.Dispose();
	}
}
