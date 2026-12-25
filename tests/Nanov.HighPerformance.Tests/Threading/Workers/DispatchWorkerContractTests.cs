namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Linq;
using NUnit.Framework;

/// <summary>Recording harness over a Dispatch-style worker (<c>SpWorker</c> / <c>AsyncSpWorker</c>).</summary>
public interface IDispatchRecorder : IDisposable {
	List<int> Processed { get; }
	List<Exception?> CompletedWith { get; }
	List<Exception> Errors { get; }
	Task Completion { get; }

	void Start(CancellationToken ct = default);
	bool Dispatch(int item);
	bool TryComplete(Exception? exception = null);
}

/// <summary>
///   Contract shared by every Dispatch-style worker. One concrete fixture per worker supplies the
///   recording harness; worker-specific tests stay in that worker's own fixture.
/// </summary>
public abstract class DispatchWorkerContractTests {
	/// <summary><paramref name="hook" /> runs synchronously at the start of each item's handling.</summary>
	protected abstract IDispatchRecorder Create(int capacity, Action<int>? hook = null);

	[Test]
	public void Dispatch_Process_InOrder() {
		using var w = Create(16);
		w.Start();
		for (var i = 0; i < 100; i++) w.Dispatch(i);
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, 100)));
	}

	[Test]
	public void TryComplete_Second_Call_Returns_False() {
		using var w = Create(8);
		w.Start();
		Assert.That(w.TryComplete(), Is.True);
		Assert.That(w.TryComplete(), Is.False);
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	[Test]
	public void Dispatch_After_Complete_Returns_False() {
		using var w = Create(8);
		w.Start();
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Dispatch(42), Is.False);
	}

	[Test]
	public void TryComplete_With_Exception_Faults_Completion() {
		using var w = Create(8);
		w.Start();
		w.Dispatch(1);
		var err = new InvalidOperationException("boom");
		Assert.That(w.TryComplete(err), Is.True);

		var agg = Assert.Throws<AggregateException>(() => w.Completion.Wait(2000));
		Assert.That(agg!.InnerException, Is.InstanceOf<InvalidOperationException>());

		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.SameAs(err));
	}

	[Test]
	public void Cancellation_Stops_Worker_And_Completion_Is_Cancelled() {
		// The handler holds item 0 until after the cancel, so the queued items behind it must be dropped.
		using var entered = new ManualResetEventSlim(false);
		using var gate = new ManualResetEventSlim(false);
		using var w = Create(16, hook: i => {
			if (i != 0) return;
			entered.Set();
			gate.Wait();
		});
		using var cts = new CancellationTokenSource();
		w.Start(cts.Token);
		try {
			for (var i = 0; i < 10; i++) w.Dispatch(i);
			Assert.That(entered.Wait(2000), Is.True);
			cts.Cancel();
		} finally {
			gate.Set();
		}

		var agg = Assert.Throws<AggregateException>(() => w.Completion.Wait(2000));
		Assert.That(agg!.InnerException, Is.InstanceOf<OperationCanceledException>());

		// Cancel sets the stop flag on this thread before the gate opens, so the worker drops the rest.
		Assert.That(w.Processed, Is.EqualTo(new[] { 0 }));
		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.InstanceOf<OperationCanceledException>());
	}

	[Test]
	public async Task Dispatch_Blocks_When_Full_Until_Space() {
		// The handler holds item 1 behind a gate, not a sleep: while the gate is closed no slot can free,
		// so a slow Wait on a loaded machine cannot see the 4th dispatch complete.
		using var entered = new ManualResetEventSlim(false);
		using var gate = new ManualResetEventSlim(false);
		using var w = Create(2, hook: i => {
			if (i != 1) return;
			entered.Set();
			gate.Wait();
		});
		w.Start();

		// Fill enough to actually block: buffer cap=2 + one being processed = 3 in flight
		Task<bool> dispatchTask;
		try {
			Assert.That(w.Dispatch(1), Is.True);
			Assert.That(entered.Wait(2000), Is.True, "worker must take item 1 before the ring is filled");
			Assert.That(w.Dispatch(2), Is.True);
			Assert.That(w.Dispatch(3), Is.True);

			// This 4th dispatch must wait for the handler to free space.
			dispatchTask = Task.Run(() => w.Dispatch(4));
			Assert.That(dispatchTask.Wait(50), Is.False, "dispatch should block until space");
		} finally {
			gate.Set(); // a failed assert must not leave the worker blocked while it is disposed
		}

		Assert.That(await dispatchTask, Is.True);

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1, 2, 3, 4 }));
	}

	// A faulting handler is reported to OnError (synchronously) and the worker continues; assert both
	// that the worker drained the other items AND that OnError recorded the fault.
	[Test]
	public void Handler_Exception_Is_Reported_To_OnError_And_Worker_Continues() {
		using var w = Create(8, hook: i => {
			if (i == 2) throw new InvalidOperationException("handler failed");
		});
		w.Start();
		for (var i = 0; i < 5; i++) w.Dispatch(i);
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Processed, Is.SupersetOf(new[] { 0, 1, 3, 4 }));
		Assert.That(w.Errors, Has.Count.EqualTo(1));
		Assert.That(w.Errors[0], Is.InstanceOf<InvalidOperationException>());
	}

	[Test]
	public async Task Concurrent_Dispatch_And_Process_Preserves_Order() {
		using var w = Create(16);
		w.Start();

		const int n = 10_000;
		// Single writer thread per SPSC contract
		await Task.Run(() => {
			for (var i = 0; i < n; i++) w.Dispatch(i);
		});
		w.TryComplete();
		// Stall watchdog: a dropped wakeup plateaus Processed and fails fast, never hangs the run.
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	// Regression guard for the edge-triggered signaling (see the SpRingCore SIGNALING INVARIANT). Tiny
	// capacity maximizes empty↔non-empty / full↔non-full transitions — the exact boundary the conditional
	// Set() gates — over many iterations. A dropped wakeup surfaces as a stall here, not a wrong value.
	[TestCase(1)]
	[TestCase(2)]
	public async Task Edge_Triggered_Signaling_Survives_Boundary_Churn(int capacity) {
		using var w = Create(capacity);
		w.Start();

		const int n = 50_000;
		await Task.Run(() => {
			for (var i = 0; i < n; i++) w.Dispatch(i);
		});
		w.TryComplete();
		// Stall watchdog: fails in ~5s if a wakeup is lost (Processed plateaus), unbounded for a slow-but-live run.
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	// Deterministic lost-wakeup guard for the item signal. Unlike the churn stress test (where the consumer
	// rarely parks under load), this reliably parks the consumer first (sync: _itemEvt, async: the async
	// item-signal), so a dropped empty→non-empty Set() is ALWAYS caught: the lone Dispatch never gets
	// processed → AwaitProgress fails.
	[Test]
	public void Dispatch_Wakes_An_Idle_Parked_Worker() {
		using var w = Create(4);
		w.Start();

		Thread.Sleep(150); // let the consumer drain and park on the item signal
		Assert.That(w.Dispatch(1), Is.True);
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 1);

		Thread.Sleep(150); // worker re-parks (queue drained, empty again)
		Assert.That(w.Dispatch(2), Is.True);
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 2);

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), 2);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1, 2 }));
	}

	// Forces the producer to block on the space event repeatedly (slow consumer, tiny buffer), exercising
	// the full→non-full conditional Set(). Every blocked Dispatch must be re-signaled; no hang.
	[Test]
	public async Task Blocking_Producer_Is_Always_Re_Signaled_When_Space_Frees() {
		// 1ms delay on every 10th item keeps the buffer full and the producer parking on _spaceEvt.
		using var w = Create(2, hook: i => { if (i % 10 == 0) Thread.Sleep(1); });
		w.Start();

		const int n = 2_000;
		await Task.Run(() => {
			for (var i = 0; i < n; i++) w.Dispatch(i);
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	// "Queue cleaned up on shutdown": Complete called while the buffer is FULL (consumer gated mid-process)
	// must still drain every committed item and resolve Completion within a bound — no item stranded.
	[Test]
	public void Complete_Drains_A_Full_Buffer() {
		var entered = new ManualResetEventSlim(false);
		var gate = new ManualResetEventSlim(false);
		using var w = Create(2, hook: i => { if (i == 0) { entered.Set(); gate.Wait(); } });
		w.Start();

		Assert.That(w.Dispatch(0), Is.True);
		Assert.That(entered.Wait(2000), Is.True,
			"consumer must pick up item 0 (head advances) before we fill the ring");
		// head==1 now; cap=2 ring holds items 1 and 2 → buffer full while the consumer is parked in the hook.
		Assert.That(w.Dispatch(1), Is.True);
		Assert.That(w.Dispatch(2), Is.True);

		Assert.That(w.TryComplete(), Is.True);
		gate.Set();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), 3);

		Assert.That(w.Processed, Is.EqualTo(new[] { 0, 1, 2 }));
	}

	[Test]
	public void Dispose_Is_Idempotent() {
		var w = Create(8);
		w.Start();
		w.Dispose();
		Assert.DoesNotThrow(() => w.Dispose());
	}

	[Test]
	public void Dispose_Without_Start_Cancels_Completion() {
		var w = Create(8);
		Assert.DoesNotThrow(() => w.Dispose());
		Assert.That(SpinWait.SpinUntil(() => w.Completion.IsCompleted, 2_000), Is.True, "must not stay pending");
		Assert.That(w.Completion.IsCanceled, Is.True);
	}

	[Test]
	public void Dispose_Makes_A_Blocked_Dispatch_Return_False() {
		for (var round = 0; round < 300; round++) {
			var w = Create(2); // never started: nothing else ever frees space, and Dispose waits for nobody
			w.Dispatch(1);
			w.Dispatch(2);
			var result = Task.Factory.StartNew(() => w.Dispatch(3), TaskCreationOptions.LongRunning);
			if (round % 10 == 0) Thread.Sleep(1); // parked in the kernel, not only spinning
			else Thread.SpinWait(round * 20);
			w.Dispose();
			Assert.That(result.Wait(5_000), Is.True);
			Assert.That(result.Result, Is.False);
		}
	}

	[Test]
	public void Dispose_With_A_Stuck_Handler_Faults_Completion() {
		using var entered = new ManualResetEventSlim();
		using var gate = new ManualResetEventSlim();
		var w = Create(8, _ => {
			entered.Set();
			gate.Wait();
		});
		w.Start();
		w.Dispatch(1);
		w.Dispatch(2);
		Assert.That(entered.Wait(5_000), Is.True);
		w.Dispose(); // gives up after a second

		Assert.That(w.Completion.IsFaulted, Is.True, "a worker that didn't exit must not look stopped");
		Assert.That(w.Completion.Exception!.InnerException, Is.InstanceOf<TimeoutException>());
		gate.Set(); // the worker exits now, without touching freed handles
		Assert.That(SpinWait.SpinUntil(() => {
			lock (w.CompletedWith) return w.CompletedWith.Count == 1;
		}, 5_000), Is.True);
		Assert.That(w.Errors, Is.Empty);
	}
}
