namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Linq;
using System.Runtime.CompilerServices;
using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

/// <summary>Common surface of the Publish-style workers (<c>ValueSpWorker</c> / <c>AsyncValueSpWorker</c>).</summary>
public interface IPublishWorker<T> : IDisposable where T : struct {
	Task Completion { get; }

	void Start(CancellationToken ct = default);
	PublishScope<T> Publish();
	bool TryComplete(Exception? exception = null);
}

/// <summary>Recording harness over a Publish-style worker of <see cref="int" />.</summary>
public interface IPublishRecorder : IPublishWorker<int> {
	List<int> Processed { get; }
}

/// <summary>
///   Contract shared by every Publish-style worker. One concrete fixture per worker supplies the
///   worker-specific handlers through the factory methods; worker-specific tests stay in that worker's
///   own fixture.
/// </summary>
public abstract class PublishWorkerContractTests {
	/// <summary>The worker's recording harness with its default configuration.</summary>
	protected abstract IPublishRecorder Create(int capacity);

	/// <summary>Worker whose handler records every <c>Clear</c> into <paramref name="probe" />.</summary>
	protected abstract IPublishWorker<Boxed> CreateClearProbeWorker(ClearProbe probe);

	/// <summary>Worker whose handler nulls <see cref="Boxed.Ref" /> in <c>Clear</c>.</summary>
	protected abstract IPublishWorker<Boxed> CreateRefClearingWorker();

	/// <summary>
	///   Worker with a mutable struct handler that counts Handle and Clear calls in its own fields and writes
	///   the totals to <paramref name="sink" /> (<c>[0]</c> handle, <c>[1]</c> clear) on completion.
	/// </summary>
	protected abstract IPublishWorker<int> CreateStatefulWorker(int[] sink);

	[Test]
	public void Publish_After_Complete_Returns_Closed_Scope() {
		using var w = Create(4);
		w.Start();
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);

		using var scope = w.Publish();
		Assert.That(scope.IsOpen, Is.False);
		// A ref struct scope can't be captured in a lambda, so we can't use
		// Assert.Throws here — catch manually.
		var threw = false;
		try {
			_ = scope.Event();
		}
		catch (InvalidOperationException) {
			threw = true;
		}

		Assert.That(threw, Is.True);
	}

	// Regression guard for the edge-triggered ring signaling (see the SpRingCore SIGNALING INVARIANT).
	// Tiny capacity maximizes empty↔non-empty / full↔non-full transitions over many iterations; a dropped
	// wakeup surfaces as a timeout (stall watchdog fires), not a wrong value.
	[TestCase(1)]
	[TestCase(2)]
	public async Task Edge_Triggered_Signaling_Survives_Boundary_Churn(int capacity) {
		using var w = Create(capacity);
		w.Start();

		const int n = 50_000;
		await Task.Run(() => {
			for (var i = 0; i < n; i++) {
				using var scope = w.Publish();
				scope.Event() = i;
			}
		});
		w.TryComplete();
		// Stall watchdog: a dropped wakeup plateaus Processed and fails fast, never hangs the run.
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	// Deterministic lost-wakeup guard for the item signal — reliably parks the consumer first (sync:
	// _itemEvt, async: WaitForItemAsync), unlike the churn test, so a dropped empty→non-empty Set() in
	// PublishScope.Dispose is always caught.
	[Test]
	public void Publish_Wakes_An_Idle_Parked_Worker() {
		using var w = Create(4);
		w.Start();

		Thread.Sleep(150); // let the consumer drain and park on the item signal
		using (var s = w.Publish()) s.Event() = 1;
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 1);

		Thread.Sleep(150); // worker re-parks (queue drained, empty again)
		using (var s = w.Publish()) s.Event() = 2;
		WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), 2);

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), 2);
		Assert.That(w.Processed, Is.EqualTo(new[] { 1, 2 }));
	}

	// A ref-containing struct T must still have its slot cleared on Release (HandleScope.Release clears
	// when IsReferenceOrContainsReferences<T>), so a drained item is collectable and the ring doesn't pin
	// it. The int-based tests only cover the skip-clear (blittable) side; this covers the clear side.
	[Test]
	public void Ref_Containing_Struct_Slots_Are_Cleared_After_Drain() {
		var w = CreateRefClearingWorker();
		w.Start();

		var weak = PublishTransient(w);
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);

		GC.Collect();
		GC.WaitForPendingFinalizers();
		GC.Collect();

		Assert.That(weak.TryGetTarget(out _), Is.False,
			"released slot must be cleared so the boxed reference is collectable");
		GC.KeepAlive(w); // keep the buffer alive: proves the SLOT was cleared, not just the buffer freed
		w.Dispose();
	}

	// Object created + published in a non-inlined frame so the only strong reference is the ring slot.
	[MethodImpl(MethodImplOptions.NoInlining)]
	private static WeakReference<object> PublishTransient(IPublishWorker<Boxed> w) {
		var obj = new object();
		var weak = new WeakReference<object>(obj);
		using (var s = w.Publish()) s.Event() = new Boxed { Ref = obj };
		return weak;
	}

	// The handler's Clear(ref T) runs once per slot at the moment of release — on BOTH the early-release
	// path (handler frees the slot mid-Handle for a long task) and the loop's auto-release safety net —
	// and it sees a live reference (proving it, not a library `= default`, does the clearing).
	[TestCase(true, TestName = "Clear_Runs_On_Early_Release")]
	[TestCase(false, TestName = "Clear_Runs_On_Auto_Release")]
	public void Clear_Runs_On_Slot_Release(bool releaseEarly) {
		var probe = new ClearProbe { ReleaseEarly = releaseEarly };
		using var w = CreateClearProbeWorker(probe);
		w.Start();

		const int n = 5;
		for (var i = 0; i < n; i++)
			using (var s = w.Publish())
				s.Event() = new Boxed { Ref = new object() };

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);

		Assert.That(probe.ClearCount, Is.EqualTo(n), "Clear must run once per released slot");
		Assert.That(probe.SawAlreadyCleared, Is.False,
			"Clear must see the live reference — it (not a library default-write) clears the slot");
	}

	// The worker dispatches through its _handler FIELD, never a per-call copy — so a mutable (non-readonly)
	// struct handler can keep state in its own value-type fields. The handler accumulates counters across
	// every Handle and Clear, and OnCompleted (the SAME instance) observes the full totals. If the handler
	// were copied per call, the counters would never exceed 0/1.
	[Test]
	public void Handler_Struct_Value_State_Persists_Across_Calls() {
		var sink = new int[2];
		using var w = CreateStatefulWorker(sink);
		w.Start();

		const int n = 7;
		for (var i = 0; i < n; i++)
			using (var s = w.Publish())
				s.Event() = i;

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);

		Assert.That(sink[0], Is.EqualTo(n),
			"Handle's value-type counter must accumulate — calls go through the _handler field, not a copy");
		Assert.That(sink[1], Is.EqualTo(n),
			"Clear runs once per item on the same handler instance");
	}

	public struct Boxed {
		public object? Ref;
	}

	public sealed class ClearProbe {
		public int ClearCount;
		public bool ReleaseEarly;
		public bool SawAlreadyCleared;
	}
}
