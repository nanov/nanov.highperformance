namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Linq;
using NUnit.Framework;

/// <summary>Recording harness over a keyed worker (<c>ConflationSpWorker</c> / <c>CoalescingSpWorker</c>).</summary>
public interface IKeyedRecorder : IDisposable {
	/// <summary>Snapshot of delivered (key, value) pairs; one entry per key for a coalescing worker (its running total).</summary>
	List<(int Key, long Value)> Delivered { get; }
	List<Exception> Errors { get; }
	List<Exception?> CompletedWith { get; }
	Task Completion { get; }

	void Start(CancellationToken ct = default);
	bool Dispatch(int key, int value);
	bool TryComplete(Exception? exception = null);
}

/// <summary>
///   Contract shared by the keyed workers. One concrete fixture per worker supplies the recording harness;
///   worker-specific tests (conflation vs. coalescing semantics) stay in that worker's own fixture.
/// </summary>
public abstract class KeyedWorkerContractTests {
	/// <summary><paramref name="hook" /> runs synchronously with the key at the start of each Handle.</summary>
	protected abstract IKeyedRecorder Create(int capacity, Action<int>? hook = null);

	[Test]
	public void TryComplete_Drains_And_Completes_Normally() {
		using var w = Create(16);
		w.Start();
		for (var i = 0; i < 40; i++) w.Dispatch(i, 1);
		Assert.That(w.TryComplete(), Is.True);
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => w.Delivered.Count, 40);
		Assert.That(w.Delivered, Is.EquivalentTo(Enumerable.Range(0, 40).Select(i => (i, 1L))));
		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.Null);
	}

	[Test]
	public void Dispatch_After_Complete_Returns_False() {
		using var w = Create(8);
		w.Start();
		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
		Assert.That(w.Dispatch(1, 1), Is.False);
	}

	[Test]
	public void Handler_Exception_Is_Reported_To_OnError_And_Worker_Continues() {
		using var w = Create(8, hook: k => {
			if (k == 2) throw new InvalidOperationException("handler failed");
		});
		w.Start();
		for (var i = 0; i < 5; i++) w.Dispatch(i, 1);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => w.Delivered.Count, 4);
		Assert.That(w.Delivered.Select(d => d.Key), Is.SupersetOf(new[] { 0, 1, 3, 4 }));
		Assert.That(w.Errors, Has.Count.EqualTo(1));
		Assert.That(w.Errors[0], Is.InstanceOf<InvalidOperationException>());
	}

	[Test]
	public void Cancellation_Stops_And_Completion_Is_Cancelled() {
		// The handler holds the first key until after the cancel, so the keys queued behind it must be dropped.
		using var entered = new ManualResetEventSlim(false);
		using var gate = new ManualResetEventSlim(false);
		using var w = Create(16, hook: k => {
			if (k != 0) return;
			entered.Set();
			gate.Wait();
		});
		using var cts = new CancellationTokenSource();
		w.Start(cts.Token);
		try {
			for (var i = 0; i < 10; i++) w.Dispatch(i, 1);
			Assert.That(entered.Wait(2000), Is.True);
			cts.Cancel();
		} finally {
			gate.Set();
		}

		var agg = Assert.Throws<AggregateException>(() => w.Completion.Wait(2000));
		Assert.That(agg!.InnerException, Is.InstanceOf<OperationCanceledException>());
		Assert.That(w.Delivered, Is.EqualTo(new[] { (0, 1L) }), "the keys queued behind the held one are dropped");
		Assert.That(w.CompletedWith[0], Is.InstanceOf<OperationCanceledException>());
	}

	[Test]
	public void Dispose_Is_Idempotent() {
		var w = Create(8);
		w.Start();
		w.Dispose();
		Assert.DoesNotThrow(() => w.Dispose());
	}
}
