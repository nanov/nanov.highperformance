namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Linq;
using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

[TestFixture]
public class AsyncSpWorkerContractTests : DispatchWorkerContractTests {
	protected override IDispatchRecorder Create(int capacity, Action<int>? hook = null) =>
		new AsyncSpWorkerTests.Rec(capacity, hook: hook);
}

[TestFixture]
public class AsyncSpWorkerTests {
	[Test]
	public void TrulyAsync_ProcessAsync_Processes_In_Order() {
		// Async delay -> handler genuinely suspends; the ThreadPool loop resumes on the pool per item.
		using var w = new Rec(8, asyncDelay: TimeSpan.FromMilliseconds(30));
		w.Start();
		for (var i = 0; i < 10; i++) w.Dispatch(i);
		w.TryComplete();
		Assert.That(w.Completion.Wait(5000), Is.True);
		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, 10)));
	}

	[Test]
	public void Cancellation_Cancels_Completion() {
		using var w = new Rec(16, TimeSpan.FromMilliseconds(30));
		using var cts = new CancellationTokenSource();
		w.Start(cts.Token);
		for (var i = 0; i < 100; i++) w.Dispatch(i);

		Thread.Sleep(50);
		cts.Cancel();

		var agg = Assert.Throws<AggregateException>(() => w.Completion.Wait(2000));
		Assert.That(agg!.InnerException, Is.InstanceOf<OperationCanceledException>());

		Assert.That(w.CompletedWith, Has.Count.EqualTo(1));
		Assert.That(w.CompletedWith[0], Is.InstanceOf<OperationCanceledException>());
	}

	[Test]
	public async Task Dispatch_Blocks_When_Full() {
		using var w = new Rec(2, TimeSpan.FromMilliseconds(100));
		w.Start();
		w.Dispatch(1);
		w.Dispatch(2);
		w.Dispatch(3);

		var dispatchTask = Task.Run(() => w.Dispatch(4));
		Assert.That(dispatchTask.Wait(20), Is.False, "dispatch should block until space");
		Assert.That(await dispatchTask, Is.True);

		w.TryComplete();
		Assert.That(w.Completion.Wait(2000), Is.True);
	}

	// Like the contract's boundary-churn guard, but the handler completes asynchronously (Task.Yield) so every item goes through the
	// ThreadPool async resume per item (plus the async item-signal at empty points).
	[Test]
	public async Task Truly_Async_Boundary_Churn_Survives_The_Pool_Resume() {
		using var w = new Rec(2, yield: true);
		w.Start();

		const int n = 20_000;
		await Task.Run(() => {
			for (var i = 0; i < n; i++) w.Dispatch(i);
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), n);

		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, n)));
	}

	[Test]
	public void Pipeline_Propagates_Completion() {
		using var stageB = new Rec(8);
		stageB.Start();

		using var stageA = new PipelineStage(8, stageB);
		stageA.Start();

		for (var i = 0; i < 20; i++) stageA.Dispatch(i);
		stageA.TryComplete();

		Assert.That(stageA.Completion.Wait(2000), Is.True);
		Assert.That(stageB.Completion.Wait(2000), Is.True);
		Assert.That(stageB.Processed, Has.Count.EqualTo(20));
	}

	// Shared, observable state the struct handler writes through.
	private sealed class RecordingState {
		public readonly List<Exception?> CompletedWith = new();
		public readonly List<Exception> Errors = new();
		public readonly List<int> Processed = new();
	}

	private readonly struct RecordingHandler : IAsyncWorkerHandler<int> {
		private readonly RecordingState _state;
		private readonly TimeSpan _syncDelay;
		private readonly TimeSpan _asyncDelay;
		private readonly Action<int>? _hook;
		private readonly bool _yield;

		public RecordingHandler(RecordingState state, TimeSpan syncDelay, TimeSpan asyncDelay,
			Action<int>? hook, bool yield) {
			_state = state;
			_syncDelay = syncDelay;
			_asyncDelay = asyncDelay;
			_hook = hook;
			_yield = yield;
		}

		public async ValueTask HandleAsync(int item, CancellationToken cancellationToken) {
			_hook?.Invoke(item);
			if (_syncDelay > TimeSpan.Zero) Thread.Sleep(_syncDelay);
			if (_yield) await Task.Yield();
			if (_asyncDelay > TimeSpan.Zero) await Task.Delay(_asyncDelay, cancellationToken);
			lock (_state.Processed) _state.Processed.Add(item);
		}

		public void OnError(Exception error) {
			lock (_state.Errors) _state.Errors.Add(error);
		}

		public ValueTask OnCompletedAsync(Exception? error) {
			lock (_state.CompletedWith) _state.CompletedWith.Add(error);
			return default;
		}
	}

	internal sealed class Rec : IDispatchRecorder {
		private readonly AsyncSpWorker<int, RecordingHandler> _worker;
		private readonly RecordingState _state = new();

		public Rec(int capacity,
			TimeSpan syncDelay = default,
			TimeSpan asyncDelay = default,
			Action<int>? hook = null,
			bool yield = false) =>
			_worker = new AsyncSpWorker<int, RecordingHandler>(
				new RecordingHandler(_state, syncDelay, asyncDelay, hook, yield), capacity);

		public List<int> Processed => _state.Processed;
		public List<Exception?> CompletedWith => _state.CompletedWith;
		public List<Exception> Errors => _state.Errors;
		public Task Completion => _worker.Completion;

		public void Start(CancellationToken ct = default) => _worker.Start(ct);
		public bool Dispatch(int item) => _worker.Dispatch(item);
		public bool TryComplete(Exception? exception = null) => _worker.TryComplete(exception);
		public void Dispose() => _worker.Dispose();
	}

	private readonly struct PipelineHandler : IAsyncWorkerHandler<int> {
		private readonly Rec _downstream;

		public PipelineHandler(Rec downstream) => _downstream = downstream;

		public ValueTask HandleAsync(int item, CancellationToken cancellationToken) {
			_downstream.Dispatch(item);
			return default;
		}

		public void OnError(Exception error) { }

		public ValueTask OnCompletedAsync(Exception? error) {
			_downstream.TryComplete(error);
			return default;
		}
	}

	private sealed class PipelineStage : IDisposable {
		private readonly AsyncSpWorker<int, PipelineHandler> _worker;

		public PipelineStage(int capacity, Rec downstream) =>
			_worker = new AsyncSpWorker<int, PipelineHandler>(new PipelineHandler(downstream), capacity);

		public Task Completion => _worker.Completion;

		public void Start(CancellationToken ct = default) => _worker.Start(ct);
		public bool Dispatch(int item) => _worker.Dispatch(item);
		public bool TryComplete(Exception? exception = null) => _worker.TryComplete(exception);
		public void Dispose() => _worker.Dispose();
	}
}
