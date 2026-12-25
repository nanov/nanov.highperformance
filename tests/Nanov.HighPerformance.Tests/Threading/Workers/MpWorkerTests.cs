namespace Nanov.HighPerformance.Tests.Threading.Workers;

using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

[TestFixture]
public class MpWorkerContractTests : DispatchWorkerContractTests {
	protected override IDispatchRecorder Create(int capacity, Action<int>? hook = null) =>
		new MpWorkerTests.Rec(capacity, hook);
}

[TestFixture]
public class MpWorkerTests {
	[TestCase(2, 4)]
	[TestCase(4, 2)]
	[TestCase(8, 64)]
	public void Concurrent_Producers_Each_Keep_Their_Order(int producers, int capacity) {
		const int perProducer = 50_000;
		using var w = new Rec(capacity);
		w.Start();
		RunProducers(producers, w, p => {
			for (var i = 0; i < perProducer; i++)
				Assert.That(w.Dispatch(Encode(p, i)), Is.True);
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed),
			producers * perProducer);
		AssertPerProducerOrder(w.Processed, producers, perProducer);
	}

	[TestCase(2, 8, 3)]
	[TestCase(4, 16, 16)]
	[TestCase(4, 8, 20)] // batch larger than the ring: split into ring-sized runs
	public void Concurrent_Batches_Keep_Per_Producer_Order(int producers, int capacity, int batch) {
		const int perProducer = 30_000;
		using var w = new Rec(capacity);
		w.Start();
		RunProducers(producers, w, p => {
			var buffer = new int[batch];
			for (var i = 0; i < perProducer; i += batch) {
				var n = Math.Min(batch, perProducer - i);
				for (var j = 0; j < n; j++) buffer[j] = Encode(p, i + j);
				Assert.That(w.DispatchBatch(buffer.AsSpan(0, n)), Is.True);
			}
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed),
			producers * perProducer);
		AssertPerProducerOrder(w.Processed, producers, perProducer);
	}

	private sealed class BatchEnds {
		public int Count;
		public int Items;
		public readonly ManualResetEventSlim Gate = new(true);
	}

	private readonly struct BatchEndHandler : IWorkerHandler<int> {
		private readonly BatchEnds _ends;
		public BatchEndHandler(BatchEnds ends) => _ends = ends;
		public void Handle(int item) {
			_ends.Gate.Wait();
			Interlocked.Increment(ref _ends.Items);
		}

		public void OnBatchEnd() => Interlocked.Increment(ref _ends.Count);
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	// Each request must be answered by a batch end that starts after it, whether the worker is spinning,
	// on its way to the kernel wait, or in it.
	[Test]
	public void RequestBatchEnd_Always_Gets_A_Later_Batch_End() {
		var ends = new BatchEnds();
		using var w = new MpWorker<int, BatchEndHandler>(new(ends), 16);
		w.Start();
		for (var i = 0; i < 20_000; i++) {
			var before = Volatile.Read(ref ends.Count);
			w.RequestBatchEnd();
			WorkerTestUtil.AwaitProgressSpinning(() => Volatile.Read(ref ends.Count), before + 1);
			if (i % 100 == 0) Thread.Sleep(1);
			else Thread.SpinWait(i % 64 * 40);
		}

		Assert.That(ends.Items, Is.Zero);
		Assert.That(w.Dispatch(1), Is.True);
		w.TryComplete();
		Assert.That(w.Completion.Wait(5_000), Is.True);
		Assert.That(ends.Items, Is.EqualTo(1));
	}

	[Test]
	public void TryDispatch_Refuses_On_A_Full_Ring_And_After_Completion() {
		var ends = new BatchEnds();
		using var w = new MpWorker<int, BatchEndHandler>(new(ends), 4);
		for (var i = 0; i < 4; i++) Assert.That(w.TryDispatch(i), Is.True);
		Assert.That(w.TryDispatch(4), Is.False, "full");
		w.Start();
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref ends.Items), 4);
		Assert.That(SpinWait.SpinUntil(() => w.TryDispatch(4), 5_000), Is.True);
		w.TryComplete();
		Assert.That(w.TryDispatch(5), Is.False, "completed");
		Assert.That(w.Completion.Wait(5_000), Is.True);
		Assert.That(ends.Items, Is.EqualTo(5));
	}

	[Test]
	public void Dispose_Inside_A_Handler_Does_Not_Wait_For_Itself() {
		Rec w = null!;
		var took = TimeSpan.MaxValue;
		w = new Rec(8, _ => {
			var start = System.Diagnostics.Stopwatch.GetTimestamp();
			w.Dispose();
			took = System.Diagnostics.Stopwatch.GetElapsedTime(start);
		});
		w.Start();
		w.Dispatch(1);
		Assert.That(SpinWait.SpinUntil(() => w.Completion.IsCompleted, 5_000), Is.True);
		Assert.That(w.Completion.IsCanceled, Is.True);
		Assert.That(took, Is.LessThan(TimeSpan.FromMilliseconds(900)));
	}

	private sealed class Feedback {
		public MpWorker<int, FeedbackHandler> Worker = null!;
		public int BatchEnds;
		public volatile bool Stop;
	}

	private readonly struct FeedbackHandler : IWorkerHandler<int> {
		private readonly Feedback _f;
		public FeedbackHandler(Feedback f) => _f = f;

		public void Handle(int item) {
			if (!_f.Stop) _f.Worker.TryDispatch(item); // the ring never runs dry
		}

		public void OnBatchEnd() => Interlocked.Increment(ref _f.BatchEnds);
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	[Test]
	public void Batch_Ends_Come_Even_If_The_Ring_Never_Runs_Dry() {
		var f = new Feedback();
		using var w = new MpWorker<int, FeedbackHandler>(new(f), 1 << 20);
		f.Worker = w;
		for (var i = 0; i < 8; i++) w.Dispatch(i);
		w.Start();
		for (var i = 0; i < 100; i++) {
			var before = Volatile.Read(ref f.BatchEnds);
			w.RequestBatchEnd();
			WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref f.BatchEnds), before + 1);
		}

		var asked = Volatile.Read(ref f.BatchEnds);
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref f.BatchEnds), asked + 2); // after Capacity items, unasked
		f.Stop = true;
		w.TryComplete();
		Assert.That(w.Completion.Wait(5_000), Is.True);
	}

	[Test]
	public void Batch_Is_Contiguous() {
		using var w = new Rec(16);
		w.Start();
		RunProducers(4, w, p => {
			Span<int> batch = stackalloc int[8];
			for (var round = 0; round < 2_000; round++) {
				for (var j = 0; j < batch.Length; j++) batch[j] = Encode(p, round * 8 + j);
				w.DispatchBatch(batch);
			}
		});
		w.TryComplete();
		Assert.That(w.Completion.Wait(10_000), Is.True);
		var items = w.Processed;
		for (var i = 0; i < items.Count; i += 8)
		for (var j = 1; j < 8; j++)
			Assert.That(items[i + j], Is.EqualTo(items[i] + j), $"batch at {i} interleaved");
	}

	[Test]
	public void Dispatch_Racing_TryComplete_Is_Handled_Or_Refused() {
		for (var round = 0; round < 200; round++) {
			using var w = new Rec(4);
			w.Start();
			var accepted = new int[4];
			using var go = new ManualResetEventSlim();
			var threads = new Thread[4];
			for (var p = 0; p < threads.Length; p++) {
				var id = p;
				threads[p] = new Thread(() => {
					go.Wait();
					for (var i = 0; i < 1_000 && w.Dispatch(Encode(id, i)); i++) accepted[id]++;
				}) { IsBackground = true };
				threads[p].Start();
			}

			go.Set();
			Thread.SpinWait(round * 50);
			w.TryComplete();
			foreach (var t in threads) Assert.That(t.Join(10_000), Is.True, $"round {round}: producer stuck");
			Assert.That(w.Completion.Wait(5_000), Is.True);
			Assert.That(w.Processed, Has.Count.EqualTo(accepted.Sum()), $"round {round}");
		}
	}

	[Test]
	public void Producers_Parked_On_Full_Ring_Wake_On_Dispose() {
		using var gate = new ManualResetEventSlim();
		var w = new Rec(2, _ => gate.Wait());
		w.Start();
		var results = new bool[3];
		var threads = new Thread[3];
		for (var p = 0; p < threads.Length; p++) {
			var id = p;
			threads[p] = new Thread(() => {
				var ok = true;
				for (var i = 0; i < 10 && ok; i++) ok = w.Dispatch(i);
				results[id] = ok;
			}) { IsBackground = true };
			threads[p].Start();
		}

		Thread.Sleep(100); // the ring is full and the producers are parked
		w.Dispose();
		gate.Set();
		foreach (var t in threads) Assert.That(t.Join(5_000), Is.True);
		Assert.That(results, Has.All.False);
	}

	[TestCase(6, 8)]
	[TestCase(5, 2)]
	[TestCase(4, 64)]
	public void Mixed_Single_And_Batch_Producers_Keep_Order_Across_Many_Laps(int producers, int capacity) {
		// Claims of every length from 1 to past the capacity, so they start at every slot, wrap the array
		// end, and split into ring-sized runs, for thousands of laps.
		const int perProducer = 40_000;
		using var w = new Rec(capacity);
		w.Start();
		RunProducers(producers, w, p => {
			var random = new Random(p * 7919 + capacity);
			var buffer = new int[capacity + 5];
			for (var i = 0; i < perProducer;) {
				var n = Math.Min(random.Next(1, buffer.Length + 1), perProducer - i);
				if (n == 1 && random.Next(2) == 0) {
					Assert.That(w.Dispatch(Encode(p, i)), Is.True);
				} else {
					for (var j = 0; j < n; j++) buffer[j] = Encode(p, i + j);
					Assert.That(w.DispatchBatch(buffer.AsSpan(0, n)), Is.True);
				}

				i += n;
			}
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed),
			producers * perProducer);
		AssertPerProducerOrder(w.Processed, producers, perProducer);
	}

	[Test]
	public void Batch_That_Wraps_The_Ring_End_Arrives_In_Order() {
		using var w = new Rec(16);
		w.Start();
		var next = 0;
		RunProducers(1, w, _ => {
			var buffer = new int[7]; // 7 does not divide 16: every third claim straddles the array end
			for (var round = 0; round < 5_000; round++) {
				for (var j = 0; j < buffer.Length; j++) buffer[j] = next++;
				Assert.That(w.DispatchBatch(buffer), Is.True);
			}
		});

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed), next);
		Assert.That(w.Processed, Is.EqualTo(Enumerable.Range(0, next)));
	}

	[Test]
	public void Reference_Items_Round_Trip_Through_Batches_And_Singles() {
		var seen = new List<string>();
		using var w = new MpWorker<string, StringHandler>(new StringHandler(seen), 8);
		w.Start();
		var expected = new List<string>();
		var producer = new Thread(() => {
			var batch = new string[5];
			for (var i = 0; i < 2_000; i += 6) {
				for (var j = 0; j < batch.Length; j++) batch[j] = (i + j).ToString();
				var single = (i + 5).ToString();
				expected.AddRange(batch);
				expected.Add(single);
				if (!w.DispatchBatch(batch) || !w.Dispatch(single)) return;
			}
		}) { IsBackground = true };
		producer.Start();
		Assert.That(producer.Join(10_000), Is.True, "producer stuck");
		Assert.That(expected, Has.Count.EqualTo(2_004));
		w.TryComplete();
		Assert.That(w.Completion.Wait(10_000), Is.True);
		Assert.That(seen, Is.EqualTo(expected));
	}

	[Test]
	public void Batch_Racing_TryComplete_Is_Handled_Whole_Or_Refused() {
		const int batch = 3; // fits the ring, so one claim: all of it or none of it
		for (var round = 0; round < 200; round++) {
			using var w = new Rec(4);
			w.Start();
			var accepted = new int[4];
			using var go = new ManualResetEventSlim();
			var threads = new Thread[4];
			for (var p = 0; p < threads.Length; p++) {
				var id = p;
				threads[p] = new Thread(() => {
					var buffer = new int[batch];
					go.Wait();
					for (var i = 0; i < 1_000; i++) {
						for (var j = 0; j < batch; j++) buffer[j] = Encode(id, i * batch + j);
						if (!w.DispatchBatch(buffer)) break;
						accepted[id]++;
					}
				}) { IsBackground = true };
				threads[p].Start();
			}

			go.Set();
			Thread.SpinWait(round * 50);
			w.TryComplete();
			foreach (var t in threads) Assert.That(t.Join(10_000), Is.True, $"round {round}: producer stuck");
			Assert.That(w.Completion.Wait(5_000), Is.True);
			Assert.That(w.Processed, Has.Count.EqualTo(accepted.Sum() * batch), $"round {round}");
			AssertPerProducerOrder(w.Processed, accepted.Select(a => a * batch).ToArray());
			Assert.That(w.Dispatch(1), Is.False);
		}
	}

	[Test]
	public void Concurrent_TryComplete_Has_One_Winner() {
		for (var round = 0; round < 200; round++) {
			using var w = new Rec(4);
			w.Start();
			var wins = 0;
			RunProducers(4, w, _ => {
				if (w.TryComplete()) Interlocked.Increment(ref wins);
			});
			Assert.That(wins, Is.EqualTo(1));
			Assert.That(w.Completion.Wait(5_000), Is.True);
		}
	}

	[Test]
	public void Producers_Parked_For_Different_Amounts_Of_Space_All_Wake() {
		// A slow consumer keeps the ring full long enough for the producers to leave their spin phase and
		// park, each waiting for a different amount of space (claims of 1, 2, 3 and 4 slots on a ring of 4).
		const int perProducer = 240;
		using var w = new Rec(4, item => {
			if ((item & 7) == 0) Thread.Sleep(1);
		});
		w.Start();
		RunProducers(4, w, p => {
			var buffer = new int[p + 1];
			for (var i = 0; i < perProducer; i += buffer.Length) {
				for (var j = 0; j < buffer.Length; j++) buffer[j] = Encode(p, i + j);
				Assert.That(w.DispatchBatch(buffer), Is.True);
			}
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed),
			4 * perProducer);
		AssertPerProducerOrder(w.Processed, 4, perProducer);
	}

	[Test]
	public void Consumer_Park_Churn_Loses_No_Wakeup() {
		// Producers pause between sends so the consumer keeps running dry and parking; every send must
		// wake it. A lost wakeup leaves an item unhandled while its producer waits here for it.
		const int perProducer = 300;
		using var w = new Rec(8);
		w.Start();
		var sent = 0;
		RunProducers(3, w, p => {
			for (var i = 0; i < perProducer; i++) {
				if ((i & 1) == 0) Assert.That(w.Dispatch(Encode(p, i)), Is.True);
				else Assert.That(w.DispatchBatch([Encode(p, i)]), Is.True);
				var target = Interlocked.Increment(ref sent);
				if (i % 3 == p) WorkerTestUtil.AwaitProgress(() => WorkerTestUtil.CountOf(w.Processed), target);
				if (i % 10 == 0) Thread.Sleep(1);
			}
		});
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => WorkerTestUtil.CountOf(w.Processed),
			3 * perProducer);
		AssertPerProducerOrder(w.Processed, 3, perProducer);
	}

	[Test]
	public void Dispose_Mid_Stream_Stops_Producers_And_Worker() {
		for (var round = 0; round < 20; round++) {
			var w = new Rec(8);
			w.Start();
			var threads = new Thread[4];
			for (var p = 0; p < threads.Length; p++) {
				var id = p;
				threads[p] = new Thread(() => {
					var buffer = new int[5];
					for (var i = 0;; i++)
						if (!((i & 1) == 0 ? w.Dispatch(Encode(id, 0)) : w.DispatchBatch(buffer)))
							return;
				}) { IsBackground = true };
				threads[p].Start();
			}

			Thread.Sleep(5);
			w.Dispose();
			foreach (var t in threads) Assert.That(t.Join(5_000), Is.True, $"round {round}: producer stuck");
			Assert.That(w.Completion.ContinueWith(static _ => { }).Wait(5_000), Is.True, $"round {round}: worker stuck");
			Assert.That(w.Completion.IsCanceled, Is.True, "Dispose is a hard stop");
		}
	}

	[Test]
	public void OnBatchEnd_Runs_Once_The_Worker_Runs_Dry() {
		using var w = new Rec(8);
		w.Start();
		for (var i = 1; i <= 20; i++) {
			Assert.That(w.Dispatch(i), Is.True);
			WorkerTestUtil.AwaitProgress(() => w.BatchEnds, i); // one per run: each item is its own run here
		}

		w.TryComplete();
		Assert.That(w.Completion.Wait(5_000), Is.True);
		Assert.That(w.BatchEnds, Is.EqualTo(20));
	}

	private static int Encode(int producer, int index) => producer << 24 | index;

	// Runs body on each producer thread. A producer can park on a full ring, so a lost wakeup would hang
	// the join: fail instead once the handled count stops moving while producers are still running.
	private static void RunProducers(int producers, Rec worker, Action<int> body) {
		var errors = new List<Exception>();
		using var go = new ManualResetEventSlim();
		var threads = new Thread[producers];
		for (var p = 0; p < producers; p++) {
			var id = p;
			threads[p] = new Thread(() => {
				go.Wait();
				try {
					body(id);
				}
				catch (Exception ex) {
					lock (errors) errors.Add(ex);
				}
			}) { IsBackground = true };
			threads[p].Start();
		}

		go.Set();
		var last = -1;
		var sinceProgress = System.Diagnostics.Stopwatch.StartNew();
		foreach (var t in threads)
			while (!t.Join(50)) {
				var current = WorkerTestUtil.CountOf(worker.Processed);
				if (current != last) {
					last = current;
					sinceProgress.Restart();
				} else if (sinceProgress.Elapsed > TimeSpan.FromSeconds(5)) {
					Assert.Fail($"producers stalled with {current} handled: likely a lost wakeup");
				}
			}

		lock (errors) Assert.That(errors, Is.Empty);
	}

	private static void AssertPerProducerOrder(List<int> items, int producers, int perProducer) {
		var expected = new int[producers];
		Array.Fill(expected, perProducer);
		AssertPerProducerOrder(items, expected);
	}

	private static void AssertPerProducerOrder(List<int> items, int[] perProducer) {
		Assert.That(items, Has.Count.EqualTo(perProducer.Sum()));
		var next = new int[perProducer.Length];
		foreach (var item in items) {
			var p = item >> 24;
			if ((item & 0xFFFFFF) != next[p]) Assert.Fail($"producer {p} out of order at {next[p]}");
			next[p]++;
		}

		Assert.That(next, Is.EqualTo(perProducer));
	}

	internal sealed class Rec : IDispatchRecorder {
		private readonly MpWorker<int, Handler> _worker;
		private readonly State _state = new();

		public Rec(int capacity, Action<int>? hook = null) =>
			_worker = new MpWorker<int, Handler>(new Handler(_state, hook), capacity);

		public List<int> Processed => _state.Processed;
		public List<Exception?> CompletedWith => _state.CompletedWith;
		public List<Exception> Errors => _state.Errors;
		public Task Completion => _worker.Completion;
		public int BatchEnds => Volatile.Read(ref _state.BatchEnds);

		public void Start(CancellationToken ct = default) => _worker.Start(ct);
		public bool Dispatch(int item) => _worker.Dispatch(item);
		public bool DispatchBatch(ReadOnlySpan<int> items) => _worker.DispatchBatch(items);
		public bool TryComplete(Exception? exception = null) => _worker.TryComplete(exception);
		public void Dispose() => _worker.Dispose();
	}

	private sealed class State {
		public readonly List<Exception?> CompletedWith = new();
		public readonly List<Exception> Errors = new();
		public readonly List<int> Processed = new();
		public int BatchEnds;
	}

	private readonly struct StringHandler : IWorkerHandler<string> {
		private readonly List<string> _seen;
		public StringHandler(List<string> seen) => _seen = seen;
		public void Handle(string item) => _seen.Add(item);
		public void OnBatchEnd() { }
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	private readonly struct Handler : IWorkerHandler<int> {
		private readonly State _state;
		private readonly Action<int>? _hook;

		public Handler(State state, Action<int>? hook) {
			_state = state;
			_hook = hook;
		}

		public void Handle(int item) {
			_hook?.Invoke(item);
			lock (_state.Processed) _state.Processed.Add(item);
		}

		public void OnBatchEnd() => Interlocked.Increment(ref _state.BatchEnds);

		public void OnError(Exception error) {
			lock (_state.Errors) _state.Errors.Add(error);
		}

		public void OnCompleted(Exception? error) {
			lock (_state.CompletedWith) _state.CompletedWith.Add(error);
		}
	}
}
