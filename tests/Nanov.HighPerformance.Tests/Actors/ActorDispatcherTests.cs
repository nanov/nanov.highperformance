namespace Nanov.HighPerformance.Tests.Actors;

using System.Collections.Concurrent;
using Nanov.HighPerformance.Actors;
using Nanov.HighPerformance.Tests.Threading.Workers;
using NUnit.Framework;

[TestFixture]
public class ActorDispatcherTests {
	private sealed class Recorder {
		public readonly ConcurrentDictionary<(int Key, int Producer), long> LastSeq = new();
		public readonly ConcurrentDictionary<int, int> Active = new();
		public readonly ConcurrentDictionary<int, long> Saved = new();
		public readonly ConcurrentDictionary<int, long> Unloaded = new();
		public int Overlaps;
		public int OrderViolations;
		public long Handled;
		public int SleepMs;
	}

	private readonly record struct Msg(int Producer, long Seq);

	private struct Count {
		public long Total;
	}

	private readonly struct OrderActor : IActor<int, Msg, Count> {
		private readonly Recorder _rec;

		public OrderActor(Recorder rec) => _rec = rec;

		public void Load(int key, out Count state) => state = new();
		public void Save(int key, in Count state) => _rec.Saved[key] = state.Total;
		public void Unload(int key, ref Count state) => _rec.Unloaded[key] = state.Total;

		public void Receive(int key, ref Count state, in Msg msg) {
			if (_rec.SleepMs > 0) Thread.Sleep(_rec.SleepMs);
			// Single writer: two workers inside one actor at once is an overlap.
			if (_rec.Active.AddOrUpdate(key, 1, static (_, n) => n + 1) != 1) Interlocked.Increment(ref _rec.Overlaps);
			var last = _rec.LastSeq.GetValueOrDefault((key, msg.Producer), -1);
			if (msg.Seq <= last) Interlocked.Increment(ref _rec.OrderViolations);
			_rec.LastSeq[(key, msg.Producer)] = msg.Seq;
			state.Total++;
			_rec.Active.AddOrUpdate(key, 0, static (_, n) => n - 1);
			Interlocked.Increment(ref _rec.Handled);
		}

		public void OnError(int key, Exception error) { }
	}

	private static ActorDispatcher<int, Msg, Count, OrderActor> NewDispatcher(Recorder rec, int ring = 64) =>
		new(new BalancedActorHost<int, Msg, Count, OrderActor>(new(rec), workerCount: 4, capacity: 16), ring);

	[TestCase(false)]
	[TestCase(true)]
	public void Producers_Sharing_Keys_Keep_Per_Producer_Order_And_A_Single_Writer(bool batched) {
		const int producers = 4, perProducer = 20_000, keys = 50;
		var rec = new Recorder();
		using var d = NewDispatcher(rec);
		d.Start();
		RunProducers(producers, p => {
			var batch = new ActorMessage<int, Msg>[32];
			var n = 0;
			for (var i = 0; i < perProducer; i++) {
				var msg = new Msg(p, i);
				if (!batched) {
					Assert.That(d.Tell(i % keys, msg), Is.True);
					continue;
				}

				batch[n++] = new(i % keys, msg);
				if (n == batch.Length || i == perProducer - 1) {
					Assert.That(d.TellBatch(batch.AsSpan(0, n)), Is.True);
					n = 0;
				}
			}
		});

		Assert.That(d.TryComplete(), Is.True);
		Assert.That(d.Completion.Wait(30_000), Is.True);
		Assert.That(Interlocked.Read(ref rec.Handled), Is.EqualTo(producers * perProducer));
		Assert.That(rec.Overlaps, Is.Zero);
		Assert.That(rec.OrderViolations, Is.Zero);
		Assert.That(rec.Unloaded.Values.Sum(), Is.EqualTo(producers * perProducer), "complete unloads every actor");
	}

	[Test]
	public void Save_Reflects_The_Producers_Earlier_Messages() {
		var rec = new Recorder();
		using var d = NewDispatcher(rec);
		d.Start();
		for (var i = 0; i < 100; i++) d.Tell(7, new Msg(0, i));
		d.Save(7);
		d.TryComplete();
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Saved[7], Is.EqualTo(100));
	}

	[Test]
	public void Tell_Racing_TryComplete_Is_Delivered_Or_Refused() {
		for (var round = 0; round < 50; round++) {
			var rec = new Recorder();
			using var d = NewDispatcher(rec, ring: 8);
			d.Start();
			var accepted = new long[3];
			using var go = new ManualResetEventSlim();
			var threads = new Thread[3];
			for (var p = 0; p < threads.Length; p++) {
				var id = p;
				threads[p] = new Thread(() => {
					go.Wait();
					for (var i = 0; i < 2_000 && d.Tell(i % 16, new Msg(id, i)); i++) accepted[id]++;
				}) { IsBackground = true };
				threads[p].Start();
			}

			go.Set();
			Thread.SpinWait(round * 200);
			d.TryComplete();
			foreach (var t in threads) Assert.That(t.Join(10_000), Is.True);
			Assert.That(d.Completion.Wait(10_000), Is.True);
			Assert.That(Interlocked.Read(ref rec.Handled), Is.EqualTo(accepted.Sum()), $"round {round}");
		}
	}

	[Test]
	public void Dispose_Without_Start_Cancels_Completion() {
		var d = NewDispatcher(new());
		d.Dispose();
		Assert.That(SpinWait.SpinUntil(() => d.Completion.IsCompleted, 2_000), Is.True);
		Assert.That(d.Completion.IsCanceled, Is.True);
	}

	[Test]
	public void Dispose_Is_A_Hard_Stop_Without_Unload() {
		var rec = new Recorder();
		var d = NewDispatcher(rec);
		d.Start();
		for (var i = 0; i < 100; i++) d.Tell(i % 10, new Msg(0, i));
		WorkerTestUtil.AwaitProgress(() => (int)Interlocked.Read(ref rec.Handled), 100);
		d.Dispose();
		Assert.That(d.Completion.ContinueWith(static _ => { }).Wait(5_000), Is.True);
		Thread.Sleep(50); // an Unload running late on a worker thread would show up here
		Assert.That(rec.Unloaded, Is.Empty);
	}

	[Test]
	public void Dispose_With_The_Dispatcher_Parked_On_A_Full_Mailbox_Is_Prompt() {
		var rec = new Recorder { SleepMs = 200 };
		var d = NewDispatcher(rec);
		d.Start();
		// One key stays on one worker: that worker's 16-slot mailbox fills and the dispatcher thread parks on it. At 200 ms a
		// message, the worker frees space (every 8) only after the inbox's 1 s join would have timed out.
		var producer = new Thread(() => {
			for (var i = 0; i < 1_000 && d.Tell(0, new Msg(0, i)); i++) { }
		}) { IsBackground = true };
		producer.Start();
		WorkerTestUtil.AwaitProgress(() => (int)Interlocked.Read(ref rec.Handled), 1);
		var sw = System.Diagnostics.Stopwatch.StartNew();
		d.Dispose();
		sw.Stop();
		Assert.That(producer.Join(5_000), Is.True, "a producer blocked on the inbox is released");
		// Before the fix the inbox waited out its 1 s join for a dispatcher thread nothing had woken.
		Assert.That(sw.ElapsedMilliseconds, Is.LessThan(800));
	}

	[Test]
	public void Cancelling_The_Callers_Token_Cancels_Completion_With_That_Token() {
		var rec = new Recorder();
		using var cts = new CancellationTokenSource();
		using var d = NewDispatcher(rec);
		d.Start(cts.Token);
		d.Tell(1, new Msg(0, 0));
		cts.Cancel();
		var error = Assert.CatchAsync<OperationCanceledException>(async () => await d.Completion);
		Assert.That(error!.CancellationToken, Is.EqualTo(cts.Token));
	}

	[Test]
	public void A_Second_Start_Throws() {
		using var d = NewDispatcher(new());
		d.Start();
		Assert.Throws<InvalidOperationException>(() => d.Start());
	}

	[Test]
	public void Start_After_Dispose_Throws_ObjectDisposed() {
		var d = NewDispatcher(new());
		d.Start();
		d.Dispose();
		Assert.Throws<ObjectDisposedException>(() => d.Start());
		Assert.DoesNotThrow(d.Dispose);
	}

	[Test]
	public void Dispose_Cancels_Completion_Without_The_Callers_Token() {
		using var cts = new CancellationTokenSource();
		var d = NewDispatcher(new());
		d.Start(cts.Token);
		d.Dispose();
		var error = Assert.CatchAsync<OperationCanceledException>(async () => await d.Completion);
		Assert.That(error!.CancellationToken, Is.Not.EqualTo(cts.Token));
	}

	private static void RunProducers(int producers, Action<int> body) {
		var errors = new ConcurrentQueue<Exception>();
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
					errors.Enqueue(ex);
				}
			}) { IsBackground = true };
			threads[p].Start();
		}

		go.Set();
		foreach (var t in threads) Assert.That(t.Join(60_000), Is.True, "producer stalled");
		Assert.That(errors, Is.Empty);
	}
}
