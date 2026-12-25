namespace Nanov.HighPerformance.Tests.Actors;

using System.Collections.Concurrent;
using Nanov.HighPerformance.Actors;
using Nanov.HighPerformance.Tests.Threading.Workers;
using NUnit.Framework;

// ActorDispatcher while one worker is held inside an actor's Receive: everything else goes on, only
// senders to the held actor wait, and nothing is lost or reordered.
[TestFixture]
public class StuckWorkerTests {
	private const int Workers = 4;
	private const int Capacity = 16;
	private const int StuckKey = 0;

	private sealed class Recorder {
		public readonly ManualResetEventSlim Gate = new(true);
		public readonly ConcurrentDictionary<(int Key, int Producer), long> LastSeq = new();
		public readonly ConcurrentDictionary<int, int> Active = new();
		public readonly ConcurrentDictionary<int, long> Received = new(); // sum of counts, per key
		public int GateKey = StuckKey;
		public int Held;
		public int Overlaps;
		public int OrderViolations;
		public long Handled;
		public int Unloaded;
	}

	// Declared after the dispatcher, so disposed first: a failed assertion must not leave a worker held,
	// or the dispatcher's Dispose would hang on it.
	private sealed class OpenGate(Recorder rec) : IDisposable {
		public void Dispose() => rec.Gate.Set();
	}

	private readonly record struct Msg(int Producer, long Seq, long Count = 1);

	private static void Receive(Recorder rec, int key, in Msg msg) {
		if (rec.Active.AddOrUpdate(key, 1, static (_, n) => n + 1) != 1) Interlocked.Increment(ref rec.Overlaps);
		if (key == Volatile.Read(ref rec.GateKey) && !rec.Gate.IsSet) {
			Interlocked.Increment(ref rec.Held);
			rec.Gate.Wait();
			Interlocked.Decrement(ref rec.Held);
		}

		if (msg.Seq <= rec.LastSeq.GetValueOrDefault((key, msg.Producer), -1)) Interlocked.Increment(ref rec.OrderViolations);
		rec.LastSeq[(key, msg.Producer)] = msg.Seq;
		rec.Received.AddOrUpdate(key, static (_, c) => c, static (_, sum, c) => sum + c, msg.Count);
		rec.Active.AddOrUpdate(key, 0, static (_, n) => n - 1);
		Interlocked.Increment(ref rec.Handled);
	}

	private readonly struct FifoActor : IActor<int, Msg, long> {
		private readonly Recorder _rec;

		public FifoActor(Recorder rec) => _rec = rec;

		public void Load(int key, out long state) => state = 0;
		public void Save(int key, in long state) { }
		public void Unload(int key, ref long state) => Interlocked.Increment(ref _rec.Unloaded);
		public void Receive(int key, ref long state, in Msg msg) => StuckWorkerTests.Receive(_rec, key, in msg);
		public void OnError(int key, Exception error) { }
	}

	private readonly struct SummingActor : IActor<int, Msg, long> {
		private readonly Recorder _rec;

		public SummingActor(Recorder rec) => _rec = rec;

		public static bool Merges => true;

		public static bool TryMerge(int key, ref Msg pending, in Msg next) {
			pending = next with { Count = pending.Count + next.Count };
			return true;
		}

		public void Load(int key, out long state) => state = 0;
		public void Save(int key, in long state) { }
		public void Unload(int key, ref long state) => Interlocked.Increment(ref _rec.Unloaded);
		public void Receive(int key, ref long state, in Msg msg) => StuckWorkerTests.Receive(_rec, key, in msg);
		public void OnError(int key, Exception error) { }
	}

	private static BalancedActorHost<int, Msg, long, FifoActor> NewHost(Recorder rec, int capacity = Capacity,
		bool rescueAlways = false) => new(new(rec), Workers, capacity) { RescueAlways = rescueAlways };

	// Hold a worker inside StuckKey.
	private static void Hold(Recorder rec, Action<int, Msg> tell) {
		rec.Gate.Reset();
		tell(StuckKey, new(9, 0));
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref rec.Held), 1);
	}

	private static Thread Start(Action run) {
		var t = new Thread(() => run()) { IsBackground = true };
		t.Start();
		return t;
	}

	private static void AwaitTotal(Recorder rec, long total) =>
		WorkerTestUtil.AwaitProgress(() => (int)Interlocked.Read(ref rec.Handled), (int)total);

	[Test]
	public void Only_Senders_To_The_Stuck_Actor_Wait() {
		const int others = 50_000;
		var rec = new Recorder();
		var host = NewHost(rec);
		using var d = new ActorDispatcher<int, Msg, long, FifoActor>(host, 64);
		using var open = new OpenGate(rec);
		d.Start();
		Hold(rec, (k, m) => d.Tell(k, m));

		long toStuck = 0;
		var blocked = Start(() => {
			for (var i = 0; i < 5_000; i++) {
				d.Tell(StuckKey, new(0, i));
				Interlocked.Increment(ref toStuck);
			}
		});
		var free = Start(() => {
			for (var i = 0; i < others; i++) d.Tell(1 + i % 500, new(1, i));
		});

		Assert.That(free.Join(20_000), Is.True, "a source of other actors must not wait");
		AwaitTotal(rec, others); // all of them, with the gate still closed
		Assert.That(blocked.IsAlive, Is.True, "the stuck actor's own source is held back");
		Assert.That(Interlocked.Read(ref toStuck), Is.LessThan(1_000), "what it could send is bounded");
		Assert.That(host.ParkedCount, Is.LessThan(1_000));

		rec.Gate.Set();
		Assert.That(blocked.Join(20_000), Is.True);
		d.TryComplete();
		Assert.That(d.Completion.Wait(20_000), Is.True);
		Assert.That(rec.Handled, Is.EqualTo(1 + 5_000 + others));
		Assert.That((rec.OrderViolations, rec.Overlaps, host.ParkedCount), Is.EqualTo((0, 0, 0)));
		Assert.That(rec.Unloaded, Is.EqualTo(501));
	}

	// Actors with messages queued behind the stuck one when it gets stuck are moved to other workers.
	[Test]
	public void Messages_Queued_Behind_The_Stuck_Actor_Are_Rescued() {
		var rec = new Recorder();
		using var d = new ActorDispatcher<int, Msg, long, FifoActor>(NewHost(rec), 1024);
		using var open = new OpenGate(rec);
		rec.Gate.Reset();
		// Queued before Start, so they are placed in one run: the first keys spread over all workers and the
		// stuck one gets its share, several messages per key.
		d.Tell(StuckKey, new(0, 0));
		for (var i = 0; i < 40; i++) d.Tell(1 + i % 20, new(0, i));
		d.Start();
		var others = Start(() => {
			for (var i = 0; i < 5_000; i++) d.Tell(100 + i % 50, new(0, i)); // their progress shows the stall
		});
		Assert.That(others.Join(5_000), Is.True, "actors trapped behind the stuck one hold up their senders");
		AwaitTotal(rec, 5_040);
		Assert.That(rec.Held, Is.EqualTo(1));
		rec.Gate.Set();
		d.TryComplete();
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That((rec.Handled, rec.OrderViolations, rec.Overlaps), Is.EqualTo((5_041L, 0, 0)));
	}

	// The gate opens and closes on changing actors while producers share all keys: parking, rescue and
	// recovery race with each other all the time.
	[TestCase(false, Capacity)]
	[TestCase(true, Capacity)]
	[TestCase(false, 1)] // every message fills the ring: room is signalled at every run end
	[TestCase(false, 2)]
	[TestCase(false, Capacity, true)]
	[TestCase(true, 64, true)]
	public void Repeated_Stalls_Lose_Nothing_And_Keep_Order(bool batched, int capacity, bool rescueAlways = false) {
		const int producers = 4, perProducer = 48_000, keys = 40;
		var rec = new Recorder { GateKey = -1 };
		var host = NewHost(rec, capacity, rescueAlways);
		using var d = new ActorDispatcher<int, Msg, long, FifoActor>(host, 64);
		using var open = new OpenGate(rec);
		d.Start();
		var threads = new Thread[producers];
		for (var p = 0; p < producers; p++) {
			var id = p;
			threads[p] = Start(() => {
				var batch = new ActorMessage<int, Msg>[16];
				for (var i = 0; i < perProducer; i++) {
					var key = (i * 7 + id) % keys;
					if (!batched) {
						d.Tell(key, new(id, i));
						continue;
					}

					batch[i % batch.Length] = new(key, new(id, i));
					if (i % batch.Length == batch.Length - 1) d.TellBatch(batch);
				}
			});
		}

		for (var round = 0; threads.Any(static t => t.IsAlive); round++) {
			Volatile.Write(ref rec.GateKey, round % keys);
			rec.Gate.Reset();
			Thread.Sleep(round % 3);
			rec.Gate.Set();
			Thread.SpinWait(round % 7 * 500);
			if (round > 60_000) Assert.Fail("producers stalled");
		}

		foreach (var t in threads) t.Join();
		d.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(d.Completion, () => (int)Interlocked.Read(ref rec.Handled),
			producers * perProducer);
		Assert.That((rec.Handled, rec.OrderViolations, rec.Overlaps, host.ParkedCount),
			Is.EqualTo(((long)producers * perProducer, 0, 0, 0)));
	}

	[Test]
	public void TryTell_Refuses_Only_The_Congested_Actor() {
		var rec = new Recorder();
		using var d = new ActorDispatcher<int, Msg, long, FifoActor>(NewHost(rec), 1024);
		using var open = new OpenGate(rec);
		d.Start();
		Hold(rec, (k, m) => d.Tell(k, m));
		var accepted = 0;
		for (var until = Environment.TickCount64 + 10_000; Environment.TickCount64 < until; Thread.Sleep(1)) {
			if (!d.TryTell(StuckKey, new(0, accepted))) break;
			accepted++;
		}

		Assert.That(accepted, Is.GreaterThan(Capacity).And.LessThan(1_000));
		Assert.That(d.TryTell(1, new(0, 0)), Is.True, "another actor");
		AwaitTotal(rec, 1);
		rec.Gate.Set();
		AwaitTotal(rec, 2 + accepted);
		Assert.That(SpinWait.SpinUntil(() => d.TryTell(StuckKey, new(0, accepted)), 5_000), Is.True, "accepted again");
		d.TryComplete();
		Assert.That(d.TryTell(1, new(0, 1)), Is.False);
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That((rec.Handled, rec.OrderViolations), Is.EqualTo((3L + accepted, 0)));
	}

	public enum End { Complete, Dispose, Cancel }

	[TestCase(End.Complete)]
	[TestCase(End.Dispose)]
	[TestCase(End.Cancel)]
	public void Ending_Releases_A_Waiting_Sender(End end) {
		var rec = new Recorder();
		using var cts = new CancellationTokenSource();
		var d = new ActorDispatcher<int, Msg, long, FifoActor>(NewHost(rec), 64);
		try {
			d.Start(cts.Token);
			Hold(rec, (k, m) => d.Tell(k, m));
			long sent = 0;
			var refused = false;
			var sender = Start(() => {
				while (d.Tell(StuckKey, new(0, Interlocked.Read(ref sent)))) Interlocked.Increment(ref sent);
				Volatile.Write(ref refused, true);
			});
			long before = -1;
			Assert.That(SpinWait.SpinUntil(() => {
				Thread.Sleep(50);
				var now = Interlocked.Read(ref sent);
				var same = now == before;
				before = now;
				return same && now > Capacity;
			}, 10_000), Is.True, "the sender waits");

			// Dispose joins the workers, and one of them is held: run it beside the check.
			var ending = Start(() => {
				if (end == End.Complete) d.TryComplete();
				else if (end == End.Cancel) cts.Cancel();
				else d.Dispose();
			});
			Assert.That(sender.Join(2_000), Is.True, "released while the actor is still stuck");
			Assert.That(refused, Is.True);
			rec.Gate.Set();
			Assert.That(ending.Join(10_000), Is.True);
			Assert.That(d.Completion.ContinueWith(static _ => { }).Wait(10_000), Is.True);
			if (end == End.Complete) Assert.That(rec.Handled, Is.EqualTo(1 + sent), "accepted messages are delivered");
		}
		finally {
			rec.Gate.Set();
			d.Dispose();
		}
	}

	[Test]
	public void Merging_Actors_Fold_While_Parked_And_Their_Senders_Never_Wait() {
		const int n = 100_000;
		var rec = new Recorder();
		var host = new BalancedActorHost<int, Msg, long, SummingActor>(new(rec), Workers, Capacity);
		using var d = new ActorDispatcher<int, Msg, long, SummingActor>(host, 64);
		using var open = new OpenGate(rec);
		d.Start();
		Hold(rec, (k, m) => d.Tell(k, m));
		var sender = Start(() => {
			for (var i = 0; i < n; i++) d.Tell(StuckKey, new(0, i));
		});
		Assert.That(sender.Join(20_000), Is.True, "folding takes everything with the gate closed");
		Assert.That(host.ParkedCount, Is.LessThanOrEqualTo(1));
		rec.Gate.Set();
		d.TryComplete();
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Received[StuckKey], Is.EqualTo(1 + n), "every contribution once");
		Assert.That((rec.OrderViolations, rec.Overlaps), Is.EqualTo((0, 0)));
	}
}
