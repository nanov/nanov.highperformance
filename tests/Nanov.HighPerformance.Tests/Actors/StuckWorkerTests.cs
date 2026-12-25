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
		public int GateBelow; // keys below this are held too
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
		if ((key == Volatile.Read(ref rec.GateKey) || key < rec.GateBelow) && !rec.Gate.IsSet) {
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

	// The order a key's messages were accepted in, across producers: each Tell is made under the key's lock,
	// so its sequence is the order the dispatcher was given. Forced rescues move keys around all the time.
	[TestCase(false, Capacity)]
	[TestCase(true, Capacity)]
	[TestCase(false, 2)]
	[TestCase(true, 128)]
	public void A_Key_Receives_In_The_Order_All_Its_Producers_Sent(bool merging, int capacity) {
		var rec = new Recorder { GateKey = -1 };
		if (merging)
			RunShared(rec, new BalancedActorHost<int, Msg, long, SummingActor>(new(rec), Workers, capacity) { RescueAlways = true });
		else
			RunShared(rec, NewHost(rec, capacity, rescueAlways: true));
	}

	private static void RunShared<TActor>(Recorder rec, BalancedActorHost<int, Msg, long, TActor> host)
		where TActor : struct, IActor<int, Msg, long> {
		const int producers = 4, perProducer = 15_000, keys = 150; // more keys than a merge window holds
		using var d = new ActorDispatcher<int, Msg, long, TActor>(host, 64);
		using var open = new OpenGate(rec);
		d.Start();
		var next = new long[keys];
		var locks = Enumerable.Range(0, keys).Select(static _ => new object()).ToArray();
		var threads = Enumerable.Range(0, producers).Select(p => Start(() => {
			var random = new Random(p);
			for (var i = 0; i < perProducer; i++) {
				var key = random.Next(keys);
				lock (locks[key]) d.Tell(key, new(0, next[key]++)); // one sequence per key: LastSeq checks it
			}
		})).ToArray();
		for (var round = 0; threads.Any(static t => t.IsAlive); round++) {
			Volatile.Write(ref rec.GateKey, round % keys);
			rec.Gate.Reset();
			Thread.Sleep(round % 3);
			rec.Gate.Set();
			if (round > 40_000) Assert.Fail("producers stalled");
		}

		d.TryComplete();
		Assert.That(d.Completion.Wait(20_000), Is.True);
		Assert.That((rec.OrderViolations, rec.Overlaps, host.ParkedCount), Is.EqualTo((0, 0, 0)));
		for (var key = 0; key < keys; key++) {
			Assert.That(rec.Received[key], Is.EqualTo(next[key]), $"key {key}: every message once");
			Assert.That(rec.LastSeq[(key, 0)], Is.EqualTo(next[key] - 1));
		}
	}

	private readonly struct FlakyLoadActor : IActor<int, Msg, long> {
		private readonly Recorder _rec;

		public FlakyLoadActor(Recorder rec) => _rec = rec;

		public void Load(int key, out long state) {
			state = 0;
			if (key % 2 == 0) throw new InvalidOperationException("load");
		}

		public void Save(int key, in long state) { }
		public void Unload(int key, ref long state) { }
		public void Receive(int key, ref long state, in Msg msg) => StuckWorkerTests.Receive(_rec, key, in msg);
		public void OnError(int key, Exception error) => Interlocked.Increment(ref _rec.Handled);
	}

	// A failed Load must not leave its worker looking stuck: a rescue would then take messages from it while
	// it runs, and two workers would handle the same one.
	[Test]
	public void A_Failed_Load_Leaves_Nothing_To_Rescue() {
		const int n = 200_000;
		var rec = new Recorder { GateKey = -1 };
		var host = new BalancedActorHost<int, Msg, long, FlakyLoadActor>(new(rec), Workers, Capacity) { RescueAlways = true };
		using var d = new ActorDispatcher<int, Msg, long, FlakyLoadActor>(host, 64);
		d.Start();
		for (var i = 0; i < n; i++) {
			d.Tell(i % 7, new(0, i));
			if (i % 50 == 0) Thread.SpinWait(i % 1_000); // let the workers run dry in between
		}

		d.TryComplete();
		Assert.That(d.Completion.Wait(20_000), Is.True);
		Assert.That((rec.Handled, rec.OrderViolations, rec.Overlaps), Is.EqualTo(((long)n, 0, 0)));
	}

	// Every worker stuck, one ring full and one not: the full one's messages are parked, and the dispatcher
	// goes on to use the room there is.
	[Test]
	public void With_Every_Worker_Stuck_Remaining_Room_Is_Still_Used() {
		var rec = new Recorder { GateBelow = 2 };
		var host = new BalancedActorHost<int, Msg, long, FifoActor>(new(rec), 2, Capacity);
		using var d = new ActorDispatcher<int, Msg, long, FifoActor>(host, 256);
		using var open = new OpenGate(rec);
		d.Start();
		rec.Gate.Reset();
		d.Tell(0, new(0, 0));
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref rec.Held), 1);
		d.Tell(1, new(0, 0));
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref rec.Held), 2);
		Thread.Sleep(50); // both are marked stalled
		for (var i = 1; i <= 40; i++) d.Tell(0, new(0, i));
		WorkerTestUtil.AwaitProgress(() => host.ParkedCount, 41 - Capacity);
		rec.Gate.Set();
		d.TryComplete();
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That((rec.Handled, rec.OrderViolations), Is.EqualTo((42L, 0)));
	}

	// The worker gets stuck delivering its merge window: messages it already holds for other actors move too.
	[Test]
	public void Messages_Held_Back_For_Merging_Are_Rescued() {
		const int keys = 200;
		var rec = new Recorder();
		var host = new BalancedActorHost<int, Msg, long, SummingActor>(new(rec), Workers, 1024);
		using var d = new ActorDispatcher<int, Msg, long, SummingActor>(host, 1024);
		using var open = new OpenGate(rec);
		rec.Gate.Reset();
		for (var i = 0; i < 3; i++)
		for (var k = 0; k < keys; k++) d.Tell(k, new(0, i)); // in one run: every worker starts with a full window
		d.Start();
		WorkerTestUtil.AwaitProgress(() => rec.Received.Count(static r => r.Key != StuckKey && r.Value == 3), keys - 1);
		Assert.That(rec.Held, Is.EqualTo(1), "with the gate still closed");
		rec.Gate.Set();
		d.TryComplete();
		Assert.That(d.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Received[StuckKey], Is.EqualTo(3));
		Assert.That((rec.OrderViolations, rec.Overlaps), Is.EqualTo((0, 0)));
	}

	// Producers that never stop, against actors that never finish: what was accepted and not yet handled
	// stays within MaxQueued, whatever the way it is sent and wherever it waits.
	[TestCase(1, false, 0)]
	[TestCase(Workers, false, 0)]
	[TestCase(1, true, 0)]
	[TestCase(Workers, true, 0)]
	[TestCase(1, true, 32)]
	public void Queued_Messages_Never_Exceed_The_Limit(int stuckKeys, bool batched, int maxParked) {
		const int producers = 4, batch = 5_000;
		var rec = new Recorder { GateBelow = stuckKeys };
		var host = NewHost(rec);
		var d = new ActorDispatcher<int, Msg, long, FifoActor>(host, 64, maxParked);
		rec.Gate.Reset();
		long sent = 0;
		try {
			d.Start();
			for (var p = 0; p < producers; p++) {
				var id = p;
				Start(() => {
					var random = new Random(id);
					var run = new ActorMessage<int, Msg>[batch];
					for (long i = 0;; i++) {
						var key = random.Next(2) == 0 ? random.Next(Workers) : random.Next(100_000); // stuck, or new
						if (!batched) {
							if (!d.Tell(key, new(id, i))) return;
							Interlocked.Increment(ref sent);
							continue;
						}

						run[i % batch] = new(key, new(id, i));
						if (i % batch != batch - 1) continue;
						if (!d.TellBatch(run)) return;
						Interlocked.Add(ref sent, batch);
					}
				});
			}

			var most = 0L;
			for (var until = Environment.TickCount64 + 1_000; Environment.TickCount64 < until; Thread.Sleep(1)) {
				var accepted = Interlocked.Read(ref sent);
				most = Math.Max(most, accepted - Interlocked.Read(ref rec.Handled));
				Assert.That(host.ParkedCount, Is.LessThanOrEqualTo(host.MaxParked));
			}

			Assert.That(rec.Held, Is.GreaterThan(0));
			Assert.That(most, Is.LessThanOrEqualTo(d.MaxQueued));
		}
		finally {
			rec.Gate.Set();
			d.Dispose();
		}
	}
}
