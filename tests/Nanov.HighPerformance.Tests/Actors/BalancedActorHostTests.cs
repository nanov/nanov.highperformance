namespace Nanov.HighPerformance.Tests.Actors;

using System.Collections.Concurrent;
using Nanov.HighPerformance.Actors;
using NUnit.Framework;

[TestFixture]
public class BalancedActorHostTests {
	private sealed class Recorder {
		public readonly ConcurrentDictionary<int, long> Store = new();
		public readonly ConcurrentDictionary<int, long> Totals = new();
		public readonly ConcurrentDictionary<int, ConcurrentDictionary<int, byte>> ThreadsByKey = new();
		public readonly ConcurrentDictionary<int, StrongBox<int>> Active = new();
		public readonly ConcurrentQueue<(int Key, Exception Error)> Errors = new();
		public readonly ConcurrentDictionary<int, int> Loads = new();
		public readonly ConcurrentDictionary<int, int> Unloads = new();
		public ManualResetEventSlim? Gate; // when set, messages with Block wait on it
		public volatile bool FailUnload;
		public int Overlaps;
		public int OrderViolations;
		public long Handled;
		public int ReceiveSpin;
	}

	private sealed class StrongBox<T> {
		public T Value = default!;
	}

	private struct Counter {
		public long Total;
		public long LastSeq;
	}

	private readonly record struct Add(long Amount, long Seq = -1, bool Throw = false, bool Block = false);

	private readonly struct CountingActor : IActor<int, Add, Counter> {
		private readonly Recorder _rec;

		public CountingActor(Recorder rec) => _rec = rec;

		public void Load(int key, out Counter state) {
			_rec.Loads.AddOrUpdate(key, 1, static (_, n) => n + 1);
			state = new() { Total = _rec.Store.GetValueOrDefault(key) };
		}

		public void Save(int key, in Counter state) => _rec.Store[key] = state.Total;

		public void Unload(int key, ref Counter state) {
			_rec.Unloads.AddOrUpdate(key, 1, static (_, n) => n + 1);
			if (_rec.FailUnload) throw new InvalidOperationException("unload failed");
			_rec.Store[key] = state.Total;
		}

		public void Receive(int key, ref Counter state, in Add msg) {
			// Single-writer check: two workers inside the same actor at once is an overlap.
			var active = _rec.Active.GetOrAdd(key, static _ => new());
			if (Interlocked.Exchange(ref active.Value, 1) != 0) Interlocked.Increment(ref _rec.Overlaps);
			try {
				if (msg.Block) _rec.Gate!.Wait();
				if (_rec.ReceiveSpin > 0) Thread.SpinWait(_rec.ReceiveSpin); // widen the race window
				if (msg.Throw) throw new InvalidOperationException("actor failed");
				if (msg.Seq >= 0) {
					if (msg.Seq != state.LastSeq + 1) Interlocked.Increment(ref _rec.OrderViolations);
					state.LastSeq = msg.Seq;
				}

				state.Total += msg.Amount;
				_rec.Totals[key] = state.Total;
				_rec.ThreadsByKey.GetOrAdd(key, static _ => new()).TryAdd(Environment.CurrentManagedThreadId, 0);
			}
			finally {
				Volatile.Write(ref active.Value, 0);
				Interlocked.Increment(ref _rec.Handled);
			}
		}

		public void OnError(int key, Exception error) => _rec.Errors.Enqueue((key, error));
	}

	private BalancedActorHost<int, Add, Counter, CountingActor> NewHost(Recorder rec, int workers = 4,
		int capacity = 64, int expectedActors = 0) =>
		new(new CountingActor(rec), workers, capacity, expectedActors);

	private static void Drain(BalancedActorHost<int, Add, Counter, CountingActor> host) {
		Assert.That(host.TryComplete(), Is.True);
		Assert.That(host.Completion.Wait(10_000), Is.True, "host must drain and complete");
	}

	private static void WaitHandled(Recorder rec, long count) =>
		Assert.That(SpinWait.SpinUntil(() => Interlocked.Read(ref rec.Handled) >= count, 5000), Is.True,
			$"handled {Interlocked.Read(ref rec.Handled)}/{count}");

	[Test]
	public void State_Persists_Per_Key_Across_Messages() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(1, new Add(1));
		host.Tell(2, new Add(10));
		host.Tell(1, new Add(2));
		host.Tell(2, new Add(20));
		Drain(host);

		Assert.That(rec.Totals[1], Is.EqualTo(3));
		Assert.That(rec.Totals[2], Is.EqualTo(30));
	}

	// The guarantee that makes moving keys safe: while a key has messages in flight it stays put, so no
	// two workers are ever inside one actor and its messages stay in order — under traffic where keys are
	// constantly going idle and being re-placed. Both delivery paths (Tell and TellDeferred + Flush).
	[TestCase(false)]
	[TestCase(true)]
	public void Keys_Move_But_Never_Overlap_Or_Reorder(bool deferred) {
		var rec = new Recorder { ReceiveSpin = 20 };
		using var host = NewHost(rec, workers: 4, capacity: 16);
		host.Start();

		const int keys = 32;
		const int perKey = 3000;
		var rng = new Random(7);
		var seq = new long[keys];
		long sent = 0;
		for (var i = 0; i < keys * perKey; i++) {
			var key = rng.Next(keys);
			if (deferred) {
				host.TellDeferred(key, new Add(1, ++seq[key]));
				if (i % 50 == 49) host.Flush();
			} else {
				host.Tell(key, new Add(1, ++seq[key]));
			}

			sent++;
		}

		Drain(host);

		Assert.Multiple(() => {
			Assert.That(rec.Handled, Is.EqualTo(sent));
			Assert.That(rec.Overlaps, Is.Zero, "two workers inside one actor");
			Assert.That(rec.OrderViolations, Is.Zero);
			Assert.That(rec.ThreadsByKey.Values.Count(t => t.Count > 1), Is.GreaterThan(0),
				"keys should move between workers when idle");
		});
		for (var key = 0; key < keys; key++)
			Assert.That(rec.Totals[key], Is.EqualTo(seq[key]), $"key {key}");
	}

	// State written on one worker is seen by the next worker that gets the key.
	[Test]
	public void State_Follows_A_Key_That_Moves() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4);
		host.Start();

		for (var i = 1; i <= 200; i++) {
			host.Tell(5, new Add(1, i));
			WaitHandled(rec, i); // idle between messages: free to move every time
		}

		Drain(host);
		Assert.That(rec.Totals[5], Is.EqualTo(200));
		Assert.That(rec.OrderViolations, Is.Zero);
		Assert.That(rec.ThreadsByKey[5], Has.Count.GreaterThan(1), "the key should have moved");
		Assert.That(rec.Loads[5], Is.EqualTo(1), "moving does not reload");
	}

	// A worker stuck on one slow message must not keep collecting new keys: once it is above the average
	// it is skipped, so nearly all new keys finish while it is still busy. Placement acts on observed
	// progress, so the source waits for some after each poll batch and refreshes its view: a burst that
	// outruns the workers shows none, and then every worker really does look equally loaded.
	[Test]
	public void New_Keys_Mostly_Avoid_A_Busy_Worker_In_A_Burst() {
		using var gate = new ManualResetEventSlim(false);
		var rec = new Recorder { Gate = gate };
		using var host = NewHost(rec, workers: 2, capacity: 1024);
		host.Start();

		host.Tell(0, new Add(1, Block: true));
		const int keys = 400;
		for (var key = 1; key <= keys; key++) {
			host.TellDeferred(key, new Add(1));
			if (key % 10 == 0) {
				host.Flush();
				// Pace on observed progress, not on a sleep: under load the free worker may get no CPU in a
				// fixed pause, and then neither worker shows progress. Correct placement reaches the bar
				// within the timeout; load-blind placement (about half on the busy worker) never does.
				var bar = key * 3 / 4;
				SpinWait.SpinUntil(() => Interlocked.Read(ref rec.Handled) >= bar, 500);
				host.Flush(); // nothing staged: refreshes the sender's view of that progress
			}
		}

		host.Flush();
		// Let the free worker finish what it got; whatever went to the busy one stays unhandled.
		SpinWait.SpinUntil(() => Interlocked.Read(ref rec.Handled) >= keys * 3 / 4, 2_000);
		var handledWhileBusy = Interlocked.Read(ref rec.Handled);
		gate.Set();
		Drain(host);
		// Load-blind placement lands ~50% on the busy worker; the stale-view leak is a few batches' worth.
		Assert.That(handledWhileBusy, Is.GreaterThanOrEqualTo(keys * 3 / 4),
			"most new keys must go to the free worker");
	}

	// A sender about to wait on a full worker first publishes what it staged for the others: they must not
	// sit idle with messages in their own rings while it waits.
	[Test]
	public void Staged_Messages_For_Other_Workers_Are_Published_Before_The_Sender_Waits() {
		using var gate = new ManualResetEventSlim(false);
		var rec = new Recorder { Gate = gate };
		using var host = NewHost(rec, workers: 2, capacity: 16);
		host.Start();
		var sender = new Thread(() => {
			host.Tell(0, new Add(1, Block: true)); // held on the gate; its slot is not released yet
			for (var i = 0; i < 15; i++) host.Tell(0, new Add(1)); // key 0 stays put: its worker is now full
			for (var k = 1; k <= 3; k++) host.TellDeferred(k, new Add(1)); // idle keys: the other worker, staged
			host.TellDeferred(0, new Add(1)); // waits for key 0's worker
		}) { IsBackground = true };
		try {
			sender.Start();
			Nanov.HighPerformance.Tests.Threading.Workers.WorkerTestUtil.AwaitProgress(
				() => (int)Interlocked.Read(ref rec.Handled), 3);
		} finally {
			gate.Set();
		}

		Assert.That(sender.Join(5000), Is.True);
		Drain(host);
		Assert.That(Interlocked.Read(ref rec.Handled), Is.EqualTo(1 + 15 + 3 + 1));
	}

	// A hot key with a backlog never splits: all of it runs on one worker, in order.
	[Test]
	public void A_Key_With_A_Backlog_Stays_On_Its_Worker() {
		using var gate = new ManualResetEventSlim(false);
		var rec = new Recorder { Gate = gate };
		using var host = NewHost(rec, workers: 4, capacity: 1024);
		host.Start();

		host.Tell(9, new Add(1, 1, Block: true));
		for (var i = 2; i <= 500; i++) host.Tell(9, new Add(1, i));
		gate.Set();
		Drain(host);

		Assert.That(rec.ThreadsByKey[9], Has.Count.EqualTo(1));
		Assert.That(rec.OrderViolations, Is.Zero);
		Assert.That(rec.Totals[9], Is.EqualTo(500));
	}

	[Test]
	public void Throwing_Receive_Drops_State_And_Next_Message_Reloads_Last_Saved() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(3, new Add(5));
		host.Save(3);
		host.Tell(3, new Add(100));
		host.Tell(3, new Add(0, Throw: true));
		host.Tell(3, new Add(1));
		Drain(host);

		Assert.That(rec.Errors.Select(e => e.Key), Is.EqualTo(new[] { 3 }));
		Assert.That(rec.Totals[3], Is.EqualTo(6), "reloaded 5 from the store, then +1");
		Assert.That(rec.Loads[3], Is.EqualTo(2));
	}

	[Test]
	public void Unload_Hands_State_Over_And_The_Next_Message_Reloads() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(4, new Add(7));
		host.Unload(4);
		host.Tell(4, new Add(1));
		Drain(host);

		Assert.That(rec.Store[4], Is.EqualTo(8));
		Assert.That(rec.Loads[4], Is.EqualTo(2));
	}

	[Test]
	public void Graceful_Complete_Unloads_Every_Resident_Actor_Once() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4);
		host.Start();

		for (var key = 0; key < 40; key++) host.TellDeferred(key, new Add(key));
		Drain(host);

		Assert.That(rec.Unloads.Keys.Order(), Is.EqualTo(Enumerable.Range(0, 40)));
		Assert.That(rec.Unloads.Values.All(n => n == 1), Is.True);
		Assert.That(host.ResidentCount, Is.Zero);
	}

	[Test]
	public void Resident_Count_Tracks_Loads_And_Unloads() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		for (var key = 0; key < 8; key++) host.Tell(key, new Add(1));
		Assert.That(SpinWait.SpinUntil(() => host.ResidentCount == 8, 5000), Is.True);
		host.Unload(0);
		host.Unload(1);
		Assert.That(SpinWait.SpinUntil(() => host.ResidentCount == 6, 5000), Is.True);
		Drain(host);
	}

	[Test]
	public void WaitUntilIdle_Returns_Once_Everything_Sent_Is_Handled() {
		var rec = new Recorder { ReceiveSpin = 50 };
		using var host = NewHost(rec, workers: 4, capacity: 256);
		host.Start();

		for (var i = 0; i < 5000; i++) host.TellDeferred(i % 300, new Add(1));
		Assert.That(host.WaitUntilIdle(TimeSpan.FromSeconds(10)), Is.True);
		Assert.That(Interlocked.Read(ref rec.Handled), Is.EqualTo(5000), "staged items are flushed and counted");
		Drain(host);
	}

	// No actor limit: the store grows past its initial size (several directory doublings) while workers
	// are reading it, and every key keeps its own state.
	[Test]
	public void The_Store_Grows_Without_A_Limit() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4, capacity: 256);
		host.Start();
		const int keys = 20_000; // 20 chunks from a 1-chunk start
		for (var round = 1; round <= 2; round++)
		for (var key = 0; key < keys; key++)
			host.TellDeferred(key, new Add(key, round));
		Drain(host);

		Assert.That(rec.OrderViolations, Is.Zero);
		for (var key = 0; key < keys; key += 997)
			Assert.That(rec.Totals[key], Is.EqualTo(2L * key), $"key {key}");
	}

	// Unloaded, idle keys are forgotten and their slots reused: five rounds of a chunk's worth of keys stay
	// within one chunk, and each key's state survives through the actor's own store.
	[Test]
	public void Unloaded_Idle_Keys_Are_Released_And_Their_Slots_Reused() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4, capacity: 256);
		host.Start();
		const int chunk = 1024;

		for (var round = 0; round < 5; round++) {
			for (var key = 0; key < chunk; key++) host.TellDeferred(round * chunk + key, new Add(1));
			for (var key = 0; key < chunk; key++) host.Unload(round * chunk + key);
			Assert.That(host.WaitUntilIdle(TimeSpan.FromSeconds(10)), Is.True);
			Assert.That(host.KnownCount, Is.Zero, $"round {round}: every unloaded key released");
			Assert.That(host.ResidentCount, Is.Zero);
		}

		Assert.That(host.SlotsAllocated, Is.EqualTo(chunk), "released slots are reused, not grown");

		// A released key comes back as a new one: loaded again from the actor's store.
		host.Tell(7, new Add(1));
		Drain(host);
		Assert.That(rec.Store[7], Is.EqualTo(2));
		Assert.That(rec.Loads[7], Is.EqualTo(2));
	}

	[Test]
	public void A_Failed_Unload_Keeps_The_Key_Resident_And_Known() {
		var rec = new Recorder { FailUnload = true };
		using var host = NewHost(rec);
		host.Start();

		host.Tell(3, new Add(5));
		host.Unload(3);
		Assert.That(host.WaitUntilIdle(TimeSpan.FromSeconds(5)), Is.True);
		Assert.That(host.KnownCount, Is.EqualTo(1));
		Assert.That(host.ResidentCount, Is.EqualTo(1));

		rec.FailUnload = false;
		host.Tell(3, new Add(1));
		host.Unload(3); // the retry succeeds
		Assert.That(host.WaitUntilIdle(TimeSpan.FromSeconds(5)), Is.True);
		Assert.That(host.KnownCount, Is.Zero);
		Assert.That(rec.Store[3], Is.EqualTo(6), "state kept in memory through the failed unload");
		Assert.That(rec.Loads[3], Is.EqualTo(1));
		Drain(host);
	}

	// A message right behind an Unload reloads the actor; the key is then resident, so it is not released.
	[Test]
	public void A_Message_After_Unload_Reloads_And_Keeps_The_Key() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(4, new Add(5));
		host.Unload(4);
		host.Tell(4, new Add(1));
		Assert.That(host.WaitUntilIdle(TimeSpan.FromSeconds(5)), Is.True);

		Assert.That(host.KnownCount, Is.EqualTo(1));
		Assert.That(host.ResidentCount, Is.EqualTo(1));
		Assert.That(rec.Loads[4], Is.EqualTo(2));
		Drain(host);
		Assert.That(rec.Store[4], Is.EqualTo(6));
	}
}
