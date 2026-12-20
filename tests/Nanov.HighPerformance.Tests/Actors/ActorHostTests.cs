namespace Nanov.HighPerformance.Tests.Actors;

using System.Collections.Concurrent;
using Nanov.HighPerformance.Actors;
using NUnit.Framework;

public class ActorHostTests {
	// Everything the actor did, observed from the test thread, plus the "store" the actor implementation
	// loads from and saves to. The library knows nothing about the store: it only calls the hooks. The
	// actor struct is copied into every worker, so it records through this shared reference.
	private sealed class Recorder {
		public readonly ConcurrentDictionary<int, long> Store = new();
		public readonly ConcurrentDictionary<int, long> Totals = new();
		public readonly ConcurrentDictionary<int, ConcurrentDictionary<int, byte>> ThreadsByKey = new();
		public readonly ConcurrentQueue<(int Key, Exception Error)> Errors = new();
		public readonly ConcurrentDictionary<int, int> Loads = new();
		public readonly ConcurrentDictionary<int, int> Saves = new();
		public readonly ConcurrentDictionary<int, int> Unloads = new();
		public volatile bool FailLoad;
		public volatile bool FailUnload;
		public volatile bool FailOnError;
		public int OrderViolations;
		public long Handled;
		public ManualResetEventSlim? Gate; // when set, messages with Block wait on it

		public int LoadsOf(int key) => Loads.GetValueOrDefault(key);
		public int SavesOf(int key) => Saves.GetValueOrDefault(key);
		public int UnloadsOf(int key) => Unloads.GetValueOrDefault(key);
	}

	private struct Counter {
		public long Total;
		public long LastSeq;
	}

	// Message: add Amount to the key's total; Seq is the per-key sequence number (-1 = unchecked);
	// Throw = fail on this message; Block = wait on the recorder's gate.
	private readonly record struct Add(long Amount, long Seq = -1, bool Throw = false, bool Block = false);

	private readonly struct CountingActor : IActor<int, Add, Counter> {
		private readonly Recorder _rec;

		public CountingActor(Recorder rec) => _rec = rec;

		public void Load(int key, out Counter state) {
			_rec.Loads.AddOrUpdate(key, 1, static (_, n) => n + 1);
			if (_rec.FailLoad) throw new InvalidOperationException("load failed");
			state = new() { Total = _rec.Store.GetValueOrDefault(key) };
		}

		public void Save(int key, in Counter state) {
			_rec.Saves.AddOrUpdate(key, 1, static (_, n) => n + 1);
			_rec.Store[key] = state.Total;
		}

		// This implementation chooses to save on unload; the library doesn't require it.
		public void Unload(int key, ref Counter state) {
			_rec.Unloads.AddOrUpdate(key, 1, static (_, n) => n + 1);
			if (_rec.FailUnload) throw new InvalidOperationException("unload failed");
			_rec.Store[key] = state.Total;
		}

		public void Receive(int key, ref Counter state, in Add msg) {
			if (msg.Throw) throw new InvalidOperationException("actor failed");
			if (msg.Block) _rec.Gate!.Wait();
			if (msg.Seq >= 0) {
				if (msg.Seq != state.LastSeq + 1) Interlocked.Increment(ref _rec.OrderViolations);
				state.LastSeq = msg.Seq;
			}

			state.Total += msg.Amount;
			_rec.Totals[key] = state.Total;
			_rec.ThreadsByKey.GetOrAdd(key, static _ => new()).TryAdd(Environment.CurrentManagedThreadId, 0);
			Interlocked.Increment(ref _rec.Handled);
		}

		public void OnError(int key, Exception error) {
			_rec.Errors.Enqueue((key, error));
			if (_rec.FailOnError) throw new InvalidOperationException("OnError failed");
		}
	}

	private static ActorHost<int, Add, Counter, CountingActor> NewHost(Recorder rec, int workers = 4, int capacity = 64) =>
		new(new CountingActor(rec), workers, capacity);

	private static void Drain(ActorHost<int, Add, Counter, CountingActor> host) {
		Assert.That(host.TryComplete(), Is.True);
		Assert.That(host.Completion.Wait(5000), Is.True, "host must drain and complete");
	}

	// --- messages ----------------------------------------------------------------------------------

	// A sender about to wait on a full worker first publishes what it staged for the others: they must not
	// sit idle with messages in their own rings while it waits.
	[Test]
	public void Staged_Messages_For_Other_Workers_Are_Published_Before_The_Sender_Waits() {
		using var gate = new ManualResetEventSlim(false);
		var rec = new Recorder { Gate = gate };
		using var host = NewHost(rec, workers: 2, capacity: 16);
		var full = Enumerable.Range(0, 100).First(k => host.WorkerOf(k) == 0);
		var others = Enumerable.Range(0, 100).Where(k => host.WorkerOf(k) == 1).Take(3).ToArray();
		host.Start();
		var sender = new Thread(() => {
			host.Tell(full, new Add(1, Block: true)); // held on the gate; its slot is not released yet
			for (var i = 0; i < 15; i++) host.Tell(full, new Add(1)); // worker 0's ring is now full
			foreach (var key in others) host.TellDeferred(key, new Add(1)); // staged for worker 1 (< 4)
			host.TellDeferred(full, new Add(1)); // waits for worker 0
		}) { IsBackground = true };
		try {
			sender.Start();
			Nanov.HighPerformance.Tests.Threading.Workers.WorkerTestUtil.AwaitProgress(
				() => (int)Interlocked.Read(ref rec.Handled), others.Length);
		} finally {
			gate.Set();
		}

		Assert.That(sender.Join(5000), Is.True);
		Drain(host);
		Assert.That(rec.Handled, Is.EqualTo(1 + 15 + others.Length + 1));
	}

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

	// Many keys over few workers: every key sees its own messages in order and only ever runs on one
	// thread — the single-writer guarantee comes from key → worker routing, with no locks.
	[Test]
	public void Each_Key_Is_Ordered_And_Runs_On_One_Thread() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4, capacity: 16);
		host.Start();

		const int keys = 100;
		const int perKey = 200;
		for (var seq = 1; seq <= perKey; seq++)
		for (var key = 0; key < keys; key++)
			host.Tell(key, new Add(1, seq));
		Drain(host);

		Assert.That(rec.OrderViolations, Is.Zero);
		Assert.That(rec.Handled, Is.EqualTo(keys * perKey));
		for (var key = 0; key < keys; key++) {
			Assert.That(rec.Totals[key], Is.EqualTo(perKey));
			Assert.That(rec.ThreadsByKey[key], Has.Count.EqualTo(1), $"key {key} ran on more than one thread");
		}
	}

	[Test]
	public void Keys_Spread_Across_Workers() {
		using var host = NewHost(new Recorder(), workers: 4);
		var used = new HashSet<int>();
		for (var key = 0; key < 1000; key++) {
			var w = host.WorkerOf(key);
			Assert.That(w, Is.InRange(0, 3));
			Assert.That(host.WorkerOf(key), Is.EqualTo(w), "routing must be stable");
			used.Add(w);
		}

		Assert.That(used, Has.Count.EqualTo(4));
	}

	// Back-pressure is the worker's ring: with a tiny capacity and a burst far larger than all rings
	// combined, Tell blocks instead of growing memory, and nothing is lost.
	[Test]
	public void Burst_Larger_Than_Capacity_Is_Absorbed_By_Blocking() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 2, capacity: 2);
		host.Start();

		const int n = 20_000;
		for (var i = 0; i < n; i++) host.Tell(i % 3, new Add(1));
		Drain(host);

		Assert.That(rec.Handled, Is.EqualTo(n));
		Assert.That(rec.Totals.Values.Sum(), Is.EqualTo(n));
	}

	[Test]
	public void Tell_After_Complete_Returns_False() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();
		Drain(host);

		Assert.That(host.Tell(1, new Add(1)), Is.False);
		Assert.That(host.Load(1), Is.False);
		Assert.That(host.Save(1), Is.False);
		Assert.That(host.Unload(1), Is.False);
	}

	// --- deferred publishing -----------------------------------------------------------------------

	[Test]
	public void TellDeferred_Is_Delivered_On_Flush_In_Order_Per_Key() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4, capacity: 1024);
		host.Start();

		for (var seq = 1; seq <= 10; seq++)
		for (var key = 0; key < 8; key++)
			host.TellDeferred(key, new Add(1, seq));
		Thread.Sleep(50);
		Assert.That(Interlocked.Read(ref rec.Handled), Is.Zero, "staged, not yet published");

		host.Flush();
		WaitHandled(rec, 80);
		Assert.That(rec.OrderViolations, Is.Zero);
		Drain(host);
	}

	// Completing must not strand staged messages: TryComplete publishes them before the drain.
	[Test]
	public void TryComplete_Publishes_Staged_Messages_First() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 2, capacity: 1024);
		host.Start();

		for (var key = 0; key < 6; key++) host.TellDeferred(key, new Add(key));
		Drain(host);

		Assert.That(rec.Handled, Is.EqualTo(6));
	}

	// --- state hooks: Load / Save / Unload -----------------------------------------------------------

	[Test]
	public void First_Message_Loads_State_Through_The_Actor() {
		var rec = new Recorder();
		rec.Store[5] = 100;
		using var host = NewHost(rec);
		host.Start();

		host.Tell(5, new Add(1));
		host.Tell(5, new Add(1));
		Drain(host);

		Assert.That(rec.Totals[5], Is.EqualTo(102), "continues from the loaded state");
		Assert.That(rec.LoadsOf(5), Is.EqualTo(1), "loaded once, then resident");
	}

	[Test]
	public void Unload_Hands_State_To_The_Actor_And_Next_Message_Reloads() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(7, new Add(5));
		Assert.That(host.Unload(7), Is.True);
		host.Tell(7, new Add(1));
		Drain(host);

		Assert.That(rec.UnloadsOf(7), Is.GreaterThanOrEqualTo(1));
		Assert.That(rec.LoadsOf(7), Is.EqualTo(2), "reloaded after the unload");
		Assert.That(rec.Totals[7], Is.EqualTo(6), "the actor can't tell it was unloaded");
	}

	[Test]
	public void Save_Persists_And_Keeps_The_Actor_Resident() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(3, new Add(5));
		Assert.That(host.Save(3), Is.True);
		host.Tell(3, new Add(1));
		WaitHandled(rec, 2);

		Assert.That(rec.SavesOf(3), Is.EqualTo(1));
		Assert.That(rec.Store[3], Is.EqualTo(5), "saved at the point Save was told");
		Assert.That(rec.LoadsOf(3), Is.EqualTo(1), "still resident after Save");
		Assert.That(host.ResidentCount, Is.EqualTo(1));
		Drain(host);
	}

	[Test]
	public void Save_And_Unload_Of_A_Key_That_Is_Not_Resident_Do_Nothing() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		Assert.That(host.Save(4), Is.True);
		Assert.That(host.Unload(4), Is.True);
		Drain(host); // processes both commands; 4 was never resident, so shutdown doesn't unload it either

		Assert.That(rec.SavesOf(4), Is.Zero);
		Assert.That(rec.UnloadsOf(4), Is.Zero);
		Assert.That(rec.LoadsOf(4), Is.Zero);
	}

	[Test]
	public void Load_Preloads_Without_A_Message() {
		var rec = new Recorder();
		rec.Store[9] = 40;
		using var host = NewHost(rec);
		host.Start();

		Assert.That(host.Load(9), Is.True);
		Assert.That(host.Load(9), Is.True); // already resident: no second Load
		host.Tell(9, new Add(2));
		Drain(host);

		Assert.That(rec.LoadsOf(9), Is.EqualTo(1));
		Assert.That(rec.Totals[9], Is.EqualTo(42));
	}

	[Test]
	public void Resident_Count_Tracks_Loaded_And_Unloaded_Actors() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 2);
		host.Start();

		for (var key = 0; key < 10; key++) host.Tell(key, new Add(1));
		WaitHandled(rec, 10);
		Assert.That(host.ResidentCount, Is.EqualTo(10));
		host.Unload(3);
		host.Unload(4);

		// Keys on different workers aren't ordered with each other, so wait on the count itself.
		Assert.That(SpinWait.SpinUntil(() => host.ResidentCount == 8, 5000), Is.True,
			$"resident count stuck at {host.ResidentCount}");
		Drain(host);
	}

	[Test]
	public void Graceful_Complete_Unloads_Every_Resident_Actor() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 3);
		host.Start();

		for (var key = 0; key < 20; key++) host.Tell(key, new Add(key + 1));
		Drain(host);

		for (var key = 0; key < 20; key++) {
			Assert.That(rec.UnloadsOf(key), Is.EqualTo(1), $"key {key}");
			Assert.That(rec.Store[key], Is.EqualTo(key + 1), $"key {key}");
		}

		Assert.That(host.ResidentCount, Is.Zero);
	}

	// --- failures ----------------------------------------------------------------------------------

	// Fail-stop: an actor that throws loses its in-memory state WITHOUT Save/Unload (it may be corrupt);
	// the next message reloads from the last saved state. Other actors are unaffected.
	[Test]
	public void Throwing_Receive_Drops_State_And_Next_Message_Reloads_Last_Saved() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(1, new Add(5));
		host.Save(1); // store: 5
		host.Tell(1, new Add(3)); // in memory: 8, unsaved
		host.Tell(2, new Add(9));
		host.Tell(1, new Add(0, Throw: true));
		host.Tell(1, new Add(1));
		Drain(host);

		Assert.That(rec.Errors.Select(e => e.Key), Is.EqualTo(new[] { 1 }));
		Assert.That(rec.Errors.Single().Error.Message, Is.EqualTo("actor failed"));
		Assert.That(rec.Totals[1], Is.EqualTo(6), "reloaded from the saved 5, unsaved 3 lost");
		Assert.That(rec.LoadsOf(1), Is.EqualTo(2));
		Assert.That(rec.Totals[2], Is.EqualTo(9), "other actors unaffected");
	}

	[Test]
	public void Throwing_First_Message_Is_Reported_Under_Its_Own_Key() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(11, new Add(0, Throw: true));
		Drain(host);

		Assert.That(rec.Errors.Select(e => e.Key), Is.EqualTo(new[] { 11 }));
	}

	[Test]
	public void Failed_Load_Is_Reported_Skips_The_Message_And_Retries_On_The_Next() {
		var rec = new Recorder();
		rec.Store[6] = 10;
		using var host = NewHost(rec);
		host.Start();

		rec.FailLoad = true;
		host.Tell(6, new Add(1));
		WaitErrors(rec, 1);
		rec.FailLoad = false;
		host.Tell(6, new Add(2));
		Drain(host);

		Assert.That(rec.Errors.Single().Key, Is.EqualTo(6));
		Assert.That(rec.Errors.Single().Error.Message, Is.EqualTo("load failed"));
		Assert.That(rec.Totals[6], Is.EqualTo(12), "first message skipped, second applied to loaded state");
		Assert.That(rec.LoadsOf(6), Is.EqualTo(2));
	}

	[Test]
	public void Failed_Unload_Keeps_The_State_In_Memory() {
		var rec = new Recorder();
		using var host = NewHost(rec);
		host.Start();

		host.Tell(8, new Add(5));
		WaitHandled(rec, 1);
		rec.FailUnload = true;
		host.Unload(8);
		WaitErrors(rec, 1);
		rec.FailUnload = false;
		host.Tell(8, new Add(1));
		Drain(host);

		Assert.That(rec.Errors.Single().Error.Message, Is.EqualTo("unload failed"));
		Assert.That(rec.Totals[8], Is.EqualTo(6), "state kept in memory, nothing lost");
		Assert.That(rec.LoadsOf(8), Is.EqualTo(1), "never left memory");
	}

	// A throwing OnError must not take the worker (and every actor it hosts) down.
	[Test]
	public void Throwing_OnError_Does_Not_Stop_The_Worker() {
		var rec = new Recorder { FailOnError = true };
		using var host = NewHost(rec, workers: 1);
		host.Start();

		host.Tell(1, new Add(0, Throw: true));
		host.Tell(2, new Add(4));
		Drain(host);

		Assert.That(rec.Totals[2], Is.EqualTo(4));
	}

	private static void WaitHandled(Recorder rec, long count) =>
		Assert.That(SpinWait.SpinUntil(() => Interlocked.Read(ref rec.Handled) >= count, 5000), Is.True, "handled");

	private static void WaitErrors(Recorder rec, int count) =>
		Assert.That(SpinWait.SpinUntil(() => rec.Errors.Count >= count, 5000), Is.True, "errors");
}
