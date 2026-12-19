namespace Nanov.HighPerformance.Tests.Actors;

using System.Collections.Concurrent;
using Nanov.HighPerformance.Actors;
using NUnit.Framework;

[TestFixture]
public class ActorMergeTests {
	private sealed class Recorder {
		public readonly ConcurrentDictionary<int, long> Totals = new();
		public readonly ConcurrentDictionary<int, long> LastSeq = new();
		public readonly ConcurrentDictionary<int, long> Saved = new();
		public readonly ConcurrentDictionary<int, int> Active = new();
		public int Receives;
		public int Overlaps;
		public int OrderViolations;
	}

	// Seq is the sequence of the LAST message folded in; Amount sums. NoMerge refuses to fold either way.
	private readonly record struct Add(long Amount, long Seq, bool NoMerge = false);

	private struct Total {
		public long Value;
	}

	private readonly struct SumActor : IActor<int, Add, Total> {
		private readonly Recorder _rec;

		public SumActor(Recorder rec) => _rec = rec;

		public static bool Merges => true;

		public static bool TryMerge(int key, ref Add pending, in Add next) {
			if (pending.NoMerge || next.NoMerge) return false;
			pending = new(pending.Amount + next.Amount, next.Seq);
			return true;
		}

		public void Load(int key, out Total state) => state = new();
		public void Save(int key, in Total state) => _rec.Saved[key] = state.Value;
		public void Unload(int key, ref Total state) { }

		public void Receive(int key, ref Total state, in Add msg) {
			if (_rec.Active.AddOrUpdate(key, 1, static (_, n) => n + 1) != 1) Interlocked.Increment(ref _rec.Overlaps);
			if (msg.Seq <= _rec.LastSeq.GetValueOrDefault(key, -1)) Interlocked.Increment(ref _rec.OrderViolations);
			_rec.LastSeq[key] = msg.Seq;
			state.Value += msg.Amount;
			_rec.Totals[key] = state.Value;
			Interlocked.Increment(ref _rec.Receives);
			_rec.Active.AddOrUpdate(key, 0, static (_, n) => n - 1);
		}

		public void OnError(int key, Exception error) { }
	}

	private static BalancedActorHost<int, Add, Total, SumActor> NewHost(Recorder rec, int workers, int capacity) =>
		new(new(rec), workers, capacity);

	[Test]
	public void A_Run_Folds_Each_Actors_Messages_Into_One_Receive() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 1, capacity: 64);
		// Staged and published before Start: the worker's first run holds all 60.
		for (var i = 0; i < 60; i++) host.TellDeferred(i % 3, new(1, i));
		host.Flush();
		host.Start();
		host.TryComplete();
		Assert.That(host.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Receives, Is.EqualTo(3));
		Assert.That(rec.Totals.Values, Is.All.EqualTo(20));
		Assert.That(rec.LastSeq[0], Is.EqualTo(57), "the fold carries the last message's sequence");
	}

	[Test]
	public void A_Refused_Merge_Keeps_Per_Actor_Order() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 1, capacity: 64);
		for (var i = 0; i < 60; i++) host.TellDeferred(i % 2, new(1, i, NoMerge: i % 5 == 0));
		host.Flush();
		host.Start();
		host.TryComplete();
		Assert.That(host.Completion.Wait(10_000), Is.True);
		Assert.That(rec.OrderViolations, Is.Zero);
		Assert.That(rec.Totals[0] + rec.Totals[1], Is.EqualTo(60));
		Assert.That(rec.Receives, Is.GreaterThan(2).And.LessThan(60));
	}

	[Test]
	public void A_Command_Sees_The_Held_Back_Messages() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 1, capacity: 64);
		for (var i = 0; i < 10; i++) host.TellDeferred(7, new(1, i));
		host.Flush();
		host.Save(7); // published right behind the messages, same run
		for (var i = 10; i < 20; i++) host.TellDeferred(7, new(1, i));
		host.Flush();
		host.Start();
		host.TryComplete();
		Assert.That(host.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Saved[7], Is.EqualTo(10));
		Assert.That(rec.Totals[7], Is.EqualTo(20));
		Assert.That(rec.Receives, Is.EqualTo(2));
	}

	[Test]
	public void More_Actors_Than_The_Window_All_Get_Their_Messages() {
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 1, capacity: 256);
		for (var i = 0; i < 250; i++) host.TellDeferred(i % 125, new(1, i));
		host.Flush();
		host.Start();
		host.TryComplete();
		Assert.That(host.Completion.Wait(10_000), Is.True);
		Assert.That(rec.Totals, Has.Count.EqualTo(125));
		Assert.That(rec.Totals.Values, Is.All.EqualTo(2));
		Assert.That(rec.OrderViolations, Is.Zero);
	}

	[TestCase(40)] // fewer actors than the merge window
	[TestCase(600)] // more: the window fills mid-run
	public void Under_Load_Merging_Keeps_A_Single_Writer_And_Every_Amount(int keys) {
		const int messages = 400_000;
		var rec = new Recorder();
		using var host = NewHost(rec, workers: 4, capacity: 256);
		host.Start();
		var rng = new Random(7);
		var expected = new long[keys];
		for (var i = 0; i < messages; i++) {
			var key = rng.Next(4) < 3 ? rng.Next(4) : rng.Next(keys); // a few hot keys
			var amount = rng.Next(1, 5);
			expected[key] += amount;
			host.TellDeferred(key, new(amount, i, NoMerge: i % 97 == 0));
			if (i % 64 == 63) host.Flush();
		}

		host.TryComplete();
		Assert.That(host.Completion.Wait(60_000), Is.True);
		Assert.That(rec.Overlaps, Is.Zero);
		Assert.That(rec.OrderViolations, Is.Zero);
		for (var k = 0; k < keys; k++)
			Assert.That(rec.Totals.GetValueOrDefault(k), Is.EqualTo(expected[k]), $"key {k}");
		TestContext.Out.WriteLine($"receives: {rec.Receives} for {messages} messages");
	}
}
