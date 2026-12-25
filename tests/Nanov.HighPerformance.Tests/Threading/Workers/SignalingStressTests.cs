namespace Nanov.HighPerformance.Tests.Threading.Workers;

using System.Diagnostics;
using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

/// <summary>
///   Lost-wakeup stress guards for SpRingCore's wake signaling (see SIGNALING INVARIANT). Tiny
///   capacities maximize empty↔non-empty / full↔non-full boundary churn — every crossing is a
///   park/signal opportunity — and high item counts (0.2–1M) make a lost wakeup a near-certain plateau, which the
///   stall watchdog turns into a fast failure instead of a hung run. Producer-side watchdog: Dispatch
///   blocks on a full ring, so a lost space wakeup would hang the producer — a plateauing
///   <c>dispatched</c> count fails fast instead.
/// </summary>
[TestFixture]
public class SignalingStressTests {
	// Shared observable state; the struct handlers write through this reference (house Rec pattern).
	// Expected/OutOfOrder are consumer-thread-only; Processed is read cross-thread via Volatile.
	private sealed class CountState {
		public int Expected;
		public int OutOfOrder;
		public int Processed;
	}

	private readonly struct CountingHandler : IWorkerHandler<int> {
		public void OnBatchEnd() { }
		private readonly CountState _state;
		private readonly int _sleepEvery;

		public CountingHandler(CountState state, int sleepEvery = 0) {
			_state = state;
			_sleepEvery = sleepEvery;
		}

		public void Handle(int item) {
			if (item != _state.Expected++) _state.OutOfOrder++;
			if (_sleepEvery > 0 && item % _sleepEvery == 0) Thread.Sleep(1);
			Volatile.Write(ref _state.Processed, _state.Expected);
		}

		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	private readonly struct AsyncCountingHandler : IAsyncWorkerHandler<int> {
		private readonly CountState _state;

		public AsyncCountingHandler(CountState state) => _state = state;

		// Completes synchronously — keeps the loop in its tight drain; the signaling churn under test
		// happens at the ring boundaries, not inside the handler.
		public ValueTask HandleAsync(int item, CancellationToken cancellationToken) {
			if (item != _state.Expected++) _state.OutOfOrder++;
			Volatile.Write(ref _state.Processed, _state.Expected);
			return default;
		}

		public void OnError(Exception error) { }
		public ValueTask OnCompletedAsync(Exception? error) => default;
	}

	private sealed class Taken {
		public readonly int[] Items;
		public int Count;
		public Taken(int n) => Items = new int[n];
	}

	private readonly struct TakenHandler : IWorkerHandler<int> {
		private readonly Taken _taken;
		public TakenHandler(Taken taken) => _taken = taken;
		public void Handle(int item) {
			_taken.Items[_taken.Count] = item;
			Volatile.Write(ref _taken.Count, _taken.Count + 1);
		}

		public void OnBatchEnd() { }
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	// The producer rewrites every slot the recall says is not taken: the consumer must see exactly those
	// rewritten. A slot taken in spite of the recall shows up with its old value.
	[Test]
	public void Recalled_Slots_Are_Never_Taken_Before_The_Rewrite() {
		const int rounds = 5_000, perRound = 24;
		var taken = new Taken(rounds * perRound);
		var expected = new int[rounds * perRound];
		using var worker = new SpWorker<int, TakenHandler>(new(taken), 64);
		worker.Start();
		var sent = 0;
		var midRun = 0; // recalls that left some of the round taken and some not
		for (var r = 0; r < rounds; r++) {
			for (var i = 0; i < perRound; i++) {
				expected[sent] = sent * 2;
				Assert.That(worker.DispatchDeferred(sent++ * 2), Is.True);
			}

			worker.Flush();
			Thread.SpinWait(r % 16);
			worker.Core.BeginRecall(out var from, out var to);
			Assert.That(to, Is.EqualTo(sent));
			for (var i = from; i != to; i++) {
				expected[i] |= 1;
				worker.Core.GetSlotRef(i) |= 1;
			}

			if (to - from is > 0 and < perRound) midRun++;

			worker.Core.EndRecall();
		}

		worker.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(worker.Completion, () => Volatile.Read(ref taken.Count), sent);
		Assert.That(taken.Items.AsSpan().SequenceEqual(expected), Is.True);
		Assert.That(midRun, Is.GreaterThan(20), "recalls must land mid-run to test anything");
	}

	[TestCase(1, ProducerRelease.Eager)]
	[TestCase(2, ProducerRelease.Eager)]
	[TestCase(1, ProducerRelease.Batched)]
	[TestCase(2, ProducerRelease.Batched)]
	[TestCase(64, ProducerRelease.Batched)]
	public void Sync_Churn_1M_Items_No_Lost_Wakeup(int capacity, ProducerRelease release) {
		var state = new CountState();
		using var w = new SpWorker<int, CountingHandler>(new CountingHandler(state), capacity, release: release);
		w.Start();

		const int n = 1_000_000;
		var dispatched = 0;
		var producer = Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.Dispatch(i);
				Volatile.Write(ref dispatched, i + 1);
			}
		});
		WorkerTestUtil.AwaitCompletionOrStall(producer, () => Volatile.Read(ref dispatched), n);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(n));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// An intermittent 1ms handler stall at tiny capacity keeps the ring full, so most dispatches cross
	// the full→non-full boundary — hammering the producer park + space-signal path specifically.
	[TestCase(1, ProducerRelease.Eager)]
	[TestCase(2, ProducerRelease.Eager)]
	[TestCase(1, ProducerRelease.Batched)]
	[TestCase(2, ProducerRelease.Batched)]
	[TestCase(64, ProducerRelease.Batched)]
	public void Sync_Blocked_Producer_Churn_No_Lost_Wakeup(int capacity, ProducerRelease release) {
		var state = new CountState();
		using var w = new SpWorker<int, CountingHandler>(new CountingHandler(state, sleepEvery: 1024), capacity,
			release: release);
		w.Start();

		const int n = 200_000;
		var dispatched = 0;
		var producer = Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.Dispatch(i);
				Volatile.Write(ref dispatched, i + 1);
			}
		});
		WorkerTestUtil.AwaitCompletionOrStall(producer, () => Volatile.Read(ref dispatched), n);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(n));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	private readonly struct BusyHandler : IWorkerHandler<int> {
		public void OnBatchEnd() { }
		private readonly CountState _state;

		public BusyHandler(CountState state) => _state = state;

		// Holds the worker for GapTicks(item), so a producer on a full ring waits that long.
		public void Handle(int item) {
			if (item != _state.Expected++) _state.OutOfOrder++;
			SpinFor(GapTicks(item));
			Volatile.Write(ref _state.Processed, _state.Expected);
		}

		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	// 0..199 us in 1 us steps. A sync waiter spins quietly for about 37 us, guards (flag up) for about
	// 37 us more, then parks (SYNC WAITERS in SpRingCore), so the sweep lands the other side's commit in
	// each phase and on both phase edges, many times.
	private static long GapTicks(int i) => i % 200 * (Stopwatch.Frequency / 1_000_000);

	private static void SpinFor(long ticks) {
		var until = Stopwatch.GetTimestamp() + ticks;
		while (Stopwatch.GetTimestamp() < until) Thread.SpinWait(1);
	}

	// One Dispatch per idle gap, and the next one only after the worker handled it: a lost item wake
	// cannot be rescued by a later commit, it shows as a stuck Processed count.
	[TestCase(ProducerRelease.Eager)]
	[TestCase(ProducerRelease.Batched)]
	public void Sync_Idle_Gap_Sweep_No_Lost_Wakeup(ProducerRelease release) {
		var state = new CountState();
		using var w = new SpWorker<int, CountingHandler>(new CountingHandler(state), 4, release: release);
		w.Start();

		const int n = 4000;
		for (var i = 0; i < n; i++) {
			SpinFor(GapTicks(i));
			Assert.That(w.Dispatch(i), Is.True);
			WorkerTestUtil.AwaitProgressSpinning(() => Volatile.Read(ref state.Processed), i + 1);
		}

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// The same sweep on MpWorker, whose consumer spins for about 75 us and then parks. One producer at a
	// time: with several, another one's send would rescue a lost wake.
	[Test]
	public void Mp_Idle_Gap_Sweep_No_Lost_Wakeup() {
		var state = new CountState();
		using var w = new MpWorker<int, CountingHandler>(new CountingHandler(state), 4);
		w.Start();

		const int n = 4000;
		for (var i = 0; i < n; i++) {
			SpinFor(GapTicks(i));
			Assert.That(w.Dispatch(i), Is.True);
			WorkerTestUtil.AwaitProgressSpinning(() => Volatile.Read(ref state.Processed), i + 1);
		}

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// The producer-side twin: a full ring of 1 or 2 and a handler that holds each item for the swept
	// gap, so every Dispatch waits for space through a different phase of WaitForSpaceSlow. A lost space
	// wake leaves the producer parked with the ring drained: Dispatched plateaus.
	[TestCase(1, ProducerRelease.Eager)]
	[TestCase(2, ProducerRelease.Eager)]
	[TestCase(1, ProducerRelease.Batched)]
	[TestCase(2, ProducerRelease.Batched)]
	public void Sync_Full_Ring_Gap_Sweep_No_Lost_Wakeup(int capacity, ProducerRelease release) {
		var state = new CountState();
		using var w = new SpWorker<int, BusyHandler>(new BusyHandler(state), capacity, release: release);
		w.Start();

		const int n = 4000;
		var dispatched = 0;
		var producer = Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.Dispatch(i);
				Volatile.Write(ref dispatched, i + 1);
			}
		});
		WorkerTestUtil.AwaitCompletionOrStall(producer, () => Volatile.Read(ref dispatched), n);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(n));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	[TestCase(1)]
	[TestCase(2)]
	public void Async_Churn_1M_Items_No_Lost_Wakeup(int capacity) {
		var state = new CountState();
		using var w = new AsyncSpWorker<int, AsyncCountingHandler>(new AsyncCountingHandler(state), capacity);
		w.Start();

		const int n = 1_000_000;
		var dispatched = 0;
		var producer = Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.Dispatch(i);
				Volatile.Write(ref dispatched, i + 1);
			}
		});
		WorkerTestUtil.AwaitCompletionOrStall(producer, () => Volatile.Read(ref dispatched), n);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(n));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// Deterministic async idle-park wake: parks the ThreadPool loop on the armed AsyncAutoResetEvent
	// (no spin phase on the async side), then a lone Dispatch must complete — a skipped Set on the
	// armed waiter fails AwaitProgress instead of hanging.
	[Test]
	public void Async_Dispatch_Wakes_A_Parked_Loop() {
		var state = new CountState();
		using var w = new AsyncSpWorker<int, AsyncCountingHandler>(new AsyncCountingHandler(state), 4);
		w.Start();

		Thread.Sleep(150); // the loop finds the ring empty and arms the async wait
		Assert.That(w.Dispatch(0), Is.True);
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref state.Processed), 1);

		Thread.Sleep(150); // loop re-arms (ring drained, empty again)
		Assert.That(w.Dispatch(1), Is.True);
		WorkerTestUtil.AwaitProgress(() => Volatile.Read(ref state.Processed), 2);

		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), 2);
	}
}
