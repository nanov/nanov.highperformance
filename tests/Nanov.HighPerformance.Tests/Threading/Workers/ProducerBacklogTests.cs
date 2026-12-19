namespace Nanov.HighPerformance.Tests.Threading.Workers;

using Nanov.HighPerformance.Threading.Workers;
using NUnit.Framework;

/// <summary>
///   The producer backlog (SpWorker's <c>overflow</c>): a full ring sends deferred items to a producer-side
///   backlog instead of blocking; only a full backlog blocks. The backlog moves into the ring in batches on
///   the producer's calls. Order must hold across ring, staging and backlog, and nothing may be lost.
/// </summary>
[TestFixture]
public class ProducerBacklogTests {
	private sealed class OrderState {
		public int Expected;
		public int OutOfOrder;
		public int Processed;
		public ManualResetEventSlim? Gate;
		public ManualResetEventSlim? Entered;
	}

	private readonly struct OrderHandler : IWorkerHandler<int> {
		private readonly OrderState _state;
		private readonly int _sleepEvery;

		public OrderHandler(OrderState state, int sleepEvery = 0) {
			_state = state;
			_sleepEvery = sleepEvery;
		}

		public void Handle(int item) {
			if (item == 0 && _state.Gate is not null) {
				_state.Entered!.Set();
				_state.Gate.Wait();
			}

			if (item != _state.Expected++) _state.OutOfOrder++;
			if (_sleepEvery > 0 && item % _sleepEvery == 0) Thread.Sleep(1);
			Volatile.Write(ref _state.Processed, _state.Expected);
		}

		public void OnBatchEnd() { }
		public void OnError(Exception error) { }
		public void OnCompleted(Exception? error) { }
	}

	// Ring 16, backlog 64, worker gated inside item 0 (its slot not yet released): items 0..15 fill the
	// ring, 16..79 fill the backlog without blocking, item 80 blocks. Ungating drains everything in order.
	[TestCase(ProducerRelease.Eager)]
	[TestCase(ProducerRelease.Batched)]
	public void A_Full_Ring_Backlogs_And_Only_A_Full_Backlog_Blocks(ProducerRelease release) {
		var state = new OrderState { Gate = new(false), Entered = new(false) };
		using var w = new SpWorker<int, OrderHandler>(new OrderHandler(state), 16, release: release, overflow: 64);
		w.Start();

		Assert.That(w.DispatchDeferred(0), Is.True);
		w.Flush();
		Assert.That(state.Entered!.Wait(2000), Is.True);

		var fill = Task.Run(() => {
			for (var i = 1; i < 80; i++)
				if (!w.DispatchDeferred(i)) return false;
			return true;
		});
		Assert.That(fill.Wait(2000), Is.True, "ring + backlog must absorb 80 items without blocking");
		Assert.That(fill.Result, Is.True);
		Assert.That(w.Backlogged, Is.EqualTo(64));

		var blocked = Task.Run(() => w.DispatchDeferred(80));
		Assert.That(blocked.Wait(50), Is.False, "a full backlog blocks the producer");

		state.Gate!.Set();
		Assert.That(blocked.Wait(5000), Is.True, "freed ring space must release the blocked producer");
		Assert.That(w.FlushAll(), Is.True);
		Assert.That(w.Backlogged, Is.Zero);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), 81);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(81));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	[Test]
	public void Flush_Moves_The_Backlog_Without_Blocking() {
		var state = new OrderState { Gate = new(false), Entered = new(false) };
		using var w = new SpWorker<int, OrderHandler>(new OrderHandler(state), 4, overflow: 16);
		w.Start();
		w.DispatchDeferred(0);
		w.Flush();
		Assert.That(state.Entered!.Wait(2000), Is.True);
		for (var i = 1; i < 10; i++) w.DispatchDeferred(i);
		var backlogged = w.Backlogged;
		Assert.That(backlogged, Is.GreaterThan(0));

		var flush = Task.Run(w.Flush);
		Assert.That(flush.Wait(2000), Is.True, "Flush must not block on a full ring");

		state.Gate!.Set();
		WorkerTestUtil.AwaitProgress(() => {
			w.Flush(); // the backlog drains on the producer's calls
			return Volatile.Read(ref state.Processed);
		}, 10);
		Assert.That(w.Backlogged, Is.Zero);
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// A plain Dispatch after backlogged items must not overtake them.
	[Test]
	public void Dispatch_After_Backlog_Keeps_Order() {
		var state = new OrderState { Gate = new(false), Entered = new(false) };
		using var w = new SpWorker<int, OrderHandler>(new OrderHandler(state), 4, overflow: 16);
		w.Start();
		w.DispatchDeferred(0);
		w.Flush();
		Assert.That(state.Entered!.Wait(2000), Is.True);
		for (var i = 1; i < 10; i++) w.DispatchDeferred(i);

		var send = Task.Run(() => w.Dispatch(10));
		Assert.That(send.Wait(50), Is.False, "Dispatch publishes the backlog first, so it waits for space");
		state.Gate!.Set();
		Assert.That(send.Wait(5000), Is.True);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), 11);
		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(11));
		Assert.That(state.OutOfOrder, Is.Zero);
	}

	// Churn: tiny rings and backlogs keep both full, so items cross ring / staging / backlog constantly.
	[TestCase(2, 4, ProducerRelease.Eager, 0)]
	[TestCase(2, 4, ProducerRelease.Batched, 0)]
	[TestCase(8, 64, ProducerRelease.Batched, 0)]
	[TestCase(64, 256, ProducerRelease.Batched, 0)]
	[TestCase(2, 4, ProducerRelease.Batched, 1024)]
	[TestCase(16, 64, ProducerRelease.Eager, 1024)]
	public void Churn_Delivers_Everything_In_Order(int capacity, int overflow, ProducerRelease release,
		int sleepEvery) {
		var state = new OrderState();
		using var w = new SpWorker<int, OrderHandler>(new OrderHandler(state, sleepEvery), capacity, release: release,
			overflow: overflow);
		w.Start();

		var n = sleepEvery > 0 ? 200_000 : 1_000_000;
		var dispatched = 0;
		var producer = Task.Run(() => {
			for (var i = 0; i < n; i++) {
				w.DispatchDeferred(i);
				if (i % 100 == 99) w.Flush();
				Volatile.Write(ref dispatched, i + 1);
			}

			w.FlushAll();
		});
		WorkerTestUtil.AwaitCompletionOrStall(producer, () => Volatile.Read(ref dispatched), n);
		w.TryComplete();
		WorkerTestUtil.AwaitCompletionOrStall(w.Completion, () => Volatile.Read(ref state.Processed), n);

		Assert.That(Volatile.Read(ref state.Processed), Is.EqualTo(n));
		Assert.That(state.OutOfOrder, Is.Zero);
	}
}
