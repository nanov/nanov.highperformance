namespace Nanov.HighPerformance.Threading.Workers;

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using Nanov.HighPerformance.Threading.Workers.Internal;

/// <summary>
///   Multi-producer / single-consumer worker: <see cref="SpWorker{T, THandler}" /> for several producers.
///   Any number of threads may call <see cref="Dispatch" /> and <see cref="DispatchBatch" /> concurrently;
///   each claims its slots with one CAS and publishes them with one store (per item, or per batch). A
///   dedicated worker thread hands items to <typeparamref name="THandler" /> in claim order, so each
///   producer's items keep their order; items of different producers interleave. Blocks while the ring is
///   full. No per-message allocation.
/// </summary>
public sealed class MpWorker<T, THandler> : IDisposable, IWorkerQueue
	where THandler : struct, IWorkerHandler<T> {
	private readonly MpRingCore<T> _core;
	private THandler _handler;

	/// <param name="handler">The struct handler; copied into the worker.</param>
	/// <param name="capacity">Ring capacity (rounded up to a power of two).</param>
	/// <param name="threadName">Name of the worker thread.</param>
	/// <param name="releaseEvery">
	///   Publish freed slots every this-many items, and at every run end (0 = default,
	///   <c>max(1, min(32, capacity / 4))</c>). Each publish is a cross-core write and a fence on the worker
	///   thread: with producers that send batches into a ring that stays full, a step near
	///   <c>capacity / 4</c> measured about a quarter faster than the default.
	/// </param>
	public MpWorker(THandler handler, int capacity, string? threadName = null, int releaseEvery = 0) {
		_handler = handler;
		_core = new MpRingCore<T>(capacity, threadName ?? $"MpWorker<{typeof(T).Name}>", RunLoop, releaseEvery);
	}

	/// <summary>
	///   Completes when the worker has drained and exited. Cancelled by <see cref="Dispose" /> or the start
	///   token; faulted if Dispose gave up on a stuck handler.
	/// </summary>
	public Task Completion => _core.Completion;

	/// <summary>Approximate items claimed and not yet released. Lock-free, racy by a few.</summary>
	public int QueuedApprox => _core.QueuedApprox;

	/// <summary>Ring capacity (rounded up to a power of two).</summary>
	public int Capacity => _core.Capacity;

	/// <summary>
	///   Start the worker thread. When <paramref name="ct" /> is cancelled the worker stops immediately
	///   (drops pending items) and <see cref="Completion" /> resolves cancelled.
	/// </summary>
	public void Start(CancellationToken ct = default) => _core.Start(ct);

	/// <summary>
	///   No more items. The worker drains what was dispatched, then exits; a dispatch racing this call is
	///   either drained or returns false. A non-null <paramref name="exception" /> faults
	///   <see cref="Completion" />. True on the first call.
	/// </summary>
	public bool TryComplete(Exception? exception = null) => _core.TryComplete(exception);

	public void Dispose() => _core.Dispose();

	/// <summary>Enqueue one item; blocks while the ring is full. False once completed or disposed.</summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Dispatch(T item) => _core.TryEnqueue(item);

	/// <summary>
	///   Enqueue <paramref name="items" /> in order, one claim, one block copy and one publish per
	///   <see cref="Capacity" /> items: the multi-producer counterpart of <c>DispatchDeferred</c> +
	///   <c>Flush</c>. A run is contiguous: no other producer's item lands inside it. Blocks until each run fits.
	///   False once completed or disposed; runs claimed before that are still handled.
	/// </summary>
	public bool DispatchBatch(ReadOnlySpan<T> items) => _core.TryEnqueueBatch(items);

	/// <summary>
	///   <see cref="Dispatch" /> that never waits: false if the ring is full (retry later), or once completed
	///   or disposed.
	/// </summary>
	public bool TryDispatch(T item) => _core.TryEnqueueNow(item);

	/// <summary>
	///   Have the worker thread call the handler's <c>OnBatchEnd</c> soon, even if no items arrive: before
	///   the next claimed batch, or now if it is waiting. Any thread; requests made before it runs fold into one. For a
	///   handler that also has work that doesn't come through the ring.
	/// </summary>
	public void RequestBatchEnd() => _core.RequestBatchEnd();

	private void RunLoop() {
		try {
			var step = _core.ReleaseStep;
			var head = 0L;
			var pending = 0;
			var inRun = false;
			// Follow the published marks claim by claim (one mark read per claim, none per item). A run ends
			// when the claim at head is not published yet: publish the head, so an empty ring always means
			// everything is released before the worker waits, then OnBatchEnd, then wait. Producers that outpace
			// the handler keep the ring from ever running dry, so a run also ends after Capacity items, and
			// between claims when a batch end was requested.
			var runEnd = 0L;
			while (true) {
				var claimed = _core.TryClaimPublished(head, out var end);
				if (inRun && (!claimed || head >= runEnd || _core.BatchEndRequested)) {
					inRun = false;
					if (pending > 0) {
						_core.PublishHead(head);
						pending = 0;
					}

					_core.AcknowledgeBatchEnd();
					try {
						_handler.OnBatchEnd();
					}
					catch (Exception ex) {
						_handler.OnError(ex);
					}
				}

				if (!claimed && !_core.WaitForClaim(head, out end)) break;
				if (!inRun) {
					inRun = true;
					runEnd = head + _core.Capacity;
				}

				if (end == head) continue; // RequestBatchEnd: an empty run

				do {
					var item = _core.Take(head);
					head++;
					if (++pending >= step) {
						_core.PublishHead(head);
						pending = 0;
					}

					try {
						_handler.Handle(item);
					}
					catch (Exception ex) {
						_handler.OnError(ex);
					}
				} while (head != end && !_core.IsStopped);
			}
		}
		finally {
			var ex = _core.CompletionException();
			try {
				_handler.OnCompleted(ex);
			}
			catch (Exception onCompletedEx) {
				_handler.OnError(onCompletedEx);
			}

			_core.SetCompletion(ex);
		}
	}
}
