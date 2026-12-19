namespace Nanov.HighPerformance.Threading.Workers;

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using Nanov.HighPerformance.Threading.Workers.Internal;

/// <summary>
///   Single-producer / single-consumer buffered worker with zero per-message allocation.
///   - Producer calls <see cref="Dispatch" /> on its own thread; blocks if the buffer is full.
///   - A dedicated worker thread invokes <typeparamref name="THandler" />'s <c>Handle</c> for each
///     item in order. The handler is a <see langword="struct" /> constrained to
///     <see cref="IWorkerHandler{T}" />, so its calls devirtualize and inline — no virtual dispatch
///     on the hot path.
///   - Backpressure via user-mode / kernel fallback <see cref="ManualResetEventSlim" /> waits — no
///     heap allocations per message.
///   For zero-copy over large structs use <see cref="ValueSpWorker{T, THandler}" /> instead.
/// </summary>
public sealed class SpWorker<T, THandler> : IDisposable, IWorkerQueue
	where THandler : struct, IWorkerHandler<T> {
	private readonly SpRingCore<T> _core;
	private THandler _handler; // mutable struct — calls go through this field so state persists

	/// <param name="handler">The struct handler; copied into the worker.</param>
	/// <param name="capacity">Ring capacity (rounded up to a power of two).</param>
	/// <param name="threadName">Name of the worker thread.</param>
	/// <param name="release">How the worker frees slots for a producer waiting on a full ring.</param>
	/// <param name="releaseEvery">
	///   Worker-side release step: publish freed slots every this-many items, and at every run end
	///   (0 = default, <c>max(1, min(32, capacity / 4))</c>). Larger steps mean fewer cross-core writes;
	///   a producer on a full ring then sees space in larger, rarer chunks.
	/// </param>
	/// <param name="overflow">
	///   Producer-side backlog for <see cref="DispatchDeferred" />, in items (0 = none): when the ring is
	///   full, items queue here instead of blocking, and move into the ring as one batch once it has room.
	///   Only a full backlog blocks. The backlog drains only on the producer's calls (<see cref="Flush" />,
	///   later dispatches), so with it the producer must keep calling <see cref="Flush" /> until
	///   <see cref="Backlogged" /> is 0, or end with <see cref="FlushAll" />.
	/// </param>
	public SpWorker(THandler handler, int capacity, string? threadName = null,
		ProducerRelease release = ProducerRelease.Eager, int overflow = 0, int releaseEvery = 0) {
		_handler = handler;
		_core = new SpRingCore<T>(capacity, threadName ?? $"SpWorker<{typeof(T).Name}>", RunLoop) {
			BatchedRelease = release == ProducerRelease.Batched
		};
		if (overflow > 0) _core.EnableOverflow(overflow);
		_core.SetReleaseStep(releaseEvery);
	}

	/// <summary>Completes when the worker has drained and exited (after TryComplete() or Dispose()).</summary>
	public Task Completion => _core.Completion;

	/// <summary>Approximate items currently queued (<c>Tail − Head</c>). Lock-free, racy by a few.</summary>
	public int QueuedApprox => _core.QueuedApprox;

	/// <summary>Ring capacity (rounded up to a power of two).</summary>
	public int Capacity => _core.Capacity;

	/// <summary>
	///   Start the worker thread. Optionally pass a CancellationToken — when cancelled,
	///   the worker stops immediately (drops pending items) and <see cref="Completion" />
	///   resolves with an <see cref="OperationCanceledException" />.
	/// </summary>
	public void Start(CancellationToken ct = default) => _core.Start(ct);

	/// <summary>
	///   Signal that no more items will be dispatched. The worker drains remaining items and then
	///   exits. Optionally pass an exception — if non-null, <see cref="Completion" /> resolves faulted
	///   with it. Returns true on first call, false if already completed.
	/// </summary>
	public bool TryComplete(Exception? exception = null) => _core.TryComplete(exception);

	public void Dispose() => _core.Dispose();

	/// <summary>
	///   Enqueue an item. Returns false if the worker has been completed or disposed
	///   (item is not enqueued). Returns true if successfully enqueued. Blocks if the buffer is full.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool Dispatch(T item) => _core.TryEnqueue(item);

	/// <summary>
	///   Enqueue an item WITHOUT publishing it yet. Staged items become visible to the worker together, as
	///   one run, on <see cref="Flush" /> — so the worker drains them in one claim and one wake instead of
	///   one per item. They are also published automatically once <c>max(1, min(32, capacity / 4))</c> have
	///   accumulated, before the producer blocks on a full ring, and before a plain <see cref="Dispatch" />.
	///   Call <see cref="Flush" /> at the end of each batch (e.g. after each bounded poll); until then up to
	///   that many items can sit unpublished. Same single-producer contract and blocking back-pressure as
	///   <see cref="Dispatch" />. Returns false if the worker has been completed or disposed.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool DispatchDeferred(T item) => _core.TryEnqueueDeferred(item);

	/// <summary>
	///   Publish every item staged by <see cref="DispatchDeferred" />, as one run. A no-op if nothing is
	///   staged. Call it on the producer thread, and before <see cref="TryComplete" />: staged items are not
	///   part of the drain until they are published.
	/// </summary>
	public void Flush() => _core.Flush();

	/// <summary>
	///   Like <see cref="Flush" />, but blocks until the whole backlog is in the ring. Producer thread only.
	///   False if the worker stopped accepting meanwhile.
	/// </summary>
	public bool FlushAll() => _core.FlushAll();

	/// <summary>Items waiting in the producer backlog (not yet in the ring). Producer thread only.</summary>
	public int Backlogged => _core.Backlogged;

#if WORKER_DIAGNOSTICS
	/// <summary>Diagnostic builds only: this worker's ring wait / park / wake counters.</summary>
	public RingDiagnostics Diagnostics => _core.Diagnostics;
#endif

	private void RunLoop() {
		try {
			// Claim the whole available run, drain it item-by-item, batching the Head publishes: each
			// slot is still copied out + cleared per item (TryTake), but Head is published only every
			// _flushThreshold items, at the run boundary, or immediately when the producer is parked
			// (ShouldFlush, warm-line read) — cutting the per-item volatile Head write and the
			// producer-side fullness-refresh misses while keeping a parked producer's wait bounded by
			// the one handler currently running. The run-boundary flush runs before every re-claim (and
			// thus before every park): an empty ring implies everything is published — no deadlock.
			while (_core.TryClaimRun(out var head, out var available)) {
				var pending = 0;
				while (head != available && _core.TryTake(head, out var item)) {
					head++;
					pending++;
					if (_core.ShouldFlush(pending)) {
						_core.PublishHead(head);
						pending = 0;
					}

					try {
						_handler.Handle(item);
					}
					catch (Exception ex) {
						_handler.OnError(ex);
					}
				}

				if (pending > 0) _core.PublishHead(head);

				// End of run, before the next claim (and so before any wait): a stage that batched
				// downstream flushes here, so nothing it staged is stranded while this worker is idle.
				try {
					_handler.OnBatchEnd();
				}
				catch (Exception ex) {
					_handler.OnError(ex);
				}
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
