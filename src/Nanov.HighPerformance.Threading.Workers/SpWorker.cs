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
	public SpWorker(THandler handler, int capacity, string? threadName = null,
		ProducerRelease release = ProducerRelease.Eager, int releaseEvery = 0) {
		_handler = handler;
		_core = new SpRingCore<T>(capacity, threadName ?? $"SpWorker<{typeof(T).Name}>", RunLoop) {
			BatchedRelease = release == ProducerRelease.Batched
		};
		_core.SetReleaseStep(releaseEvery);
	}

	/// <summary>
	///   Completes when the worker has drained and exited. Cancelled by <see cref="Dispose" /> or the start
	///   token; faulted if Dispose gave up on a stuck handler.
	/// </summary>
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
	///   Signal that no more items will be dispatched. Call it on the producer side, after the last
	///   dispatch: a dispatch racing it from another thread may be accepted and then not handled. The worker drains remaining items and then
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
	///   <see cref="Dispatch" />. Returns false if the worker has been completed or disposed; items still staged
	///   at that point are lost.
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
	///   Producer side: true if the next <see cref="Dispatch" /> or <see cref="DispatchDeferred" /> will not
	///   wait for space. A producer that feeds several workers checks it before a send that would block, and
	///   flushes what it staged for the others first, so they don't sit idle while it waits.
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public bool HasRoom() => _core.HasRoom();

	/// <summary>The ring, for the actor host: it takes back messages a stuck worker hasn't reached.</summary>
	internal SpRingCore<T> Core => _core;

	private void RunLoop() {
		try {
			// Claim the whole available run, drain it item-by-item, batching the Head publishes: each
			// slot is still copied out + cleared per item (TryTake), but Head is published only every
			// _flushThreshold items, at the run boundary, or immediately when the producer's parked flag
			// is up (ShouldFlush, warm-line read; the flag goes up after the producer's quiet spin
			// phase) — cutting the per-item volatile Head write and the producer-side fullness-refresh
			// misses while keeping a flagged producer's wait bounded by the one handler currently
			// running. The run-boundary flush runs before every re-claim (and thus before every park):
			// an empty ring implies everything is published — no deadlock.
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
