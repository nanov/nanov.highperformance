# Disruptor notes: producer batching, consumer batches, wait/wake

Source read 2026-12-19 from shallow clones of `master`:
[disruptor-rs](https://github.com/nicholassm/disruptor-rs) (4.4.0),
[LMAX Disruptor](https://github.com/LMAX-Exchange/disruptor),
[Disruptor-net](https://github.com/disruptor-net/Disruptor-net).
Paths below are relative to each repo root. "Unverified" means I found no source or published number for it.

Our setting: one Kafka thread fans out to 4–8 SPSC rings. Each consumer currently sees runs of ~1 item (60–100 ns/msg) instead of longer runs (~20 ns/msg).

## 1. disruptor-rs

**(a) Mechanism.** `src/producer/single.rs`: `batch_publish(n, |iter| ...)` claims `n` slots with `next_sequences(n)`, hands a `MutBatchIter` over them, then publishes once:

```rust
updates(iter);
self.producer_barrier.publish(upper);   // one Release store of the cursor
self.sequence += n;
```

The gating cache is `sequence_clear_of_consumers`. The consumer cursor is read only when `sequence_clear_of_consumers < n_next`. `batch_publish` busy-loops on `next_sequences(n).is_err()` when the ring is full. `Cursor` (`src/cursor.rs`) is a `CachePadded<AtomicI64>` with Release store and Acquire load. There is no fence and no CAS on the SPSC path.

The consumer (`src/consumer.rs`) reads the barrier once, runs `while available >= sequence { ... end_of_batch = available == sequence ... }` and stores its cursor once per run. `EventPoller::take(limit)` caps the run size, and the guard's `Drop` publishes the consumer cursor.

Wait strategies (`src/wait_strategies.rs`): `BusySpin`, `BusySpinWithSpinLoopHint`, `Sleep`. There is no blocking or wake-up strategy at all, so the producer never signals anyone. Core pinning goes through `core_affinity` and is a no-op on macOS (`src/affinity.rs`).

**Measured** (README, 2016 MacBook, criterion mean per element, SPSC, `benches/spsc.rs`): burst 1 = 32 ns, burst 10 = 9 ns, burst 100 = 8 ns. Throughput went from 31.7 M/s to 117 M/s. This is the same ~3.5x gap we see. The README says batch publication "should be used whenever possible for best latency and throughput".

**(b) Applies?** Yes, directly: SPSC, one cursor store per batch. It is a single ring, though, and the batch size must be known up front.

**(c) Idea.** A `Flush()` that does one `Volatile.Write(Tail)` for all pending slots is exactly this. Risk: low. The rs numbers come from a busy-spin consumer, so with parking the gain also depends on the wake path (section 2).

## 2. LMAX Disruptor (Java)

**(a) Producer.** `SingleProducerSequencer.java` keeps `nextValue` and `cachedValue` (gating cache) as plain fields between 56-byte pads. `next(n)` only advances `nextValue`. `publish(lo, hi)` is `publish(hi)`:

```java
public void publish(final long sequence) {
    cursor.set(sequence);                 // releaseFence + plain store
    waitStrategy.signalAllWhenBlocking();
}
```

Slow path in `next(n)`, taken when the cache says the ring is full:

```java
cursor.setVolatile(nextValue);  // StoreLoad fence
while (wrapPoint > (minSequence = Util.getMinimumSequence(gatingSequences, nextValue)))
    LockSupport.parkNanos(1L); // TODO: Use waitStrategy to spin?
```

`setVolatile` (`Sequence.java`) is releaseFence + store + fullFence. In effect, everything claimed so far is published before the producer blocks on a full ring. The consumer can then drain, so the producer cannot deadlock waiting on slots it is holding back itself. This is the "publish then block" rule from our plan, already in Java's code.

**(a) Consumer.** `BatchEventProcessor.processEvents`:

```java
final long endOfBatchSequence = min(nextSequence + batchLimitOffset, availableSequence);
eventHandler.onBatchStart(endOfBatchSequence - nextSequence + 1, availableSequence - nextSequence + 1);
... onEvent(event, seq, seq == endOfBatchSequence) ...
sequence.set(endOfBatchSequence);
```

`maxBatchSize` comes from `BatchEventProcessorBuilder`, default `Integer.MAX_VALUE`. `onBatchStart(batchSize, queueDepth)` gives the handler both numbers. `BatchRewindStrategy` plus `RewindableException` replays the batch from `startOfBatchSequence`, which suits transaction-per-batch handlers (`40_batch_rewind_use_case.adoc`). `setSequenceCallback` lets a handler release slots early ("Early Release", user guide).

**(a) Wait strategies.**
- `BlockingWaitStrategy.signalAllWhenBlocking` does `synchronized(mutex){ notifyAll(); }` on every publish, whether or not anyone waits.
- `LiteBlockingWaitStrategy` is the "only signal if waiting" variant. The waiter does `signalNeeded.getAndSet(true)`, rechecks the cursor, then `wait()`. The publisher does `if (signalNeeded.getAndSet(false)) { synchronized… notifyAll }`. That is an atomic RMW (full fence) on every publish. The Javadoc says it "shows performance improvements on microbenchmarks" but "should be considered experimental as I have not full proved the correctness". No numbers are given (unverified).
- `SleepingWaitStrategy`: spin 100, `Thread.yield()` 100, then `parkNanos`. The docs say ~60 µs on Linux, and the producer does nothing to wake the consumer.
- `YieldingWaitStrategy`: spin, then yield.
- `PhasedBackoffWaitStrategy`: spin, then yield after a timeout, then a fallback strategy.
- `TimeoutBlockingWaitStrategy`: blocking with a timeout.

**Measured?** `src/perftest/.../OneToOneSequencedBatchThroughputTest.java` (BATCH_SIZE = 10, `rb.next(10)` / `rb.publish(lo, hi)`) exists, but no results are committed. The changelog says batch claim "can give a significant throughput increase" with no number. The "Batching Effect" section in `disruptor.adoc` (consumer catch-up) is a qualitative claim. All unverified.

**(b) Applies?** The sequencer and consumer loop map one-to-one onto our SPSC ring. Lite's handshake is the same Dekker pattern as our parked flag.

**(c) Ideas.**
1. When the ring is full, publish all pending slots with a full fence before blocking. Risk: none. Skipping it can deadlock.
2. Do the "is a waiter parked?" check once per publish, not once per item. Batching amortises the fence (StoreLoad between `Tail` store and flag load, `Interlocked.MemoryBarrier()` or an `Interlocked.Exchange` on the flag). Risk: a missed wake if the fence is dropped. A plain load after a store is not ordered on x86 or ARM.
3. Pass the actor handler `endOfBatch` or `onBatchStart(batchSize, queueDepth)` so it can flush its own downstream work once per run.

## 3. Disruptor-net

**(a) Producer.** `src/Disruptor/SingleProducerSequencer.cs` ports the Java design. `NextInternal` is `AggressiveInlining`, and the full-ring branch is a separate `[NoInlining] NextInternalOnWrapPointReached`, which does `_cursor.SetValueVolatile(current)` (`Volatile.Write` + `Thread.MemoryBarrier()`) and then an `AggressiveSpinWait` loop. The producer-private fields sit together on their own line:

```csharp
[StructLayout(LayoutKind.Explicit, Size = 128 + 8)]
internal struct PaddedSequences { [FieldOffset(64)] public long NextValue; [FieldOffset(72)] public long GatingSequenceCache; }
```

`Publish` skips the wait-strategy call entirely for spin strategies:

```csharp
_cursor.SetValue(sequence);
if (_isBlockingWaitStrategy) _waitStrategy.SignalAllWhenBlocking();
```

The batch API (`ValueRingBuffer`1.cs`, same in `RingBuffer`1.cs`) is a struct scope that publishes on dispose:

```csharp
using (var scope = ringBuffer.PublishEvents(2)) { ref var e = ref scope.Event(0); ... }   // Dispose => Publish(start, end)
```

`TryPublishEvents(count)` returns a nullable scope.

**(a) Consumer.** `Processing/BatchEventProcessor.cs` is generic over `TPublishedSequenceReader`, `TEventHandler` and `TBatchSizeLimiter`, so the JIT specialises them as structs. It calls `_eventHandler.OnBatch(EventBatch<T>, nextSequence)` once per run, then `_sequence.SetValue(nextSequence - 1)`. `RingBuffer.GetBatch(lo, hi)` cuts the batch at the array end when it wraps: `length = index1 <= index2 ? ... : _bufferSize - index1`. A wrapped run is delivered as two calls. `EventBatch<T>` is kept at 16 bytes on purpose. The author's comment says "I suspect that the JIT has optimizations for small structs that do not apply beyond 16 bytes" (a suspicion, not a measurement). `AsSpan()` is recommended for enumeration, and `Benchmarks/RingBufferBatchingBenchmarks.cs` exists, but no results are committed (unverified).

**(a) JIT tricks.**
- `Util/StructProxy.cs` uses Reflection.Emit to wrap class handlers in generated structs for devirtualisation. It is marked `[RequiresDynamicCode]`, so it is not AOT-safe.
- `Util/InternalUtil.cs` reads array elements without bounds checks through InlineIL (Fody).
- The ring array is padded at both ends (`_bufferPadRef`).

**(a) Wait strategies.** `BlockingWaitStrategy` and `BlockingSpinWaitWaitStrategy` lock plus `PulseAll` on every publish, like Java. There is no Lite variant. `AsyncWaitStrategy` keeps a waiter list under a lock and completes `ManualResetValueTaskSourceCore` with `RunContinuationsAsynchronously = true`, and it also takes the lock on every publish. `HybridSpinWaitStrategy` lets each consumer pick spin or blocking by tag. Timeout variants exist.

**Measured?** PerfTests have `*_BatchPublisher` variants (OneToOne Value/Unmanaged/Sequencer). No published numbers were found in the repo (unverified).

**(b/c) Applies.** The `using` scope with publish-on-dispose is a good API for the "I know the count" case. Its risk is low. It does not cover deferred publishing across calls. Use type-level struct generics, which the repo already uses, rather than emitted proxies.

## Fan-out specifics

None of the three batches across rings or defers publication past the call. Every batch is explicit (`next(n)`, `batch_publish(n)`, `PublishEvents(n)`), so "defer until N or Flush" is our own policy. Their native fan-out is one ring with many consumers, each filtering by `sequence % k` (rs README, "Splitting Workload"). That ties every actor to the slowest one through the min-gating sequence, and it partitions by sequence, not by key, so it does not fit actors.

Risks specific to our policy:
- **Forgotten flush.** Items stall in an unpublished state. Flush before every Kafka poll that may block, and on producer idle.
- **"Parked?" check.** This is only a latency hint, so in the deferred path it can be a plain `Volatile.Read`. The fence is needed only on the actual publish that decides whether to wake.
- **A consumer that is spinning, not yet parked, sees nothing until N or Flush.** Latency is bounded by the poll-loop period.

## Ranked: adopt

1. **One `Tail` release-store per flush** (rs `apply_updates`, Java `publish(lo, hi)`). **Measured**: rs 32 → 9 ns/element at burst 10.
2. **Publish pending slots, with a full fence, before blocking on a full ring** (Java and .NET `next()` slow path). Correctness, not speed. Source-verified.
3. **Do the wake check once per publish, behind a Dekker fence, and skip `Set()` when no waiter** (Lite's `signalNeeded`). Batching amortises the fence. The gain is folklore ("microbenchmarks", no numbers, marked experimental).
4. **Hand the actor the run: `ReadOnlySpan<T>` split at the wrap, plus `endOfBatch`/`queueDepth`** (net `EventBatch`, Java `onBatchStart`). Lets actors amortise downstream work. Not measured in the repos.
5. **Keep the producer-private fields (pending tail, cached Head, pending count) together on one padded line** (net `PaddedSequences`). Standard practice, not measured here.

Optional: a consumer max-batch limit (Java `maxBatchSize`, net `IBatchSizeLimiter`) if producer bursts approach ring capacity.

## Avoid

- Taking a lock or signalling on every publish (Java and .NET `BlockingWaitStrategy`).
- Reflection.Emit struct proxies (not AOT).
- A shared ring with modulo-filtering consumers for fan-out.
- Unbounded deferral without a guaranteed `Flush()` point.
