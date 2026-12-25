# Decision & learnings log

Durable, human-curated record of decisions, trade-offs, and hard-won findings worth keeping.
This is the *promoted* subset of session work — not an auto-log. Read it before revisiting
architecture, throughput, or concurrency choices so we don't re-litigate settled ground.

**Append newest at the top.** Keep entries terse: what was decided/learned, why, and the
implication ("so don't…"). If something becomes a permanent rule, move it into `CLAUDE.md`.

---

## 2026-12-25 — The dispatcher never waits for one worker (preferred over the router)

Decided: `ActorDispatcher` stays the one multi-producer front, fixed so a stuck worker holds up only the
senders to the stuck actor. How it works: `docs/actors/DESIGN.md` section 5.6.
- **Charge the key, not the source.** The entry below planned a handle per source. A budget per key
  needs no API change and also covers sources that send to everything (HTTP).
- **Parking alone wasn't enough.** Actors that were merely queued behind the stuck one stayed pinned to
  it, their budgets filled, and everyone blocked within a second (119 trapped keys, ring 128). Hence the
  rescue: the dispatcher takes back what a stuck worker holds and moves it, actor by actor.
- **The worker can only be frozen inside an actor's code** (`BalancedWorker.TryBeginTakeBack`). It checks a
  flag when it comes out; the dispatcher pays the fences for both with a process-wide barrier. The first
  version stopped the ring's consumer per slot instead: it cost a check in `SpRingCore.TryTake` and could
  not reach messages held back for merging.
- **Memory is a hard limit, not a side effect of the budgets** (`MaxQueued`, asked for by the user). The
  dispatcher itself refuses to park beyond `maxParked`. How large a merged message gets is the actor
  author's responsibility (user, 2026-12-25): a `TryMerge` that appends to a list still grows without limit.
- **Rescue by time, never by progress.** The first version called a worker stuck once the others had
  finished 256 messages (~5 µs). It fired on busy workers and made the normal case 10–30× slower, since
  each recall interrupts every core (~0.2 ms). It also never fired once traffic stopped. Now a 5 ms
  one-shot timer, armed only while work is unfinished.
- Measured (M4 Pro, load 10–14, old and new alternated): normal case 26–46 ns/msg, old 22–73; latency
  medians equal (0.7–1.1 µs). One actor stuck for 2 s: before, both sources stopped within 0.7 s; now 500k/s
  and 5k/s run at full rate, the second source's p99 4–190 µs. Linux/x64 numbers still to do.
- **Untested:** the signal in `BalancedWorker.OnBatchEnd`. Removing it fails no test (the losing window is
  a few ns); it is there on the ordering argument in its comment.

## 2026-12-20 — A full worker stalls every producer; a side queue alone is just capacity

One dispatcher thread feeds every worker, so a full worker blocks it, and every producer behind the
shared inbox with it, even those that never send to that worker's keys.
- **Fixed (bug):** before the sender waits on a full worker it publishes what it staged for the others
  (`SpWorker.HasRoom()`; both hosts). Before, up to 31 staged messages per worker sat invisible while
  the sender waited: the other workers idled with work in their own rings.
- **Rejected:** a per-worker overflow queue on the sender that still blocks when it fills. It is the
  tail of the worker's FIFO, i.e. a bigger ring: it postpones the stall, nothing more. Skipping
  stuck messages inside the inbox ring is worse (contiguous Head pins it one lap later).
- **The real lever is who blocks, not queue size (enhancement, not built):** a dispatcher that never
  waits on a worker ring, parks messages per worker, and charges each parked message to its source
  (one handle per Kafka partition, limit 32–64). Only sources feeding the stuck keys block. With a
  slow actor whose keys arrive from every source, all still block eventually: irreducible with
  bounded memory.
- **Amplifier (enhancement, cheap):** Done is published every 32 handled or at run end, and Batched
  release frees slots every capacity/2; a slow actor means no run end, so keys A already handled
  stay pinned to A. Publish Done and free slots per item while the sender waits on that worker.

## 2026-12-20 — Merging actor messages: on the workers, not the dispatcher

An actor opts in with `static bool Merges => true` + `static bool TryMerge(key, ref pending, in next)`
(static virtual members of `IActor`, default off: a JIT-time constant, so non-merging actors pay
nothing). `BalancedWorker` holds back one message per actor for the run it drains (window: 64 actors),
folds later ones in, delivers at run end or when the window fills.
- **Why the workers:** the dispatcher is the ceiling (~80 ns/msg) and the workers sit 30–60% idle, so
  the fold runs where there is headroom.
- **The invariant:** Done is published only after every held-back message is received, so a key
  can't move to another worker while one of its messages is held. A window flush must happen BEFORE
  counting the envelope that triggered it (the review caught the opposite order).
- A refused merge or a command (Load/Save/Unload) delivers the held-back message first: per-actor order
  holds. `ActorHost` (static hashing) doesn't merge.
- Measured: a hot-key load test went from 400k messages to ~100–118k receives. Throughput not yet
  measured (machine at load 30+).

## 2026-12-20 — Multi-producer: MpWorker + ActorDispatcher (M4)

Several producers (consume threads, request handlers) must reach the same actors; cross-producer order
doesn't matter, per-producer order does, and static hashing is out. Placement in `BalancedActorHost` is
single-sender by design, so it stays single-threaded: producers hand batches to an `MpWorker`
(Disruptor multi-producer sequencer), whose thread is the host's only sender (`ActorDispatcher`).
- **A lock around the host doesn't scale:** each hand-off moves the route table and ring cursors to
  another core; time under the lock went from ~40 to 70–110 ns/msg with 2–4 producers. The dispatcher
  thread keeps them on one core.
- **Dispatcher ceiling ≈ 80 ns/msg (M4)**, set by the host's `Send`. More producers pay off only when
  their own per-message work exceeds that; with a bare 1 KB allocation they didn't help at all.
- **MpWorker tuning (Fable pass):** one published mark per claim, consumer follows marks (reads `Tail`
  only to park; 1-producer single dispatch ~50 → ~10 ns), block copy for batches, flag up only around
  the park, producer wake gated on `WakeAt`, `SpinWait(32)` after a lost claim CAS (4 producers single
  ~110 → ~22–26 ns). Batch of 128 now matches `SpWorker` DispatchDeferred+Flush. Rejected: partial
  claims (slower, breaks contiguous batches), fetch-add claims (faster but a producer would wait while
  holding a claim), larger default release step (helps batches, hurts single dispatch).
- Still to measure on Linux/x64.

## 2026-12-20 — Sync waiters: quiet spin phase before the parked flag (SpRingCore)

`WaitForItemSlow` / `WaitForSpaceSlow` raised the parked flag for the whole 200-poll spin, so the other
side paid an event `Set` per commit/publish (and a flag-line miss per wait) for a waiter that was only
spinning, and an Eager worker fell into per-item release for a producer that had waited nanoseconds.
Now: 100 quiet polls (flag down, about 37 µs), then flag up + 100 guard polls + fence + recheck + park.
The ordering argument is the old one (the guard spin outlasts the committer's store buffer; a timing
bound, written out in the `SpRingCore` doc), with a 100-poll mask instead of 200.
- **Measured (M4, load 8–25, interleaved against a copy of the old core, 2 threads, ns/msg, ranges are
  min–median over 9–11 rounds):** `Dispatch`, trivial handler, ref messages: ring 1024 9.2–20 → 4.6–10,
  ring 128 9.8–12.7 → 6.3–7.9 (BDN `SpWorker_Dispatch`: 58–61 ms → 34–39 ms per 4.19M). `long`
  messages 6.4–7.6 → 4.5–6.3. Producer-bound `Dispatch` (207 ns of producer work per message):
  −10 to −20%. Eager, consumer-bound (207 ns handler, ring 128): 232–277 → 213–236, now level with
  Batched (213). Deferred + Flush into a 1024 ring: flat. Actor config (ring 128, Batched, step 64,
  deferred 32 + Flush) with a 207 ns handler: flat (±1%); the hand-off there is about 5 ns of 212.
- **Known cost:** actor config with a TRIVIAL handler and a free-running sender is about 5% slower
  (0–11% over 4 × 41 rounds). The old code rechecked the index right after its flag store (a
  cross-core miss, about 30 ns), which often saved a full poll; a ring of 128 fills or drains inside
  one 370 ns poll. The producer's short first poll recovers most of it (it was about 15% without).
- **Poll length is the throughput lever, and it trades against latency.** One `SpinWait(1)` first poll
  on the consumer: ping-pong latency 375 → 85 ns, but `Dispatch` throughput back to the old numbers
  (six short polls: 10–70% slower than the old code). Each consumer poll takes the `Tail` line; with a
  per-item commit, short polls mean runs of one or two. Kept coarse. A latency mode would be a
  separate, opt-in wait strategy.
- **Rejected:** `Interlocked.MemoryBarrierProcessWide()` before the park (the rigorous asymmetric
  Dekker): 8 µs per call idle, 87 µs with 34 threads. A per-commit fence in `CommitTail` (the rigorous
  symmetric one, would allow the flag up only around the park as in `MpRingCore`): 0.5 ns on the M4,
  but a locked instruction per `Dispatch` on x64, which this machine cannot measure. Flag raised just
  before the fence with no guard polls and no producer fence: not caught by any test in 6 runs, and
  unprovable, so not used.
- **Follow-up, same day: the fence went in after all.** `CommitTail` and `PublishHead` now run a full
  fence between the index store and the flag read, so the wake protocol is a strict Dekker pair and no
  longer rests on the guard spin outlasting a store buffer. Cost: one fence per commit (per item for
  `Dispatch`, per run for `Flush`). Not yet measured on x64; re-measure there before release.
- `TryComplete` now has one winner (CAS); before, two concurrent callers could both get true.
- Known, documented instead of fixed: `TryComplete` from a thread other than the producer can race a
  `Dispatch` (the item is accepted, then the consumer exits without it). `TryComplete` is a producer
  call. `MpWorker` closes this with its closed-`Tail` CAS.
- Eager's bound is now "quiet phase (about 37 µs) + one handler", not "one handler".
- Tests: `Sync_Idle_Gap_Sweep_No_Lost_Wakeup` / `Sync_Full_Ring_Gap_Sweep_No_Lost_Wakeup` sweep the gap
  across quiet/guard/park; they are the only tests that fail when the flag is raised after the final
  recheck.

## 2026-12-19 — Under load, release rarely: batched release + large release step (actor hosts)

Park/wake diagnostics (`-p:WorkerDiagnostics=true`, `--probe`) showed OS parks ≈ 0: wake churn was
**not** the 8-worker problem. The cost was the **eager release**: while the sender waited on a full
ring, the worker published Head + `Set()` after every item → producer and worker in lock-step, one
slot at a time, with the cross-core handshake paid on the (bottleneck) worker.
- `ProducerRelease.Batched` (Disruptor-style: no per-item release for a waiting producer; it is still
  woken by the next normal flush) cut sender full-waits 10–20×.
- The **release step** is the big lever, not ring size: 1k ring, step 32 → 512 took 8-worker static
  uniform 88 → 46 ns/msg (ideal 38), balanced 61 → 45. 4k ring ≈ 1k ring at the same step, and a deep
  ring hurts balanced placement under skew (hot keys stay in flight, so pinned).
- Actor hosts default to Batched + step = capacity/2. `SpWorker` keeps Eager + 32 (general primitive).
- A producer-side **backlog** (`SpWorker(overflow:)`, opt-in, unused by default) measured ≈ a bigger
  ring under sustained overload; removed in the cleanup (git history has it). Its case would be bursts.
- The `WORKER_DIAGNOSTICS` park/wake counters were removed too: their only consumer was this probe.
- Kafka adapter loop: `Consume(0)` until null → `Flush()` (natural batch end), cap ≈ 32 × workers.
- Messages are large reference types (~1 KB+), so **ring capacity = a cap on live messages** (memory
  budget: workers × capacity × message size). Probe with 1 KB per-record allocations: workstation GC
  rings ≥ 256 promote messages (35–64 gen1 GCs per 1M vs ~0 at 128) and run slower; 64 is too small
  for batching under overload. **128 is the sweet spot.** Server GC (large gen0 budget) makes ring size
  ≈ irrelevant to GC. With 1 KB allocated per record on the sender, the SENDER is the bottleneck
  (~110–130 ns/msg; workers 30–60% busy): per-record allocation/deserialization on the consume thread,
  not the hand-off, caps throughput.

## 2026-12-19 — Producer-side batching: source thread batches (A), no dispatcher stage

The actor host's cost was the single sender handing over runs of 1 (55–100 ns/msg at 4–8 workers,
8 workers slower than 4). Added deferred publishing to the ring core: `SpWorker.DispatchDeferred` +
`Flush`, `ActorHost.TellDeferred` + `Flush`. Staged items are written into their slots; ONE Tail store
publishes the run (through the unchanged `CommitTail`, so the signaling invariant is untouched).
Publish triggers: `Flush`, auto at `max(1, min(32, capacity/4))` staged, before blocking on a full ring
(Disruptor's rule), before a plain `Dispatch`. `TryComplete` on the host flushes first.
- **Result (M4, per msg, 0 alloc):** 7–18 ns batched vs 26–98 ns per-message `Tell`; 8 workers no longer
  collapse (10–17 ns). Disruptor-rs measured the same effect (32 → 9 ns at burst 1 → 10).
- **A vs B measured** (`ActorPipelineBenchmarks`): A = source thread `TellDeferred` + `Flush` per poll;
  B = front `SpWorker` whose handler `TellDeferred`s and whose `OnBatchEnd` flushes. A is 2–3× faster
  with a free-running source (7–13 vs 21–32 ns; B's dispatcher caps ~30–50M/s); with an expensive
  consume both vanish into it (A 1–4%, B 5–10%). **Decision: A.** The flush contract lives in the Kafka
  adapter library, invisible to users. B stays a composition if the consume thread ever saturates.
- Head-of-line: one full worker blocks the single source in both A and B (B only adds front-ring
  slack). Accepted as back-pressure for now; bounded per-worker overflow is the fix if it bites.
- **No time-based linger in the hand-off.** Runs size themselves to load (smart batching); a 50 ms
  window only adds latency. Time-based batching belongs at the Kafka fetch (`fetch.wait.max.ms`,
  `fetch.min.bytes`) and at Save/commit. Open: µs-scale linger to save wakes when workers outpace the
  source — measure before adding.
- Added `IWorkerHandler<T>.OnBatchEnd()` (called at each run end, before any wait; empty inlines away).
- Mac anomalies (10–25× off) seen in 4 rows of the A/B run; unresolved, rerun before trusting.

## 2026-07-10 — Two spotted concurrency bugs fixed (Conflation NRE + Dispatch/TryComplete race)

Both pre-existing, surfaced during the throughput work; fixed TDD (red repro → fix → green), verified on
net9.0 + net10.0 (Release + Debug), 5× flake check. Fable 5 reviewed bug #1's fix and CONFIRMED it.

- **Bug #1 — `ConflationSpWorker` NRE (`taken == null` at the `Handle` call).** Root cause: the producer's
  `Volatile.Write(cell.Value, v)` and its `Interlocked.Exchange(cell.State, Available)` are **two steps**,
  and the consumer's per-drain **null-clear** (`CompareExchange(cell.Value, null, taken)`) could null a
  value the producer had written but **not yet published** — the redelivered ring entry then read `null`.
  Fires on both producer branches (`prev==Free` and `prev==Consuming`); reference-identity can't tell a
  stale value from a written-but-unpublished one, so **no** consumer-side clear ordering is safe.
  - **Fix:** the consumer **no longer writes `cell.Value` at all** (only CASes `State Consuming→Free`).
    Delivery is state-machine-driven, so correctness is unchanged; `taken` is now provably non-null.
  - **Trade-off (accepted):** dropped eager GC-null-on-drain. A drained reference is released when the
    producer overwrites it (key re-dispatched) or the cell is evicted (`EvictFree`/`Place` reset). Fable's
    3-leg protocol *can* restore eager clear but costs +1 interlocked CAS/item — **not worth it**, don't
    add it without a measured reason. `TValue` carriers must still be per-dispatch fresh (same-ref reuse
    is ABA-fragile and unsupported).
  - Regression net: `Sustained_Load_Never_Delivers_A_Null_Value` + `Ref_Value_Slots_Are_Released_On_Eviction`.

- **Bug #2 — Dispatch racing TryComplete stranded an item (was the L3 backlog note).** A producer parked in
  `WaitForSpaceSlow` only re-checked `_stop`/`_completed` *inside* the while-full loop, and `TryComplete`
  didn't `Set` `_spaceEvt` (violating the "shutdown Sets everything" invariant). So a soft-complete could
  leave the parked producer hung, or let it wake on freed space and commit an item into a ring whose
  consumer had already exited (silent loss).
  - **Fix:** `TryComplete` now `_spaceEvt.Set()`s too; `WaitForSpaceSlow` re-checks `_stop || _completed`
    after the wait loop and returns false. A dispatch racing soft-complete is rejected, never stranded.
  - Regression net: `TryComplete_Unblocks_A_Producer_Parked_On_A_Full_Ring` (+ `SignalingStressTests`).

## 2026-07-10 — Lock-step squeeze L3: batched head publish in the FIFO drain loops

The four FIFO workers publish Head every `max(1, min(32, capacity/4))` items / at run boundaries /
immediately when `ProducerParked` is up, instead of per item (slots still cleared per item).
`HandleScope.Release` still publishes immediately; only auto-releases defer. Worst-case producer
wait coarsened from one slot-free to ONE HANDLER DURATION (accepted trade-off, documented).
Interleaved L2↔L3 A/B: deltas within the ±10–15% noise floor (untouched tests moved as much); no
confirmed regression, no measurable win in the saturated harness regime — kept on the
standard-technique basis (Disruptor batch-release; the win regime is streaming consumers, which
this harness cannot exercise). Known overhead mechanism if it ever matters: the saturated path
reads ProducerParked twice per item (ShouldFlush + PublishHead).
- Never remove the run-boundary flush (empty ring must imply all-published — deadlock otherwise).
- Keyed workers stay on per-item TryTakeAndAdvance.

## 2026-07-10 — Lock-step squeeze L2: parked-flag signaling replaces per-item cross-index edge reads

`CommitTail` no longer reads `Head` per commit and `AdvanceHead` no longer reads `Tail` per item:
each side raises a padded parked flag on slow-path entry (before its spin/arm phase) and the
committer signals only when the flag is up — "a signal may be spurious, never lost". Sync paths
add one full fence per kernel park (cold); the async commit fence is unchanged. macOS perf delta
vs L1: mean throughput SpWorker +420% (18.9→98.0 Mops), ValueSpWorker +321% (19.1→80.4),
AsyncSpWorker +329% (15.1→65.0), AsyncValueSpWorker +205% (17.3→52.9); Coalescing flat (−3%,
noise); latency flat-to-better (ping-pong median 0.83→0.50–0.63 µs). Confirmed by interleaved
L2↔L3 runs: SpWorker ~126 Mops mean at L2 vs ~19 Mops at L1 — the layer with the step-change win.
- Don't reintroduce the index-edge Set test; don't gate SignalStop/TryComplete on the flags; don't
  collapse arm-then-recheck.

## 2026-07-10 — Lock-step squeeze L1: bounds-check elimination; lifecycle-flag fold dropped

All ring-slot accesses now go through `SlotRef` (`MemoryMarshal.GetArrayDataReference` +
`Unsafe.Add`), removing the per-access bounds check (safe by construction: `_mask = length − 1`,
power-of-two length). macOS perf delta: mixed variance within noise (-17% to +4%). Kept on the
standard-technique basis.
- The spec'd optional fold of `_completed || _stop` into one bitfield was **dropped**: two volatile
  bool loads on a warm line aren't worth converting the lifecycle writes to Interlocked bit ops.
  Don't revisit without a measured reason.

## 2026-06-28 — Throughput gap vs Disruptor is architectural, not a bug

Disruptor ~325 Mops vs worker ~35 Mops. Root cause: **design philosophy, not a missing
optimization.** Disruptor lets the consumer lag intentionally (3k–8k-item batches) → high
throughput; the worker runs lock-step (2–3-item batches) for low latency. Shared cache-line
contention between producer writes and consumer spin-wait on `_idx.Tail` adds a feedback loop
that suppresses producer throughput.
- **Implication:** can't maximize throughput *and* latency on the same code path. Don't "fix"
  the gap by bolting tweaks onto the latency path.
- macOS / Apple-Silicon micro-benchmarks are unreliable (no pinning, thermal decay) — don't
  draw definitive conclusions from them.

## 2026-06-28 — `aggressiveSpin` lost to blocking (since removed)

An opt-in `aggressiveSpin` flag (`SpinOnce(-1)`) on `SpWorker` / `ValueSpWorker` lost to the
**blocking strategy** in throughput tests; it no longer exists, and blocking is the only strategy.
A real throughput mode would need a different design (consumer-lag + batch accumulation).

## 2026-06-27 — Conflation worker adopts cell-based nexus-notify design

Replaced the lock-free ring-override design with a **cell-based nexus-notify** architecture for
message conflation (last-wins).
- **Implication:** ring-override approach is abandoned; don't reintroduce it for conflation.

## 2026-06-27 — NuGet release uses OIDC Trusted Publishing

Release workflow migrated to OIDC Trusted Publishing (no long-lived API key in CI).
