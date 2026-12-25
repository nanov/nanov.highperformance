# Actors — design

Status: **draft 4**, 2026-12-19. Lane 2 of the workers/actors split. Built: `ActorHost` and
`BalancedActorHost` (sections 6–8). Sections 5 and 6 now describe the synchronous model that replaced the
earlier async credit design; measurements behind each decision are in `memory.md`.

Building blocks for an actor runtime where **back-pressure flows from the actors back to every
input source**, and where each instance knows exactly which actors it owns. Kafka, gRPC, HTTP and
storage adapters live in the application; this library supplies the contracts and the runtime parts
they plug into.

## 1. The idea

Two properties, together, are what the mainstream runtimes don't offer.

**Ownership is known up front.** An actor key maps to a shard by a fixed function. With Kafka, a
shard is a topic partition and the consumer group's assignment says which shards this instance owns.
So the instance knows its whole actor universe: which keys can ever arrive, which can't, and what
arrives or leaves on a rebalance. Activation, persistence, memory accounting and shedding can all
work at shard granularity, and there is no directory or placement service to consult.

**Back-pressure slows the source, it doesn't refuse.** A full mailbox blocks the sender, so a log
source stops pulling and a direct caller waits. Nothing is rejected because a mailbox is full, and
nothing is dropped.

How the mainstream runtimes compare:

| Runtime | Ownership | When an actor can't keep up |
| --- | --- | --- |
| Akka / Pekko | Cluster sharding with a coordinator; ownership is discovered | Unbounded mailboxes by default. Bounded ones block the sender for `mailbox-push-timeout-time` (docs advise 0) or overflow to dead letters. Real back-pressure lives in Akka Streams, a separate model. |
| Orleans | Grain directory; placement on first call | No per-grain bound. Silo-wide shedding rejects above a CPU threshold; since Orleans 9 grains can be deactivated under memory pressure. Neither reaches the source as demand. |
| Proto.Actor | Cluster identity lookup | Unbounded by default; bounded mailboxes exist. |
| Pony | Single process | The runtime mutes senders of an overloaded actor — implicit, unobservable back-pressure. |

The full survey (22 systems, sources, what to borrow) is in [PRIOR_ART.md](PRIOR_ART.md). No system
found combines coordinator-free ownership, back-pressure that reaches every input kind, droppable
state and mailbox shape as policy; most individual mechanisms exist somewhere and are borrowed below.

## 2. Principles

1. **Back-pressure slows the source.** A full mailbox blocks the sender, the sender stops pulling, and
   the pressure ends at the source (Kafka consumer lag, a waiting caller). No path rejects or drops work
   because a mailbox is full.
2. **Ownership is explicit.** The runtime is told which shards it owns; activation, budgets and
   shedding follow shard assignment.
3. **Bounded everywhere.** Mailboxes, parked mail during activation, pending replies, resident state.
   A full budget lowers demand; it never drops.
4. **The mailbox shape is a policy.** FIFO, last-wins (conflation) and fold-per-key (coalescing) are
   all first-class. Conflation and coalescing let a source keep flowing under load by compacting
   instead of queueing.
5. **The pod knows its limits.** CPU quota and container memory limit set the loop count, the state
   budget and the total demand the instance grants.
6. **The framework allocates nothing per message.** Struct handlers and envelopes, preallocated rings.
   Messages themselves are expected to be reference types the source allocates (section 5.4).
7. **Fail-stop by default.** An actor that throws from state-changing code stops, and its shard's
   state is rebuilt from the store and the log.

## 3. Layers

```
 sources (app adapters)   log: Kafka partition   direct: gRPC/HTTP command   query: read
          │  stops pulling         │  waits                 │  waits (own budget)
 ┌────────▼───────────────────────▼────────────────────────▼──────────────┐
 │ Pod governor   CPU + memory budgets → total demand, shard shedding       │
 ├──────────────────────────────────────────────────────────────────────────┤
 │ Shard runtime  owned shards, per-shard demand, activation, persistence   │
 ├──────────────────────────────────────────────────────────────────────────┤
 │ Scheduler      N loops (≈ CPU quota), shard → loop, fair drain by source │
 ├──────────────────────────────────────────────────────────────────────────┤
 │ Actor runtime  keyed single writer, tell / ask, reserved replies         │
 ├──────────────────────────────────────────────────────────────────────────┤
 │ Mailboxes      FIFO / conflating / coalescing SPSC rings (lane 1)        │
 └──────────────────────────────────────────────────────────────────────────┘
```

Each layer is usable without the ones above it.

## 4. Ownership and shards

- `IShardMap<TKey>`: key → shard id. Pure function, shared by every instance (svc-wallet:
  `hash(brand:player) % 64`, fixed forever by ADR-0001).
- The runtime exposes `AssignAsync(shard)` / `RevokeAsync(shard)` / `ForceStopAsync(shard)`. The app's
  Kafka adapter calls them from its rebalance callbacks; another app could call them from its own
  membership system. The library doesn't know about Kafka.
- `Owns(key)` is a cheap check. Direct and query input for a key this instance doesn't own goes back
  to the app to forward; the runtime never activates an actor it doesn't own.
- A shard is the unit of:
  - **activation:** actors inside it load lazily (`Load`, section 7) on their first message, or eagerly
    when the governor preloads.
  - **budgeting:** resident bytes, mailbox depth and loop time are tracked per shard.
  - **shedding:** under sustained pressure the governor can unload a cold shard's actors, or report
    the shard as a candidate to hand back to the group.
  - **back-pressure:** a hot shard should slow only its own partition, not the whole consumer. Not built:
    today a full worker blocks the one sender for every shard.

## 5. Back-pressure: the sender blocks

**Decision (2026-12-19): synchronous blocking, no credit layer.** The earlier draft gave every source a
credit and made callers `await` it. The model built instead is the one the workers already have: a
full mailbox blocks the thread that sends to it. Pressure travels one step at a time:

```
worker ring full → Tell blocks → the consume loop stops calling Consume
  → librdkafka's prefetch queue fills → it stops fetching → the broker holds the data (consumer lag)
```

Nothing is rejected and nothing is dropped; the bound at every step is a queue that's already there.
The library has no pressure counters or telemetry of its own (decided); the sender's blocking is the
signal.

### 5.1 The sender batches

The source thread batches; there is no dispatcher stage between it and the workers (both were measured;
the decision is in `memory.md`). With Kafka, `Consume()` returns one record per call from librdkafka's local
prefetch queue, and the adapter builds batches around it:

```csharp
while (running) {
	var r = consumer.Consume(sent == 0 ? pollTimeout : TimeSpan.Zero);
	if (r is null) { host.Flush(); sent = 0; continue; }   // nothing ready: end of this batch
	host.TellDeferred(Key(r), Msg(r));                      // staged, not yet visible
	if (++sent == maxBatch) { host.Flush(); sent = 0; }     // cap ≈ 32 × workers
}
```

- `TellDeferred` stages a message in its worker's ring; `Flush` publishes everything staged, one write
  and at most one wake per worker. Each worker also auto-publishes every 32 staged messages.
- The batch end is natural: `Consume(TimeSpan.Zero)` returning null means nothing is ready. A busy topic
  gives long batches, a quiet one short ones; no timer.
- The batch belongs to the consumer, not to a worker. A consumer batch of B records spreads over N
  workers, B/N each, so the cap scales with the worker count.
- `Flush` once per batch is the adapter's job, hidden from users.

### 5.2 The worker releases in batches

While the sender waits on a full ring, a worker could free each slot as soon as it takes it. Measured:
that runs sender and worker in lock-step, one slot at a time, with a cross-core handshake per message
paid by the worker, the bottleneck thread. The actor hosts instead:

- use `ProducerRelease.Batched`: freed slots are published at the worker's normal pace, never early for
  a waiting sender (the Disruptor's approach);
- publish freed slots every `capacity / 2` messages and at the end of every run. Going from every 32 to
  every 512 messages made 8 workers about 2× faster under load.

The end-of-run publish is what keeps this safe: an empty ring always means everything is published, so
neither side can wait on the other forever.

### 5.3 Mailbox size

**Default: 128 slots per worker.** Batching needs only a few batches of room; anything more is queue
time. Measured with 1 KB messages allocated per record (workstation GC): rings of 256 and up let messages
survive gen0 and cost 35–64 gen1 collections per million messages, against about 0 at 128, and ran
slower. 64 is too small to batch under load. Deep rings also hurt balanced placement under skew: a hot
key stays in flight longer, so it stays pinned to one worker. With server GC the GC difference mostly
disappears.

A producer-side backlog (a full ring queues messages on the sender's side and moves them over in one
batch) measured the same as a bigger ring under sustained overload, so it was removed.

### 5.4 Messages and memory

Messages are expected to be reference types of about 1 KB and up, allocated per record (deserialization
can't target a reused object today; MessagePack v4 could). The ring stores references, so:

- **ring capacity caps the messages alive:** about `workers × capacity × message size`, plus librdkafka's
  prefetch, which is native memory bounded by its own settings (`queued.max.messages.kbytes`);
- a handled message's slot is cleared when the worker takes it, so the ring doesn't keep it alive.

With per-record allocation the **consume thread is the bottleneck**: about 110–130 ns per message on an
M4, with workers 30–60% idle. The hand-off itself costs 5–15% over the actors' own work. One consume
thread therefore caps the host. `ActorDispatcher` lifts that cap: any number of producers send batches
through an `MpWorker` to one dispatcher thread, the host's only sender. The dispatcher places about one
message per 80 ns, so extra producers help while their own per-message work costs more than that
(measured: 1 → 4 producers, about 380 → 130 ns/msg with 350 ns of simulated deserialization each).

### 5.5 Other sources

Direct (gRPC/HTTP) and query input aren't built yet. Request threads can call `ActorDispatcher.Tell`
directly; it blocks while that actor is congested or the dispatcher's ring is full (section 5.6). The rules from the earlier draft still hold as goals: a stream adapter stops reading the
next request, so HTTP/2 flow control pushes back; reads get their own budget so they can't starve
commands. Two query modes remain candidates:

- **Linearizable:** the query goes through the actor's mailbox, in order with commands.
- **Snapshot:** served off-loop from a read view the actor publishes, stale by at most one publish.

### 5.6 A stuck worker

An actor can hold its worker for a long time (a slow hook, a hot actor). `ActorDispatcher` never waits for
one worker, so the rest of the host goes on:

- **Parking.** A message for an actor on a full worker is parked in a queue behind that worker's ring. It
  counts as sent, so order, idleness and placement work as if the ring were longer. Merging actors fold
  parked messages into one.
- **Back-pressure per actor.** Each actor has a budget of 64 parked messages, which shrinks as the total
  grows. At the budget, `Tell` blocks the threads that send to that actor, and only those (actors share
  1,024 counters by hash, so another actor is occasionally held back too). `TryTell` returns false instead,
  for a consume loop that must go on with its other partitions.
- **Rescue.** Every 5 ms while work is unfinished, the dispatcher looks for workers that finished nothing.
  New actors avoid them, and messages waiting behind the stuck actor are spread over the other workers,
  actor by actor. This is work stealing done by the dispatcher instead of by idle workers.
- **Order.** An actor receives its messages in the order `Tell` accepted them, from all producers together.
  A rescue keeps this: all of an actor's messages move at once, oldest first, to one worker.
- **Bounded memory.** `ActorDispatcher.MaxQueued` is the most messages held in all queues together: the
  dispatcher's ring, the workers' rings, parked messages (`maxParked`) and those held back for merging. It is
  fixed at construction. If parking reaches its limit, every producer waits. Not included: messages in the
  hands of waiting producers, the state of loaded actors, and the size of a merged message, which is up to
  the actor's `TryMerge`.
- **Saturation.** When every worker is full, everyone waits. That is ordinary back-pressure.

Not built, but kept possible: adding and removing workers at run time (state lives in the shared store,
so retiring a worker means placing nothing new on it and waiting for its backlog), and pooling message
objects (parking and rescue move references and never copy a message; folding would need a release hook).

## 6. Actor runtime

Two hosts share the actor contract (section 7) and the single-producer rule: one thread sends.

| | `ActorHost` | `BalancedActorHost` |
| --- | --- | --- |
| Key → worker | fixed: Fibonacci hash of the key | per key, decided by the sender (below) |
| State | a map per worker | one shared slot store, indexed by a slot the sender assigns |
| Under skew | the hot key's worker falls behind | new and idle keys avoid busy workers |
| Best when | uniform load, very many keys (no route lookup) | skewed load, uneven message cost |

**Sends.** `Tell(key, msg)` and `TellDeferred(key, msg)` + `Flush()` (section 5.1). `Load`, `Save` and
`Unload` are commands that travel through the same mailbox, in order with the key's messages. All of
them block while the target worker is full and return false once the host is completing or disposed.
There is no `ask` or reply path yet.

**Balanced placement.** The sender tracks two counters per worker: messages it sent there, and messages
the worker has finished (published by the worker every 32 messages and at the end of each run). A key's
route remembers its worker and the sent count just after its last message.

- A key with messages in flight goes to the same worker, so its messages stay ordered and its state has a
  single writer.
- An idle key (its worker has finished past the key's last message) goes to the next worker in turn whose
  queue is at or below the average. Moving it is safe: the worker's done-count publish and the sender's
  next ring publish order the old worker's state writes before the new worker's reads.
- Measured against static hashing, "power of two choices", round-robin and a sticky variant; this one won
  or tied everywhere, and the others were removed.

**Keys and memory.** A known key costs one route entry (open addressing, sender-only) and one state slot
(fixed chunks that never move). There is no actor limit; memory is the limit. Once a key is unloaded and
idle, both are released and the slot is reused; its next message loads it again. Deciding what to unload
is the governor's job (section 9) and isn't built.

**Lifecycle.** `TryComplete` publishes everything staged, drains, unloads every resident actor and exits.
`Dispose` or cancellation is a hard stop: queued messages and state are dropped without `Unload`.
`WaitUntilIdle` (balanced host) waits until everything sent has been handled.

## 7. State: the actor owns persistence, the host owns residency

**Status: POC (2026-12-19), the final shape is still open** (notably whether `Unload` belongs on the actor
at all). The library does not manage persistence. The host keeps each actor's state in
memory between two hooks and decides only *when* a hook runs; *what* it does (read a database, replay a
log, read a cache, start empty, save or not) is the actor implementation's business. Hooks are members of
the struct actor, so each is specialized per actor type: an implementation that doesn't need one leaves it
empty and it compiles away.

```csharp
public interface IActor<TKey, TMsg, TState> {
	void Load(TKey key, out TState state);              // key not in memory and needed
	void Save(TKey key, in TState state);               // persist; stays in memory
	void Unload(TKey key, ref TState state);            // about to be dropped from memory
	void Receive(TKey key, ref TState state, in TMsg msg);
	void OnError(TKey key, Exception error);
}
```

When hooks run, always on the key's worker, in order with its messages:

| Trigger | Hook |
| --- | --- |
| a message for a key that isn't in memory | `Load`, then `Receive` |
| `host.Load(key)` (preload) | `Load`, if not resident |
| `host.Save(key)` | `Save`, if resident |
| `host.Unload(key)` | `Unload`, then the state is released, if resident |
| graceful `TryComplete` | after draining, `Unload` for every resident actor |
| hard stop (`Dispose` / cancel) | none; queued messages and state are dropped |

Failures (every one is reported to `OnError`; a throwing `OnError` is swallowed so the worker keeps
serving its other actors):

| Hook throws | Result |
| --- | --- |
| `Load` | the message that needed it is skipped; the key stays unloaded; the next message tries again |
| `Receive` | fail-stop: the state is dropped *without* `Save`/`Unload` (it may be half-updated); the next message loads again |
| `Save` | state unchanged, still resident |
| `Unload` | state stays in memory, nothing lost |

An actor that wants asynchronous loading does it itself (mark its state as loading, buffer in the state,
complete later); the library adds no parked queues or load-completion path. This also removes most of the
"second producer into the ring" problem the review raised: load results never come back through the host.

**Deferred: who decides what to drop.** Today only code outside the host unloads. An automatic policy needs
to know what is worth dropping, which the host can't judge yet. Candidate when we get there: process memory
against the container limit (start/stop thresholds) plus a recency bit per resident actor, with an optional
size hint from the actor. See section 9 and open questions.

## 8. Execution: actors hosted per worker

**Decision (2026-12-19): one mailbox per worker, not per actor.** N workers (N ≈ the container CPU
quota; `Environment.ProcessorCount` honours cgroup limits). A worker's ring is the mailbox for every
actor it currently hosts. There are no per-actor queues: `Load` runs synchronously on the worker
(section 7).

Why not a mailbox per actor plus a scheduler (Akka, Orleans, Proto.Actor):

- **Back-pressure stays one ring.** A full worker blocks its producer in `Dispatch`, the mechanism the
  workers already have. Millions of tiny per-actor queues make "who is full, who waits, how does it
  reach the source" hard, which is where those runtimes fall back to dropping or rejecting.
- **It keeps what the workers are good at:** SPSC rings, no per-actor queue memory, no shared ready
  queue, an actor's state stays on one core.
- **Its weakness is head-of-line blocking:** a slow `Receive` or `Load` holds up every key behind it on
  that worker. `Receive` is expected to be short; a slow `Load` is an open problem (section 13). A hot key
  is serial in either model.

Accepted cost: back-pressure is per worker, not per actor. A hot key that fills its worker's ring also
slows the other keys on that worker. `BalancedActorHost` limits the damage: while a worker is busy, new
and idle keys go elsewhere.

**Scaling between a minimum and maximum worker count.** The host runs between `min` and `max` workers
and adds or removes workers from the CPU budget; back-pressure is the same per-ring mechanism at every
size. For that, routing has two steps: key → shard is fixed (many shards, e.g. 256 or the Kafka
partition count), shard → worker is a table. Changing the worker count moves whole shards: the old
worker unloads that shard's actors (or hands their state over) in order with their messages, then the
table entry switches. Hashing keys straight to workers would move almost every actor on every resize.
The first slice (`ActorHost`) has a fixed worker count and hashes keys straight to workers; the shard
table comes with scaling.

- Workers are dedicated threads (`SpWorker`); pinning is not built.

## 9. Pod governor

Inputs, sampled periodically:

- **Memory:** `GC.GetGCMemoryInfo()` → `TotalAvailableMemoryBytes` (container limit), `MemoryLoadBytes`,
  `HighMemoryLoadThresholdBytes`. The budget has three parts: resident state (loaded actors × state
  size), messages in flight (`workers × ring capacity × message size`, section 5.4), and librdkafka's
  native prefetch.
- **CPU:** loop busy ratio, run-queue depth.
- **Demand:** how often the sender blocks on a full ring.

Actions, each with hysteresis (a start limit and a lower stop target):

1. **Slow the sources:** shrink ring capacity or the adapter's batch cap.
2. **Unload state:** coldest actors first, coldest shards first. Plain LRU is the baseline; Akka's
   passivation uses Window-TinyLFU, which resists one-off scans, and is the candidate to measure against.
   Orleans 9 shows the hysteresis shape: start shedding at a limit (80 %), stop at a target (75 %).
3. **Preload:** with spare budget, warm a newly assigned shard's recently active keys.
4. **Report shard pressure:** expose per-shard load so the app can decide to hand shards back to the
   group. The library doesn't trigger rebalances itself.

## 10. Lessons carried over from svc-wallet

Library rules, not adapter advice:

- **Never drop input.** A dropped Kafka offset with no gap tracking was skipped forever, twice. With a
  blocking sender, input waits; nothing is ever dropped.
- **Per-key order under load needs enqueue-then-await.** Two senders suspended on a full bounded
  `Channel` resume in undefined order.
- **Fail-stop beats fail-continue** for state-owning actors.
- **Pausing a partition purges prefetched messages,** and resume stalls without a seek. The blocking
  model avoids pausing; if the adapter ever pauses (see section 13), it must seek on resume.

## 11. Non-goals (for now)

- Transports and stores: adapters live in the application.
- Membership and rebalancing: the app drives `Assign`/`Revoke`.
- Actor-to-actor messaging across shards. Actors receive only from sources; an actor that needs to
  affect another key's state does it through the app (typically by producing to the log). This keeps
  every input replayable and rules out cross-actor deadlock by construction.
- Restart-in-place supervision trees.

## 12. Milestones

| # | Deliverable | Status |
| --- | --- | --- |
| M1 | Workers: deferred publish (`DispatchDeferred` / `Flush`), `OnBatchEnd`, batched release and release step | done |
| M2 | `ActorHost`: static hashing, Load/Save/Unload lifecycle | done |
| M3 | `BalancedActorHost`: load-balanced placement, shared slot store, slot reuse | done |
| M4 | Multi-producer host: `ActorDispatcher` (an `MpWorker` in front of `BalancedActorHost`) | done |
| M4b | Merging: an actor opts in (`Merges`, `TryMerge`); each balanced worker folds an actor's messages within a run | done |
| M4c | `ActorDispatcher` never waits for one worker: parking, per-actor back-pressure, `TryTell`, rescue, `MaxQueued` (section 5.6) | done |
| M5 | Kafka adapter: the consume loop of section 5.1, offsets, rebalance callbacks | — |
| M6 | Shards: assign/revoke, shard → worker table, resizing | — |
| M7 | Pod governor: memory budget, eviction policy | — |
| M8 | Direct and query sources | — |
| M9 | svc-wallet spike: replace `PartitionLoop`'s mailbox, feed and LRU with these parts | — |

## 13. Open questions

1. **Several consume threads.** One consume thread caps the host (section 5.4). With K consumers, each
   worker needs one ring per consumer (the rings are single-producer) and drains them in turn. Balanced
   placement keeps per-key state on the sender, so a key must always arrive through the same consumer;
   Kafka gives that, since a key maps to one partition.
2. **`max.poll.interval.ms` under blocking.** A worker stuck long (a slow `Load`) blocks the consume loop,
   and librdkafka drops a consumer that doesn't poll within the interval (5 minutes by default). Options:
   the adapter pauses partitions and keeps polling during long stalls, or slow loads move off the worker.
3. **Slow `Load`.** It runs synchronously on the worker and blocks every key behind it.
4. **`OnError` after a half-applied `Receive`.** Today: fail-stop, state dropped without `Save`. Whether
   that is the right default is undecided.
5. **Eviction policy.** What the governor unloads first, and how it learns state sizes (a size hint per
   state type, a user callback, or sampling).
6. **Async `Receive`.** Allowed on state-owning actors, or only via self-tell? Lean: self-tell only, to
   avoid reentrancy.
7. **Measurements on Linux.** Every number here is from an M4 Mac under background load, without pinning.
