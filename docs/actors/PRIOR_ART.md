# Actors — prior art

Researched 2026-12-19 against public docs. Companion to [DESIGN.md](DESIGN.md).

The four properties being checked:

- **(a) Ownership up front.** key → shard by a fixed function; the instance is told which shards it owns (Kafka assignment = ownership). No directory.
- **(b) Back-pressure as demand.** Credit flows upstream; log sources stop fetching, push callers await credit, queries have their own budget, credit is per shard.
- **(c) Droppable state.** State unloads at any time and reloads through a generic provider; only that key's mail parks; unloading is driven by container CPU/memory limits with hysteresis.
- **(d) Mailbox shape as policy.** FIFO, last-wins conflation, fold-per-key coalescing.

Legend: **✓** does it, **~** partial or different mechanism, **✗** no, **?** not verified.

## Summary matrix

| System | (a) | (b) | (c) | (d) | Closest to us on |
| --- | --- | --- | --- | --- | --- |
| Kafka Streams | ✓ | ~ | ~ | ~ | a, coalescing cache |
| Samza | ✓ | ? | ~ | ✗ | a |
| Alpakka Kafka cluster sharding (Akka) | ✓ | ✗ | ~ | ✗ | a |
| Akka Reliable Delivery (sharding producer) | ✗ | ✓ | ✗ | ✗ | per-entity demand |
| Akka Cluster Sharding passivation | ✗ | ✗ | ~ | ✗ | c (count-based) |
| Akka Streams | n/a | ✓ | n/a | ✓ | b, d |
| GenStage / Broadway (+ BroadwayKafka) | ~ | ✓ | ✗ | ✗ | b |
| Flink network stack | ✓ (keyed) | ✓ | ✗ | ✗ | per-channel credit |
| Flink Stateful Functions | ✓ (keyed) | ~ | ✗ | ✗ | a + b inside Flink |
| Orleans | ✗ | ~ | ✓ | ✗ | c, governor |
| Surge (UltimateSoftware) | ✓ | ? | ~ | ✗ | a + c with Kafka |
| Restate | ~ | ? | ~ | ✗ | per-key ordering out of a partition |
| Service Fabric Reliable Actors | ~ | ✗ | ~ | ✗ | partitioned actors |
| Dapr actors | ✗ | ✗ | ~ | ✗ | — |
| Cloudflare Durable Objects | ✗ | ✗ | ✓ | ✗ | c (eviction is routine) |
| Temporal | ✗ | ~ | ✓ | ✗ | c (cache + replay) |
| Pony | ✗ | ~ | ✗ | ✗ | implicit sender muting |
| Erlang/BEAM | ✗ | ✗ (removed) | ✗ | ✗ | cautionary |
| Ray | ✗ | ✗ (refuses) | ✗ | ✗ | — |
| CAF flows | ✗ | ✓ | ✗ | ~ | b between actors |
| Rust: kameo / xtra / ractor / actix | ✗ | ~ (bounded channel) | ✗ | ✗ | — |
| ScyllaDB / Seastar | ✓ (core) | ~ | ✓ (cache) | ✗ | shard-per-core, memory-driven eviction |

## Per system

### Kafka Streams — closest on (a)

- **(a)** Tasks are fixed to input partitions; the consumer group assignment decides which tasks (and which state stores) an instance owns. Standby replicas and changelog restore move state with the partition.
- **(b)** `buffered.records.per.partition` (default 1000): when a partition's buffer exceeds it, the consumer **pauses that partition**. KIP-770 replaces this with a per-instance byte budget `input.buffer.max.bytes`. Per-partition pause is a real precedent for per-shard credit, but the trigger is buffer occupancy, not credit granted by the processing side, and there is no push-caller path. ([KIP-770](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/186878390/KIP-770+Replace+buffered.records.per.partition+cache.max.bytes.buffering+with+statestore.cache+input.buffer+.max.bytes))
- **(c)** State lives in RocksDB/in-memory stores backed by a changelog; it is not dropped per key under memory pressure. KIP-1325 notes the restore path has no equivalent buffer cap. ([KIP-1325](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1325:+Add+restore.buffered.records.per.partition+to+cap+Kafka+Streams+state-restore+memory))
- **(d)** The record cache overwrites earlier pending updates for the same key before emitting downstream ("compaction ... in the client application's memory"). That is last-wins coalescing on the output side. ([memory mgmt](https://kafka.apache.org/44/streams/developer-guide/memory-mgmt/))
- **Borrow:** per-partition pause semantics; changelog-as-provider; same-key overwrite cache as a mailbox shape.
- **Falls short:** dataflow topology, not actors; no request/reply or push ingress; no per-key unload; no container-limit governor.

### Samza

- **(a)** Task per input partition, local store per task, changelog topic restores the store when a task moves. ([architecture](https://samza.apache.org/learn/documentation/1.6.0/architecture/architecture-overview))
- **(b)** No official docs found on in-container flow control. **Unverified.**
- **Falls short:** same as Kafka Streams; older and less active.

### Alpakka Kafka "Kafka cluster sharding" (Akka)

- **(a)** Uses Kafka's Murmur2 partitioner on the entity key and the partition count to pick the shard, with `ExternalShardAllocationStrategy`. A rebalance-listener actor updates shard allocation so each shard lives on the node that consumes its partition. This is the closest published match to "Kafka assignment = ownership". ([docs](https://doc.akka.io/libraries/alpakka-kafka/current/cluster-sharding.html))
- But the Akka sharding coordinator and ShardRegion still exist: allocation is *pushed into* the coordinator rather than the coordinator being removed. Messages for a shard whose home is unknown are buffered by the region; at hand-off, buffered messages are dropped to dead letters to avoid reordering ([forum report](https://discuss.akka.io/t/dropping-buffered-messages-to-shard-during-hand-off-to-avoid-re-ordering/8234)).
- **(b)** The page says nothing about back-pressure; the Kafka source is an Akka Streams source, and the entity tell is fire-and-forget.
- **Borrow:** the key → partition function matching the producer partitioner; group-id = entity type.
- **Falls short:** ownership is aligned, not authoritative; no demand from entity back to partition.

### Akka Reliable Delivery — closest on per-entity demand

- `ProducerController`/`ConsumerController`: the consumer drives flow; the producer gets `RequestNext` and may send one message; a flow-control window limits unconfirmed messages.
- `WorkPullingProducerController`: "will not send faster than the demand requested by the workers."
- `ShardingProducerController`: one `ShardingConsumerController` per entity, a window per entity, and `RequestNext.entitiesWithDemand` tells the producer which entities have demand. Sending to an entity without demand buffers it; the docs' example caps that at 100 per entity in application code. ([docs](https://doc.akka.io/libraries/akka-core/current/typed/reliable-delivery.html))
- **Borrow:** "which keys have demand" as an explicit signal; producer-side buffer bounded by the app.
- **Falls short:** per entity, not per shard; the producer has to be written against it; no link to Kafka partition pause.

### Akka Cluster Sharding passivation

- **(c)** Idle passivation (default 2 min) plus `active-entity-limit` split across a region's shards, with LRU/MRU/LFU and a Window-TinyLFU default strategy. Messages are buffered between `Passivate` and entity stop, then delivered to the next incarnation. State reload is up to the entity (Akka Persistence). ([docs](https://doc.akka.io/libraries/akka-core/current/typed/cluster-sharding.html))
- **Borrow:** the admission/eviction policy design (W-TinyLFU) for choosing what to unload.
- **Falls short:** the limit is an entity count, not memory; no container awareness.

### Akka Streams

- **(b)** Reactive Streams demand end to end.
- **(d)** `conflate`/`conflateWithSeed` fold elements into a summary and never back-pressure upstream; `batch` folds up to a max then back-pressures. ([conflateWithSeed](https://doc.akka.io/docs/akka/current/stream/operators/Source-or-Flow/conflate.html), [batch](https://doc.akka.io/docs/akka/current/stream/operators/Source-or-Flow/batch.html))
- **Borrow:** the `batch` semantics (fold until bounded, then lower demand) is exactly "fold-per-key with a bound".
- **Falls short:** streams, not keyed actors; conflation is per stream, not per key.
- Bounded *mailboxes* in Akka/Pekko are the opposite model: block for `mailbox-push-timeout-time` or go to dead letters, and the docs say to use 0. ([mailboxes](https://doc.akka.io/docs/akka/current/typed/mailboxes.html))

### GenStage / Broadway / BroadwayKafka — closest on (b)

- **(b)** Consumers send demand (`max_demand`/`min_demand`) upstream; producers emit only against it. Broadway builds on that. ([Broadway](https://broadway.hexdocs.pm/Broadway.html))
- **(a)** `partition_by` routes the same key to the same processor for ordering. BroadwayKafka producers are consumer-group members; partitions are assigned by Kafka. ([BroadwayKafka](https://broadway-kafka.hexdocs.pm/BroadwayKafka.Producer.html))
- **Per-shard credit is missing:** both Broadway and `GenStage.PartitionDispatcher` assume an even distribution; Broadway's docs state a slow partition slows the others. ([PartitionDispatcher](https://hexdocs.pm/gen_stage/GenStage.PartitionDispatcher.html))
- Whether BroadwayKafka stops fetching / pauses a specific partition at zero demand is **unverified** (its docs only describe `receive_interval`).
- **(c)/(d)** Callbacks are stateless; no keyed state, no conflation.
- **Borrow:** the min/max demand refill protocol (refill when outstanding drops below `min_demand`).
- **Falls short:** demand is per stage, not per key/shard; no state.

### Apache Flink

- **(b)** Credit-based network flow control: each receiving channel has exclusive buffers (2 per channel since 2.0) plus floating buffers per gate (8); the receiver announces credit, the sender only sends against it. Back-pressure propagates hop by hop to sources, which stop reading. ([network tuning](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/memory/network_mem_tuning/), [deep dive](https://flink.apache.org/2019/06/05/a-deep-dive-into-flinks-network-stack/))
- **(a)** Keyed state is partitioned by key groups, fixed at max-parallelism; ownership is assigned by the JobManager, not discovered per key.
- **Stateful Functions** (actor-like, keyed): `statefun.async.max-per-task` (default 1024) applies back-pressure when in-flight async calls exceed it; a remote function returning 429/503 also creates back-pressure. One global static setting. ([2.2.0 notes](https://flink.apache.org/2020/09/28/stateful-functions-2.2.0-release-announcement/))
- **Borrow:** exclusive + floating credit split. Exclusive = guaranteed per-shard credit (a hot shard cannot starve others); floating = shared pool for skew. This maps directly onto per-shard credit + pod-wide budget.
- **Falls short:** a whole cluster framework; state never dropped per key; no request/reply ingress.

### Orleans — closest on (c) and the governor

- **(c)** Memory-based activation shedding (`GrainCollectionOptions.EnableActivationSheddingOnMemoryPressure`): poll every 5 s, start deactivating LRU activations above 80 %, stop below 75 % — limit/target hysteresis. Release notes list it under Orleans 9.x (#9532, #9577). Whether "memory usage" is the cgroup limit or host memory is **unverified**. ([activation collection](https://learn.microsoft.com/dotnet/orleans/host/configuration-guide/activation-collection))
- **(b)** Two mechanisms. Silo load shedding (`LoadSheddingOptions.CpuThreshold`, default 95 %, off by default) **rejects** (`GatewayTooBusyException`). Persistent streams are closer to us: the pulling agent asks `IQueueFlowController.GetMaxAddCount()` how many items it may read, and `LoadShedQueueFlowController.CreateAsPercentageOfCPU` reduces queue read rate as CPU nears the shed threshold. ([IQueueFlowController](https://learn.microsoft.com/en-us/dotnet/api/orleans.streams.iqueueflowcontroller), [LoadShedQueueFlowController](https://learn.microsoft.com/en-us/dotnet/api/orleans.streams.loadshedqueueflowcontroller.createaspercentageofcpu?view=orleans-8.1))
- **(a)** Grain directory + placement; stream queues are balanced across silos, but grains are not tied to queues.
- **Borrow:** limit/target hysteresis for shedding; "flow controller returns max-add-count" as the source-side credit query; CPU-as-percentage read throttle.
- **Falls short:** credit is per queue cache / silo, not per grain or per shard; direct calls still reject; no conflation.

### Surge (UltimateSoftware) — combines (a) + (c) with Kafka

- Akka-based CQRS/event-sourcing engine. One partition-manager actor per Kafka partition tracks which aggregate actors are in memory and routes by aggregate id; aggregate state is published to a state topic and indexed into a Kafka Streams KTable, from which aggregates load on start. A per-partition stateful producer tracks aggregates whose writes haven't reached the KTable yet. ([repo](https://github.com/UltimateSoftware/surge) — now 404; facts from the docs index via search, **partially verified**)
- **Borrow:** "state provider = compacted topic indexed locally" and the in-flight-write fence before reload.
- **Falls short:** no demand model found; pre-release and apparently abandoned.

### Restate

- Kafka subscriptions to keyed Virtual Objects: events delivered in partition order per key, keys don't block each other, exclusive handlers own state writes. ([Kafka](https://docs.restate.dev/services/invocation/kafka))
- Whether consumption pauses when invocations accumulate is **unverified**; the docs say Restate enqueues events.
- **Falls short:** a separate server with its own log; ownership is Restate's partition processors, not the app's consumer group.

### Service Fabric Reliable Actors

- **(a)** Actor ids hash into an Int64-ranged partitioned service; an explicit Int64 id maps straight to a partition. Partition ownership is the platform's (primary replica), not a directory lookup. ([platform](https://learn.microsoft.com/azure/service-fabric/service-fabric-reliable-actors-platform))
- **(c)** Idle actors (default 60 min, scanned every 1 min) are garbage-collected; state stays in the state provider and reloads on next activation. Idle-time only, not memory. ([lifecycle](https://learn.microsoft.com/azure/service-fabric/service-fabric-reliable-actors-lifecycle))
- **(b)** None found.

### Dapr actors

- Placement service hashes actor types to hosts; turn-based concurrency; `actorIdleTimeout`. No demand model; long calls time out. ([concepts](https://docs.dapr.io/developing-applications/building-blocks/actors/actors-features-concepts/))

### Cloudflare Durable Objects

- **(c)** In-memory state is routinely discarded: hibernation after 10 s idle when eligible, eviction after 70–140 s; the constructor reloads from storage. Designs assume restart at any time. ([lifecycle](https://developers.cloudflare.com/durable-objects/concepts/durable-object-lifecycle/))
- **(b)** Refusal: "overloaded" errors when queued count, bytes or age is too high; docs say don't retry. ([troubleshooting](https://developers.cloudflare.com/durable-objects/reference/troubleshooting/))
- **Borrow:** treat unload as normal, not exceptional; overload error variants are a good list of what to bound (count, bytes, age).

### Temporal

- **(c)** Workers keep workflow state in a sticky cache (`MaxCachedWorkflows`, default 10,000 in Go/.NET); eviction is safe because state is rebuilt by replaying history; when the cache is full, workers force-evict to make progress. ([cache tuning](https://docs.temporal.io/develop/worker-performance/workflow-cache))
- **(b)** Workers poll task queues only when they have slots — pull-based, but not per key.
- **Borrow:** "evict = replay later" as the default contract; force-eviction when full.

### Pony

- Runtime mutes senders to an overloaded actor until its queue drains; `Backpressure.apply/release` lets code signal pressure from I/O. Implicit and unobservable by the sender. ([tutorial](https://tutorial.ponylang.io/runtime-basics/backpressure), [ponyc#4151](https://github.com/ponylang/ponyc/pull/4151))

### Erlang/BEAM

- Sender punishment (extra reductions when the receiver's queue was long) was removed from OTP in 2018 (commit 2e601a2), with list consensus that flow control belongs at the input edge. ([erlang-questions](https://erlang.org/pipermail/erlang-questions/2018-January/094662.html)) Supports our choice to push demand to sources rather than penalise senders.

### Ray

- `max_pending_calls` on an actor handle raises `PendingCallsLimitExceeded` — refusal. Documented back-pressure is `ray.wait` in caller code. ([docs](https://docs.ray.io/en/latest/ray-core/api/doc/ray.exceptions.PendingCallsLimitExceeded.html))

### CAF (C++ Actor Framework)

- Flows between actors use Reactive-Streams-style `request(n)` over SPSC async buffers; `on_backpressure_buffer` with overflow strategy. ([data flows](https://actor-framework.readthedocs.io/en/latest/core/DataFlows.html))
- **Borrow:** SPSC buffer + request(n) as the actor-to-actor link — same shape as our workers.
- **Falls short:** flows are opt-in beside the mailbox; no keyed ownership or state.

### Rust actor libraries

- kameo: bounded mailbox over Tokio `mpsc` gives back-pressure by awaiting send; warns that a self-tell on a full bounded mailbox can deadlock. ([source](https://docs.rs/crate/kameo/latest/source/src/mailbox.rs)) xtra ships a back-pressure example; ractor/actix not checked. **Not verified in depth.** None has sharding, keyed state or conflation.

### ScyllaDB / Seastar

- Shard-per-core: each core owns a token range and its memory. The row cache frees individual rows to satisfy memory reclamation; memtables and connections take memory from the cache and give it back. ([cache](https://www.scylladb.com/2024/01/08/inside-scylladbs-internal-cache/)) Reclaimer internals **not verified**.
- **Borrow:** state as a reclaimable cache under a fixed per-shard memory budget; evict at fine granularity to avoid stalls.

### Not covered in depth

Proto.Actor (bounded mailbox exists, cluster identity lookup — as in DESIGN.md), ergo (Go), Azure Durable Entities, Faust (Kafka-table per partition like Kafka Streams; flow control undocumented), Rama (partitioned depots + PStates; no back-pressure docs found), Reaqtor (checkpoint/replay of query state), Trill, Aeron (receiver-window flow control), LMAX (ring capacity as implicit credit). None appeared to change the conclusions below. Confluent Parallel Consumer (per-key ordering on one partition) is deprecated in favour of share groups.

## Novel vs already done

**Already done (borrow, don't invent):**

- Kafka partition assignment deciding which keyed state an instance owns: Kafka Streams, Samza, Faust, Surge. Alpakka's Kafka cluster sharding aligns actor shards to partitions using the producer's Murmur2 function.
- Per-partition pause on a full buffer: Kafka Streams.
- Demand-driven pull with refill thresholds: GenStage/Broadway, Reactive Streams, Akka Streams, CAF.
- Per-entity demand signalling to a producer: Akka `ShardingProducerController` (`entitiesWithDemand`).
- Credit split into guaranteed-per-channel + shared-floating: Flink.
- Memory-pressure shedding of actor activations with limit/target hysteresis: Orleans 9.
- CPU-driven source read throttling: Orleans `LoadShedQueueFlowController`.
- State dropped at any time and rebuilt from storage or log replay: Durable Objects, Temporal, Service Fabric, Akka Persistence.
- Last-wins and fold under back-pressure: Akka Streams `conflate`/`batch`, Kafka Streams record cache.

**Not found anywhere (as of this search):**

1. **Authoritative ownership with no coordinator in an actor runtime.** Every actor runtime that aligns to Kafka (Alpakka, Surge) still runs a sharding coordinator or region; stream processors that drop the coordinator (Kafka Streams, Samza) are not actor runtimes with request/reply.
2. **One credit system across log, push and query ingress.** Systems either pull from logs (GenStage, Kafka Streams, Orleans streams) or reject push calls (Orleans, Durable Objects, Ray). None found where a gRPC caller awaits the same shard credit that pauses a Kafka partition, with queries on a separate budget.
3. **Per-shard credit as the unit.** Broadway and GenStage's PartitionDispatcher explicitly let one slow partition slow the rest; Kafka Streams pauses per partition, but on buffer occupancy, not processor-granted credit; Akka's is per entity.
4. **Mailbox shape as a first-class per-actor policy that feeds demand.** Conflation and folding exist as stream operators, not as actor mailbox kinds that let a key absorb load instead of lowering its shard's demand.
5. **Shedding driven by cgroup limits feeding demand.** Orleans sheds on memory with hysteresis but (as far as verified) does not lower intake as a result; nothing found ties the container CPU quota and memory limit to both resident-state budget and total granted credit.

Each piece has a precedent. No system found combines (a)+(b)+(c)+(d), or even (a)+(b) with per-shard credit inside an actor runtime. The value is the combination and the zero-allocation .NET implementation, not any single mechanism. Surge and Alpakka Kafka sharding are the nearest designs to study for (a)+(c); Flink's exclusive/floating credit and Orleans' limit/target shedding are the mechanisms most worth copying.
