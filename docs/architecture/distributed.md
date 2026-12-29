---
title: "Distributed Architecture"
description: "Coordinator high availability, Worker architecture, fault tolerance, and service discovery"
sidebar_label: "Distributed Architecture"
---

# Pangrova — Distributed Architecture

The coordination API defines cluster membership snapshots, process
identities and lease values. MetaServer assigns the active incarnation
and records changes to membership.

Server processes require MetaServer for registration, membership discovery
and execution authority. The Worker presents its enrolled identity and
renews the same hard lease throughout admission and drain. Losing the lease
blocks further admission. No HTTP registration request can restore that
authority. The Coordinator must have a confirmed Ready identity before
selecting a Worker.

A lost acknowledgement can leave a mutation committed. Resolve the
original operation with MetaServer before issuing another change.

Singleton maintenance uses its separate lease lifecycle.

A Coordinator with a durable execution authority holds the named
`coordinator_leader` lease as one exact pair of logical Coordinator ID and
process incarnation. The execution API owns this pair in `ExecutionProcess`.
The holder encodes the length of the logical ID so that embedded separators
cannot make two pairs equal. Election, renewal and release use that same
holder. Renewal and release also require the exact backend-issued epoch.
Reentry by the same process confirms a full interval before activating
singleton work. After a restart the new incarnation must wait for release
or expiration and acquire a higher epoch, even if it reuses the node name.

A registry-managed leader checks its registered incarnation before election.
It must still have the leader role and matching epoch to renew. A redirect
requires the same process and epoch in the registration and the lease,
with the lease read on both sides of the registration read. Dedicated Meta
QUERY processes use Meta membership without this election.

For PostgreSQL materialization publication, the transaction observes the live
control holder and epoch together with the execution owner, incarnation and
fencing token before waiting for publication rows. Immediately before commit
it locks both authority rows, checks the same identities and rechecks the
control, execution and command deadlines using the database clock. A change
rolls back the head, command receipt and event together. Renewal of the same
term remains valid. An ordinary source hold also requires the exact process
that owns the execution to hold the control lease. It rechecks that lease
and the execution and attempt deadlines before recording the observation.

The SQL Coordinator uses MetaServer for authenticated query acceptance,
execution grants, task windows and terminal receipts. It selects the same
authority for admission and dispatch. The live query projects the original
admission until MetaServer confirms the terminal event. After restart,
history and recovery require the original subject and the corresponding
authorization or signed ticket. The SQL path creates neither a JDBC state
journal nor a process-local journal.

For a single-output read or managed INSERT, the Coordinator checks the
prepared request against its Worker and execution grant, saves the canonical
seal, then opens and reserves the window before entering dispatch. It
consumes that reservation once, records Dispatch and rechecks the original
selection before sending. A logical terminal report can arrive before Native
releases the output. Only the separate physical drain notification supplies
the joined report for Complete or Cancel. A lost mutation reply is resolved
from the original saved request. It cannot authorize another send.

The V17 Rust MetaServer adds an execution-scoped TaskWindow runtime through the
typed TaskWindow RPC service on the production mTLS user listener. Window ownership
is fenced by the current ExecutionAnchor token domain and the execution route
scope fence; coordinator replacement or Raft leadership change does not alter
the scope fence, and stale owner/incarnation or scope fences are rejected rather
than overwritten. Dispatch binds the exact worker incarnation hash, task
identity, attempt, plan-roster digest and canonical request checksum.
For remote SQL tasks the Coordinator also supplies the original Worker ID,
host and HTTP port. MetaServer checks this endpoint, the process digest,
current Root enrollment and the Ready lease in the same atomic batch as
the dispatch record. The Worker independently checks the saved target
and its live registration before execution. A window without a target grants
no remote execution rights. After a Worker drains or changes, resolving the
original receipt still returns the earlier decision, without issuing new work.

Completion
accepts the canonical report outcome, bounded roster coverage, actual drain
state, winning attempt and immutable output manifest reference; cancellation is
bound to the exact attempt/request and becomes terminal only with proven worker
drain. Absent heartbeats never imply drain or cancellation.

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

The Coordinator reads membership and immutable Native capabilities from
MetaServer. A Worker publishes soft telemetry under its current hard lease.
A missing or expired sample cannot authorize placement. The Worker seals
admission before draining its task and output owners. It unregisters only
the original process identity after the drain has completed. An old process
cannot withdraw its replacement by logical Worker ID.

> **Summary.** The Coordinator–Worker topology, multi-active high availability and leader election, worker registration and health checking, and shuffle durability.

## 1. Coordinator High-Availability Architecture

### 1.1 Multi-Active Architecture Design

Each Coordinator registers a distinct process identity with MetaServer.
A routing decision requires an eligible member of the current generation.
Changing a host name or port does not transfer ownership.

### 1.2 Coordinator Core Components

```java
public class PangrovaCoordinator implements Lifecycle {

    private final CoordinatorConfig config;
    private final QueryManager queryManager;
    private final WorkerManager workerManager;
    private final MetadataService metadataService;
    private final SchedulerService schedulerService;
    private final HACoordinationService haService;

    private final HttpServer httpServer;

    @Override
    public void start() {
        haService.start();
        haService.registerAsCandidate();
        metadataService.initialize();
        workerManager.startDiscovery();
        httpServer.start();
    }
}
```

### 1.3 Query Lifecycle Management

`org.pangrova.query.lifecycle.QueryStateMachine` is the single owner of in-process
query state. `QueryManager` lives in `org.pangrova.query.runtime` and coordinates
admission, dispatch and lifecycle collaborators through explicit ports implemented
by the Coordinator.

![stateDiagram-v2](../../website/static/img/diagrams/generated/distributed-04-a15e638217.svg)

`FINISHED`, `FAILED` and `CANCELLED` are terminal. Cancellation cannot interrupt
`FINISHING` publication through a nonexistent transition. The state owner reserves
transitions under its monitor, runs durable recording and fencing callbacks outside
that monitor, then publishes state and notifies listeners. Failed recording does not
publish a terminal state. The actual issued Connector authority and operation scope
are bound to that state owner; an ID lookup cannot replace the original scope.

Logical termination is separate from physical completion. `QueryTerminalCleanup`
records terminal facts and publishes logical effects before cancellation/drain/cleanup.
A failed physical release retains the query and its retry obligation. Task and operation
exit notifications enqueue retry work and do not run journal I/O on the exit thread.
`QueryRetentionScheduler` removes history only after both terminal publication and
physical completion and while no completion is pending. Its executors and registry
are borrowed from the process/query owners; stopping schedules does not close them.

Readiness futures are observer-owned copies. Completing or cancelling a returned wait
cannot manufacture an endpoint, dispatch a write or cancel another observer. Native
write completion held for control-plane publication remains distinct from final query
completion. These guarantees are covered by Query Core tests and actual Coordinator,
journal and Native ownership tests; a class move alone is not execution evidence.

### 1.4 Current Module Ownership

![pangrova-query/](../../website/static/img/diagrams/generated/distributed-05-4a0e165bc3.svg)

Query Core depends on the Connector contract to manage the issued query scope; it
has no Coordinator, Worker, Planner, Connector Runtime or persistence-provider dependency.
Core lifecycle implementation classes are internal engine collaborators, not additional
public API/SPI artifacts. The [architecture rules](https://github.com/pangrova-io/pangrova/blob/main/.pangrova/rules/architecture.md)
and module manifest define contract ownership, runtime assembly and allowed dependencies.

---

## 2. Worker Architecture Design

### 2.1 Worker Internal Architecture

![Worker Node](../../website/static/img/diagrams/generated/distributed-06-cf3c9063b9.svg)

### 2.2 Read/Write Separation Design

![Read/Write Separation](../../website/static/img/diagrams/generated/distributed-07-4bb4d6e8ef.svg)

Note: On the write path, the Worker-side Java write path flushes data files through the connector page sink and produces statistics; the Coordinator only handles transaction orchestration and metadata commit, and does not write data files directly.

### 2.3 Worker Module Structure

![pangrova-worker/](../../website/static/img/diagrams/generated/distributed-08-db04a5a66b.svg)

### 2.4 Worker Startup Sequence

The Worker and Standalone entry points install a shared process shutdown
protocol before startup. Each process has one owner for startup and rollback.
A JVM shutdown hook can interrupt that owner while startup is pending. Once
startup publishes a running server, exactly one caller closes it. Standalone
closes its Worker before its Coordinator. Other callers wait up to one minute
for startup or cleanup. A timeout reports an incomplete shutdown and leaves
the cleanup claim available if startup finishes late.

A Worker loads its enrolled identity, initializes the local task runtime
and opens its service endpoints. It can accept tasks only after MetaServer
confirms its registration and the Worker reaches Ready. Capacity reports
cannot extend a membership lease.

On shutdown the Worker closes admission, drains accepted work and retires
its original incarnation. An unresolved membership mutation requires
checking its original receipt. A process must retain ownership of resources
that live tasks can still access.

> **Cross-Reference**: For Native engine initialization details see [native-execution.md](./native-execution.md); for memory pool initialization see [resource-management.md §2](./resource-management.md); for Connector plugin loading see [connectors.md §2.3](./connectors.md); for heartbeat resource feedback see [§5.2](#52-scheduling-resource-closed-loop).

---

## 3. High Availability Design

### 3.1 Overall HA Architecture

MetaServer provides a single authority for membership, leases and execution
anchors. A Coordinator cannot choose a different lease provider.

### 3.2 Query Ownership Management

The Coordinator binds query execution to its registered process identity.
Before dispatch it checks the current execution anchor and the selected
Worker incarnation. An unknown write outcome requires a lookup of the
original operation before any further dispatch decision.

### 3.3 Worker Service Registration

Workers register directly with MetaServer. Coordinators consume a
membership snapshot and follow its changes. When a watch requires a
resynchronization, the consumer must install a fresh snapshot before
relying on the roster again.

### 3.4 Shared State Responsibility Matrix

| State | Authority | Consumer |
|---|---|---|
| Process incarnation, readiness and lease | MetaServer | Coordinator and Worker admission |
| Execution anchor and dispatch window | MetaServer | Scheduler and task admission |
| Capacity observations | Worker telemetry | Worker selector, subject to membership and freshness checks |

### 3.5 Multi-Active Semantics

#### 3.5.1 Multi-Active Definition

Several Ready Coordinators can accept queries. Each has its own execution
identity. A maintenance term grants only the operations scoped to that term.

#### 3.5.2 Query Ownership Migration Flow

Loss of contact does not authorize another Coordinator to repeat a write.
Recovery must establish the original operation, its receipt and the
current ownership term. If those facts cannot be established, automatic
resubmission remains blocked.

## 4. Task Fault Tolerance

### 4.1 Task Retry Strategy

![Task Fault Tolerance](../../website/static/img/diagrams/generated/distributed-16-96b45cc35f.svg)

### 4.2 Split-Level Retry

Failed-task retries use `coordinator.worker.max-retry`. The query stage owns the retry
budget for each original task and its replacements. The launcher looks up the original
query and an alternative worker before requesting a slot through `TaskRetryAdmission`;
the DAG records the replacement route before submission and refunds the reservation if
dispatch fails. A speculative duplicate follows a separate path controlled by
`coordinator.speculation.enabled`. The former process-local split-retry-manager prototype
was retired because it had no production caller.

### 4.3 Shuffle Buffering and Recovery Boundary

The current direct shuffle path is Native: a producer's Velox callback
partitions and serializes pages into `SerializedShuffleQueue`; Native
`FlightShuffleServer` serves each partition by signed ticket; the downstream
Native `PangrovaExchangeSource` pulls it through Flight DoGet. Java carries
task placement, identity, and lifecycle metadata, not data batches.

`ShuffleBufferStore` bounds resident pages and may spill to an unlinked local
temporary file while the producer process is alive. That spill is not a durable
cross-Worker checkpoint. Successful producers flush buffered partitions and
commit clean EOF before reporting `FINISHED`; failed or cancelled producers
abort the stream, and consumers reject incomplete input. If a Worker is lost,
the Coordinator must retry the affected stage from its source snapshot rather
than silently returning partial results. This section does not claim S3-backed
shuffle recovery or a Java shuffle-persistence manager implementation.

### 4.4 Query Checkpoint

![Query Checkpoint Design](../../website/static/img/diagrams/generated/distributed-19-e9448521fa.svg)

---

## 5. Resource Management

### 5.1 Resource Queue & Scheduling

![Resource Queue & Scheduling](../../website/static/img/diagrams/generated/distributed-20-19841dded1.svg)

```java
/**
 * Resource queue configuration
 */
public class ResourceQueue {
    private final String name;
    private final double capacityPercent;      // Guaranteed capacity
    private final double maxCapacityPercent;   // Max borrowable capacity
    private final int maxConcurrentQueries;
    private final Duration queryTimeout;
    private final List<ResourceQueue> children;

    /** Match query to queue by user/source/tags */
    public static ResourceQueue matchQueue(QueryContext context) {
        // 1. Check the request's explicit queue hint
        // 2. Match by user group
        // 3. Match by query source (jdbc/cli/bi-tool)
        // 4. Default queue
    }
}

/**
 * Fair scheduler
 */
public class FairScheduler {

    public WorkerResources allocate(QueryId queryId, ResourceRequest request) {
        ResourceQueue queue = getQueueForQuery(queryId);

        // 1. Check queue has available capacity
        if (!queue.hasCapacity(request)) {
            // Try borrow from parent/sibling queues
            if (!tryBorrowCapacity(queue, request)) {
                // Queue query, wait for resources
                return queueAndWait(queryId, request);
            }
        }

        // 2. Allocate from available workers
        return allocateFromWorkers(request);
    }
}
```

### 5.2 Scheduling-Resource Closed Loop

The Coordinator scheduler makes scheduling decisions based on the real-time resource feedback reported via Worker heartbeats, forming a scheduling–resource closed loop that prevents over-scheduling onto high-pressure Workers.

When a Coordinator reloads Worker membership from the registry, it refreshes
the heartbeat metrics and timestamp for the same admission domain and
incarnation while preserving local decommissioning. The refreshed placement
sample uses the registry's accepted timestamp. A registry snapshot older than
the local sample is ignored for that same Worker process.

For each exact Worker incarnation, placement adds locally prepared attempts to
the greater of the Worker heartbeat's in-flight count and the local count of
entered attempts. Prepared attempts become eligible to appear in heartbeats
when dispatch enters transport. The Coordinator releases a prepared attempt
on rollback and holds an entered attempt until it accepts the exact physical
drain receipt.

Before sending a batch of stage partitions, the Coordinator checks that every
issuance belongs to the same query and execution owner, with distinct event
identities. It records the whole batch in the query journal and checks the
earliest task deadline again before the first send. A rejected batch sends
nothing. An exact retry keeps the original scheduling timestamp. Reusing
a task identifier with a changed attempt or Worker is rejected.

Acknowledgements can overlap. Once a send, registration or acknowledgement
has failed, the Coordinator stops sending the rest of the batch. Every
journaled attempt remains accountable, including attempts whose send result
is unknown. Recovery checks each original Worker admission seal before
retiring the batch.

#### 5.2.1 Scheduling Rules by Memory Pressure

| Worker Memory Pressure | Scheduling Decision | Rationale |
|------------------------|---------------------|-----------|
| `CRITICAL` (>95% usage) | **Do not schedule any new tasks** | Worker is near OOM; new tasks would cause cascading failures |
| `HIGH` (85-95% usage) | **Only schedule small-memory tasks** (estimated < 1GB) | Reserve headroom for spill and memory fluctuation of running tasks |


**Task Memory Estimation Heuristics** (used for HIGH-pressure scheduling decisions):

| Method | Description | Accuracy |
|--------|-------------|----------|
| Split-size static estimate | `splitDataSize × expansionFactor` (default factor: 3× for Parquet, 5× for ORC due to decompression + columnar→row expansion) | Low — ignores operator type |
| Historical statistics | Average peak memory of same query pattern (matched by plan signature hash) from `query_stats` table | Medium — requires history |
| Plan-based rule estimate | Hash Join > Sort Merge Join > Broadcast Join; aggregation with high-cardinality GROUP BY adds 2× multiplier | Medium — heuristic |

The Scheduler applies these methods in priority order: historical → plan-based → split-size fallback. If no estimate is available, the task is conservatively treated as "large" and not scheduled to HIGH-pressure Workers.
| `MEDIUM` (70-85% usage) | Normal scheduling | Spill mechanism already active; can absorb new load |
| `NONE` (<50% usage) | Normal scheduling | Ample resources |
| `LOW` (50-70% usage) | Normal scheduling | Ample resources (monitoring active) |


#### 5.2.2 Scheduling Decision Flow

![Coordinator Scheduler receives a new Task:](../../website/static/img/diagrams/generated/distributed-22-a698e9e8b1.svg)

#### 5.2.3 Feedback Latency Tolerance

| Parameter | Value |
|-----------|-------|
| Heartbeat interval | 10s |
| Max state staleness | 20s |
| SUSPECT threshold | No heartbeat for >20s |

The Coordinator tolerates at most **20 seconds** of Worker state staleness. This means that after a Worker enters `CRITICAL`, the Coordinator stops scheduling new tasks to it within at most 20 seconds. A Worker from which no heartbeat has been received for more than 20 seconds is marked `SUSPECT` and no longer participates in scheduling.

> **Cross-Reference:** For Worker heartbeat resource-feedback field definitions (`MemoryPressureLevel`, `HeartbeatRequest` extensions) and the complete feedback latency budget, see [`resource-management.md` Section 12: Worker Heartbeat Resource Feedback](resource-management.md).

### 5.3 Unified Memory Management

![Unified Memory Management](../../website/static/img/diagrams/generated/distributed-23-c51fea08df.svg)

> **Authoritative class hierarchy**: Worker memory management is implemented by `ResourceManager` + `MemoryArbitrator` defined in [resource-management.md §3-4](./resource-management.md). There is no separate `MemoryManager` class — the Worker startup sequence (§2.4) calls `ResourceManager` directly for budget allocation and spill coordination. See 06 §4 for `MemoryArbitrator.requestMemory()`, `triggerSpill()`, and the complete arbitration algorithm.

---

## 6. Service Discovery & Communication

### 6.1 Control Plane (HTTP/REST)

Workers register and renew their leases with MetaServer over authenticated RPC. Coordinators watch membership changes and use HTTP for task dispatch, cancellation and status reporting. HTTP requests cannot grant membership or extend a lease.

### 6.2 Data Plane (Arrow Flight)

```java
public class PangrovaFlightProducer extends NoOpFlightProducer {

    private final ExchangeManager exchangeManager;

    @Override
    public void getStream(CallContext context, Ticket ticket,
                          ServerStreamListener listener) {
        FlightTicket flightTicket = FlightTicket.parseFrom(ticket.getBytes());

        ExchangeSource source = exchangeManager.getSource(
            flightTicket.getQueryId(),
            flightTicket.getTaskId(),
            flightTicket.getOutputPartition());

        try (VectorSchemaRoot root = source.getSchema()) {
            listener.start(root);
            while (source.hasNext()) {
                ArrowRecordBatch batch = source.next();
                root.clear();
                loadBatch(root, batch);
                listener.putNext();
            }
            listener.completed();
        }
    }
}
```


---

## 7. Observability Integration

This section defines the metrics and tracing integration points for the distributed architecture layer. For the full observability design, see [observability.md](./observability.md).

### 7.1 Metrics

The following metrics from [14 §3](./observability.md) are emitted by the distributed architecture components:

| Metric | Source Component | Description |
|--------|-----------------|-------------|
| `pangrova.coordinator.workers.active` | WorkerManager | Active Worker count |
| `pangrova.coordinator.queries.running` | QueryManager | Accepted queries without published logical terminal effects, by `tenant_id` |
| `pangrova.coordinator.query.duration` | QueryManager | Accepted submission to logical terminal publication, by `tenant_id` |
| `pangrova.worker.memory.used` | ResourceMonitor | Current memory usage |
| `pangrova.worker.tasks.received` | WorkerTaskRegistry | Task records admitted into the task registry |
| `pangrova.worker.tasks.running` | WorkerTaskRegistry | Task records holding a running observation claim |
| `pangrova.worker.tasks.completed` | TaskManager | Terminal transitions that reached `FINISHED` |
| `pangrova.worker.tasks.failed` | TaskManager | Terminal transitions that reached `FAILED` |
| `pangrova.worker.task.duration` | TaskManager | Task start to terminal instant, in seconds |

The worker task instruments carry no dimensional attributes, because a task record exposes no
tenant accessor. `tasks.received` moves once per successful registration; a record retained only
for rollback cleanup contributes nothing. `tasks.running` moves once per task record because the
record itself holds an exactly-once observation claim, so removal, an insert-conflict rollback, a
rejected conflicting task record and a repeated release can never leave an unpaired increment or
decrement. Terminal observations follow the single terminal transition: `task.duration` is recorded
for every terminal state, including cancellation, while `tasks.completed` and `tasks.failed` count
only their own outcome. None of these instruments is evidence of remote drain or physical Worker
exit.


### 7.2 Tracing Spans

From the span hierarchy defined in [14 §8.2](./observability.md):

- `task.submit` — Coordinator dispatches task to Worker (CLIENT span)
- `task.execute` — Worker executes task (SERVER span)

### 7.3 Log Events

- Worker registration/deregistration events (INFO)
- Leader election transitions (WARN on failover)
- Heartbeat timeout events (WARN)
- Task retry events with retry count and reason (INFO)

See [14 §7](./observability.md) for structured logging format.


## 8. Speculative Execution (OPT-003)

Speculative execution detects straggler tasks and races duplicate copies on healthy Workers to bound tail latency. This addresses slow Workers caused by disk degradation, network jitter, or noisy neighbors — scenarios not covered by the crash-based fault tolerance in §4.

### 8.1 Architecture

![Coordinator](../../website/static/img/diagrams/generated/distributed-25-edc5a2c878.svg)

### 8.2 Pseudocode

**Straggler Detection**:

```pseudocode
class StragglerDetector:
    config:
        multiplier = 1.5
        minCompletedFraction = 0.75
        minTaskDuration = 10s
        maxSpeculativeTasks = 0.1 × totalTasks

    function detectStragglers(stage):
        completed = stage.getCompletedTasks()
        running = stage.getRunningTasks()
        if completed.size < stage.totalTasks * minCompletedFraction:
            return []
        medianDuration = median(completed.map(t => t.duration))
        threshold = medianDuration * multiplier
        return running.filter(t =>
            t.runningTime > threshold
            AND t.runningTime > minTaskDuration
            AND NOT t.hasSpeculativeCopy
            AND stage.speculativeCount < maxSpeculativeTasks)
```

**Duplicate Task Management**:

```pseudocode
class DuplicateTaskResolver:
    function onTaskComplete(task):
        if task.isSpeculative:
            original = getTask(task.originalTaskId)
            if original.isRunning: cancelTask(original); useResult(task)
            else: discardResult(task)
        else:
            specCopy = getSpeculativeCopy(task)
            if specCopy != null AND specCopy.isRunning: cancelTask(specCopy)
            useResult(task)
```

**Shuffle Output Deduplication**:

```pseudocode
class ShuffleOutputDedup:
    function registerShuffleOutput(taskId, partitionId, location):
        key = (stage, partitionId)
        if shuffleRegistry.putIfAbsent(key, location) != null:
            log.info("Duplicate shuffle output for {}, keeping first", key)
```

### 8.3 Trade-offs

| Aspect | Current | With Speculative Execution (planned, not implemented) |
|--------|---------|---------------------------|
| Tail latency | Unbounded by slow Workers; 60s+ penalty | Detected in seconds; bounded by healthy Worker speed |
| Resource overhead | None | Up to 10% extra tasks (configurable cap) |
| Complexity | Simple | Medium — duplicate management + shuffle dedup |
| Correctness | N/A | Duplicate management and shuffle dedup suppress duplicate records; no end-to-end exactly-once guarantee is claimed, because the downstream sink owns deduplication |

### 8.4 Migration Path

1. **Phase 1**: Add per-task duration reporting in Worker heartbeat. Coordinator computes per-stage median. Metrics only (`pangrova.speculation.stragglers_detected`).
2. **Phase 2**: Implement `StragglerDetector` + alerting. Log detected stragglers.
3. **Phase 3**: Implement `SpeculativeTaskLauncher` + `DuplicateTaskResolver`. Enable for scan-only stages first.
4. **Phase 4**: Implement `ShuffleOutputDedup` for shuffle-producing stages. Full support.


## 9. Data Locality-Aware Scheduling (OPT-008)

Enhances the scheduler to consider cache state when assigning splits to Workers, maximizing cache hit rates and reducing S3 I/O.

### 9.1 Architecture

![CacheAffinityScheduler (Coordinator)](../../website/static/img/diagrams/generated/distributed-29-0de90a8b4e.svg)

### 9.2 Pseudocode

**Consistent Hashing**:

```pseudocode
class ConsistentHashRing:
    virtualNodes = 150 per Worker
    function getPreferredWorker(split):
        splitHash = murmurHash(split.fileId + ":" + split.offset)
        return ring.ceilingEntry(splitHash).value
```

**Soft-Affinity Scoring**:

```pseudocode
class SoftAffinitySelector:
    localityWeight = 0.6, loadWeight = 0.4

    function selectWorker(split, candidates):
        for worker in candidates:
            localityScore = worker.cacheBloom.mightContain(split.fileId) ? 1.0
                          : consistentHash.rank(split, worker) based 0.8/0.6/0.4
            loadScore = 1.0 - normalize(worker.runningTasks)
            totalScore = localityWeight * localityScore + loadWeight * loadScore
        return maxScore worker
```

**Cache Metadata Reporting** (in Worker heartbeat, ~1-2KB overhead):

```pseudocode
class WorkerCacheReporter:
    function buildCacheReport():
        bloom = BloomFilter(cacheManager.fileCount, fpp=0.01)
        for entry in cacheManager.entries: bloom.add(entry.fileId)
        return CacheReport(bloom, totalCachedBytes, recentHitRate)
```

### 9.3 Trade-offs

| Aspect | Current | With Locality-Aware Scheduling |
|--------|---------|-------------------------------|
| Cache hit rate | Depends on workload and existing placement | Potentially higher for repeated scans; requires measurement |
| Scan latency | Remote fetch per uncached split | May fall on cache hits; no fixed reduction is established |
| Scheduling latency | Minimal | Adds bloom/report and scoring work per task |
| Load balance | Optimal | Slightly less balanced; configurable weights + max imbalance cap (1.5x) |

### 9.4 Migration Path

1. **Phase 1**: Implement `ConsistentHashRing`. Pure hash-based affinity, no cache reporting.
2. **Phase 2**: Add `CacheReport` to Worker heartbeat. Build `WorkerCacheRegistry`. Log metrics.
3. **Phase 3**: Implement `SoftAffinitySelector` with configurable weights. Enable by default.
4. **Phase 4**: Auto-tune weights based on observed cache hit rates.

---

## 10. Worker Performance Scoring & Graceful Degradation (OPT-013)

**Implementation status (module refactoring):** the diagrams and pseudocode below
describe the broader design, not a completed capability inventory. Actual placement
uses Scheduler Core eligibility checks. The Coordinator selects the factory named by
`coordinator.query.placement-provider` from Java services registered under
`org.pangrova.scheduler.api.placement.WorkerSelectionStrategyFactory`. Missing IDs,
duplicate IDs and incompatible factory API versions fail startup. The default
`load-balanced` implementation ranks the current
memory-pressure and CPU snapshot, with concurrent rotation of ties. Disk/network
latencies are not supplied on this path, and scoring thresholds do not currently
drive blacklisting. The Coordinator constructs its placement strategy directly
and uses the live tenant placement authority for each dispatch cohort.
Distributed weighted CPU allocation remains unimplemented.

Failed-task retries use `coordinator.worker.max-retry`. The query stage owns the
budget for each original task and its replacements. The launcher looks up the
original query and an alternative worker before requesting a slot through
`TaskRetryAdmission`. The DAG records the replacement's route before submission
and refunds the reservation if dispatch fails. A speculative duplicate follows a
separate path controlled by `coordinator.speculation.enabled`. The former
scheduler control-loop and retry-budget prototypes were retired because they had
no production caller; the query stage's `TaskRetryAdmission` path owns retries.

This section introduces a composite Worker Performance Score and a weighted fair CPU scheduler, replacing the current binary health model (alive/dead) with multi-dimensional performance awareness.

### 10.1 Architecture

![Worker Performance Scoring](../../website/static/img/diagrams/generated/distributed-33-88c5717eb2.svg)

**Problem**: Worker health is binary (alive/dead based on heartbeat). A Worker with degraded NVMe SSD (10× slower reads) or noisy neighbor (CPU throttled) continues receiving tasks at the same rate as healthy Workers. No CPU fairness exists between interactive and batch queries.

### 10.2 Pseudocode

**Composite Performance Score**:

```pseudocode
class WorkerPerformanceScorer:
    memoryWeight = 0.3
    cpuWeight = 0.3
    ioWeight = 0.2
    networkWeight = 0.2
    slowThreshold = 0.4       // below → deprioritize
    blacklistThreshold = 0.2  // below → blacklist

    function computeScore(worker: WorkerStats):
        memoryScore = 1.0 - worker.memoryPressureRatio
        cpuScore = 1.0 - worker.cpuUtilization
        ioScore = normalizeLatency(worker.p99DiskLatency)
        networkScore = normalizeLatency(worker.p99NetworkLatency)

        return memoryWeight * memoryScore
             + cpuWeight * cpuScore
             + ioWeight * ioScore
             + networkWeight * networkScore

    function normalizeLatency(latencyMs: double):
        // Sigmoid: 1.0 = fast (1ms), 0.0 = degraded (50ms)
        return 1.0 / (1.0 + exp((latencyMs - 10.0) / 5.0))
```

**Enhanced Worker Heartbeat**:

```pseudocode
message WorkerHeartbeat:
    // Existing fields
    MemoryPressure memory_pressure
    int32 running_tasks
    int64 available_memory_bytes
    // New performance metrics
    double cpu_utilization          // 0.0–1.0
    double p99_disk_latency_ms      // from iostat / io_uring
    double p99_network_latency_ms   // from recent shuffle RTT
    map<int64, int64> task_durations // taskId → running duration
```

**Weighted Fair CPU Scheduler (Worker-side)**:

```pseudocode
class WeightedFairScheduler:
    queues:
        interactive: PriorityQueue  // weight 3.0
        batch: PriorityQueue        // weight 1.0
        background: PriorityQueue   // weight 0.5

    function submitTask(task: Task):
        queues[task.queueType].add(task)

    function schedule():
        totalWeight = sum(q.weight * q.nonEmpty for q in queues)
        for queue in queues:
            if queue.nonEmpty:
                share = queue.weight / totalWeight
                cpuTimeSlice = SCHEDULING_INTERVAL * share
                runTasksForDuration(queue, cpuTimeSlice)
```

### 10.3 Trade-offs

| Aspect | Current (Binary Health) | With Performance Scoring |
|--------|------------------------|--------------------------|
| Performance | Slow Workers receive equal task load | Slow Workers deprioritized; interactive queries get priority CPU |
| Complexity | Simple binary health + memory pressure | Medium — multi-dimensional scoring, enhanced heartbeat |
| Risk | None | Low — scoring degrades gracefully if metrics unavailable |
| Heartbeat overhead | Minimal | +~100 bytes per heartbeat (new metrics fields) |

### 10.4 Migration Path

| Phase | Scope | Description |
|-------|-------|-------------|
| 1 | Enhanced Heartbeat | Add CPU, disk latency, network latency to Worker heartbeat. Coordinator logs scores without acting. |
| 2 | Performance-Aware Scheduling | Coordinator uses composite score to deprioritize slow Workers. Blacklist below threshold. |
| 3 | Weighted Fair CPU Scheduler | Replace basic thread pool with weighted fair scheduler on Worker side. |
| 4 | NUMA Awareness | Allocate native memory from local NUMA node. Pin pipeline threads to NUMA-local cores. |

> **Cross-reference**: Performance scoring enables better speculation decisions in Speculative Execution (§8 OPT-003). The enhanced heartbeat adds rack ID needed by Topology-Aware Costing (OPT-011 in [05 §11](./query-optimization.md)). Resource queue configuration is defined in §5.
