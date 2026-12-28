---
title: "Distributed Architecture"
description: "Coordinator high availability, Worker architecture, fault tolerance, and service discovery"
sidebar_label: "Distributed Architecture"
---

# Pangrova — Distributed Architecture

Cluster membership snapshots, process identities and lease values live in
`pangrova-coordination-api`. Their persistence ports now live in the dedicated
`pangrova-metastore-coordination-api`: `.api.membership`, `.api.lease` and
`.api.admission`, with the real quorum extension in `.api.provider` in the same
artifact. PostgreSQL and process-local Memory implementations are separate
`pangrova-metastore-coordination-postgresql` and `pangrova-metastore-coordination-memory`
artifacts. Core receives these contracts explicitly; it cannot select a Memory backend.

`CoordinatorLeaseBootstrap` in Server discovers CoordinationProviderFactory registrations and selects the configured ID or alias.
JDBC is the default control lease backend. With Meta enabled, Coordinator registration and endpoint
discovery belong exclusively to Meta. A mixed deployment opens only the control leases still needed
for SQL-fenced operations. A standalone Meta maintenance process without table scheduling opens no
external lease provider. Deployments without Meta continue to use the selected backend for both
the control leases and Coordinator registration.
The Server rejects duplicate names and incompatible factory versions before opening a provider. The optional ZooKeeper provider consumes the narrow
persistence API and Coordination values alongside its quorum SDK. The shared
DataSource belongs to Server; PostgreSQL operations close borrowed connections,
not the pool. The quorum provider owns its shared client close hook.

Canonical schema initialization owns the admission reservation tables (V106).
Creating a PostgreSQL reservation provider validates existing authority, never
creates a parallel schema or resets active reservations. Test-only Memory admission
slots remain in Testing Kit and are not advertised as a production provider.

Coordination backend failures now propagate through the shared API error contract and the HA
registry adapter. ZooKeeper errors do not become missing membership/lease or successful updates;
CAS exhaustion and invalid payloads also fail explicitly. A lost mutation acknowledgement may
mean the write committed and requires authoritative confirmation. HA startup failures roll back
local scheduling; demotion precedes remote release, and close attempts all cleanup stages while
preserving failures. Singleton maintenance uses its separate lease lifecycle.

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

Query persistence has separate PostgreSQL and process-local Memory artifacts under
`pangrova-metastore-query-*`. HA receives its anchor store explicitly and cannot replace
that backend when binding the process authority. Task completion also requires an explicit
write journal; Core cannot create an implicit Memory fallback. PostgreSQL write journal
construction checks the canonical schema and performs no DDL. Memory provides no restart
or multi-process durability.

The V17 Rust MetaServer adds an execution-scoped TaskWindow runtime through the
typed TaskWindow RPC service on the production mTLS user listener. Window ownership
is fenced by the current ExecutionAnchor token domain and the execution route
scope fence; coordinator replacement or Raft leadership change does not alter
the scope fence, and stale owner/incarnation or scope fences are rejected rather
than overwritten. Dispatch binds the exact worker incarnation hash, task
identity, attempt, plan-roster digest and canonical request checksum. Completion
accepts the canonical report outcome, bounded roster coverage, actual drain
state, winning attempt and immutable output manifest reference; cancellation is
bound to the exact attempt/request and becomes terminal only with proven worker
drain. Absent heartbeats never imply drain or cancellation.

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

Worker withdrawal now uses the exact registered process. The internal authenticated
`DELETE /v1/workers/{workerId}` request requires `Content-Type: application/json` and
this body, using the values from that Worker's original registration:

```json
{
  "admission_domain_id": "00000000-0000-0000-0000-000000000001",
  "incarnation_id": "00000000-0000-0000-0000-000000000002"
}
```

Missing identity is rejected with HTTP 400 and the flat `error_code` body used by every
other Coordinator route (`REST_BAD_REQUEST`), so a Worker can distinguish a malformed
withdrawal from an authentication failure without a special parser. An already absent or
replaced incarnation can be
acknowledged as deregistered without removing the replacement. The real Worker
registration client retains its attempted identity and sends this body after its
existing task-owner shutdown sequence. The persistence port requires an atomic
identity comparison; it has no unconditional logical-ID delete overload. The
backend-neutral `WorkerRegistrationIdentity` value belongs to Coordination API;
the `WorkerRegistry` port belongs to the dedicated Coordination Persistence API.

Within one Coordinator, heartbeat, health evaluation and repeated registration of
the same incarnation preserve DECOMMISSIONING. A removal decision using an old
WorkerInfo snapshot cannot erase a newer local observation; the backend separately
checks process identity. This is registration fencing, **not proof of safe physical
scale-down**: persistent decommission/admission state and authoritative execution/output/reader
inventory and drain are still pending.

Coordinator snapshots retain the admitted immutable Native capability inventory across heartbeat and health updates. Registration and recovery validate new inventories before they enter the placement view.

Heartbeat POST now requires `worker_execution_identity` with those same admission-domain and
incarnation values. The registry atomically updates only that exact process; failure does not
publish local metrics or tenant usage first. Missing registration yields `409/re-register`;
another process owning the logical ID yields `409/fenced`. Automatic repair/retries use the
separate authenticated `POST /v1/workers/refresh` endpoint, which inserts absence or refreshes
that same identity, never replaces another process. The first registration attempt still uses
`/v1/workers/register`; globally ordered initial admission is remaining work.

A production Worker receiving `fenced` permanently closes new task reservation/publication and
stops automatic heartbeat repair. Existing execution, status, cancellation, output release and
shutdown keep their actual resource owners. Draining rejects canonical task submissions with
503. This nonblocking admission seal is not a physical drain receipt or shutdown permit;
readiness/admission integration and temporary-network-degradation policy remain separate work.

> **Summary.** The Coordinator–Worker topology, multi-active high availability and leader election, worker registration and health checking, and shuffle durability.

Worker registration in `JdbcWorkerRegistry` uses one transaction for its
update-then-insert operation. SQL, runtime, and Error failures roll back before
the connection is closed, and rollback failures remain suppressed on the
original cause. Failure cleanup does not restore auto-commit. The existing
unique-key retry rule remains unchanged, so a failed registration cannot become
a committed replacement of the prior Worker identity merely through cleanup.

## 1. Coordinator High-Availability Architecture

### 1.1 Multi-Active Architecture Design

![Coordinator Cluster (Multi-Active)](../../website/static/img/diagrams/generated/distributed-02-d0420bfe67.svg)

> **Topology note.** The diagram shows the optional ZooKeeper/Redis topology. The
> default bootstrap uses a JDBC lease in the metadata database (`pangrova_meta`);
> Redis is an optional cache, not a consistency authority.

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

Symmetric to the Coordinator startup sequence (§1.2 `PangrovaCoordinator.start()`), the Worker startup sequence defines the complete initialization flow from process launch to being ready to accept Tasks.

```java
public class PangrovaWorker implements Lifecycle {

    private final WorkerConfig config;
    private final NativeRuntime nativeBridge;
    private final ResourceManager resourceManager;   // pangrova-worker resource module; see 11 §3
    private WorkerCatalogRuntime catalogs;
    private final TaskManager taskManager;
    private final HttpServer httpServer;
    private final FlightServer flightServer;
    private final ServiceRegistry serviceRegistry;
    private final MetricsExporter metricsExporter;

    @Override
    public void start() {
        catalogs = WorkerCatalogRuntime.discover(config.coordinatorUrl(), config.internalAuthSecret(),
                getClass().getClassLoader(), config.pluginDirectory());

        // Phase 1: Native Engine Initialization
        nativeBridge.loadLibrary();                  // 1. JNI System.loadLibrary("pangrova_native")
        nativeBridge.initializeVelox(config);         // 2. Velox engine init (thread pools, memory pools)
        // Note: initializeVelox() is a Java wrapper that internally calls
        // NativeRuntime.nativeInit(configJson) — see native-execution.md §5.3
        // for the JNI interface definition.

        // Phase 2: Java Layer Initialization
        resourceManager.initialize(config);           // 3. Memory pools (JVM Heap + Off-Heap + Native budget)
        taskManager.initialize();                     // 5. Task queue + executor threads

        // Phase 3: Network Services
        flightServer.start();                         // 6. Arrow Flight server (Data Plane, Shuffle + Result)
        httpServer.start();                           // 7. HTTP server (Control Plane, Task submit/status/cancel)
        metricsExporter.start();                      // 8. Prometheus + OpenTelemetry exporters

        // Phase 4: Cluster Registration
        serviceRegistry.register();                   // 9. ZooKeeper ephemeral node (§3.3)
        serviceRegistry.startHeartbeat();             // 10. Periodic heartbeat with resource feedback (§5.2)
    }

    @Override
    public void stop() {
        // Reverse order: deregister first, then drain, then shutdown
        serviceRegistry.deregister();                 // 1. Remove ZK ephemeral node (stop receiving new tasks)
        taskManager.drainAndWait(config.getShutdownGracePeriod()); // 2. Wait for running tasks to complete
        httpServer.stop();                            // 3. Stop control plane
        flightServer.stop();                          // 4. Stop data plane
        metricsExporter.stop();                       // 5. Flush final metrics
        catalogs.close();                             // Close connectors and their plugin loaders after drain
        nativeBridge.shutdown();                      // 7. Release native memory pools, destroy Velox engine
        resourceManager.shutdown();                   // 8. Final memory cleanup
    }
}
```

**Startup Sequence Diagram**

![PangrovaWorker.start()](../../website/static/img/diagrams/generated/distributed-10-4d9c63a637.svg)

**Startup Sequence Constraints**

| Constraint | Description | Rationale |
|------|------|------|
| Native must be initialized before the Java layer | `nativeBridge.loadLibrary()` is the first step | The Java `ResourceManager` needs to know the Native memory pool capacity |
| Network must start before Registration | Register with ZK only after the Flight + HTTP ports are ready | Prevents the Coordinator from sending Tasks after discovering a Worker whose ports are not yet ready |
| Registration is the last step | ZK registration means "ready to accept work" | Ensures a Worker is only exposed after it is fully ready |
| Any Phase 1/2 failure → fail-fast | Do not register with ZK; exit the process | Prevents a half-initialized Worker from joining the cluster |

**Coordination with Coordinator Startup**

![Timeline →](../../website/static/img/diagrams/generated/distributed-11-3d35316e01.svg)

> **Cross-Reference**: For Native engine initialization details see [native-execution.md](./native-execution.md); for memory pool initialization see [resource-management.md §2](./resource-management.md); for Connector plugin loading see [connectors.md §2.3](./connectors.md); for heartbeat resource feedback see [§5.2](#52-scheduling-resource-closed-loop).

---

## 3. High Availability Design

### 3.1 Overall HA Architecture

![High Availability Architecture](../../website/static/img/diagrams/generated/distributed-12-61eb15d77d.svg)

### 3.2 Query Ownership Management

> The Curator-based example below illustrates the optional ZooKeeper
> coordination backend. The default deployment persists leases and
> ownership-relevant state in the metadata PostgreSQL authority.

```java
/**
 * Query ownership management
 */
public class QueryOwnershipManager {

    private final CuratorFramework curator;
    private final String coordinatorId;
    private final QueryStateStore stateStore;

    /**
     * Acquire query ownership
     */
    public boolean acquireOwnership(QueryId queryId) {
        String path = "/pangrova/queries/" + queryId + "/owner";
        try {
            curator.create()
                .withMode(CreateMode.EPHEMERAL)
                .forPath(path, coordinatorId.getBytes());
            return true;
        } catch (KeeperException.NodeExistsException e) {
            return false;
        }
    }

    /**
     * Watch for orphan queries (owner has crashed)
     *
     * [DEF-020 fix] Use TreeCache instead of PathChildrenCache to detect
     * deletion of the ephemeral `/owner` child node.  PathChildrenCache on
     * `/pangrova/queries` only sees {queryId}-level changes, but the ephemeral
     * node created by acquireOwnership() lives at
     * `/pangrova/queries/{queryId}/owner`.  When a Coordinator's ZK session
     * expires, ZK deletes the `/owner` ephemeral node — not the persistent
     * `{queryId}` node — so PathChildrenCache CHILD_REMOVED never fires.
     * TreeCache watches the full subtree and correctly detects `/owner`
     * removal.
     */
    public void watchOrphanQueries(Consumer<QueryId> handler) {
        TreeCache cache = TreeCache.newBuilder(curator, "/pangrova/queries")
            .setCacheData(true)
            .setMaxDepth(2)   // /pangrova/queries/{queryId}/owner
            .build();

        cache.getListenable().addListener((client, event) -> {
            if (event.getType() == TreeCacheEvent.Type.NODE_REMOVED) {
                String removedPath = event.getData().getPath();
                // Only react to /owner node removal (session expiry)
                if (removedPath.endsWith("/owner")) {
                    String queryIdStr = removedPath.split("/")[3]; // /pangrova/queries/{queryId}/owner
                    QueryId queryId = QueryId.valueOf(queryIdStr);
                    if (acquireOwnership(queryId)) {
                        handler.accept(queryId);
                    }
                }
            }
        });
        cache.start();
    }
}
```

### 3.3 Worker Service Registration

```java
/**
 * Worker service registration (ZooKeeper)
 */
public class WorkerServiceRegistry {

    private final CuratorFramework curator;
    private final WorkerInfo workerInfo;

    private static final long SESSION_TIMEOUT_MS = 30000;
    private static final long HEARTBEAT_INTERVAL_SECONDS = 10;

    public void register() throws Exception {
        // 1. Create an Ephemeral Node (auto-deleted when the session disconnects)
        String path = "/pangrova/workers/" + workerInfo.getId();
        String value = objectMapper.writeValueAsString(workerInfo);

        curator.create()
            .creatingParentsIfNeeded()
            .withMode(CreateMode.EPHEMERAL)
            .forPath(path, value.getBytes(StandardCharsets.UTF_8));

        // 2. Start heartbeat (periodically update Worker state)
        startHeartbeat();
    }

    private void startHeartbeat() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                String path = "/pangrova/workers/" + workerInfo.getId();
                String value = objectMapper.writeValueAsString(workerInfo);
                curator.setData().forPath(path, value.getBytes(StandardCharsets.UTF_8));
            } catch (Exception e) {
                log.error("Heartbeat failed", e);
                tryReregister();
            }
        }, 0, HEARTBEAT_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }
}
```


> **Detection timing:** Worker liveness uses the configured
> `coordinator.worker.heartbeat-timeout` (30 seconds by default) against the
> periodic Worker heartbeat (10 seconds by default). The default registry and
> lease authority is JDBC/PostgreSQL. ZooKeeper membership, including the
> ephemeral-node behavior sketched above, applies only when the ZooKeeper
> coordination provider is explicitly selected; it is not the default failure
> detector. Task rescheduling also depends on the affected stage and exchange
> policy, not on node deletion alone.

### 3.4 Shared State Responsibility Matrix

| Component | Responsibilities | Consistency Requirement | Failure Impact |
|------|------|-----------|----------|
| ZooKeeper | Leader election, distributed lock, service registry (ephemeral node), config sync, catalog change notification (Watch) | Strong consistency (ZAB protocol) | Cluster unavailable (quorum required) |
| Redis | Metadata cache, session cache, query plan cache, query result cache (L2), cross-Coordinator event broadcast (Pub/Sub), data cache (remote tier) | Eventually consistent (may be lost) | Performance degradation + potential stale security cache (bounded by TTL) |
| PostgreSQL | Query state persistence, audit logs (security + resource), DDL job state, tenant/quota data, **catalog metadata** ([07 §3.1](./metadata.md)), **security policies** (RBAC/RLS/column masks, [12 §3-5](./security.md)), **Shuffle Location Registry** (via `query_checkpoints.shuffle_locations`, eventually consistent — async persist) | Strong consistency (transactional) | **Unavailable**: new query state cannot persist, Coordinator failover degrades to query re-execution, authorization blocked, catalog registry read-only (from cache). **Data loss (disaster)**: audit logs and historical query state unrecoverable, Shuffle data requires recomputation. |








**Key design decisions**:
- The metadata PostgreSQL authority is the default consistency source for leases, Worker registration, query state, and durable journals. ZooKeeper is an optional coordination backend for leader election and locks; it is not required by the default bootstrap.
- Redis is optional and used only for caching; it stores no consistency-critical state. When Redis is unavailable, functionality is unaffected and only performance degrades.
- Worker registration is persisted in the metadata authority. The optional ZooKeeper backend uses an ephemeral node; a Worker crash removes that node and triggers the same registration-loss handling.


**Redis Consistency Refinement**: The "lossy" semantics for Redis apply to cached data only — cache misses result in re-computation, not data loss. However, cache *invalidation* operations (especially security-policy-triggered invalidations from [05 §3.3](./query-optimization.md)) must be treated as best-effort with a safety fallback: all Redis cache entries carry a mandatory TTL upper bound (default: 1 hour). On Redis restart, all Query Result Cache entries are purged (Redis configured with `save ""` to disable RDB persistence for cache databases). This ensures that stale cache entries from a previous security policy epoch cannot survive a Redis restart, preventing cross-security-boundary data leakage.

### 3.5 Multi-Active Semantics

The Pangrova Coordinator cluster uses a **Full Multi-Active** model: all Coordinators accept both read and write requests simultaneously, with no primary/secondary distinction. Clients can route requests to any Coordinator via a Load Balancer.

#### 3.5.1 Multi-Active Definition

| Operation Type | Requires Leader | Note |
|----------|------------|------|
| Query reception and execution (SELECT/INSERT/UPDATE/DELETE) | No | Any Coordinator receives and is responsible end-to-end |
| DDL operations (CREATE/ALTER/DROP TABLE) | Configurable | Leader routing is opt-in for statements classified for this policy |
| Query ownership migration | No | The execution backend fences each transfer independently |

The control leader coordinates singleton activity such as reconciliation.
A standby can still own queries. A live execution grant alone does not
establish leadership, and a leadership change does not transfer execution
ownership. Each operation still requires its own durable publication evidence.

The optional `coordinator.ha.ddl-leader-routing` policy is disabled by default.
When enabled, a nonleader rejects a statement that requires leader routing.
The rejection includes a remote endpoint only after an exact registration
check. With Meta membership and a separate control lease, HA first reads
the lease holder and epoch. It uses the endpoint selection in
`ReadCoordinatorEnrollment` to look up that exact Coordinator ID and process
incarnation. The self-enrollment request remains separate and does not
return other members.

Meta checks the caller's mTLS identity and process fence, both active
enrollments, their scope permissions and both Ready membership records in
one Raft read. The observation expires at the earliest of the caller's
deadline and the two hard lease expirations. HA reads the control lease
again and discards the endpoint if the holder or epoch changed. The caller
rechecks its own Ready fence and the observation deadline before returning
an address. This read cannot acquire control leadership or authorize a
write. Clients must handle a rejection with no verified destination.

#### 3.5.2 Query Ownership Migration Flow

Query owner loss requires reconciliation of the exact durable owner and result status. The following migration flow is a target sketch, not a guarantee of transparent continuation of an in-flight Flight stream.

![Query Ownership Migration Flow](../../website/static/img/diagrams/generated/distributed-15-1ea1964d9d.svg)

**Detailed migration steps**:

| Step | Action | Component | Note |
|------|------|------|------|
| 1 | Failure detection | ZooKeeper | Coordinator-A session expires, ephemeral node `/pangrova/queries/{queryId}/owner` auto-deleted |
| 2 | Event notification | ZooKeeper → TreeCache | All alive Coordinators receive NODE_REMOVED event (watching `/owner` child-node deletion)  |
| 3 | Competitive acquisition | Coordinator-B/C/D | Call `acquireOwnership()` to create a new ephemeral node; ZK guarantees only one succeeds |
| 4 | State loading | Coordinator-B (winner) | Load query execution state from the PostgreSQL `query_checkpoints` table |
| 5 | Task recovery | Coordinator-B | Check Worker liveness, reschedule unfinished Splits of failed Tasks |

**In-Flight Query Handling**:
- **QUEUED/PLANNING state queries**: re-executed from scratch after takeover (low cost)
- **SCHEDULING/RUNNING state queries**: recovered from PostgreSQL checkpoint, only unfinished Splits are rescheduled
- **Completed but not-yet-returned queries**: the client reconnects and fetches results from the new Coordinator (results cached in Redis). **Note**: Since Redis is configured as lossy cache (§3.4), if Redis is unavailable or the cached result has been evicted, the completed query result is unrecoverable and the client must re-submit the query. §3.4 failure impact for Redis is updated accordingly.




**Zombie Query Fencing**: When a Coordinator recovers from a false-death scenario (e.g., GC pause or network partition causing ZK session expiry), it must not continue operating on queries whose ownership has been migrated. The fencing mechanism works as follows:

1. Each ownership migration increments an `ownership_epoch` counter in PostgreSQL (`query_checkpoints.ownership_epoch`).
2. The new owner Coordinator includes the current epoch in all instructions sent to Workers.
3. Workers reject any instruction with an epoch lower than the last seen epoch for that query, returning `STALE_EPOCH` error.
4. A Coordinator that detects its ZK session has expired must immediately stop all local query processing and discard local query state. It re-registers with ZK and can only accept new queries after re-registration.

---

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

Workers register with ZooKeeper, and the Coordinator watches for Worker changes, enabling automatic discovery and health checking.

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
