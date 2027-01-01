---
title: "Resilience"
description: "Error taxonomy, circuit breakers, degradation, retries, and client error mapping"
sidebar_label: "Resilience"
---

# Pangrova — Resilience

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Summary.** The error-code taxonomy, circuit breakers, graceful degradation, and retry policy.

## 1. Resilience Architecture Overview

![Failure handling and recovery: classify the failure, contain it with circuit breakers and retry budgets, recover or degrade, and report the exact client outcome](../../website/static/img/diagrams/resilience-flow.svg)

---

## 2. Unified Error-Code System

> **Implementation note**: The production `PangrovaErrorCode` enum uses string-prefix codes
> (`CATEGORY-NNNN` format, e.g., `PARSER-0001`, `SECURITY-0001`, `NATIVE-0001`) — not the
> integer-range format shown in the code snippets below. The category grouping and retry
> semantics remain accurate; the code format has evolved from integer ranges to string prefixes.
> See `pangrova-common/.../exception/PangrovaErrorCode.java` for the authoritative enum.

### 2.1 Error Classification

`PangrovaErrorCode` values use descriptive string codes in the form `CATEGORY-NNNN`.
The prefix names the owning subsystem (`PARSER`, `PLANNER`, `SECURITY`, `RESOURCE`,
`NATIVE`, `METADATA`, `EXCHANGE`, `TIMEOUT`, and so on). Retry eligibility is decided by
the execution path that owns the operation, not by a shared error-classifier object.
The former process-local classifier and retry-policy prototypes were retired because
they had no production caller.

### 2.2 Error-Code Definition

`PangrovaErrorCode` is an enum of string codes and descriptions:

```java
PARSER_SYNTAX_ERROR("PARSER-0001", "SQL syntax error"),
PLANNER_VALIDATION_FAILURE("PLANNER-0001", "Query validation failure"),
RESOURCE_MEMORY_EXCEEDED("RESOURCE-0001", "Memory quota exceeded"),
RUNTIME_QUERY_TIMEOUT("RUNTIME-0003", "Query execution timeout"),
NATIVE_JNI_EXCEPTION("NATIVE-0001", "C++ exception during JNI call"),
METADATA_TABLE_NOT_FOUND("METADATA-0008", "Table not found"),
```

`getCode()` returns the string code and `getDescription()` returns the description.
There is no numeric code field and no `isRetryable()` method on the enum;
retry decisions belong to each execution path.

### 2.3 Exception Class Hierarchy

```java
public class PangrovaException extends RuntimeException {
    private final PangrovaErrorCode errorCode;

    public PangrovaException(PangrovaErrorCode errorCode, String message) { ... }
    public PangrovaException(PangrovaErrorCode errorCode, String message, Throwable cause) { ... }
    public PangrovaErrorCode getErrorCode() { ... }
}
```

The base exception carries only the error code and message/cause. There is no
context map, trace ID, or `toErrorResponse()` method on the base class. Domain
subclasses add their own context (for example `NativeExecutionException` retains
the raw native code). REST responses are produced by `CoordinatorExceptionMapper`,
not by the exception itself.

## 3. Java ↔ Native Exception Propagation

### 3.1 Propagation Flow

![Java ↔ Native Exception Propagation](../../website/static/img/diagrams/generated/resilience-03-be25b46658.svg)

### 3.2 Native Error Protocol

The canonical TaskReport carries a typed ExecutionError. The current fields
include error class, code, message, retryability, failed component and failed
partition identities. Use the canonical common.proto and result.proto
definitions, not an independent native error schema.

### 3.3 Native → Java Error-Code Mapping

Current implementation is not a hundreds-bucket mapper:

- A negative JNI return code raises `NativeExecutionException`, which uses
  `PangrovaErrorCode.NATIVE_JNI_EXCEPTION` and retains the raw `nativeErrorCode()`.
- Canonical task reports carry an `ExecutionError` with `error_class`, `code`,
  `message`, `retryable`, `failed_component`, and `failed_partition_ids`.
- `TaskCompletionMonitor` surfaces the code, class, and message to query failure
  handling.
- Native error mapping is driven by the canonical `ExecutionError` fields, not by a
  Java prefix classifier.

### 3.4 HTTP Status Mapping

`CoordinatorExceptionMapper` resolves the HTTP status and writes an `ErrorDetail`
JSON body. It does not derive status from numeric error-code ranges.

| Exception | HTTP status | Error code |
|---|---|---|
| `WebApplicationException` | its response status | retained or status token |
| `IllegalArgumentException` | 400 | `BAD_REQUEST` |
| `AuthenticationRequiredException` | 401 | `AUTHENTICATION_REQUIRED` |
| `AccessDeniedException` / `ForbiddenException` | 403 | `ACCESS_DENIED` |
| not-found exceptions; `METADATA_FILE_SPACE_NOT_FOUND`; `FILE_OBJECT_NOT_FOUND` | 404 | actual Pangrova code |
| `FILE_PATH_INVALID` | 400 | actual Pangrova code |
| `UnregisteredWorkerException` | 409 | actual Pangrova code |
| `TenantQuotaExceededException` | 429 | actual Pangrova code or `RATE_LIMITED` |
| `NoAvailableWorkerException`; `FILE_STORAGE_UNAVAILABLE`; `FILE_STORAGE_NOT_CONFIGURED`; `COORDINATOR_QUERY_REJECTED` | 503 | actual Pangrova code or `SERVICE_UNAVAILABLE` |
| other exceptions | 500 | `INTERNAL_ERROR` |

`error_type` is `USER_ERROR` for statuses from 400 through 499 and
`INTERNAL_ERROR` otherwise. A `PangrovaException` supplies its
`getErrorCode().getCode()` string; JAX-RS protocol statuses retain status tokens
such as `METHOD_NOT_ALLOWED`, `NOT_ACCEPTABLE`, `PAYLOAD_TOO_LARGE`, and
`UNSUPPORTED_MEDIA_TYPE`.

### 3.5 Arrow Flight CallStatus Mapping

`BatchStreamProducer.wireFailure` maps a `DataProducerException.Status` to an
Arrow `CallStatus` for the result stream:

| DataProducer status | Arrow CallStatus |
|---|---|
| `NOT_FOUND` | `NOT_FOUND` |
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` |
| `RESOURCE_EXHAUSTED` | `RESOURCE_EXHAUSTED` |
| `UNAVAILABLE` | `UNAVAILABLE` |
| `CANCELLED` | `CANCELLED` |
| `OK`, `INTERNAL` | `INTERNAL` |

An existing `FlightRuntimeException` is rethrown unchanged. Producer timeout and
interruption paths use `TIMED_OUT` and `CANCELLED` directly. This is a transport
mapping, not a second error-code taxonomy.

## 4. Circuit Breaker Design

### 4.1 Circuit Breaker State Machine

![Circuit Breaker State Machine](../../website/static/img/diagrams/generated/resilience-05-15078b6f11.svg)

### 4.2 Circuit Breaker Implementation

The production breaker is `ResilienceRegistry`, which implements `CircuitBreakerPolicy` with
Resilience4j state machines and publishes metrics per worker target. Query admission
acquires one probe per local submission; the terminal owner settles that probe exactly once.
Worker dispatch failures and timeouts record failures, while admission rejections and
explicit cancellation release the probe without a health outcome. A separate process-local
breaker prototype was retired because it had no production caller.

### 4.3 Circuit Breaker Configuration

Service policies load through `ResilienceConfigLoader` into `ResiliencePolicyConfig`
(thresholds, retry, bulkhead, rate limiter, time limiter). The default Coordinator policy
uses Resilience4j defaults when no service override is configured.

---

The query admission breaker acquires a probe for one local submission. The terminal owner settles that probe once. Expected tenant quota, policy and validation rejections and explicit cancellation release the probe without recording a health outcome. Successful queries and infrastructure failures continue to inform the breaker. An open admission breaker or a draining Coordinator returns HTTP 503 with `COORDINATOR-0002`. Tenant quota rejections return HTTP 429 with `TENANT-0001`. This includes saturation in the shared slot store when capacity remains in the local Coordinator view.

For a PostgreSQL-backed Coordinator, SQL query admission commits the tenant slot and the exact
execution anchor together. Shared slot saturation returns HTTP 429 from the reservation outcome.
Explicit diagnostic requests can observe the count. Workload queues retain their scheduling and
backlog policy. After physical cleanup, a fenced transaction retires the exact anchor, removes its
matching slot, and decrements the tenant count. A write recovery handoff keeps both records. An
uncertain transaction acknowledgement leaves any committed slot discoverable through the same
execution anchor. [PostgreSQL INSERT](https://www.postgresql.org/docs/16/sql-insert.html) · [PostgreSQL WITH](https://www.postgresql.org/docs/16/queries-with.html)

In the Rust MetaServer execution domain, a TaskWindow transitions explicitly
through reserve, dispatch, complete and cancel with shared durable operation
receipts. A stale operation receipt, wrong worker incarnation bound to a
dispatch, wrong owner fence or wrong execution-scope fence is answered with a
typed receipt or unavailable reason and never overwrites committed state.
Heartbeat absence is not drain evidence: cancellation is terminal only with
proven worker drain, completion records the actual drain state, and quota
remains charged to the execution budget until drain or terminal custody is
proven. Restart replays the exact committed window and receipts; it never
releases resources from a timer or assumes completion from a maximum index or
completion count.

A submission resolves its authenticated membership and active tenant together.
The Coordinator looks up the resolved tenant's local occupancy directly. A
registered query leaves the queued count on its first transition out of
`QUEUED` and leaves the local concurrent count after physical cleanup.
Retained terminal query history contributes zero after cleanup. The Scheduler
uses the concurrency and memory limits from the membership and tenant read.
Later placement cohorts observe their current tenant policy. An identity
without tenant membership receives HTTP 403 with `SECURITY-0002`.

A Worker can explicitly reject task admission while its control epoch catches up.
The Coordinator retries the same stamped attempt while its dispatch deadline has
room for another HTTP exchange. When that budget expires, the control-fencing
result settles the circuit breaker permit. An HTTP request that times out still
records an RPC timeout.

## 5. Degradation Strategy

### 5.1 Degradation Scenarios

![Degradation Strategy](../../website/static/img/diagrams/generated/resilience-08-75fec7bb63.svg)

### 5.2 Degradation Behavior

Query admission applies live tenant concurrency and memory limits, shared slot reservation,
and Worker health eligibility. Saturation in the slot store returns HTTP 429 with
`TENANT-0001`; a draining Coordinator or an open admission breaker returns HTTP 503 with
`COORDINATOR-0002`. The process-local degradation-manager prototype was retired because it
had no production caller; degradation is expressed through those admission and placement
outcomes.

---

## 6. Backpressure Control

Backpressure is enforced by the owners of the bounded resources rather than a process-local
controller:

- SQL admission checks tenant concurrency, memory limits, shared slot reservations and the
  admission breaker. Slot saturation returns HTTP 429 with `TENANT-0001`; a draining
  Coordinator or open breaker returns HTTP 503 with `COORDINATOR-0002`.
- Native result transport blocks the producer until the consumer drains, and task
  cancellation releases the active result owner. The Worker reports the measured consumer
  wait in the terminal task report.
- Shuffle buffers are bounded by `ShuffleBufferStore`; spilling to an unlinked local file is
  not durable cross-Worker storage, and failed producers abort their streams.

The former in-memory backpressure-controller prototype was retired because it had no
production caller.

## 7. Retry Strategy

### 7.1 Retry Ownership

<!-- behaviour: query.stage-retry-ownership -->

Retries are bounded by the owner of each operation:

- Failed query tasks use `coordinator.worker.max-retry`; the query stage owns the retry
  budget and the launcher requests a slot through `TaskRetryAdmission`.
- HTTP client retries use `org.pangrova.common.client.session.RetryPolicy`.
- Metadata OCC contention uses `RetryingCommitWrapper`.
- Durable write, CDC, and stage paths resume only from their persisted receipts, journals
  and checkpoints; an uncertain acknowledgement is resolved from the original authority
  rather than retried blindly.

An admitted replacement can recover a lost physical task without failing the
query. The stage preserves its own retry budget and attempt generation; a late
or unrelated report cannot take ownership of the replacement attempt. An explicit
control cancellation does not become a retry merely because a task disappeared.

The former process-local error-classifier and backoff-policy prototypes were retired
because they were not called by production paths.

### 7.1.1 Process Incarnation Ownership

<!-- behaviour: coordination.process-incarnation-ownership -->

A successor that acquires the lock on the same durable process ledger can prove
that a known predecessor exited. A missing heartbeat or a different ledger is
not proof of exit. During graceful shutdown, the owner keeps the lock until its
execution owners have joined; a failed join does not release it.

### 7.2 Idempotency Design

Idempotency is owned by the durable authority for each side effect: query admission and
slots share an execution anchor, writes use their commit journal and receipts, and CDC uses
its stream journal and watermark store. A process-local key/TTL cache is not a durability
mechanism, and the former in-memory idempotency-manager prototype was retired.

### 7.3 Target Shuffle S3 Recovery Path

This fallback is proposed and is not wired into the current worker exchange path.
The proposed historical design used an `ExchangeClient` abstraction to fall back to the S3
persistence layer:

1. The proposed exchange client fails to fetch its Flight ticket.
2. It checks whether remote shuffle persistence is enabled.
3. If enabled, it delegates to the proposed fault-tolerant shuffle reader.
4. A proposed `FaultTolerantShuffleReader` reads Arrow IPC bytes from S3 and deserializes it to `VectorSchemaRoot`
5. The recovered `VectorSchemaRoot` is injected into the Native Exchange Operator via the same `nativeAddExchangeBatch()` JNI call used by the normal path
6. From the Native layer's perspective, the data source (Flight vs S3) is transparent

This fallback is attempted once per source task. If S3 recovery also fails, the error escalates to task-level retry (§7.1).

---

## 8. Client Error Responses

### 8.1 Error Response Format

`ErrorDetail` is the actual REST error body:

```json
{
  "error_code": "METADATA-0008",
  "error_type": "USER_ERROR",
  "message": "Table 'iceberg.db.orders' not found"
}
```

`stack_trace` is optional and omitted when null. There is no `traceId`, `queryId`,
`context`, `suggestion`, or `documentationUrl` field in `ErrorDetail`.

### 8.2 Error Suggestion Generation

There is no server-side suggestion generator in the current code. Clients may
map `error_code` values to local guidance; the server does not attach suggestions.

## 9. Error Monitoring and Alerting

Error handling emits structured events with the exact `PangrovaErrorCode`, query
identity, and failing component. Each execution path records its own retry attempts
and terminal outcome; there is no shared process-local classifier that converts error
codes into retry decisions.

---

## 10. Configuration Summary

```yaml
# System resilience configuration
resilience:

  # Circuit breaker
  circuit-breaker:
    worker:
      failure-rate-threshold: 0.5
      minimum-calls: 10
      wait-duration-open: 30s
      permitted-calls-half-open: 3
    connector:
      failure-rate-threshold: 0.3
      wait-duration-open: 60s

  # Degradation
  degradation:
    enabled: true
    thresholds:
      light:
        worker-ratio: 0.7
        memory-pressure: 0.7
      moderate:
        memory-pressure: 0.9
      severe:
        worker-ratio: 0.3
      #
      critical:
        worker-ratio: 0.1
        memory-pressure: 0.95

  # Backpressure
  backpressure:
    max-pending-requests: 1000
    high-water-mark: 800
    low-water-mark: 500

  # Retry
  retry:
    max-retries: 3
    initial-backoff: 100ms
    max-backoff: 10s
    backoff-multiplier: 2.0
```

---



## 11. Observability Integration

This section defines the metrics and tracing integration points for the resilience layer. For the full observability design, see [observability.md](./observability.md).

### 11.1 Metrics

| Metric | Source Component | Description |
|--------|-----------------|-------------|

| `pangrova.resilience.circuit_breaker.state` | CircuitBreaker | Current state (CLOSED/OPEN/HALF_OPEN) |
| `pangrova.resilience.circuit_breaker.trips` | CircuitBreaker | Circuit breaker trip count |

### 11.2 Tracing Spans

Resilience operations annotate existing spans with error and retry attributes:

- `task.execute` span receives `error.category`, `error.retryable`, `retry.attempt` attributes
- Circuit breaker state transitions are recorded as span events

### 11.3 Log Events

- Circuit breaker state transitions (WARN)

See [14 §7](./observability.md) for structured logging format.



> **Retry Strategy Cross-Reference**: Retry budgets are owned by the query stage,
> the HTTP client, and durable commit/receipt paths as described in §7.1. There is no
> shared error-category retry table.
