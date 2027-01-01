package org.pangrova.coordinator.generation.runtime;

import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.generation.api.exception.GenerationExecutionOwnerLostException;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.persistence.generation.api.job.GenerationPageControl;
import org.pangrova.persistence.generation.api.job.GenerationScheduling;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/** Reconciles durable relational jobs through the existing shared DAG engine, including blocked-barrier restart. */
@Internal
public final class DurableGenerationGraphs {
    private final Dependencies dependencies;
    private final Clock clock;
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DurableGenerationGraphs.class);
    private final ConcurrentHashMap<GenerationJobKey, CompletableFuture<DispatchResult>> active =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<GenerationJobKey, Instant> retryAfter = new ConcurrentHashMap<>();

    /** Shares the same Worker scheduler, trusted partition gate and ordinary dispatch engine. */
    public record Dependencies(GenerationScheduling scheduling, GenerationPageControl jobs,
            DurableStageRuntime.Dependencies runtime,
            DAGDispatchEngine engine, Duration retryBackoff) {
        public Dependencies(GenerationPageControl jobs, DurableStageRuntime.Dependencies runtime,
                DAGDispatchEngine engine, Duration retryBackoff) {
            this(jobs, jobs, runtime, engine, retryBackoff);
        }

        public Dependencies {
            java.util.Objects.requireNonNull(scheduling, "scheduling");
            java.util.Objects.requireNonNull(jobs, "jobs");
            java.util.Objects.requireNonNull(runtime, "runtime");
            java.util.Objects.requireNonNull(engine, "engine");
            if (retryBackoff == null || retryBackoff.isZero() || retryBackoff.isNegative()) {
                throw new IllegalArgumentException("Graph retry backoff must be positive");
            }
        }
    }

    public DurableGenerationGraphs(Dependencies dependencies, Clock clock) {
        this.dependencies = java.util.Objects.requireNonNull(dependencies, "dependencies");
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    /** Routing metadata is not execution authority; the conditional stage claim establishes that capability. */
    public boolean resume(GenerationJobKey key, ExecutionAnchor anchor) {
        var spec = dependencies.scheduling().findDispatchSpec(key.tenantId(), key.jobId()).orElseThrow();
        if (spec.stageGraph().purpose() != GenerationGraphPurpose.RELATIONAL_EXPORT
                || spec.stageGraph().exchanges().isEmpty()) {
            return false;
        }
        if (active.containsKey(key) || clock.instant().isBefore(retryAfter.getOrDefault(key, Instant.MIN))) {
            return true;
        }
        var pending = new CompletableFuture<DispatchResult>();
        if (active.putIfAbsent(key, pending) != null) return true;
        pending.whenComplete((result, failure) -> settlePass(key, anchor, pending, failure));
        startPass(key, anchor, pending);
        return true;
    }

    private void startPass(GenerationJobKey key, ExecutionAnchor anchor,
            CompletableFuture<DispatchResult> pending) {
        try {
            var prepared = dependencies.runtime().stages().prepareExecution(key, anchor);
            dependencies.engine().startDurable(new DurableStageRuntime(prepared, dependencies.runtime()))
                    .whenComplete((result, failure) -> {
                        if (failure == null) pending.complete(result);
                        else pending.completeExceptionally(failure);
                    });
        } catch (RuntimeException failure) {
            pending.completeExceptionally(failure);
            // The completion callback already owns the fenced revocation check. Propagating
            // this denial would also invoke the caller's unscoped cancellation path.
            if (!(GenerationDispatchFailure.original(failure) instanceof AuthorizationDeniedException)
                    && GenerationDispatchFailure.terminal(failure).isEmpty()) throw failure;
        }
    }

    private void settlePass(GenerationJobKey key, ExecutionAnchor anchor,
            CompletableFuture<DispatchResult> pending, Throwable failure) {
        try {
            if (failure == null) {
                retryAfter.remove(key);
                return;
            }
            if (GenerationDispatchFailure.original(failure) instanceof AuthorizationDeniedException) {
                settleRevocation(key, anchor);
                return;
            }
            var terminal = GenerationDispatchFailure.terminal(failure);
            if (terminal.isPresent()) {
                try {
                    String reason = terminal.orElseThrow().getMessage();
                    dependencies.jobs().cancelJob(key.tenantId(), key.jobId(), reason, clock.instant());
                    retryAfter.remove(key);
                    LOG.warn("event=durable_graph_pass_terminal executionId={} reason={}", key.executionId(), reason);
                    return;
                } catch (RuntimeException unavailable) {
                    // A failed durable transition cannot retire the job or its
                    // existing attempts. Leave it to the bounded retry loop.
                    LOG.warn("event=durable_graph_terminal_record_failed executionId={}",
                            key.executionId(), unavailable);
                }
            }
            retryAfter.put(key, clock.instant().plus(dependencies.retryBackoff()));
            LOG.warn("event=durable_graph_pass_failed executionId={}", key.executionId(), failure);
        } finally {
            // The shared DAG has settled its control pass; the Dispatcher still
            // owns every actual task until its original physical drain receipt.
            active.remove(key, pending);
        }
    }

    private void settleRevocation(GenerationJobKey key, ExecutionAnchor anchor) {
        try {
            if (dependencies.runtime().stages().cancelRevokedExecution(key, anchor, clock.instant())) {
                retryAfter.remove(key);
                LOG.warn("event=durable_graph_authority_revoked executionId={}", key.executionId());
                return;
            }
            LOG.info("event=durable_graph_revocation_superseded executionId={}", key.executionId());
        } catch (GenerationExecutionOwnerLostException stale) {
            LOG.info("event=durable_graph_revocation_fenced executionId={}", key.executionId());
        } catch (RuntimeException unavailable) {
            LOG.warn("event=durable_graph_revocation_record_failed executionId={}", key.executionId(), unavailable);
        }
        // No terminal receipt. Leave reconciliation to the normal job/anchor and attempt lifecycle.
        retryAfter.put(key, clock.instant().plus(dependencies.retryBackoff()));
    }

    /** Publication may yield the execution anchor only after the ordinary DAG settles its complete graph. */
    public boolean isActive(GenerationJobKey key) { return active.containsKey(key); }

    /** Stops control and actual tasks without deleting durable external shuffle data required by recovery. */
    public void cancel(GenerationJobKey key) {
        dependencies.engine().cancelDurable(key.executionId());
        retryAfter.remove(key);
    }
}
