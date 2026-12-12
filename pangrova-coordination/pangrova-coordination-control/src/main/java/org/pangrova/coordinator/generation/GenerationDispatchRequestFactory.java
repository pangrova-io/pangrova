package org.pangrova.coordinator.generation;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurablePartitionRequest;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.OperatorBinding;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Binds an issued page through current-authority preparation and the ordinary leaf request path. */
final class GenerationDispatchRequestFactory {
    private final ExecutionTraceContextFactory traceContexts;
    private final GenerationStageExecutionStore stages;
    private final DurableSourceReadPreparation sourceReads;

    GenerationDispatchRequestFactory(GenerationStageExecutionStore stages, ExecutionTraceContextFactory traceContexts,
            DurableSourceReadPreparation sourceReads) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.stages = Objects.requireNonNull(stages, "stages");
        this.sourceReads = Objects.requireNonNull(sourceReads, "sourceReads");
    }

    PreparedRequest prepare(GenerationLease lease, Instant now) {
        var claimed = stages.prepareLeasedPartition(lease, now, evidence -> {
            var graph = evidence.authority().dispatchSpec().stageGraph();
            if (!graph.exchanges().isEmpty()) {
                throw new IllegalStateException(
                        "Allocated durable exchange work must use its owning ordinary stage DAG");
            }
            var request = DurablePartitionRequest.prepare(evidence,
                    new DurablePartitionRequest.ExchangeAccess(lease.executionAnchor().fencingToken(),
                            List.of(), null, null, null), now, traceContexts.capture());
            var prepared = new PreparedRequest(request.taskRequest().getAttempt().getTaskId(),
                    evidence.authority().dispatchSpec().maxMemoryBytes(),
                    request.taskRequest().getOperatorBindingsList(), request, evidence.job());
            return new ClaimedRequest(evidence.job(), prepared);
        });
        var old = claimed.request();
        var hydrated = sourceReads.revalidate(claimed.job(), List.of(old.request())).get(0);
        return new PreparedRequest(old.taskId(), old.maxMemoryBytes(), old.bindings(), hydrated, claimed.job());
    }

    private record ClaimedRequest(GenerationJob job, PreparedRequest request) {}

    record PreparedRequest(String taskId, long maxMemoryBytes, List<OperatorBinding> bindings,
            SubmitTaskRequest request, GenerationJob job) {
        PreparedRequest {
            bindings = List.copyOf(bindings);
        }
    }
}
