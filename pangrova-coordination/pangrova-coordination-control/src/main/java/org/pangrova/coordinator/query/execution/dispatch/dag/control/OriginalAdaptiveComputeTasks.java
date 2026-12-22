package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.protocol.rest.config.ShuffleConfig;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleHandle;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Builds only the original untouched COMPUTE stage, with one governed gather output. No transport here. */
final class OriginalAdaptiveComputeTasks {
    private static final long ORIGINAL_GENERATION = 1;

    private final AdaptiveQueryRecoveryPreparation.Observed observed;
    private final StageExecutionContext.Live execution;
    private final ExecutionAnchor claim;
    private final ShuffleExecutionOwner owner;
    private final ShuffleConfig outputConfig;
    private final List<List<ExchangeInputBinding>> inputs;
    private final ShuffleRegistration registration;
    private final org.pangrova.coordinator.query.stage.ShuffleInputLayout layout;

    OriginalAdaptiveComputeTasks(AdaptiveQueryRecoveryPreparation.Observed observed,
            AdaptiveComputeLayoutDecision layout,
            AdaptiveQueryConfig originalPolicy, QuerySession session, QueryAcceptanceRequest retry,
            ExecutionAnchor claim) throws IOException {
        this.observed = Objects.requireNonNull(observed);
        this.execution = new StageExecutionContext.Live(session);
        this.claim = Objects.requireNonNull(claim);
        if (!claim.executionId().equals(execution.executionId()) || !observed.queryId().equals(execution.executionId())
                || !observed.tenant().equals(execution.tenantId()) || !retry.explicitKey()
                || !retry.principal().equals(execution.principal()) || session.sqlSessionAdmission().isPresent()
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()
                || !Sha256Digests.equalSha256(observed.requestSha256(), retry.requestFingerprint())) {
            throw new IllegalArgumentException("Adaptive compute must use the original authenticated query");
        }
        owner = new ShuffleExecutionOwner(claim.ownerId(), claim.ownerIncarnation(), claim.fencingToken());
        inputs = observed.bindInputs(layout, originalPolicy, owner);
        this.layout = layout.inputLayout();
        if (inputs.isEmpty() || inputs.size() > QueryStateJournal.MAX_TASK_ISSUANCE_BATCH) {
            throw new IllegalArgumentException("Recovered compute must fit one complete issuance cohort");
        }
        var edge = observed.suffix().outputEdge();
        outputConfig = new ShuffleConfig(edge.batchSerde().name().substring("BATCH_SERDE_".length()),
                null, 0, "MEMORY_AND_REMOTE", edge.partitionCount(), edge.distributionKeys());
        int stage = observed.suffix().compute().stageId();
        registration = new ShuffleRegistration(claim.executionId(), stage, edge.partitionCount(),
                Math.max(0, observed.suffix().compute().estimatedShuffleBytes()), false,
                ORIGINAL_GENERATION, inputs.size(), ShuffleProducerSetChecksum.forContiguousPartitions(
                        claim.executionId(), stage, ORIGINAL_GENERATION, inputs.size()));
    }

    ShuffleRegistration registration() { return registration; }

    StageExecutionContext.Live execution() { return execution; }

    org.pangrova.coordinator.query.stage.StageDAG originalAdaptiveDag() {
        var remaining = observed.suffix();
        var compute = remaining.compute();
        var result = remaining.output();
        var exchange = remaining.outputEdge();
        var computeNode = new org.pangrova.coordinator.query.stage.StageNode(compute.stageId(), compute,
                compute.parallelism(), compute.taskType(), List.of(),
                compute.estimatedShuffleBytes(), compute.estimatedShuffleRows());
        var resultNode = new org.pangrova.coordinator.query.stage.StageNode(
                result.stageId(), result, result.parallelism(), result.taskType(), List.of());
        var edge = new org.pangrova.coordinator.query.stage.StageEdge(exchange.upstreamStageId(),
                exchange.downstreamStageId(), exchange.shuffleType(), exchange.distributionKeys(),
                exchange.exchangeId(), exchange.partitionCount(), exchange.batchSerde(), exchange.requireComplete());
        var dag = org.pangrova.coordinator.query.stage.StageDAG.fromNodes(List.of(computeNode, resultNode),
                java.util.Map.of(result.stageId(), List.of(compute.stageId())), List.of(edge))
                .withStages(execution.executionId(), org.pangrova.query.api.stage.StageRetryPolicy.NO_RETRY);
        dag.findStage(compute.stageId()).freezeShuffleInputs(layout);
        return dag;
    }

    long partitionWork(int partition) {
        long bytes = 0;
        for (var binding : inputs.get(partition)) {
            for (var publication : binding.getExternal().getPublicationsList()) {
                bytes = Math.addExact(bytes, publication.getTotalBytes());
            }
        }
        return bytes;
    }

    byte[] registrationEvidence(Allocation allocation, ShuffleHandle handle) throws IOException {
        requireOutputHandle(allocation, handle);
        return CanonicalJsonMapper.writeValueAsBytes(
                LiveQueryShuffleWitness.registered(observed.graphSha256(), registration, allocation, owner));
    }

    SubmitTaskRequest preparePartition(int partition, StageResourceGrant resources, StageTaskDeadline workerDeadline,
            Instant now, Allocation allocation, ShuffleHandle handle) {
        requireOutputHandle(allocation, handle);
        var compute = observed.suffix().compute();
        var deadline = new StageTaskDeadline(
                Math.min(workerDeadline.epochMillis(), claim.expiresAt().toEpochMilli()), now);
        return TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(execution,
                new TaskRequestFactory.FrozenStagePlan(compute.serializedPlan().planBytes()),
                new TaskStage(compute.stageId(), TaskPurpose.COMPUTE), partition, resources, inputs.get(partition),
                outputConfig, List.of(), deadline, TaskAttemptDescriptor.of(ORIGINAL_GENERATION, 0),
                List.of(), handle, List.of()));
    }

    private void requireOutputHandle(Allocation allocation, ShuffleHandle handle) {
        handle.validatePartitionCoverage(registration.numPartitions());
        if (!allocation.shuffleId().equals(handle.shuffleId())
                || registration.expectedProducerCount() != handle.expectedProducerCount()
                || !java.security.MessageDigest.isEqual(
                        registration.expectedProducerSetChecksum(), handle.expectedProducerSetChecksum())) {
            throw new IllegalArgumentException("Adaptive compute output does not match its original gather roster");
        }
    }
}
