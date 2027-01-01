package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ShuffleAccessCapability;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.List;

/** Commits only the exact original adaptive compute cohort; no other journal or network entry is available. */
@Internal
public final class OriginalAdaptiveComputeIssuanceGate {
    private final LiveReadCheckpointJournal journal;
    private final ExecutionAnchor claim;
    private final String tenant;
    private final QueryAcceptanceRequest retry;
    private final Checkpoint witnessed;
    private final byte[] layout;
    private final byte[] registration;
    private final long generation;
    private final int count;

    OriginalAdaptiveComputeIssuanceGate(LiveReadCheckpointJournal journal, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] layout, byte[] registration, long generation,
            int count) {
        this.journal = java.util.Objects.requireNonNull(journal);
        this.claim = java.util.Objects.requireNonNull(claim);
        this.tenant = java.util.Objects.requireNonNull(tenant);
        this.retry = java.util.Objects.requireNonNull(retry);
        this.witnessed = java.util.Objects.requireNonNull(witnessed);
        this.layout = layout.clone();
        this.registration = registration.clone();
        this.generation = generation;
        this.count = count;
    }

    public void requireCount(int actual) {
        if (count <= 0 || actual != count) {
            throw new IllegalArgumentException("Adaptive dispatch requires the exact physical task cohort");
        }
    }

    /** Freezes the exact stamped cohort before either provider grant is requested. */
    public void reserveGrantScope(List<SubmitTaskRequest> stamped) {
        requireCount(stamped.size());
        if (stamped.stream().anyMatch(candidate -> candidate.copySourceRead() != null)) {
            throw new IllegalArgumentException("Adaptive compute cannot bind new COPY inputs");
        }
        var intent = OriginalAdaptiveShuffleIntent.fromBoundRequests(
                stamped.stream().map(SubmitTaskRequest::taskRequest).toList());
        if (!claim.executionId().equals(intent.queryId()) || !claim.ownerId().equals(intent.ownerId())
                || !claim.ownerIncarnation().equals(intent.incarnation()) || claim.fencingToken() != intent.fence()
                || intent.generation() != generation
                || stamped.stream().anyMatch(candidate ->
                        !tenant.equals(candidate.taskRequest().getSecurity().getTenantId())
                        || !retry.principal().equals(candidate.taskRequest().getSecurity().getPrincipal()))) {
            throw new IllegalArgumentException("Adaptive grant does not match the original authenticated claim");
        }
        try {
            if (!journal.reserveOriginalAdaptiveShuffleIntent(
                    claim, tenant, retry, witnessed, layout, registration, intent.encode())) {
                throw new IllegalStateException("Original adaptive Shuffle intent was not durably reserved");
            }
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Cannot encode adaptive Shuffle task scope", failure);
        }
    }

    /** Allows only task-grant bytes to change between stamped intent and transport. */
    public void requireBoundRequest(SubmitTaskRequest stamped, SubmitTaskRequest prepared) {
        var expected = stamped.taskRequest();
        var actual = prepared.taskRequest();
        var attempt = actual.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (stamped.copySourceRead() != null || prepared.copySourceRead() != null
                || !claim.executionId().equals(attempt.getQueryOrJobId())
                || !claim.ownerId().equals(owner.getOwnerId())
                || !claim.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || claim.fencingToken() != owner.getFencingToken()
                || !attempt.hasWorkerExecutionIdentity() || attempt.getControlEpoch() <= 0
                || attempt.getPlanEpoch() != generation || !tenant.equals(actual.getSecurity().getTenantId())
                || !retry.principal().equals(actual.getSecurity().getPrincipal())) {
            throw new IllegalArgumentException("Adaptive compute binding changed its authenticated authority");
        }
        var options = actual.getExecutionOptions();
        if (!options.hasShuffle() || options.hasWrite() || options.getDirectResultOutput()
                || !validCapability(options.getShuffle().getExecutionBinding().getWriteCapability())
                || actual.getExchangeInputsList().stream().anyMatch(
                        input -> !input.hasExternal() || !validCapability(input.getExternal().getReadCapability()))
                || !withoutShuffleCapabilities(expected).equals(withoutShuffleCapabilities(actual))) {
            throw new IllegalArgumentException("Adaptive compute binding changed the exact frozen task");
        }
    }

    private static boolean validCapability(ShuffleAccessCapability capability) {
        return !capability.getToken().isEmpty() && capability.getExpiresAtEpochMs() > 0;
    }

    private static TaskRequest withoutShuffleCapabilities(TaskRequest request) {
        var options = request.getExecutionOptions();
        var shuffle = options.getShuffle();
        var detached = request.toBuilder().clearExchangeInputs().setExecutionOptions(options.toBuilder()
                .setShuffle(shuffle.toBuilder().setExecutionBinding(shuffle.getExecutionBinding().toBuilder()
                        .clearWriteCapability())));
        for (var input : request.getExchangeInputsList()) {
            detached.addExchangeInputs(input.toBuilder().setExternal(input.getExternal().toBuilder()
                    .clearReadCapability()));
        }
        return detached.build();
    }

    /** Persists the exact complete roster before sending any task. */
    public void record(List<TaskStateEvent> cohort) {
        requireCount(cohort.size());
        if (!journal.issueOriginalAdaptiveCompute(claim, tenant, retry, witnessed, layout, generation,
                registration, cohort)) {
            throw new IllegalStateException("Original adaptive compute journal refused the exact untouched cohort");
        }
    }
}
