package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningIssuance;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningPeers;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** Joins the original backend grant with tenant-aware placement and independently verified Worker enrollment. */
@Internal
public final class LanceRecordedPlannerSelection implements LanceCompactionPlanningArtifact.OriginalPlannerSource {
    private final WorkerSelector workers;
    private final LanceRecordedPlanningPeers signedPeers;
    private final Function<CompactionPlanningRequest, ExecutionAnchor> originalOwner;
    private final LongSupplier controlEpoch;

    /** Placement borrows the existing run and epoch authority, never allocating a second execution. */
    public LanceRecordedPlannerSelection(WorkerSelector workers, LanceRecordedPlanningPeers signedPeers,
            Function<CompactionPlanningRequest, ExecutionAnchor> originalOwner, LongSupplier controlEpoch) {
        this.workers = Objects.requireNonNull(workers);
        this.signedPeers = Objects.requireNonNull(signedPeers);
        this.originalOwner = Objects.requireNonNull(originalOwner);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
    }

    @Override
    public LanceCompactionPlanningArtifact.OriginalPlanner requireOriginal(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile) {
        var owner = Objects.requireNonNull(originalOwner.apply(request));
        if (!request.run().runId().toString().equals(owner.executionId())) {
            throw new IllegalArgumentException("Lance planning requires its original distributed execution owner");
        }
        long epoch = controlEpoch.getAsLong();
        if (epoch <= 0) throw new IllegalStateException("No live Coordinator epoch for recorded Lance planning");
        String originalLocation = retained.accepted().getDatasetUri();
        if (!originalLocation.equals(request.table().location())) {
            throw new IllegalArgumentException("Lance planner placement differs from its original accepted source");
        }
        var selected = workers.selectMatching(request.tenant(), worker -> signedPeers.qualifiesFor(worker,
                originalLocation));
        var exact = signedPeers.requireOriginal(selected);
        var locator = LanceRecordedPlanningCommand.from(request, retained, profile);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(locator.taskId())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(epoch)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(exact.worker().toProto()).build();
        var issued = LanceRecordedPlanningIssuance.freeze(locator, owner, selected, attempt, request.deadlineEpochMs());
        return new LanceCompactionPlanningArtifact.OriginalPlanner(exact, issued);
    }
}
