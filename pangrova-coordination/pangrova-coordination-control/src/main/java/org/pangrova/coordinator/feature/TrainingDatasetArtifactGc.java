package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.coordinator.maintenance.GcCoordinatorReport.DomainObservation;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor;
import org.pangrova.coordinator.maintenance.UnifiedGcCoordinator;
import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

/** One exact export revision from the existing bounded Dataset retirement poll. */
final class TrainingDatasetArtifactGc implements PhysicalGcExecutor {
    private final Instant retentionUntil;
    private final ArtifactReclaim receipt;
    private final Function<Runnable, ArtifactReclaimCompletion> physical;
    private ArtifactReclaimCompletion completion;

    private TrainingDatasetArtifactGc(Instant retentionUntil, ArtifactReclaim receipt,
            Function<Runnable, ArtifactReclaimCompletion> physical) {
        this.retentionUntil = Objects.requireNonNull(retentionUntil);
        this.receipt = Objects.requireNonNull(receipt);
        this.physical = Objects.requireNonNull(physical);
    }

    static DomainObservation reclaim(Clock clock, Instant retentionUntil, ArtifactReclaim receipt,
            Runnable requireCurrent, Function<Runnable, ArtifactReclaimCompletion> physical,
            Consumer<ArtifactReclaimCompletion> acknowledge) {
        Objects.requireNonNull(acknowledge);
        var pass = new TrainingDatasetArtifactGc(retentionUntil, receipt, physical);
        var result = UnifiedGcCoordinator.runDatasetArtifact(pass, clock, requireCurrent,
                () -> acknowledge.accept(pass.completion));
        if (result.status() != DomainStatus.COMPLETED) {
            throw new IllegalStateException("Training Dataset artifact lost its drained retirement receipt");
        }
        return result;
    }

    @Override public GcDomain domain() { return GcDomain.DATASET; }

    /** The original publication has its own absolute retention deadline. There is no additional age policy. */
    @Override public Duration minimumRetention() { return Duration.ZERO; }

    @Override public Result collectExact(ExactGcContext context) {
        if (context.leaderEpoch().isPresent() || retentionUntil.isAfter(context.cutoff())) {
            throw new IllegalStateException("Dataset export is still protected by its retention owner");
        }
        var owner = new TrainingDatasetArtifactReclaimer.ReclaimOwner(context.requireCurrent(), System::nanoTime);
        owner.run();
        var observed = physical.apply(owner);
        if (!receipt.equals(observed.receipt())) {
            throw new IllegalStateException("Training Dataset GC observed another export receipt");
        }
        completion = observed;
        int removed = observed.evidence().observation() == ExactObjectReclaimObservation.AFTER_DELETE_REQUEST ? 1 : 0;
        return new Result(removed, 0, 0);
    }
}
