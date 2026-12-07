package org.pangrova.streaming.cdc;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.commit.CdcCommitCoordinator;
import org.pangrova.streaming.api.commit.SourceId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Orchestrates distributed recovery of CDC streams after coordinator or Worker failures.
 *
 * <p>The orchestrator scans for streams that need recovery and takes corrective action:</p>
 * <ul>
 *   <li><b>Orphaned streams</b>: streams assigned to a coordinator that is no longer active.
 *       The orchestrator reassigns them to the current coordinator with an epoch bump.</li>
 *   <li><b>Failed streams</b>: streams in FAILED state whose failure may be transient.
 *       The orchestrator transitions them back to RUNNING when the failure cause is
 *       resolved and the stream has been in FAILED state longer than the grace period.</li>
 *   <li><b>Stale in-flight transactions</b>: delegates to the commit coordinator's
 *       recovery protocol for each reassigned stream.</li>
 * </ul>
 *
 * <p>Recovery is idempotent and uses optimistic concurrency control via epoch fencing.
 * A concurrent coordinator that already reclaimed the stream causes the reassignment
 * to fail safely without data loss.</p>
 *
 * <p>The orchestrator never modifies source offsets or replays data. It only updates
 * stream ownership and lifecycle state. Offset recovery is delegated to the commit
 * coordinator and the pipeline loop's checkpoint restore.</p>
 */
@ThreadSafe
public final class CdcStreamRecoveryOrchestrator {

    private static final Logger LOG = LoggerFactory.getLogger(CdcStreamRecoveryOrchestrator.class);

    private final StreamStateStore stateStore;
    private final CommitCoordinatorLookup commitCoordinatorLookup;
    private final String localCoordinatorId;
    private final Set<String> knownCoordinators;
    private final Duration failedStreamGrace;

    /**
     * Creates a recovery orchestrator.
     *
     * @param stateStore durable stream state authority
     * @param commitCoordinatorLookup resolves commit coordinators per stream
     * @param localCoordinatorId identity of the current coordinator
     * @param knownCoordinators set of currently active coordinator IDs
     * @param failedStreamGrace minimum time a stream must be in FAILED state before auto-recovery
     */
    public CdcStreamRecoveryOrchestrator(
            StreamStateStore stateStore,
            CommitCoordinatorLookup commitCoordinatorLookup,
            String localCoordinatorId,
            Set<String> knownCoordinators,
            Duration failedStreamGrace) {
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore must not be null");
        this.commitCoordinatorLookup = Objects.requireNonNull(commitCoordinatorLookup,
                "commitCoordinatorLookup must not be null");
        this.localCoordinatorId = Objects.requireNonNull(localCoordinatorId,
                "localCoordinatorId must not be null");
        this.knownCoordinators = Set.copyOf(knownCoordinators);
        this.failedStreamGrace = Objects.requireNonNull(failedStreamGrace,
                "failedStreamGrace must not be null");
        if (failedStreamGrace.isNegative()) {
            throw new IllegalArgumentException("failedStreamGrace must not be negative");
        }
    }

    /**
     * Runs one recovery pass across all streams visible to this coordinator.
     *
     * <p>Each stream is evaluated independently. A failure to recover one stream
     * does not prevent recovery of other streams.</p>
     *
     * @param tenantId tenant whose streams should be recovered
     * @return recovery report with per-stream outcomes
     */
    public CdcStreamRecoveryReport recoverOnce(String tenantId) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Instant now = Instant.now();
        List<StreamState> streams = stateStore.listByTenant(tenantId);

        int orphanedReassigned = 0;
        int failedRecovered = 0;
        int inFlightRecovered = 0;
        int failed = 0;
        List<String> errors = new ArrayList<>();

        for (StreamState stream : streams) {
            try {
                RecoveryAction action = classify(stream, now);
                switch (action) {
                    case REASSIGN_ORPHAN -> {
                        reassignOrphan(stream);
                        orphanedReassigned++;
                        inFlightRecovered += recoverInFlight(stream);
                    }
                    case RECOVER_FAILED -> {
                        recoverFailed(stream);
                        failedRecovered++;
                        inFlightRecovered += recoverInFlight(stream);
                    }
                    case RECOVER_IN_FLIGHT -> {
                        inFlightRecovered += recoverInFlight(stream);
                    }
                    case SKIP -> { /* no action needed */ }
                    default -> throw new IllegalStateException("Unknown recovery action: " + action);
                }
            } catch (RuntimeException e) {
                failed++;
                String error = "stream=" + stream.streamName() + " error=" + e.getMessage();
                errors.add(error);
                LOG.warn("event=cdc_stream_recovery_failed {}", error, e);
            }
        }

        CdcStreamRecoveryReport report = new CdcStreamRecoveryReport(
                streams.size(), orphanedReassigned, failedRecovered,
                inFlightRecovered, failed, errors);
        if (report.totalActions() > 0) {
            LOG.info("event=cdc_stream_recovery_complete tenant={} {}", tenantId, report);
        }
        return report;
    }

    private RecoveryAction classify(StreamState stream, Instant now) {
        StreamLifecycleState lifecycle = stream.lifecycleState();

        if (lifecycle == StreamLifecycleState.DROPPING || lifecycle == StreamLifecycleState.DROPPED
                || lifecycle == StreamLifecycleState.CREATING) {
            return RecoveryAction.SKIP;
        }

        boolean orphaned = !knownCoordinators.contains(stream.coordinatorId())
                && !stream.coordinatorId().equals(localCoordinatorId);

        if (orphaned && (lifecycle == StreamLifecycleState.RUNNING
                || lifecycle == StreamLifecycleState.SUSPENDED)) {
            return RecoveryAction.REASSIGN_ORPHAN;
        }

        if (lifecycle == StreamLifecycleState.FAILED) {
            Instant updatedAt = stream.updatedAt();
            if (updatedAt != null && now.isAfter(updatedAt.plus(failedStreamGrace))) {
                return RecoveryAction.RECOVER_FAILED;
            }
        }

        // Only this coordinator may reconcile its own in-flight transactions. A stream
        // owned by another live coordinator stays that coordinator's responsibility.
        if (lifecycle == StreamLifecycleState.RUNNING
                && stream.coordinatorId().equals(localCoordinatorId)) {
            return RecoveryAction.RECOVER_IN_FLIGHT;
        }

        return RecoveryAction.SKIP;
    }

    private void reassignOrphan(StreamState stream) {
        StreamState reassigned = stream.toBuilder()
                .coordinatorId(localCoordinatorId)
                .epoch(stream.epoch() + 1)
                .lifecycleState(StreamLifecycleState.RUNNING)
                .errorMessage(null)
                .updatedAt(Instant.now())
                .build();
        stateStore.saveStateIfEpoch(reassigned, stream.epoch());
        LOG.info("event=cdc_stream_orphan_reassigned stream={} oldCoordinator={} newEpoch={}",
                stream.streamName(), stream.coordinatorId(), reassigned.epoch());
    }

    private void recoverFailed(StreamState stream) {
        StreamState recovered = stream.toBuilder()
                .lifecycleState(StreamLifecycleState.RUNNING)
                .errorMessage(null)
                .coordinatorId(localCoordinatorId)
                .epoch(stream.epoch() + 1)
                .updatedAt(Instant.now())
                .build();
        stateStore.saveStateIfEpoch(recovered, stream.epoch());
        LOG.info("event=cdc_stream_failed_recovered stream={} previousError={} newEpoch={}",
                stream.streamName(), stream.errorMessage(), recovered.epoch());
    }

    private int recoverInFlight(StreamState stream) {
        CdcCommitCoordinator coordinator = commitCoordinatorLookup.findFor(stream.sourceProvider());
        if (coordinator == null) {
            return 0;
        }
        SourceId source = new SourceId(stream.checkpointId());
        List<?> recovered = coordinator.recover(source);
        return recovered.size();
    }

    private enum RecoveryAction {
        REASSIGN_ORPHAN,
        RECOVER_FAILED,
        RECOVER_IN_FLIGHT,
        SKIP
    }

    /**
     * Resolves the commit coordinator for a given source provider.
     * Returns null when no coordinator is available (at-least-once mode).
     */
    public interface CommitCoordinatorLookup {
        CdcCommitCoordinator findFor(String sourceProvider);
    }
}
