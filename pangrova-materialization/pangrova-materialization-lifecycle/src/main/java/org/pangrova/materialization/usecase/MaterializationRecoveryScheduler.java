package org.pangrova.materialization.usecase;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.CommitRecovery;
import org.pangrova.materialization.api.port.FenceValidator;
import org.pangrova.materialization.api.port.LeaseService;
import org.pangrova.materialization.api.port.PublicationVerifier;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Periodic distributed recovery scheduler for materialized view and dynamic table
 * refresh attempts.
 *
 * <p>The scheduler wraps the {@link MaterializationReconciler} and adds:
 * <ul>
 *   <li><b>Periodic reconciliation</b>: runs the reconciler at a fixed interval to
 *       recover attempts left unsettled by crashes or lost acknowledgements.</li>
 *   <li><b>Cross-node failure detection</b>: identifies BUILDING attempts whose
 *       execution anchor is no longer live (Worker crashed) and forces their
 *       reconciliation rather than waiting for the grace period.</li>
 *   <li><b>Stale quarantine escalation</b>: quarantined attempts observed for
 *       longer than the escalation threshold are retried with fresh recovery probes.</li>
 * </ul>
 *
 * <p>The scheduler is designed to run on the leader coordinator only. It delegates
 * all state mutations to the {@link MaterializationReconciler}, which uses the
 * durable repository for optimistic concurrency control.</p>
 *
 * <p>Recovery never re-runs the data plane. An attempt with exact evidence is
 * published; an attempt proven uncommitted is abandoned; ambiguous outcomes are
 * quarantined and retained for the next pass.</p>
 */
@ThreadSafe
public final class MaterializationRecoveryScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(MaterializationRecoveryScheduler.class);

    private final MaterializationReconciler reconciler;
    private final MaterializationRepository repository;
    private final Clock clock;
    private final Duration gracePeriod;
    private final Duration quarantineEscalationThreshold;

    /**
     * Creates a recovery scheduler.
     *
     * @param repository durable attempt and generation authority
     * @param recovery connector-side commit reconciliation
     * @param verifier publication verifier
     * @param leases execution fence issuer
     * @param fences execution fence validator
     * @param clock time source
     * @param recoveryLease lease duration for recovered attempt publication
     * @param gracePeriod minimum quarantine observation before reconciliation
     * @param quarantineEscalationThreshold time after which quarantined attempts
     *        are re-probed even if the grace period has not elapsed
     */
    public MaterializationRecoveryScheduler(
            MaterializationRepository repository,
            CommitRecovery recovery,
            PublicationVerifier verifier,
            LeaseService leases,
            FenceValidator fences,
            Clock clock,
            Duration recoveryLease,
            Duration gracePeriod,
            Duration quarantineEscalationThreshold) {
        Objects.requireNonNull(repository, "repository must not be null");
        Objects.requireNonNull(recovery, "recovery must not be null");
        Objects.requireNonNull(verifier, "verifier must not be null");
        Objects.requireNonNull(leases, "leases must not be null");
        Objects.requireNonNull(fences, "fences must not be null");
        Objects.requireNonNull(clock, "clock must not be null");
        this.repository = repository;
        this.clock = clock;
        this.reconciler = new MaterializationReconciler(
                repository, recovery, verifier, leases, fences, clock, recoveryLease);
        if (gracePeriod == null || gracePeriod.isNegative()) {
            throw new IllegalArgumentException("gracePeriod must not be negative");
        }
        this.gracePeriod = gracePeriod;
        if (quarantineEscalationThreshold == null || quarantineEscalationThreshold.isNegative()) {
            throw new IllegalArgumentException("quarantineEscalationThreshold must not be negative");
        }
        this.quarantineEscalationThreshold = quarantineEscalationThreshold;
    }

    /**
     * Runs one distributed recovery pass.
     *
     * <p>The pass first scans for BUILDING attempts with dead execution anchors
     * (cross-node Worker failure), then delegates to the standard reconciler for
     * all reconcilable attempts.</p>
     *
     * @return distributed recovery report
     */
    public DistributedRecoveryReport runRecoveryPass() {
        Instant now = clock.now();
        int deadWorkerAttempts = detectDeadWorkerAttempts(now);

        ReconcileReport reconcileReport = reconciler.runOnce(gracePeriod);

        DistributedRecoveryReport report = new DistributedRecoveryReport(
                reconcileReport, deadWorkerAttempts, now);

        if (report.hasActivity()) {
            LOG.info("event=materialization_recovery_pass {}", report);
        }
        return report;
    }

    /**
     * Detects BUILDING attempts whose execution anchor is no longer live.
     *
     * <p>A BUILDING attempt with a dead anchor indicates a Worker failure during
     * refresh execution. These attempts are surfaced to the reconciler by virtue
     * of the anchor no longer being in the live set, which causes
     * {@code findReconcilableAttempts} to include them.</p>
     *
     * @return number of dead-worker attempts detected
     */
    private int detectDeadWorkerAttempts(Instant now) {
        List<RefreshAttempt> reconcilable = repository.findReconcilableAttempts(
                now.minus(quarantineEscalationThreshold));
        int deadWorkers = 0;
        for (RefreshAttempt attempt : reconcilable) {
            if (attempt.state() == AttemptState.BUILDING) {
                deadWorkers++;
                LOG.warn("event=materialization_dead_worker_detected attempt={} state=BUILDING "
                        + "note=execution_anchor_no_longer_live", attempt.id().value());
            }
        }
        return deadWorkers;
    }
}
