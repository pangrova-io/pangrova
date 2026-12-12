package org.pangrova.materialization.usecase;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.CommitRecovery;
import org.pangrova.materialization.api.port.FenceValidator;
import org.pangrova.materialization.api.port.LeaseService;
import org.pangrova.materialization.api.port.PublicationVerifier;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Periodic distributed recovery scheduler for materialized view and dynamic table
 * refresh attempts.
 *
 * <p>The scheduler wraps the {@link MaterializationReconciler} and adds:</p>
 * <ul>
 *   <li><b>Periodic reconciliation</b>: runs the reconciler at a fixed interval to
 *       recover attempts left unsettled by crashes or lost acknowledgements.</li>
 *   <li><b>Cross-node failure detection</b>: identifies BUILDING attempts whose
 *       execution anchor is no longer live (Worker crashed) and forces their
 *       reconciliation rather than waiting for the grace period.</li>
 *   <li><b>Quarantine recovery</b>: quarantined attempts observed for
 *       longer than the configured grace period are retried with fresh recovery probes.</li>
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
    private final Duration gracePeriod;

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
     */
    public MaterializationRecoveryScheduler(
            MaterializationRepository repository,
            CommitRecovery recovery,
            PublicationVerifier verifier,
            LeaseService leases,
            FenceValidator fences,
            Clock clock,
            Duration recoveryLease,
            Duration gracePeriod) {
        this.reconciler = new MaterializationReconciler(
                repository, recovery, verifier, leases, fences, clock, recoveryLease);
        if (gracePeriod == null || gracePeriod.isNegative()) {
            throw new IllegalArgumentException("gracePeriod must not be negative");
        }
        this.gracePeriod = gracePeriod;
    }

    /**
     * Runs one distributed recovery pass.
     *
     * <p>The reconciler observes and counts BUILDING attempts with no live execution
     * anchor in the same repository scan used for ordinary reconciliation.</p>
     *
     * @return distributed recovery report
     */
    public DistributedRecoveryReport runRecoveryPass() {
        DistributedRecoveryReport report = reconciler.runDistributedOnce(gracePeriod);

        if (report.hasActivity()) {
            LOG.info("event=materialization_recovery_pass {}", report);
        }
        return report;
    }

}
