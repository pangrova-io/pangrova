package org.pangrova.server.coordinator.bootstrap.catalog;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient.Limits;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogInvalidation;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Owns the local installation and the original contiguous journal for one Coordinator.
 * Only an acknowledged installation can grant readiness. Renewal runs independently
 * while the local handles and exact object revisions are being reconciled.
 */
@Internal
public final class CoordinatorCatalogSynchronizer implements Runnable, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorCatalogSynchronizer.class);

    private final CoordinatorMembershipSession session;
    private final Installer installer;
    private final Limits limits;
    private final Duration baselineBudget;
    private final Duration callBudget;
    private CoordinatorCatalogConfigPolicy installedPolicy;
    private Next next = Next.BASELINE;
    private boolean closed;

    /** Materialize the verified cut while fenced, leaving its Worker projection unpublished. */
    public interface Installer {
        CatalogPublication install(VerifiedCoordinatorCatalogBaseline baseline, CatalogConfigProviderPolicy policy,
                int maximumCatalogs);

        CatalogPublication installChanges(VerifiedCoordinatorCatalogInvalidation interval,
                CatalogConfigProviderPolicy policy, int maximumCatalogs);
    }

    private enum Next { BASELINE, POLL, VERIFY_JOURNAL }

    /** Sets separate deadlines for baseline loading and membership calls. */
    public CoordinatorCatalogSynchronizer(CoordinatorMembershipSession session,
            Installer installer, Limits limits, Duration baselineBudget, Duration callBudget) {
        this.session = session;
        this.installer = installer;
        this.limits = limits;
        this.baselineBudget = baselineBudget;
        this.callBudget = callBudget;
    }

    /** Bind an original provider write to the currently installed policy and configured object route. */
    public synchronized CatalogConfigPublication writer() {
        if (closed || next != Next.POLL || installedPolicy == null || !session.readyLeaseLive()
                || !(installer instanceof MetaCatalogBaselineInstaller selected)) {
            throw new IllegalStateException("No current writable catalog policy");
        }
        return selected.writer(installedPolicy);
    }

    /** Verifies the catalog cut and storage policy before marking this Coordinator ready. */
    public synchronized void installBaseline() {
        if (closed) throw new IllegalStateException("Catalog synchronization is closed");
        var baseline = session.readCatalogBaseline(limits, MetaCallDeadline.absoluteAfter(baselineBudget));
        var qualification = session.readCatalogConfigPolicy(baseline);
        var policy = CatalogConfigProviderPolicy.fromObservation(qualification.observation());
        var publication = CatalogPublication.UNCHANGED;
        if (installer != null) {
            publication = installer.install(baseline, policy, limits.maximumRecords());
        } else if (!baseline.records().isEmpty()) {
            throw new IllegalStateException(
                    "Verified catalog baseline contains catalogs but no local projection is configured");
        }
        session.confirmCatalogConfigPolicy(baseline, qualification);
        baseline.requireLive();
        installedPolicy = qualification.observation().toBuilder().clearCut().build();
        // A concurrent renewal temporarily suspends admission. Verify the original
        // receipt and local publication before that renewal can start another RPC.
        synchronized (session) {
            var receipt = session.markReady(baseline, MetaCallDeadline.absoluteAfter(callBudget), publication);
            if (receipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                    || !session.readyLeaseLive()) {
                throw new IllegalStateException("Coordinator Meta readiness not committed");
            }
        }
        next = Next.POLL;
    }

    /** Return a committed DDL to the caller only after installing a fresh authoritative cut. */
    public synchronized void refreshPublication(boolean removed) {
        if (closed || session.hasUnresolvedOperation() || !session.registeredLeaseLive()) {
            throw new IllegalStateException("Cannot confirm the local catalog publication");
        }
        if (removed || next == Next.BASELINE) {
            // A deleted binding has no current descriptor for the incremental reader.
            next = Next.BASELINE;
            session.invalidateCatalogReadiness();
            installBaseline();
        } else {
            refreshInterval();
        }
    }

    @Override
    public synchronized void run() {
        if (closed || session.hasUnresolvedOperation() || !session.registeredLeaseLive()) return;
        try {
            if (next == Next.BASELINE && !session.readyLeaseLive()) {
                installBaseline();
                return;
            }
            // A pending original MarkReady or CommitInvalidation can re-open admission
            // only after the independent lease owner has resolved its exact receipt.
            refreshInterval();
        } catch (RuntimeException failure) {
            LOG.error("event=coordinator_meta_catalog_refresh_failed next={} error={}",
                    next, failure.getMessage(), failure);
        }
    }

    private void refreshInterval() {
        boolean recovering = next == Next.VERIFY_JOURNAL;
        next = Next.VERIFY_JOURNAL;
        VerifiedCoordinatorCatalogInvalidation interval;
        try {
            int bytes = limits.maxPageBytes();
            var deadline = MetaCallDeadline.absoluteAfter(baselineBudget);
            interval = recovering ? session.readCatalogInvalidation(bytes, deadline)
                    : session.pollCatalogInvalidation(bytes, deadline);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() == Status.Code.FAILED_PRECONDITION) next = Next.BASELINE;
            session.invalidateCatalogReadiness();
            throw failure;
        } catch (RuntimeException failure) {
            // No previous cut or a different source activation, generation or log.
            if (failure instanceof IllegalStateException) next = Next.BASELINE;
            session.invalidateCatalogReadiness();
            throw failure;
        }
        var publication = CatalogPublication.UNCHANGED;
        try {
            var qualification = session.readCatalogConfigPolicy(interval);
            var policy = CatalogConfigProviderPolicy.fromObservation(qualification.observation());
            if (!installedPolicy.equals(qualification.observation().toBuilder().clearCut().build())) {
                next = Next.BASELINE;
                throw new IllegalStateException("Current catalog qualification differs from installed baseline");
            }
            if (interval.records().isEmpty() && !recovering) {
                interval.requireLive();
                next = Next.POLL;
                return;
            }
            if (!interval.records().isEmpty()) {
                if (installer == null) {
                    throw new IllegalStateException("Verified catalog changes require a local projection");
                }
                publication = installer.installChanges(interval, policy, limits.maximumRecords());
            }
            session.confirmCatalogConfigPolicy(interval, qualification);
            interval.requireLive();
        } catch (RuntimeException failure) {
            session.invalidateCatalogReadiness();
            throw failure;
        }
        // The server may reject a superseded interval. A transport failure leaves
        // the original pending operation exclusively with the lease owner.
        next = Next.BASELINE;
        synchronized (session) {
            session.commitInvalidation(interval, MetaCallDeadline.absoluteAfter(callBudget), publication);
            if (!session.readyLeaseLive()) {
                throw new IllegalStateException("Coordinator catalog interval publication not committed");
            }
            next = Next.POLL;
        }
    }

    /** Join the physical installation before draining membership or closing the catalog graph. */
    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            // Drain may still resolve a lost acknowledgement. Discard its local candidate.
            session.invalidateCatalogReadiness();
        }
    }

}
