package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Bounded, term-scoped discovery of actual committed generated writes; no local task authority. */
final class MetaGeneratedMaintenanceLoop implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MetaGeneratedMaintenanceLoop.class);
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final MetaGeneratedMaintenance maintenance;
    private final MaintenanceLeaderElection election;
    private final ScheduledExecutorService scheduler =
            ManagedExecutorFactory.newSingleThreadScheduledExecutor("meta-generated-maintenance");
    private final ArrayDeque<String> tenants = new ArrayDeque<>();
    private Optional<ByteString> tenantCursor = Optional.empty();
    private Optional<ByteString> workCursor = Optional.empty();
    private long epoch;

    MetaGeneratedMaintenanceLoop(MetaGeneratedMaintenance maintenance, MaintenanceLeaderElection election) {
        this.maintenance = java.util.Objects.requireNonNull(maintenance);
        this.election = java.util.Objects.requireNonNull(election);
    }

    void start() {
        scheduler.scheduleWithFixedDelay(this::poll, 0, 2, TimeUnit.SECONDS);
    }

    private void reset(long term) {
        epoch = term;
        tenantCursor = Optional.empty();
        workCursor = Optional.empty();
        tenants.clear();
    }

    private void poll() {
        try {
            long term = election.verifiedHeldEpoch().orElse(0);
            if (term != epoch) reset(term);
            if (term <= 0) return;
            var end = MetaCallDeadline.absoluteAfter(BUDGET);
            var workflow = MetaCallDeadline.start(end, BUDGET);
            if (tenants.isEmpty()) {
                var page = maintenance.activeTenants(tenantCursor, end, workflow);
                tenantCursor = page.next();
                tenants.addAll(page.rows());
                if (tenants.isEmpty()) return;
            }
            if (!election.holdsEpoch(term)) { reset(0); return; }
            var batch = maintenance.page(tenants.getFirst(), workCursor, end, workflow);
            if (!election.holdsEpoch(term)) { reset(0); return; }
            // One page per scheduling turn; deferred work is rediscovered from Raft.
            workCursor = batch.next();
            if (workCursor.isEmpty()) tenants.removeFirst();
            if (!batch.blocked().isEmpty()) {
                LOG.debug("event=generated_maintenance_deferred count={}", batch.blocked().size());
            }
        } catch (java.io.IOException | RuntimeException unavailable) {
            // A stale cursor or lost term is not proof of absence. Restart discovery, not the original job.
            reset(0);
            LOG.debug("event=generated_maintenance_read_unavailable", unavailable);
        }
    }

    @Override public void close() {
        scheduler.shutdownNow();
        org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(scheduler, 30_000);
    }
}
