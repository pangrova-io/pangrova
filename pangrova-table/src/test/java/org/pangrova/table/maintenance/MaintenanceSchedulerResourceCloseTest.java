package org.pangrova.table.maintenance;

import org.pangrova.table.api.maintenance.CompactionResult;
import org.pangrova.table.api.maintenance.MaintenanceStatus;
import org.pangrova.table.api.maintenance.OrphanCleanupResult;
import org.pangrova.table.api.maintenance.SnapshotExpirationResult;
import org.pangrova.table.api.maintenance.TableMaintenance;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Tests for the actual {@link MaintenanceScheduler#close()} owner lifecycle.
 */
class MaintenanceSchedulerResourceCloseTest {

    @Test
    void closeSucceeds() throws Exception {
        MaintenanceScheduler scheduler = newScheduler();
        scheduler.close();
    }

    @Test
    void closeIsIdempotent() throws Exception {
        MaintenanceScheduler scheduler = newScheduler();
        scheduler.close();
        scheduler.close(); // second close should not throw
    }

    private MaintenanceScheduler newScheduler() {
        return new MaintenanceScheduler(new NoOpMaintenance(), MaintenanceConfig.defaults());
    }

    static final class NoOpMaintenance implements TableMaintenance {
        @Override
        public CompletableFuture<CompactionResult> compactAsync(String t) {
            return CompletableFuture.completedFuture(CompactionResult.completed(t, 0, 0, 0));
        }

        @Override
        public CompletableFuture<OrphanCleanupResult> cleanOrphansAsync(String t, Duration d) {
            return CompletableFuture.completedFuture(OrphanCleanupResult.completed(t, 0, 0));
        }

        @Override
        public CompletableFuture<SnapshotExpirationResult> expireSnapshotsAsync(String t, Duration d) {
            return CompletableFuture.completedFuture(SnapshotExpirationResult.completed(t, 0));
        }

        @Override
        public MaintenanceStatus getMaintenanceStatus(String t) {
            return MaintenanceStatus.unavailable(t);
        }
    }

}
