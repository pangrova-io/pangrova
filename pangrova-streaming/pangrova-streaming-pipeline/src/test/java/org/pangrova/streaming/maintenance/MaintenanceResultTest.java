package org.pangrova.streaming.maintenance;

import org.pangrova.streaming.maintenance.enums.MaintenanceOutcome;
import org.junit.jupiter.api.Test;

import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaintenanceResultTest {
    @Test
    void explicitCompletedZeroIsNotAProcedureThatWasSkipped() {
        var completed = CompactionResult.completed("table", 0, 0, 0);
        var skipped = CompactionResult.skipped("table");
        assertThat(completed.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(completed.filesCompacted()).hasValue(0L);
        assertThat(completed.filesProduced()).hasValue(0L);
        assertThat(completed.bytesRewritten()).hasValue(0L);
        assertThat(skipped.outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(skipped.filesCompacted()).isEmpty();
        assertThat(skipped.filesProduced()).isEmpty();
        assertThat(skipped.bytesRewritten()).isEmpty();
        assertThat(OrphanCleanupResult.completed("table", 0, 0).filesRemoved()).hasValue(0L);
        assertThat(OrphanCleanupResult.skipped("table").filesRemoved()).isEmpty();
        assertThat(SnapshotExpirationResult.completed("table", 0).snapshotsExpired()).hasValue(0L);
        assertThat(SnapshotExpirationResult.skipped("table").snapshotsExpired()).isEmpty();
    }

    @Test
    void negativeOrSkippedReportedMetricsCannotBeRepresented() {
        assertThatThrownBy(() -> CompactionResult.completed("table", -1L, 0L, 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OrphanCleanupResult("table", MaintenanceOutcome.SKIPPED,
                OptionalLong.of(0), OptionalLong.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SnapshotExpirationResult.completed("table", -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaintenanceStatus.reported("table", -1, 0, 0, 0, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
