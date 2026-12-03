package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class AbsentTableMaintenanceTest {
    @Test
    void absentProviderHasNoMeasurementsAndCannotReportCompletedWork() {
        var maintenance = AbsentTableMaintenance.instance();
        var status = maintenance.getMaintenanceStatus("table");
        assertThat(status.smallFilesCount()).isEmpty();
        assertThat(status.totalFilesCount()).isEmpty();
        assertThat(status.totalSizeBytes()).isEmpty();
        assertThat(status.snapshotCount()).isEmpty();
        assertThat(status.equalityDeleteFiles()).isEmpty();
        assertThat(status.equalityDeleteBytes()).isEmpty();
        assertThat(status.orphanFilesEstimate()).isEmpty();
        assertThat(maintenance.compactAsync("table")).isCompletedExceptionally();
        assertThat(maintenance.cleanOrphansAsync("table", Duration.ofDays(7))).isCompletedExceptionally();
        assertThat(maintenance.expireSnapshotsAsync("table", Duration.ofDays(7))).isCompletedExceptionally();
    }
}
