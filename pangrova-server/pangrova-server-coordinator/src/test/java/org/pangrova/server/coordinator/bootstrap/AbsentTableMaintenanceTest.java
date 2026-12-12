package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        assertThatThrownBy(() -> maintenance.compact("table", () -> { }))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() ->
                maintenance.cleanOrphans("table", Duration.ofDays(7), () -> { }))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() ->
                maintenance.expireSnapshots("table", Duration.ofDays(7), () -> { }))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
