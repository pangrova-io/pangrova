package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerCompactionStatementTest {
    @Test
    void originalWorkerStatisticsAndAcknowledgedPublicationAreDifferentMeasurements() {
        var statistics = new CompactionWorkStatistics(4, 8, 30, 9000, 2048, 19, 1000);
        var publication = new CompactionMaintenance.Publication(28, 18, false);
        var terminal = terminal(MaintenanceRunState.SUCCEEDED);
        var outcome = new WorkerCompactionRunHost.Outcome(
                terminal, Optional.of(publication), Optional.of(statistics));
        var rows = WorkerCompactionStatement.rows(outcome);
        assertThat(rows).hasSize(1);
        var result = rows.get(0);
        assertThat(result.getString("task_id")).isEqualTo(terminal.runId().toString());
        assertThat(result.getString("snapshot_id")).isEqualTo("published");
        assertThat(result.getLong("pages")).isEqualTo(4);
        assertThat(result.getLong("groups")).isEqualTo(8);
        assertThat(result.getLong("input_files")).isEqualTo(30);
        assertThat(result.getLong("files_compacted")).isEqualTo(28);
        assertThat(result.getLong("output_files")).isEqualTo(19);
        assertThat(result.getLong("files_produced")).isEqualTo(18);
    }

    @Test
    void lostFormatAcknowledgementPreservesStagingStatisticsButDoesNotInventPublicationCounts() {
        var statistics = new CompactionWorkStatistics(4, 8, 30, 9000, 2048, 19, 1000);
        var outcome = new WorkerCompactionRunHost.Outcome(
                terminal(MaintenanceRunState.SUCCEEDED), Optional.empty(), Optional.of(statistics));
        var row = WorkerCompactionStatement.rows(outcome).get(0);
        assertThat(row.getLong("input_bytes")).isEqualTo(9000);
        assertThat(row.getLong("output_bytes")).isEqualTo(1000);
        assertThat(row.getLong("files_compacted")).isNull();
        assertThat(row.getLong("files_produced")).isNull();
        assertThat(row.getString("already_published")).isNull();
    }

    @Test
    void lostAcknowledgementReopensExactDurablePublicationCounts() {
        var evidence = new CompactionPublicationMetrics(28, 18);
        var terminal = terminal(MaintenanceRunState.SUCCEEDED, evidence.details());
        var outcome = new WorkerCompactionRunHost.Outcome(terminal, Optional.empty(),
                Optional.of(new CompactionWorkStatistics(4, 8, 30, 9000, 2048, 19, 1000)));
        var row = WorkerCompactionStatement.rows(outcome).get(0);
        assertThat(row.getLong("input_files")).isEqualTo(30);
        assertThat(row.getLong("output_files")).isEqualTo(19);
        assertThat(row.getLong("files_compacted")).isEqualTo(28);
        assertThat(row.getLong("files_produced")).isEqualTo(18);
        assertThat(row.getString("already_published")).isNull();
    }

    @Test
    void actualAcknowledgementAndDurableCountsMustAgree() {
        var evidence = new CompactionPublicationMetrics(28, 18);
        var outcome = new WorkerCompactionRunHost.Outcome(
                terminal(MaintenanceRunState.SUCCEEDED, evidence.details()),
                Optional.of(new CompactionMaintenance.Publication(28, 18, true)), Optional.empty());
        assertThat(WorkerCompactionStatement.rows(outcome).get(0).getString("already_published"))
                .isEqualTo("true");
        var inconsistent = new WorkerCompactionRunHost.Outcome(outcome.run(),
                Optional.of(new CompactionMaintenance.Publication(28, 19, false)), Optional.empty());
        assertThatThrownBy(() -> WorkerCompactionStatement.rows(inconsistent))
                .hasMessageContaining("differs from its exact terminal counts");
    }

    @Test
    void noRewriteRetainsEmptyResultAndUnknownStatisticsDoNotBecomeZero() {
        var skipped = new WorkerCompactionRunHost.Outcome(
                terminal(MaintenanceRunState.SKIPPED), Optional.empty(), Optional.empty());
        assertThat(WorkerCompactionStatement.rows(skipped)).isEmpty();
        var result = WorkerCompactionStatement.rows(new WorkerCompactionRunHost.Outcome(
                terminal(MaintenanceRunState.SUCCEEDED), Optional.empty(), Optional.empty())).get(0);
        assertThat(result.getLong("pages")).isNull();
        assertThat(result.getLong("output_bytes")).isNull();
    }

    private static TableMaintenanceRun terminal(MaintenanceRunState state) {
        return terminal(state, Map.of());
    }

    private static TableMaintenanceRun terminal(MaintenanceRunState state, Map<String, String> details) {
        var started = Instant.parse("2026-01-01T00:00:00Z");
        return new TableMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), MaintenanceOperation.COMPACT,
                "MANUAL", state, "source", "published", details, "actor", started, started.plusSeconds(1));
    }
}
