package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Reopen the original SDK test inputs and the independent JVM's actual outputs, without a live Worker. */
record IcebergWorkerTranscript(Path directory) implements CompactionSettlementReplay.WindowReader {
    private Path file(CompactionPlanPage.Cursor cursor, String part) {
        return directory.resolve(cursor.ordinal() + "." + part);
    }

    void record(CompactionPlanPage page, TaskRequest request) throws IOException {
        Files.writeString(file(page.cursor(), "plan"), CompactionPlanPageCodec.toJson(page),
                StandardOpenOption.CREATE_NEW);
        Files.write(file(page.cursor(), "task"), request.toByteArray(), StandardOpenOption.CREATE_NEW);
        Files.write(file(page.cursor(), "seal"), CanonicalTaskAdmissionSeals.create(request).toByteArray(),
                StandardOpenOption.CREATE_NEW);
    }

    void result(CompactionPlanPage page, TaskReport report) throws IOException {
        Files.write(file(page.cursor(), "report"), report.toByteArray(), StandardOpenOption.CREATE_NEW);
    }

    void drained(CompactionPlanPage page, byte[] proof) throws IOException {
        Files.write(file(page.cursor(), "drain"), proof, StandardOpenOption.CREATE_NEW);
    }

    @Override
    public List<CompactionPageAuthority.State> loadWindow(CompactionPlanPage.Cursor first, int count) {
        CompactionPageAuthority.windowPageLimit(first, count);
        try {
            var original = CompactionPlanPageCodec.fromJson(Files.readString(file(first, "plan")));
            assertThat(original.cursor()).isEqualTo(first);
            var request = TaskRequest.parseFrom(Files.readAllBytes(file(first, "task")));
            assertThat(CanonicalTaskAdmissionSeals.create(request).toByteArray())
                    .isEqualTo(Files.readAllBytes(file(first, "seal")));
            var work = CompactionStageCodec.decodeTask(request);
            assertThat(work.pageOrdinal()).isEqualTo(first.ordinal());
            var issued = new CompactionPageAuthority.Issued(original, List.of(work.attempt()));
            var report = TaskReport.parseFrom(Files.readAllBytes(file(first, "report")));
            var receipt = CompactionStageCodec.requireStageReport(request, report);
            if (!Files.exists(file(first, "drain"))) {
                return List.of(new CompactionPageAuthority.State(issued, Optional.empty()));
            }
            var release = CanonicalExecutionDrainReports.decode(
                    Files.readAllBytes(file(first, "drain")), request.getAttempt());
            assertThat(release.getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            return List.of(new CompactionPageAuthority.State(issued, Optional.of(List.of(receipt))));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot reopen original compaction transcript", failure);
        }
    }
}
