package org.pangrova.testing.integration.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.paimon.PaimonRetainedCompactionSession;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.worker.maintenance.WorkerCompactionStage;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** In-process real Worker/SDK/catalog integration; provider transport remains the exact-version fixture. */
final class PaimonRetainedCompactionStageProbe {
    private PaimonRetainedCompactionStageProbe() {}

    @FunctionalInterface
    interface Issuer {
        Issued issue(CompactionPlanPage page) throws Exception;
    }

    record Issued(CompactionPageAuthority.Issued page, TaskRequest request, TaskStateEvent event) {}

    static PaimonRetainedPublication execute(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Path drafts, Issuer issuer) throws Exception {
        var physical = new PaimonRetainedCompactionSession.PhysicalBudget(16, 16_000_000, 8, 16_000_000);
        try (var planner = PaimonRetainedCompactionSession.open(authority, recorded, location, stores, physical, () -> {})) {
            var plan = planner.plan(new CompactionPlan.Budget(1, 65_536, 16, 16_000_000,
                    16_000_000_000L, 8, 16_000_000), () -> {});
            var page = planner.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).hasSize(1);
            assertThat(page.groups().get(0).inputFiles()).isGreaterThanOrEqualTo(2);
            var issued = issuer.issue(page);
            var expected = CompactionStageCodec.decodeTask(issued.request());
            var request = issued.request();
            var resources = new WorkerCompactionStage.QualifiedResources() {
                @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work work) {
                    return request.equals(selected) && expected.equals(work);
                }
                @Override public WorkerCompactionStage.Lease open(TaskRequest selected, CompactionStageCodec.Work work) {
                    try {
                        var reservationOwner = authority.openStage(recorded, selected);
                        var worker = PaimonRetainedCompactionSession.open(authority, recorded, location, stores,
                                physical, () -> {});
                        return new WorkerCompactionStage.Lease() {
                            private final PaimonCompactionAuthority.StageReservations owner = reservationOwner;
                            @Override public void requireActive() { owner.requireActive(); }
                            @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                                try {
                                    var actual = worker.nextPage(page.cursor(), active);
                                    return worker.stage(actual, attempt, owner, drafts, drafts.resolve("spill"),
                                            16_000_000, 128_000_000L, active).receipt();
                                } catch (IOException failure) {
                                    throw new UncheckedIOException(failure);
                                }
                            }
                            @Override public void close() {
                                try {
                                    worker.close();
                                } catch (IOException failure) {
                                    throw new UncheckedIOException(failure);
                                }
                            }
                        };
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }
            };
            CompactionStage.Receipt receipt;
            byte[] compactDrain;
            TaskReport report;
            try (var backend = new WorkerCompactionTaskBackend(resources, 1, 1)) {
                long handle = backend.create(request);
                backend.start(handle);
                assertThat(backend.awaitFinished(handle, 120_000)).isTrue();
                report = TaskReport.parseFrom(backend.getTaskStatus(handle));
                receipt = CompactionStageCodec.requireStageReport(request, report);
                assertThat(receipt.outputFiles()).isOne();
                assertThat(receipt.outputBytes()).isPositive();
                assertThat(report.getExecutionDrainState()).isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
                assertThatThrownBy(() -> authority.completedStages(recorded))
                        .hasMessageContaining("sealed and drained page chain");
                assertThatThrownBy(() -> authority.prepare(recorded, new PaimonSdkCatalogFormat()))
                        .hasMessageContaining("sealed and drained page chain");
                assertThat(authority.published(recorded)).isEmpty();
                assertThatThrownBy(() -> authority.openStage(recorded, request).beginStage())
                        .hasMessageContaining("already started");
                compactDrain = backend.release(handle).orElseThrow();
                var drain = CanonicalExecutionDrainReports.decode(compactDrain, request.getAttempt());
                assertThat(drain.getExecutionDrainState()).isEqualTo(
                        ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            }

            // Persist the actual stage result and independently produced Worker backend drain.
            // No test constructs a drain state or substitutes a successful stage for joined resources.
            var event = issued.event();
            var original = request.getAttempt();
            var owner = original.getExecutionOwner();
            var output = new TaskStateEvent.CompactionOutput(expected.attempt().attemptId(), receipt.outputInventorySha256(),
                    receipt.receiptReference(), receipt.outputFiles(), receipt.outputBytes(), report.toByteArray());
            var terminal = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(),
                    owner.getOwnerId()), event.queryId(), event.taskId(), event.workerId(), "FINISHED", 0, 1,
                    null, new TaskStateEvent.ReportAuthority(owner.getOwnerIncarnation(), owner.getFencingToken(), output));
            try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
                journal.appendTaskEventSync(terminal);
                journal.retainJoinedTaskDrain(event.queryId(), event.taskId(), owner.getOwnerIncarnation(),
                        owner.getFencingToken(), Sha256Digests.sha256Hex(original.toByteArray()), compactDrain);
            }
            var settled = new JdbcCompactionPageAuthority(db).settleAfterDrains(issued.page(), List.of(receipt));
            assertThat(settled.settled()).contains(List.of(receipt));
            var completed = authority.completedStages(recorded);
            var recovered = completed.page(page);
            assertThat(recovered.receipts()).containsExactly(receipt);
            var outputs = completed.outputs(expected.attempt(), receipt);
            assertThat(outputs).isNotEmpty();
            assertThat(outputs.stream().mapToLong(row -> row.receipt().revision().sizeBytes()).sum())
                    .isEqualTo(receipt.outputBytes());
            var preparation = authority.prepare(recorded, new PaimonSdkCatalogFormat());
            var accepted = planner.publish(plan, preparation, drafts, 16_000_000, 128_000_000L, () -> {});
            assertThat(authority.published(recorded)).contains(accepted);
            return accepted;
        }
    }
}
