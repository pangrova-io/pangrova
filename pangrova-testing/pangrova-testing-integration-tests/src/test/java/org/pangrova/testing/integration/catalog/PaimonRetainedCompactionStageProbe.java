package org.pangrova.testing.integration.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.connector.paimon.PaimonWorkerCompactionResources;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Duration;
import java.sql.SQLException;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Worker/SDK/catalog integration, in-process or across the independent Worker HTTP boundary. */
final class PaimonRetainedCompactionStageProbe {
    private static final int LOCAL_FIXTURE_PORT = 8081;
    private static final int LOCAL_STAGE_WAIT_MILLIS = 120_000;

    private PaimonRetainedCompactionStageProbe() {}

    @FunctionalInterface
    interface Issuer {
        Issued issue(CompactionPlanPage page, Endpoint endpoint) throws Exception;
    }

    record Endpoint(String workerId, String host, int port, WorkerExecutionIdentity identity) {
        static Endpoint local() {
            return new Endpoint(UUID.randomUUID().toString(), "worker", LOCAL_FIXTURE_PORT,
                    WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                            .setIncarnationId(UUID.randomUUID().toString()).build());
        }
    }

    record Issued(CompactionPageAuthority.Issued page, TaskRequest request, TaskStateEvent event) {}

    static PaimonRetainedPublication execute(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Path drafts, PaimonIndependentCompactionWorker worker,
            CompactionPlan.Budget budget, ExecutionAnchor execution, LeaseEntry maintenanceLease,
            Issuer issuer) throws Exception {
        var admitted = recorded.admission();
        var root = admitted.publication().root();
        assertThat(location.revisionScopeSha256()).isEqualTo(root.scope().namespaceId());
        var config = new HashMap<>(admitted.declaration().properties());
        config.put("temp-dir", drafts.toString());
        var coordinatorOpens = new java.util.concurrent.atomic.AtomicInteger();
        var acknowledgement = new PaimonCommitAcknowledgementFixture(db, worker != null);
        var connector = coordinator(acknowledgement.source(), admitted, config, () -> {
            coordinatorOpens.incrementAndGet();
            return stores.get();
        });
        try {
            var session = new org.pangrova.worker.connector.session.TaskConnectorSession(root.tenant(), admitted.principal(),
                    Set.of(), org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setTaskId("compact-coordinator")
                            .setQueryOrJobId(admitted.run().runId().toString()).build(), root.deployment().catalog(), Map.of());
            var metadata = connector.getMetadata(session);
            var tableHandle = metadata.getTableHandle(session, admitted.key().table());
            assertThat(tableHandle).isNotNull();
            assertThat(metadata.observeVersion(session, tableHandle)).contains(PaimonCompactionAuthority.version(admitted.publication()));
            // The exact candidate is bound, but ordinary SQL cannot activate it until the
            // installed distributed host independently qualifies its production run service.
            assertThat(metadata.getTableCapabilities(session, tableHandle).allowsMaintenanceOperation("COMPACT")).isFalse();
            assertThat(metadata.requiresQualifiedWorkerCompaction(session, tableHandle)).isTrue();
            var planner = metadata.compactionMaintenance(session, tableHandle, admitted.run()).orElseThrow();
            var plan = planner.plan(admitted.run(), metadata.getTableIdentity(session, tableHandle).orElseThrow(),
                    budget, () -> {});
            var page = planner.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).hasSize(1);
            assertThat(page.groups().get(0).inputFiles()).isGreaterThanOrEqualTo(2);
            var issued = issuer.issue(page, worker == null ? Endpoint.local() : worker.endpoint());
            assertThatThrownBy(() -> planner.stage(issued.page().attempts().get(0), () -> {}))
                    .hasMessageContaining("independently issued Worker");
            var expected = CompactionStageCodec.decodeTask(issued.request());
            var request = issued.request();
            var originalDeployment = recorded.admission().declaration();
            var resources = new PaimonWorkerCompactionResources(originalDeployment,
                    recorded.admission().key().tenant(), originalDeployment.properties(), authority::openIssuedStage, drafts,
                    16_000_000, 128_000_000L, ignored -> stores.get());
            assertThat(resources.supports(request, expected)).isTrue();
            var originalStage = authority.openIssuedStage(request);
            assertThat(originalStage.originalMembers(0, 1))
                    .containsExactlyElementsOf(authority.originalMembers(recorded, 0, 1));
            assertThatThrownBy(() -> originalStage.originalMembers(0,
                    PaimonCompactionAuthority.MAX_ORIGINAL_MEMBERS_PER_PAGE + 1))
                    .isInstanceOf(IllegalArgumentException.class);

            CompactionStage.Receipt receipt;
            byte[] compactDrain;
            TaskReport report;
            try (var backend = worker == null ? new WorkerCompactionTaskBackend(resources, 1, 1) : null) {
                long handle;
                if (worker == null) {
                    handle = backend.create(request);
                    backend.start(handle);
                    assertThat(backend.awaitFinished(handle, LOCAL_STAGE_WAIT_MILLIS)).isTrue();
                    report = TaskReport.parseFrom(backend.getTaskStatus(handle));
                } else {
                    handle = -1;
                    report = worker.stage(request);
                }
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
                compactDrain = worker == null ? backend.release(handle).orElseThrow() : worker.drain(request);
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
            assertThatThrownBy(() -> originalStage.originalMembers(0, 1))
                    .as("settling the original Worker must fence even a retained source membership read")
                    .isInstanceOf(RuntimeException.class);
            var completed = authority.completedStages(recorded);
            var recovered = completed.page(page);
            assertThat(recovered.receipts()).containsExactly(receipt);
            var outputs = completed.outputs(expected.attempt(), receipt);
            assertThat(outputs).isNotEmpty();
            assertThat(outputs.stream().mapToLong(row -> row.receipt().revision().sizeBytes()).sum())
                    .isEqualTo(receipt.outputBytes());
            var settlements = (CompactionMaintenance.SettlementSource) visitor -> visitor.accept(
                    new CompactionMaintenance.Settlement(page, List.of(receipt)));
            assertThatThrownBy(() -> planner.publish(plan, ignored -> {}, () -> {}))
                    .hasMessageContaining("incomplete or has no physical rewrite");
            assertThat(authority.published(recorded)).isEmpty();
            CompactionMaintenance.Publication publication;
            if (worker == null) {
                publication = planner.publish(plan, settlements, () -> {});
                acknowledgement.requireAllRepliesLost();
                assertThat(publication.alreadyPublished()).isFalse();
            } else {
                assertThatThrownBy(() -> planner.publish(plan, settlements, () -> {}))
                        .isInstanceOf(RuntimeException.class);
                acknowledgement.requireInterruptedAfterRetention();
                assertThat(authority.published(recorded)).isEmpty();
                int beforeRecovery = coordinatorOpens.get();
                recoverPrepared(db, recorded, execution, maintenanceLease);
                assertThat(coordinatorOpens).hasValue(beforeRecovery);
                publication = planner.publish(plan, settlements, () -> {});
                assertThat(publication.alreadyPublished()).isTrue();
            }
            assertThat(publication.inputFilesReplaced()).isEqualTo(page.groups().get(0).inputFiles());
            assertThat(publication.outputFilesPublished()).isEqualTo(receipt.outputFiles());
            var reopenedTerminal = new JdbcTableControlMaintenanceStore(db)
                    .findRun(admitted.run().runId()).orElseThrow();
            assertThat(CompactionPublicationMetrics.fromDetails(reopenedTerminal.details()))
                    .contains(CompactionPublicationMetrics.acknowledged(publication));
            int beforeReplay = coordinatorOpens.get();
            assertThat(planner.publish(plan, settlements, () -> {})).isEqualTo(
                    new CompactionMaintenance.Publication(publication.inputFilesReplaced(),
                            publication.outputFilesPublished(), true));
            assertThat(coordinatorOpens).hasValue(beforeReplay);
            return authority.published(recorded).orElseThrow();
        } finally {
            connector.shutdown();
        }
    }

    /** Actual independently issued Worker proof is retained before a different real Coordinator claims recovery. */
    private static void recoverPrepared(DataSource db, PaimonCompactionAuthority.Recorded recorded,
            ExecutionAnchor originalExecution, LeaseEntry originalMaintenance) throws SQLException {
        var admitted = recorded.admission();
        var anchors = new JdbcExecutionAnchorStore(db);
        var leases = new JdbcDistributedLease(db);
        var duration = Duration.ofMinutes(5);
        assertThat(anchors.yield(originalExecution)).isTrue();
        var claim = new JdbcExecutionAnchorStore(db).claimExpired("successor", UUID.randomUUID().toString(),
                duration, 256).stream().filter(a -> a.executionId().equals(originalExecution.executionId()))
                .findFirst().orElseThrow();
        assertThat(leases.release(originalMaintenance.leaseKey(), originalMaintenance.holderId(),
                originalMaintenance.epoch())).isTrue();
        var successor = leases.tryAcquire(originalMaintenance.leaseKey(),
                "recovery:" + admitted.run().runId(), duration).orElseThrow();
        try {
            var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority(
                    db, admitted.publication().root().deployment());
            var grant = new PaimonCompactionAuthority.PublicationRecoveryGrant(claim, successor.holderId(),
                    successor.epoch());
            var accepted = authority.recoverPreparedPublication(admitted.key(), admitted.principal(),
                    admitted.run(), grant, new PaimonSdkCatalogFormat()).orElseThrow();
            assertThat(authority.published(recorded)).contains(accepted);
            assertThat(authority.recoverPreparedPublication(admitted.key(), admitted.principal(),
                    admitted.run(), grant, new PaimonSdkCatalogFormat())).contains(accepted);
            var retirement = new org.pangrova.persistence.catalog.postgresql.source
                    .JdbcPaimonCompactionRecoveryRetirement(db);
            assertThat(retirement.confirm(claim)).isTrue();
            assertThat(anchors.releaseDrainedQuery(claim, false)).isTrue();
            assertThat(anchors.isQueryRetired(claim.executionId())).isTrue();
            try (var c = db.getConnection(); var query = c.prepareStatement("""
                    SELECT (SELECT count(*) FROM task_state_journal WHERE query_id=?) AS journal_events,
                           (SELECT count(*) FROM compaction_group_worker_issuances
                             WHERE run_id=? AND drained_at IS NOT NULL) AS retained_drains
                    """)) {
                query.setString(1, claim.executionId());
                query.setObject(2, admitted.run().runId());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong("journal_events")).isZero();
                    assertThat(rows.getLong("retained_drains")).isPositive();
                }
            }
            assertThat(authority.published(recorded)).contains(accepted);
        } finally {
            leases.release(successor.leaseKey(), successor.holderId(), successor.epoch());
        }
    }

    record NoRewrite(PaimonCompactionAuthority.Recorded recorded, CompactionPlanPage page) {}

    static NoRewrite executeNoRewrite(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Admission admitted, Supplier<ObjectStoreAccessorProvider> stores,
            Path drafts) throws Exception {
        var root = admitted.publication().root();
        var config = new HashMap<>(admitted.declaration().properties());
        config.put("temp-dir", drafts.toString());
        var openings = new java.util.concurrent.atomic.AtomicInteger();
        var connector = coordinator(db, admitted, config, () -> {
            openings.incrementAndGet();
            return stores.get();
        });
        try {
            var session = new org.pangrova.worker.connector.session.TaskConnectorSession(root.tenant(),
                    admitted.principal(), Set.of(), org.pangrova.protocol.v2.TaskAttemptId.newBuilder()
                            .setTaskId("compact-no-rewrite").setQueryOrJobId(admitted.run().runId().toString()).build(),
                    root.deployment().catalog(), Map.of());
            var metadata = connector.getMetadata(session);
            var table = metadata.getTableHandle(session, admitted.key().table());
            var planner = metadata.compactionMaintenance(session, table, admitted.run()).orElseThrow();
            var plan = planner.plan(admitted.run(), metadata.getTableIdentity(session, table).orElseThrow(),
                    new CompactionPlan.Budget(1, 65_536, 16, 16_000_000,
                            16_000_000_000L, 8, 16_000_000), () -> {});
            var page = planner.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).isEmpty();
            assertThat(page.next()).isEmpty();
            var original = authority.reopenRecorded(admitted.key(), admitted.principal(), admitted.run());
            assertThat(authority.noRewriteCompleted(original, page)).isFalse();
            var pages = new JdbcCompactionPageAuthority(db);
            var issued = pages.issue(page).issued();
            assertThat(issued.attempts()).isEmpty();
            assertThat(pages.settleAfterDrains(issued, List.of()).settled()).contains(List.of());
            planner.completeNoRewrite(plan, page, () -> {});
            assertThat(authority.noRewriteCompleted(original, page)).isTrue();
            assertThat(authority.published(original)).isEmpty();
            int beforeReplay = openings.get();
            planner.completeNoRewrite(plan, page, () -> {});
            assertThat(openings).hasValue(beforeReplay);
            return new NoRewrite(original, page);
        } finally {
            connector.shutdown();
        }
    }

    private static Connector coordinator(DataSource db, PaimonCompactionAuthority.Admission admitted,
            Map<String, String> config, Supplier<ObjectStoreAccessorProvider> stores) {
        var models = new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority(
                new org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader());
        var tableAuthority = new org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority(
                new org.pangrova.metadata.security.MetadataTableControlPolicyProjections());
        var host = new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(db,
                admitted.publication().root().deployment(), ignored -> {
                    throw new AssertionError("Coordinator metadata cannot dispatch ordinary writes");
                }, new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                models, tableAuthority);
        return new PaimonConnectorFactory(ignored -> stores.get()).create(
                admitted.publication().root().deployment().catalog(), config, new ConnectorContext() {
                    @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                        return Optional.empty();
                    }
                    @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                        return Optional.of(host);
                    }
                });
    }
}
