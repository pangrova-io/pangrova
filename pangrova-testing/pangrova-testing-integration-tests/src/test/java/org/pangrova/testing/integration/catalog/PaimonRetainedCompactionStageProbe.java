package org.pangrova.testing.integration.catalog;

import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordinator.query.statement.CompactionPageExecution;
import org.pangrova.coordinator.query.statement.CompactionPlanPreparation;
import org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionRecoveryRetirement;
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
import org.pangrova.persistence.workflow.api.maintenance.PaimonCompactionRecoveryRetirement;
import org.pangrova.persistence.workflow.api.maintenance.enums.PaimonCompactionPreparationPhase;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.connector.paimon.PaimonWorkerCompactionResources;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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

    enum Completion { PUBLISH, ABANDON_BEFORE_METADATA, ABANDON_WITH_REPLACEMENT }

    static Optional<PaimonRetainedPublication> execute(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Path drafts, PaimonIndependentCompactionWorker worker,
            CompactionPlan.Budget budget, ExecutionAnchor execution, LeaseEntry maintenanceLease,
            Completion completion, Issuer issuer) throws Exception {
        var admitted = recorded.admission();
        var root = admitted.publication().root();
        assertThat(location.revisionScopeSha256()).isEqualTo(root.scope().namespaceId());
        var config = new HashMap<>(admitted.declaration().properties());
        config.put("temp-dir", drafts.toString());
        var coordinatorOpens = new AtomicInteger();
        var acknowledgement = new PaimonCommitAcknowledgementFixture(db, worker != null);
        var connector = coordinator(acknowledgement.source(), admitted, config, () -> {
            coordinatorOpens.incrementAndGet();
            return stores.get();
        });
        try {
            var stageAuthority = worker == null
                    ? new JdbcPaimonCompactionAuthority(acknowledgement.source(), root.deployment()) : authority;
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
            var planner = CompactionMaintenanceProvider.resolve(metadata, session, tableHandle, admitted.run())
                    .orElseThrow();
            var plan = planner.plan(admitted.run(), metadata.getTableIdentity(session, tableHandle).orElseThrow(),
                    budget, () -> {});
            var staged = new ArrayList<SettledStage>();
            var cursor = CompactionPlanPage.Cursor.start(plan);
            prepareOriginalPrefix(db, planner, plan, coordinatorOpens);
            while (true) {
                var page = issuePreparedPage(db, planner, plan, cursor, coordinatorOpens);
                if (worker != null && staged.size() == 1) {
                    verifyOutstandingPageReplay(db, planner, staged.get(0).settlement(), page);
                }
                staged.add(stagePage(db, stageAuthority, recorded, planner, page, stores, drafts, worker, issuer));
                assertThat(authority.published(recorded)).isEmpty();
                if (page.next().isEmpty()) break;
                cursor = page.next().orElseThrow();
            }
            if (worker == null) acknowledgement.requireStageSealReplyLost(staged.size());
            requireAllPreparedPagesConsumed(db, plan);
            var completed = authority.completedStages(recorded);
            long expectedInput = 0;
            long expectedInputBytes = 0;
            long expectedOutput = 0;
            int expectedObjectAcknowledgements = 0;
            for (var stage : staged) {
                var settlement = stage.settlement();
                var receipt = settlement.receipts().get(0);
                var recovered = completed.page(settlement.page());
                assertThat(recovered.receipts()).containsExactly(receipt);
                var outputs = completed.outputs(stage.attempt(), receipt);
                assertThat(outputs).isNotEmpty();
                expectedObjectAcknowledgements = Math.addExact(expectedObjectAcknowledgements, outputs.size());
                assertThat(outputs.stream().mapToLong(row -> row.receipt().revision().sizeBytes()).sum())
                        .isEqualTo(receipt.outputBytes());
                expectedInput += settlement.page().groups().get(0).inputFiles();
                expectedInputBytes += settlement.page().groups().get(0).inputBytes();
                expectedOutput += receipt.outputFiles();
            }
            if (worker == null) acknowledgement.requireStageObjectReplyLost(expectedObjectAcknowledgements);
            // This complete SDK fixture compacts every original data file. The
            // durable original membership includes aligned physical index files,
            // not just the SDK's primary data descriptors.
            assertThat(expectedInputBytes).isEqualTo(originalDataBytes(authority, recorded));
            var settlements = (CompactionMaintenance.SettlementSource) visitor ->
                    staged.forEach(stage -> visitor.accept(stage.settlement()));
            assertThatThrownBy(() -> planner.publish(plan, ignored -> {}, () -> {}))
                    .hasMessageContaining("incomplete or has no physical rewrite");
            assertThat(authority.published(recorded)).isEmpty();
            if (completion != Completion.PUBLISH) {
                assertThat(worker).isNotNull();
                retireUnsubmittedPreparation(db, authority, recorded, execution, maintenanceLease,
                        completion == Completion.ABANDON_WITH_REPLACEMENT);
                return Optional.empty();
            }
            CompactionMaintenance.Publication publication;
            if (worker == null) {
                publication = planner.publish(plan, settlements, () -> {});
                acknowledgement.requireAllRepliesLost();
                assertThat(publication.alreadyPublished()).isFalse();
            } else {
                assertThatThrownBy(() -> planner.publish(plan, settlements, () -> {}))
                        .isInstanceOf(RuntimeException.class)
                        .hasRootCauseMessage("Controlled interruption before original publication commit");
                acknowledgement.requireInterruptedAfterRetention();
                assertThat(authority.published(recorded)).isEmpty();
                int beforeRecovery = coordinatorOpens.get();
                recoverPrepared(db, recorded, execution, maintenanceLease, staged.get(0).catalog(),
                        drafts.resolveSibling("successor"));
                assertThat(coordinatorOpens).hasValue(beforeRecovery);
                publication = planner.publish(plan, settlements, () -> {});
                assertThat(publication.alreadyPublished()).isTrue();
            }
            assertThat(publication.inputFilesReplaced()).isEqualTo(expectedInput);
            assertThat(publication.outputFilesPublished()).isEqualTo(expectedOutput);
            var reopenedTerminal = new JdbcTableControlMaintenanceStore(db)
                    .findRun(admitted.run().runId()).orElseThrow();
            assertThat(CompactionPublicationMetrics.fromDetails(reopenedTerminal.details()))
                    .contains(CompactionPublicationMetrics.acknowledged(publication));
            int beforeReplay = coordinatorOpens.get();
            assertThat(planner.publish(plan, settlements, () -> {})).isEqualTo(
                    new CompactionMaintenance.Publication(publication.inputFilesReplaced(),
                            publication.outputFilesPublished(), true));
            assertThat(coordinatorOpens).hasValue(beforeReplay);
            return Optional.of(authority.published(recorded).orElseThrow());
        } finally {
            connector.shutdown();
        }
    }

    private record SettledStage(CompactionMaintenance.Settlement settlement,
            CompactionStage.Attempt attempt, CatalogExecutionBinding catalog) {}

    private static CompactionPlanPage issuePreparedPage(DataSource db, CompactionMaintenance planner,
            CompactionPlan plan, CompactionPlanPage.Cursor cursor, AtomicInteger coordinatorOpens) {
        var pages = new JdbcCompactionPageAuthority(db);
        boolean sealed = pages.planPreparation(plan).orElseThrow().sealed();
        int beforePlanning = coordinatorOpens.get();
        // A pending scheduler visit has no Worker result yet. The existing
        // fixture issues and drains the real original Worker next.
        var pending = CompactionPageExecution.withDeferredStages(planner, pages,
                (issued, checkpoint) -> Optional.empty());
        assertThat(pending.advanceAvailable(cursor, () -> {})).isEmpty();
        assertThat(coordinatorOpens).hasValue(beforePlanning + (sealed ? 0 : 1));
        assertThat(pages.planPreparation(plan).orElseThrow().sealed()).isTrue();
        return pages.load(cursor).orElseThrow().issued().page();
    }

    private static void verifyOutstandingPageReplay(DataSource db, CompactionMaintenance planner,
            CompactionMaintenance.Settlement first, CompactionPlanPage outstanding) {
        var reopened = new JdbcCompactionPageAuthority(db);
        var original = reopened.load(outstanding.cursor()).orElseThrow();
        assertThat(original.settled()).isEmpty();
        var observed = new ArrayList<CompactionPageAuthority.State>();
        var requested = new ArrayList<CompactionPageAuthority.Issued>();
        var replacement = CompactionPageExecution.withDeferredStages(planner, reopened, (issued, checkpoint) -> {
            checkpoint.run();
            requested.add(issued);
            return Optional.empty();
        });
        var progress = replacement.advanceAvailableBatch(first.page().cursor(), 3, Duration.ofSeconds(30),
                () -> {}, observed::add);

        assertThat(progress.completedPages()).isEqualTo(1);
        assertThat(progress.pending()).isTrue();
        assertThat(progress.next()).contains(outstanding.cursor());
        assertThat(observed).containsExactly(reopened.load(first.page().cursor()).orElseThrow());
        assertThat(observed.get(0).settled()).contains(first.receipts());
        assertThat(requested).containsExactly(original.issued());
        assertThat(reopened.load(outstanding.cursor())).contains(original);
        outstanding.next().ifPresent(next -> assertThat(reopened.load(next)).isEmpty());
    }

    private static void prepareOriginalPrefix(DataSource db, CompactionMaintenance planner, CompactionPlan plan,
            AtomicInteger coordinatorOpens) throws Exception {
        var authority = new JdbcCompactionPageAuthority(db);
        var cursor = CompactionPlanPage.Cursor.start(plan);
        int before = coordinatorOpens.get();
        try (var first = new CompactionPlanPreparation(plan, planner, authority)) {
            assertThat(first.prepareVisit(cursor, 1, Duration.ofSeconds(30), () -> {})).isTrue();
            assertThat(preparedRows(db, plan)).isEqualTo(1);
            assertThat(coordinatorOpens).hasValue(before + 1);
        }
        assertThat(authority.load(cursor)).isEmpty();
        var reopened = new JdbcCompactionPageAuthority(db);
        var original = reopened.planPreparation(plan).orElseThrow();
        boolean needsMore = !original.sealed();
        // Restart with a new run-local cursor: replay the previous exact page,
        // then one new metadata page per quantum. Never issue before the seal.
        try (var resumed = new CompactionPlanPreparation(plan, planner, reopened)) {
            long previous = preparedRows(db, plan);
            while (resumed.prepareVisit(cursor, 1, Duration.ofSeconds(30), () -> {})) {
                long rows = preparedRows(db, plan);
                assertThat(rows).isBetween(previous, previous + 1);
                previous = rows;
                assertThat(reopened.load(cursor)).isEmpty();
            }
        }
        assertThat(coordinatorOpens).hasValue(before + (needsMore ? 2 : 1));
        assertThat(original.sealed()).isTrue();
        assertThat(reopened.load(cursor)).isEmpty();
    }

    private static long preparedRows(DataSource db, CompactionPlan plan) throws Exception {
        try (var conn = db.getConnection(); var query = conn.prepareStatement("""
                SELECT count(*) FROM compaction_prepared_plan_pages WHERE run_id=?
                """)) {
            query.setObject(1, plan.run().runId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private static void requireAllPreparedPagesConsumed(DataSource db, CompactionPlan plan) throws Exception {
        var authority = new JdbcCompactionPageAuthority(db);
        assertThat(authority.planPreparation(plan).orElseThrow().sealed()).isTrue();
        assertThat(preparedRows(db, plan)).isZero();
    }

    private static long originalDataBytes(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded) {
        long bytes = 0;
        long position = 0;
        while (position < recorded.admission().publication().memberCount()) {
            var members = authority.originalMembers(recorded, position,
                    PaimonCompactionAuthority.MAX_ORIGINAL_MEMBERS_PER_PAGE);
            assertThat(members).isNotEmpty();
            for (var member : members) {
                if (member.uri().endsWith(".parquet")
                        || member.uri().endsWith(org.apache.paimon.io.DataFilePathFactory.INDEX_PATH_SUFFIX)) {
                    bytes = Math.addExact(bytes, member.bytes());
                }
            }
            position += members.size();
        }
        return bytes;
    }

    private static SettledStage stagePage(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, CompactionMaintenance planner,
            CompactionPlanPage page, Supplier<ObjectStoreAccessorProvider> stores, Path drafts,
            PaimonIndependentCompactionWorker worker, Issuer issuer) throws Exception {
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
                WorkerOptions.COMPACTION_STAGE_FILE_LIMIT.defaultValue(),
                WorkerOptions.COMPACTION_STAGE_SPOOL_LIMIT.defaultValue(), ignored -> stores.get());
        assertThat(resources.supports(request, expected)).isTrue();
        var originalStage = authority.openIssuedStage(request);
        var firstMember = authority.originalMembers(recorded, 0, 1).get(0);
        assertThat(originalStage.originalMembers(0, 1)).containsExactly(firstMember);
        assertThat(originalStage.originalMember(firstMember.uri())).contains(firstMember);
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
            assertThatThrownBy(() -> authority.openIssuedStage(request).beginStage())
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
        assertThatThrownBy(() -> originalStage.originalMember(firstMember.uri()))
                .as("settling the Worker fences the same exact URI route")
                .isInstanceOf(RuntimeException.class);
        return new SettledStage(new CompactionMaintenance.Settlement(page, List.of(receipt)),
                expected.attempt(), expected.catalog());
    }

    private static void retireUnsubmittedPreparation(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ExecutionAnchor original, LeaseEntry originalLease,
            boolean replace) {
        var run = recorded.admission().run();
        PaimonCompactionRecoveryRetirement retention = new JdbcPaimonCompactionRecoveryRetirement(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        var leases = new JdbcDistributedLease(db);
        var history = new JdbcTableControlMaintenanceStore(db);
        var ttl = Duration.ofMinutes(2);
        var preparation = authority.prepare(recorded, new PaimonSdkCatalogFormat());
        assertThat(preparation.restore()).isEmpty();
        preparation.begin();
        assertThat(retention.observePreparation(run.runId()))
                .isEqualTo(PaimonCompactionPreparationPhase.ABANDONED_START);
        assertThat(anchors.yield(original)).isTrue();
        assertThat(leases.release(originalLease.leaseKey(), originalLease.holderId(), originalLease.epoch())).isTrue();
        var first = anchors.claimExpired("successor", "successor-boot", ttl, 256).stream()
                .filter(claim -> claim.executionId().equals(original.executionId())).findFirst().orElseThrow();
        assertThat(anchors.releaseDrainedQuery(first, false)).isFalse();
        confirmAbandoned(retention, leases, first, originalLease.leaseKey(), ttl);
        var terminal = history.findRun(run.runId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(terminal.details()).containsEntry("compaction_recovery", "RETIRED_BEFORE_METADATA_SUBMISSION");
        var releasing = first;
        if (replace) {
            assertThat(anchors.yield(first)).isTrue();
            releasing = new JdbcExecutionAnchorStore(db).claimExpired("replacement", "replacement-boot", ttl, 256)
                    .stream().filter(claim -> claim.executionId().equals(original.executionId()))
                    .findFirst().orElseThrow();
            assertThat(anchors.releaseDrainedQuery(first, false)).isFalse();
            assertThat(anchors.releaseDrainedQuery(releasing, false)).isFalse();
            confirmAbandoned(retention, leases, releasing, originalLease.leaseKey(), ttl);
            assertThat(history.findRun(run.runId())).contains(terminal);
        }
        // The confirmed execution can release after the table lease is already gone.
        assertThat(anchors.releaseDrainedQuery(releasing, false)).isTrue();
        assertThat(anchors.isQueryRetired(original.executionId())).isTrue();
        assertThat(authority.published(recorded)).isEmpty();
    }

    private static void confirmAbandoned(PaimonCompactionRecoveryRetirement retirement, JdbcDistributedLease leases,
            ExecutionAnchor claim, String key, Duration ttl) {
        var lease = leases.tryAcquire(key, claim.ownerId() + ":proof", ttl).orElseThrow();
        try {
            assertThat(retirement.confirmAbandonedPreparation(claim, lease.holderId(), lease.epoch())).isTrue();
        } finally {
            assertThat(leases.release(key, lease.holderId(), lease.epoch())).isTrue();
        }
    }

    /** Actual independently issued Worker proof is retained before a different real Coordinator claims recovery. */
    private static void recoverPrepared(DataSource db, PaimonCompactionAuthority.Recorded recorded,
            ExecutionAnchor originalExecution, LeaseEntry originalMaintenance, CatalogExecutionBinding binding,
            Path successorDirectory) throws Exception {
        var admitted = recorded.admission();
        var anchors = new JdbcExecutionAnchorStore(db);
        var leases = new JdbcDistributedLease(db);
        assertThat(anchors.yield(originalExecution)).isTrue();
        assertThat(leases.release(originalMaintenance.leaseKey(), originalMaintenance.holderId(),
                originalMaintenance.epoch())).isTrue();
        PaimonPreparedRecoveryProcess.recover(db, successorDirectory, admitted.run().runId(),
                binding, admitted.key().tenant());
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority(
                db, admitted.publication().root().deployment());
        var accepted = authority.published(recorded).orElseThrow();
        assertThat(anchors.isQueryRetired(originalExecution.executionId())).isTrue();
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT (SELECT count(*) FROM task_state_journal WHERE query_id=?) AS journal_events,
                       (SELECT count(*) FROM compaction_group_worker_issuances
                         WHERE run_id=? AND drained_at IS NOT NULL) AS retained_drains
                """)) {
            query.setString(1, originalExecution.executionId());
            query.setObject(2, admitted.run().runId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("journal_events")).isZero();
                assertThat(rows.getLong("retained_drains")).isPositive();
            }
        }
        assertThat(authority.published(recorded)).contains(accepted);
    }

    record NoRewrite(PaimonCompactionAuthority.Recorded recorded, CompactionPlanPage page) {}

    static NoRewrite executeNoRewrite(DataSource db, PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Admission admitted, Supplier<ObjectStoreAccessorProvider> stores,
            Path drafts) throws Exception {
        var root = admitted.publication().root();
        var config = new HashMap<>(admitted.declaration().properties());
        config.put("temp-dir", drafts.toString());
        var openings = new AtomicInteger();
        var lostReply = new NoRewriteCommitReplyLoss();
        var connector = coordinator(lostReply.dataSource(db), admitted, config, () -> {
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
            var planner = CompactionMaintenanceProvider.resolve(metadata, session, table, admitted.run()).orElseThrow();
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
            assertThat(lostReply.replies).hasValue(1);
            assertThat(lostReply.updates).hasValue(1);
            return new NoRewrite(original, page);
        } finally {
            connector.shutdown();
        }
    }

    /** Injects a lost client acknowledgement after PostgreSQL actually commits the original no-rewrite UPDATE. */
    private static final class NoRewriteCommitReplyLoss {
        private final AtomicInteger replies = new AtomicInteger();
        private final AtomicInteger updates = new AtomicInteger();

        DataSource dataSource(DataSource original) {
            return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class}, (ignored, method, arguments) -> {
                        Object result = invoke(original, method, arguments);
                        return result instanceof Connection connection ? track(connection) : result;
                    });
        }

        private Connection track(Connection connection) {
            var noRewrite = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (ignored, operation, arguments) -> {
                        Object result = invoke(connection, operation, arguments);
                        if (operation.getName().equals("prepareStatement") && arguments[0] instanceof String sql
                                && sql.stripLeading().startsWith("UPDATE table_control_maintenance_run r")
                                && sql.contains("'paimon_no_rewrite'")) {
                            updates.incrementAndGet();
                            noRewrite.set(true);
                        } else if (operation.getName().equals("commit") && noRewrite.get()
                                && replies.compareAndSet(0, 1)) {
                            throw new SQLException("Lost acknowledgement of the actual original no-rewrite COMMIT",
                                    "08006");
                        }
                        return result;
                    });
        }

        private static Object invoke(Object target, Method operation, Object[] arguments) throws Throwable {
            try {
                return operation.invoke(target, arguments);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    private static Connector coordinator(DataSource db, PaimonCompactionAuthority.Admission admitted,
            Map<String, String> config, Supplier<ObjectStoreAccessorProvider> stores) {
        var models = new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority();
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
