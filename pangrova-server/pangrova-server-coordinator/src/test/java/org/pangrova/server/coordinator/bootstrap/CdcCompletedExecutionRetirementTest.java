package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.streaming.CdcWriteCommitCoordinator;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual PostgreSQL completion and receipt lifecycle, not a connector or Worker execution qualification. */
final class CdcCompletedExecutionRetirementTest extends ContainerTestBase {
    private static final TopicPartitionOffset PARTITION = new TopicPartitionOffset("orders", 0);

    @Test
    void locallyCommittedBatchRetiresItsExactGrantAndRetainsItsCheckpoint() throws Exception {
        verifyLocal(SharedPostgresContainer.migratedDataSource("cdc_completed_local"));
    }

    @Test
    void committedBatchUsesTheJournalRetirementTransaction() throws Exception {
        verifyWorker(SharedPostgresContainer.migratedDataSource("cdc_completed_worker"));
    }

    @Test
    void retainedCommitBeforeAcknowledgementCompletesTheExistingNoWorkStep() throws Exception {
        verifyRecoveredNoWork(SharedPostgresContainer.migratedDataSource("cdc_recovered_no_work"));
    }

    @Test
    void generatedDeclarationKeepsTheOriginalDeferredWorkAfterWorkerRetirement() throws Exception {
        verifyGeneratedWorker(SharedPostgresContainer.migratedDataSource("cdc_generated_worker"));
    }

    static void verifyLocal(DataSource db) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var authority = new CoordinatorExecutionAuthority(anchors, "local-cdc", UUID.randomUUID().toString(),
                Duration.ofMinutes(1))) {
            var committed = commit(db, authority.acquireNew(executionId()).orElseThrow(), false, false);
            expectCommittedBeforeRetirement(db, committed);
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(journal.isDeferredWorkAcknowledged(committed.fingerprint())).isTrue();
            JournaledCdcRuntime.retireLocalCompletion(committed.anchor(), authority);
            expectRetired(db, committed);
            // Local anchor release remains independent of the existing redo retention lifecycle.
            assertThat(journal.getEntry(committed.anchor().executionId())).isPresent();
            assertThat(journal.isDeferredWorkAcknowledged(committed.fingerprint())).isTrue();
            // Reopening the already-retired exact lifecycle reads its durable completion, not another publication.
            JournaledCdcRuntime.retireLocalCompletion(committed.anchor(), authority);
            expectRetired(db, committed);
        }
    }

    static void verifyRecoveredNoWork(DataSource db) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var authority = new CoordinatorExecutionAuthority(anchors, "local-cdc-recovered",
                UUID.randomUUID().toString(), Duration.ofMinutes(1))) {
            var committed = commit(db, authority.acquireNew(executionId()).orElseThrow(), false, true);
            expectCommittedBeforeRetirement(db, committed);
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(journal.isDeferredWorkAcknowledged(committed.fingerprint())).isTrue();
            JournaledCdcRuntime.retireLocalCompletion(committed.anchor(), authority);
            expectRetired(db, committed);
        }
    }

    static void verifyWorker(DataSource db) throws Exception {
        verifyWorker(db, false);
    }

    static void verifyGeneratedWorker(DataSource db) throws Exception {
        verifyWorker(db, true);
    }

    private static void verifyWorker(DataSource db, boolean generated) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        String owner = "worker-cdc-" + UUID.randomUUID();
        try (var authority = new CoordinatorExecutionAuthority(anchors, owner, UUID.randomUUID().toString(),
                    Duration.ofMinutes(1));
                var ha = new HighAvailabilityCoordinationService(new JdbcDistributedLease(db), anchors);
                var stateJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null,
                        50, 20, 24, 100))) {
            ha.bindExecutionAuthority(authority);
            ha.start(owner);
            String id = executionId();
            assertThat(ha.acquireQueryOwnership(id, owner)).isTrue();
            var committed = commit(db, ha.requireExecutionAnchor(id), generated, false);
            expectCommittedBeforeRetirement(db, committed);
            // A fixture task history, not a physical Worker proof. The database must remove it
            // through the same fenced transaction as the completed grant and acknowledged redo.
            stateJournal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(
                    System.currentTimeMillis(), null), id, id + "-fixture-task", null, "FINISHED", 0, 1));
            assertThat(taskCount(db, id)).isEqualTo(1);
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(journal.isDeferredWorkAcknowledged(committed.fingerprint())).isEqualTo(!generated);
            JournaledCdcRuntime.retireWorkerCompletion(committed.anchor(), ha,
                    stateJournal.durableRetirement().orElseThrow());
            expectRetired(db, committed);
            assertThat(taskCount(db, id)).isZero();
            if (generated) {
                assertThat(journal.getEntry(id)).isPresent();
                assertThat(journal.isDeferredWorkAcknowledged(committed.fingerprint())).isFalse();
            } else {
                assertThat(journal.getEntry(id)).isEmpty();
            }
            JournaledCdcRuntime.retireWorkerCompletion(committed.anchor(), ha,
                    stateJournal.durableRetirement().orElseThrow());
            expectRetired(db, committed);
        }
    }

    private static String executionId() {
        return "cdc-retirement-" + UUID.randomUUID();
    }

    private static Committed commit(DataSource db, ExecutionAnchor anchor, boolean generated,
            boolean beforeAcknowledgement) {
        var stream = new StreamState("retirement-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "fixture.schema.table", "kafka", Map.of("topic", "orders"),
                "debezium-json", Map.of(), "creator", "owner", 1L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
        assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
        assertThat(CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, stream,
                new PartitionExtent("orders", 0, 0, 4))).isEqualTo(Map.of(PARTITION, 0L));
        var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(),
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4)), Optional.empty(),
                Optional.empty(), Optional.of(CoordinatorWriteReceiptFixtures.fixtureSource(stream)));
        var authorization = generated ? generatedReceipt() : CoordinatorWriteReceiptFixtures.receipt();
        byte[] output = {42};
        var fragments = List.of(new byte[]{1});
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(anchor.executionId(),
                stream.tenantId(), "fixture", "schema.table", "INSERT", 1L, output, stream.creatorIdentity(),
                authorization, null, source), fragments);
        var entry = new WriteCommitEntry(anchor.executionId(), "fixture", "schema.table", WriteCommitState.PENDING,
                System.currentTimeMillis(), fragments, "INSERT", fingerprint, stream.tenantId(),
                stream.creatorIdentity(), authorization, 1L, output, fingerprint, anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken(), null, null, source);
        var journal = new JdbcWriteCommitJournal(db);
        var offsets = new JdbcStreamOffsetStore(db);
        // Isolate journal completion from connector execution, using the ordinary publication callback contract.
        var publications = new AtomicInteger();
        if (beforeAcknowledgement) {
            journal.recordIntent(entry);
            assertThat(journal.recordTerminalOutcome(entry, anchor.fencingToken(), WriteCommitState.COMMITTED)).isTrue();
            assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isFalse();
            var checkpoint = journal.findCdcCheckpoint(stream.tenantId(), stream.streamName(), stream.checkpointId())
                    .orElseThrow();
            CdcWriteCommitCoordinator.reconcileNoDeferredWork(journal, checkpoint);
            assertThat(offsets.acknowledgeCommitted(stream, fingerprint)).isEqualTo(Map.of(PARTITION, 4L));
        } else {
            new CdcWriteCommitCoordinator(journal, ignored -> publications.incrementAndGet(),
                    (actual, committed) -> assertThat(offsets.acknowledgeCommitted(stream, committed))
                            .isEqualTo(Map.of(PARTITION, 4L))).commit(entry);
            assertThat(publications.get()).isEqualTo(1);
        }
        return new Committed(anchor, stream, fingerprint);
    }

    /** Canonical fixture declaration only, not proof that a generated job ran. */
    private static WriteAuthorizationReceipt generatedReceipt() {
        var table = new QualifiedTableName("fixture", "schema", "table");
        var declaration = new WriteDeclarationSnapshot(table, "0".repeat(64), "0".repeat(64), true);
        var permissions = List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(table, Set.of("source"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty()));
        var model = new DeferredAuthorizationScope.ModelSnapshot("fixture-model", "fixture-incarnation", 1,
                "fixture-deployment", "0".repeat(64));
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of(model)))));
    }

    private static void expectCommittedBeforeRetirement(DataSource db, Committed committed) throws Exception {
        assertThat(new JdbcExecutionAnchorStore(db).isQueryRetired(committed.anchor().executionId())).isFalse();
        assertThat(new JdbcWriteCommitJournal(db).getEntry(committed.anchor().executionId()))
                .get().extracting(WriteCommitEntry::state).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(new JdbcStreamOffsetStore(db).loadOffsets(committed.stream().streamName()))
                .isEqualTo(Map.of(PARTITION, 4L));
    }

    private static void expectRetired(DataSource db, Committed committed) throws Exception {
        assertThat(new JdbcExecutionAnchorStore(db).isQueryRetired(committed.anchor().executionId())).isTrue();
        var checkpoint = new JdbcWriteCommitJournal(db).findCdcCheckpoint(committed.stream().tenantId(),
                committed.stream().streamName(), committed.stream().checkpointId()).orElseThrow();
        assertThat(checkpoint.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(checkpoint.commitFingerprint()).isEqualTo(committed.fingerprint());
        assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(committed.stream(), committed.fingerprint()))
                .isEqualTo(Map.of(PARTITION, 4L));
    }

    private static long taskCount(DataSource db, String executionId) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT count(*) FROM task_state_journal WHERE query_id=?")) {
            statement.setString(1, executionId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private record Committed(ExecutionAnchor anchor, StreamState stream, String fingerprint) {}
}
