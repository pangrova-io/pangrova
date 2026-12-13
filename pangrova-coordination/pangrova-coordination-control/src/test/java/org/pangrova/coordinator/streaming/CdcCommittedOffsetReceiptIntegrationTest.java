package org.pangrova.coordinator.streaming;

// behaviour: streaming.cdc-offset-acknowledgement

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** PostgreSQL journal/offset contract only; the separate publication test uses actual Iceberg catalog writes. */
class CdcCommittedOffsetReceiptIntegrationTest extends ContainerTestBase {

    private static final TopicPartitionOffset FIRST = new TopicPartitionOffset("orders", 0);
    private static final TopicPartitionOffset SECOND = new TopicPartitionOffset("orders", 1);
    private static final TopicPartitionOffset OTHER = new TopicPartitionOffset("orders", 2);

    @Test
    void atomicExactReceiptAndConcurrentRecovery() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource db) throws Exception {
        // Storage contract covers a multi-topic source identity, not the single-topic Kafka route.
        var stream = stream().toBuilder().sourceProvider("local_multi_topic_fixture")
                .sourceProperties(Map.of("topics", "orders,shipments")).build();
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var journal = new JdbcWriteCommitJournal(db);
        assertThat(states.createState(stream)).isTrue();
        var otherTopic = new TopicPartitionOffset("shipments", 0);
        var baseline = Map.of(FIRST, 0L, SECOND, 0L, otherTopic, 0L);
        assertThat(CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, stream,
                new PartitionExtent("orders", 0, 0, 9), new PartitionExtent("orders", 1, 0, 6),
                new PartitionExtent("shipments", 0, 0, 10))).isEqualTo(baseline);
        var predecessor = CoordinatorWriteReceiptFixtures.committedCdc(db, stream,
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 1, 0, 3),
                        new CdcSourceCommitIdentity.OffsetRange("shipments", 0, 0, 9)));
        var intent = intent(stream, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 3, 6)));
        journal.recordIntent(intent);
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                .hasMessageContaining("No exact committed CDC receipt");
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(baseline);

        journal.markCommitted(intent.queryId());
        // The first interval can advance but the second has a gap; neither is persisted.
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                .hasMessageContaining("has a gap");
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(baseline);

        // Recover genuinely committed predecessor progress through the same authority.
        assertThat(offsets.acknowledgeCommitted(stream, predecessor))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 0L, SECOND, 3L, otherTopic, 9L));
        var expected = Map.of(FIRST, 4L, SECOND, 6L, otherTopic, 9L);
        var ready = new CountDownLatch(2);
        var peers = Executors.newFixedThreadPool(2);
        try {
            var one = peers.submit(() -> acknowledgeTogether(db, stream, intent.commitFingerprint(), ready));
            var two = peers.submit(() -> acknowledgeTogether(db, stream, intent.commitFingerprint(), ready));
            assertThat(one.get(10, TimeUnit.SECONDS)).containsExactlyInAnyOrderEntriesOf(expected);
            assertThat(two.get(10, TimeUnit.SECONDS)).containsExactlyInAnyOrderEntriesOf(expected);
        } finally {
            peers.shutdownNow();
            assertThat(peers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(offsets.loadOffsets(stream.streamName())).containsExactlyInAnyOrderEntriesOf(expected);

        journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
        journal.purge(intent.queryId());
        assertThat(journal.getEntry(intent.queryId())).isEmpty();
        var replacement = stream.withReacquisition("replacement");
        states.saveStateIfEpoch(replacement, stream.epoch());
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                .isInstanceOf(StaleEpochException.class);
        assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, intent.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(expected);

        var newer = intent(replacement, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 4, 8)));
        journal.recordIntent(newer);
        journal.markCommitted(newer.queryId());
        var advanced = Map.of(FIRST, 8L, SECOND, 6L, otherTopic, 9L);
        assertThat(offsets.acknowledgeCommitted(replacement, newer.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(advanced);
        assertThat(offsets.acknowledgeCommitted(replacement, intent.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(advanced);

        var mixed = intent(replacement, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4),
                new CdcSourceCommitIdentity.OffsetRange("shipments", 0, 9, 10)));
        journal.recordIntent(mixed);
        journal.markCommitted(mixed.queryId());
        var mixedAdvance = Map.of(FIRST, 8L, SECOND, 6L, otherTopic, 10L);
        assertThat(offsets.acknowledgeCommitted(replacement, mixed.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(mixedAdvance);
        var aborted = intent(replacement, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 8, 9)));
        journal.recordIntent(aborted);
        journal.markAborted(aborted.queryId(), aborted.commitFingerprint());
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(replacement, aborted.commitFingerprint()))
                .hasMessageContaining("No exact committed CDC receipt");
        assertThat(offsets.loadOffsets(stream.streamName())).containsExactlyInAnyOrderEntriesOf(mixedAdvance);
    }

    @Test
    void newOwnerUsesActualAdvancementOrderAcrossCommittedReceiptReplay() throws Exception {
        verifyDurablePartitionFairness(MigratedPostgres.create());
    }

    static void verifyDurablePartitionFairness(DataSource db) {
        var states = new JdbcStreamStateStore(db);
        var current = stream();
        assertThat(states.createState(current)).isTrue();
        var extents = List.of(new PartitionExtent("orders", 0, 0, 100),
                new PartitionExtent("orders", 1, 0, 100), new PartitionExtent("orders", 2, 0, 100));
        var observed = new CdcTaskPlanner.SourceOffsets(
                CoordinatorWriteReceiptFixtures.fixtureInventory(current, extents));
        var keys = List.of(FIRST, SECOND, OTHER);
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, current, extents.toArray(PartitionExtent[]::new));
        var visited = new java.util.HashSet<TopicPartitionOffset>();
        for (int batch = 0; batch < 6; batch++) {
            // New persistence objects simulate re-opening after each actual
            // owner reacquisition; no in-process placement cursor is retained.
            var offsets = new JdbcStreamOffsetStore(db);
            var starts = offsets.loadOffsets(current.streamName());
            var priority = offsets.partitionAdvanceOrder(current);
            assertThat(priority).containsExactlyInAnyOrderElementsOf(keys);
            var previous = observed.startAfterOldestPending(starts, priority).orElseThrow();
            var selected = keys.get((keys.indexOf(previous) + 1) % keys.size());
            assertThat(selected).isEqualTo(priority.get(0));
            assertThat(visited.add(selected)).isTrue();
            if (visited.size() == keys.size()) visited.clear();

            long start = starts.get(selected);
            String receipt = CoordinatorWriteReceiptFixtures.committedCdc(db, current,
                    List.of(new CdcSourceCommitIdentity.OffsetRange(
                            selected.topic(), selected.partition(), start, start + 1)));
            offsets.acknowledgeCommitted(current, receipt);
            var advanced = offsets.partitionAdvanceOrder(current);
            assertThat(advanced).containsExactlyElementsOf(
                    java.util.stream.Stream.concat(priority.stream().skip(1), java.util.stream.Stream.of(selected))
                            .toList());

            var replacement = current.withReacquisition("replacement-" + batch);
            states.saveStateIfEpoch(replacement, current.epoch());
            var reloaded = new JdbcStreamOffsetStore(db);
            var old = current;
            assertThatThrownBy(() -> reloaded.partitionAdvanceOrder(old)).isInstanceOf(StaleEpochException.class);
            assertThat(reloaded.partitionAdvanceOrder(replacement)).isEqualTo(advanced);
            // Exact committed replay must not reset that actual progress timestamp.
            reloaded.acknowledgeCommitted(replacement, receipt);
            assertThat(reloaded.partitionAdvanceOrder(replacement)).isEqualTo(advanced);
            current = replacement;
        }
        assertThat(new JdbcStreamOffsetStore(db).loadOffsets(current.streamName()).values()).containsOnly(2L);
    }

    @Test
    void initialPositionIsFrozenBeforePlanningAndNeverReplacesTheNextOffset() throws Exception {
        verifyInitialPositions(MigratedPostgres.create());
    }

    static void verifyInitialPositions(DataSource db) throws Exception {
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var journal = new JdbcWriteCommitJournal(db);
        var stream = stream();
        assertThat(states.createState(stream)).isTrue();
        var latest = new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, 2, 10, 10);
        var earliest = new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 3, 7, 3);
        var initial = Map.of(FIRST, latest, SECOND, earliest);
        var observedInitial = CoordinatorWriteReceiptFixtures.fixtureInventory(stream, List.of(
                new PartitionExtent("orders", 0, 2, 10), new PartitionExtent("orders", 1, 3, 7)));
        assertThat(offsets.freezeObservedPositions(stream, observedInitial, initial))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 10L, SECOND, 3L));
        var originalEvidence = initialEvidence(db, stream, FIRST);
        assertThat(originalEvidence).contains("\"origin\": \"LATEST\"", "\"nextOffset\": 10");
        assertThat(journal.findCdcCheckpoint(stream.tenantId(), stream.streamName(), stream.checkpointId()))
                .isEmpty();
        var receipt = intent(stream, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 15)));
        journal.recordIntent(receipt);
        journal.markCommitted(receipt.queryId());
        assertThat(offsets.acknowledgeCommitted(stream, receipt.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 15L, SECOND, 3L));
        var expanded = CoordinatorWriteReceiptFixtures.fixtureInventory(stream, List.of(
                new PartitionExtent("orders", 0, 2, 100), new PartitionExtent("orders", 1, 3, 7),
                new PartitionExtent("orders", 2, 0, 9)));
        assertThat(offsets.freezeObservedPositions(stream, expanded, Map.of(
                FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, 2, 100, 100),
                OTHER, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 9, 4))))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 15L, SECOND, 3L, OTHER, 4L));
        assertThat(initialEvidence(db, stream, FIRST)).isEqualTo(originalEvidence);
        assertThat(initialEvidence(db, stream, OTHER)).contains("\"origin\": \"GROUP_COMMITTED\"");
        var replacement = stream.withReacquisition("replacement");
        states.saveStateIfEpoch(replacement, stream.epoch());
        assertThatThrownBy(() -> offsets.freezeObservedPositions(stream, expanded, initial)).isInstanceOf(StaleEpochException.class);
        assertThat(offsets.freezeObservedPositions(replacement, expanded, initial))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 15L, SECOND, 3L, OTHER, 4L));

        // A new current unknown intent is not admitted. Historical originals are
        // separately exercised through a data-bearing V234 -> V235 migration.
        var recovering = stream();
        assertThat(states.createState(recovering)).isTrue();
        var unknownSource = new CdcSourceCommitIdentity(recovering.streamName(), recovering.checkpointId(),
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4)),
                Optional.empty(), Optional.empty(), Optional.empty());
        var unknown = CoordinatorWriteReceiptFixtures.cdcIntent(recovering, unknownSource);
        assertThatThrownBy(() -> journal.recordIntent(unknown)).hasRootCauseInstanceOf(SQLException.class);
        assertThat(journal.findCdcCheckpoint(recovering.tenantId(), recovering.streamName(),
                recovering.checkpointId())).isEmpty();
        assertThat(offsets.loadOffsets(recovering.streamName())).isEmpty();
        assertThat(offsets.freezeObservedPositions(recovering, observedInitial, initial))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 10L, SECOND, 3L));

        // Two independently connected owners of the same current revision race initial observations.
        var race = stream();
        assertThat(states.createState(race)).isTrue();
        var raceInventory = CoordinatorWriteReceiptFixtures.fixtureInventory(race, List.of(
                new PartitionExtent("orders", 0, 0, 100), new PartitionExtent("orders", 1, 0, 100)));
        var firstChoice = Map.of(FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 100, 10),
                SECOND, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 100, 3));
        var other = Map.of(FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 100, 20),
                SECOND, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 100, 5));
        var ready = new CountDownLatch(2);
        var peers = Executors.newFixedThreadPool(2);
        try {
            var left = peers.submit(() -> initializeTogether(db, race, raceInventory, firstChoice, ready));
            var right = peers.submit(() -> initializeTogether(db, race, raceInventory, other, ready));
            var winner = left.get(10, TimeUnit.SECONDS);
            assertThat(right.get(10, TimeUnit.SECONDS)).isEqualTo(winner);
            assertThat(winner).isIn(Map.of(FIRST, 10L, SECOND, 3L), Map.of(FIRST, 20L, SECOND, 5L));
            assertThat(offsets.loadOffsets(race.streamName())).isEqualTo(winner);
        } finally {
            peers.shutdownNow();
            assertThat(peers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        // Legitimate drop of the test stream removes only its own checkpoint rows.
        assertThat(states.delete(race)).isTrue();
        assertThat(offsets.loadOffsets(race.streamName())).isEmpty();
        var fresh = race.toBuilder().checkpointId("replacement-" + UUID.randomUUID()).build();
        assertThat(states.createState(fresh)).isTrue();
        assertThatThrownBy(() -> offsets.freezeObservedPositions(race, raceInventory, firstChoice)).isInstanceOf(StaleEpochException.class);
        assertThat(offsets.freezeObservedPositions(fresh, raceInventory, other))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 20L, SECOND, 5L));
    }

    @Test
    void acknowledgementRechecksRevisionAfterWaitingForSuspension() throws Exception {
        var db = MigratedPostgres.create();
        var state = stream();
        assertThat(new JdbcStreamStateStore(db).createState(state)).isTrue();
        var offsets = new JdbcStreamOffsetStore(db);
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, state, new PartitionExtent("orders", 0, 0, 25));
        String receipt = CoordinatorWriteReceiptFixtures.committedCdc(db, state,
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 25)));
        var acknowledge = new FutureTask<>(() -> offsets.acknowledgeCommitted(state, receipt));
        try (var connection = db.getConnection();
                var statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            int blocker;
            try (var rows = statement.executeQuery("SELECT pg_backend_pid()")) {
                assertThat(rows.next()).isTrue();
                blocker = rows.getInt(1);
            }
            assertThat(statement.executeUpdate("UPDATE ingestion_stream_state SET lifecycle_state = 'SUSPENDED'"))
                    .isOne();
            new Thread(acknowledge, "stream-offset-acknowledgement").start();
            awaitBlockingOn(db, blocker);
            connection.commit();
            assertThatThrownBy(() -> acknowledge.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(StaleEpochException.class);
        } finally {
            acknowledge.cancel(true);
        }
        assertThat(offsets.loadOffsets(state.streamName())).containsExactlyEntriesOf(Map.of(FIRST, 0L));
    }

    private static void awaitBlockingOn(DataSource db, int blocker) throws SQLException, InterruptedException {
        try (var connection = db.getConnection();
                var statement = connection.prepareStatement("SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                        + "WHERE ? = ANY(pg_blocking_pids(pid)))")) {
            statement.setInt(1, blocker);
            await().pollInSameThread().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(20))
                    .until(() -> {
                        try (var rows = statement.executeQuery()) {
                            return rows.next() && rows.getBoolean(1);
                        }
                    });
        }
    }

    @Test
    void rejectedOffsetRollsBackTheWholeCommittedAcknowledgement() throws SQLException {
        var db = MigratedPostgres.create();
        var state = stream();
        assertThat(new JdbcStreamStateStore(db).createState(state)).isTrue();
        var offsets = new JdbcStreamOffsetStore(db);
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE ingestion_stream_offsets ADD CHECK (committed_offset < 500)");
        }
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, state,
                new PartitionExtent("orders", 0, 0, 300), new PartitionExtent("orders", 1, 0, 500));
        String predecessor = CoordinatorWriteReceiptFixtures.committedCdc(db, state,
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 100)));
        offsets.acknowledgeCommitted(state, predecessor);
        String rejected = CoordinatorWriteReceiptFixtures.committedCdc(db, state,
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 100, 300),
                        new CdcSourceCommitIdentity.OffsetRange("orders", 1, 0, 500)));
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(state, rejected))
                .isInstanceOf(StreamingStoreException.class).hasCauseInstanceOf(SQLException.class);
        assertThat(offsets.loadOffsets(state.streamName())).containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 100L, SECOND, 0L));
    }

    @Test
    void historicalUnknownReceiptCanSettleButCannotReassociateItsCheckpoint() throws Exception {
        verifyHistoricalSourceUpgrade(org.pangrova.testing.testkit.postgres.SharedPostgresContainer
                .isolatedDataSource("cdc_physical_upgrade"), "classpath:db/migration");
    }

    static void verifyHistoricalSourceUpgrade(DataSource db, String location) throws Exception {
        var oldFlyway = org.flywaydb.core.Flyway.configure().dataSource(db).locations(location).target("234").load();
        assertThat(oldFlyway.migrate().migrationsExecuted).isEqualTo(220);
        var states = new JdbcStreamStateStore(db);
        var historical = stream();
        var offsetOnly = stream();
        var empty = stream();
        assertThat(states.createState(historical)).isTrue();
        assertThat(states.createState(offsetOnly)).isTrue();
        assertThat(states.createState(empty)).isTrue();
        var source = new CdcSourceCommitIdentity(historical.streamName(), historical.checkpointId(),
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4)),
                Optional.empty(), Optional.empty(), Optional.empty());
        var original = CoordinatorWriteReceiptFixtures.cdcIntent(historical, source);
        insertHistoricalPendingReceipt(db, original);
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO ingestion_stream_offsets (stream_name,topic,partition_id,committed_offset,updated_at)
                VALUES (?, 'orders', 0, 4, now())
                """)) {
            statement.setString(1, offsetOnly.streamName());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        var upgrade = org.flywaydb.core.Flyway.configure().dataSource(db).locations(location).target("235").load();
        assertThat(upgrade.migrate().migrationsExecuted).isEqualTo(1);
        assertThat(upgrade.migrate().migrationsExecuted).isZero();
        assertThat(upgrade.validateWithResult().validationSuccessful).isTrue();
        // Exercise the current receipt DAO against its complete schema, including terminal cohort checks.
        var flyway = org.flywaydb.core.Flyway.configure().dataSource(db).locations(location).load();
        assertThat(flyway.migrate().migrationsExecuted).isPositive();
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        var offsets = new JdbcStreamOffsetStore(db);
        var journal = new JdbcWriteCommitJournal(db);
        var inventory = CoordinatorWriteReceiptFixtures.fixtureInventory(historical,
                List.of(new PartitionExtent("orders", 0, 0, 4)));
        var zero = Map.of(FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 4, 0));

        assertThat(journal.getEntry(original.queryId()).orElseThrow().cdcSource()).isEqualTo(source);
        assertThat(journal.getReceipt(original.queryId())).isEmpty();
        assertThatThrownBy(() -> offsets.freezeObservedPositions(historical, inventory, zero))
                .hasStackTraceContaining("cannot reassociate unknown or different physical source progress");
        assertThat(journal.recordIntent(original))
                .isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING);
        journal.markCommitted(original.queryId());
        assertThat(offsets.acknowledgeCommitted(historical, original.commitFingerprint()))
                .containsExactlyEntriesOf(Map.of(FIRST, 4L));
        assertThat(journal.getReceipt(original.queryId()).orElseThrow().cdcSource().physicalSource()).isEmpty();
        assertThat(initialEvidence(db, historical, FIRST)).isNull();
        assertThatThrowingUnknownProgress(offsets, historical, inventory);
        assertThatThrowingUnknownProgress(offsets, offsetOnly, inventory);
        assertThat(initialEvidence(db, offsetOnly, FIRST)).isNull();
        assertThat(offsets.freezeObservedPositions(empty, inventory, zero)).containsExactlyEntriesOf(Map.of(FIRST, 0L));
        assertThat(flyway.validateWithResult().validationSuccessful).isTrue();
    }

    private static void assertThatThrowingUnknownProgress(JdbcStreamOffsetStore offsets, StreamState state,
            CdcSourceInventory inventory) {
        assertThatThrownBy(() -> offsets.freezeObservedPositions(state, inventory, Map.of()))
                .hasMessageContaining("historical checkpoint physical source is unknown");
        assertThat(offsets.loadOffsets(state.streamName())).containsExactlyEntriesOf(Map.of(FIRST, 4L));
    }

    private static void insertHistoricalPendingReceipt(DataSource db, WriteCommitEntry intent) throws SQLException {
        // Actual V234 columns and original v5 fingerprint, not a current DAO on an old schema.
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO write_commit_journal (query_id,catalog_name,table_name,state,timestamp_ms,fragments,
                    write_mode,idempotency_key,tenant_id,principal,deferred_authorization_scope,base_snapshot_id,
                    write_output_binding,commit_fingerprint,owner_id,owner_incarnation,execution_fencing_token,
                    deferred_work_acknowledged,cdc_stream_id,cdc_source_epoch,cdc_offset_ranges)
                VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, false, ?, ?, ?::jsonb)
                """)) {
            int index = 1;
            statement.setString(index++, intent.queryId());
            statement.setString(index++, intent.catalogName());
            statement.setString(index++, intent.tableName());
            statement.setLong(index++, intent.timestampMs());
            statement.setObject(index++, intent.fragments().toArray(byte[][]::new));
            statement.setString(index++, intent.writeMode());
            statement.setString(index++, intent.idempotencyKey());
            statement.setString(index++, intent.tenantId());
            statement.setString(index++, intent.principal());
            statement.setBytes(index++, intent.authorizationReceipt().authorizationScope());
            statement.setLong(index++, intent.baseSnapshotId());
            statement.setBytes(index++, intent.writeOutputBinding());
            statement.setString(index++, intent.commitFingerprint());
            statement.setString(index++, intent.ownerId());
            statement.setString(index++, intent.ownerIncarnation());
            statement.setLong(index++, intent.executionFencingToken());
            statement.setString(index++, intent.cdcSource().streamId());
            statement.setString(index++, intent.cdcSource().sourceEpoch());
            statement.setString(index, """
                    [{"topic":"orders","partition":0,"startOffset":0,"endOffset":4}]
                    """);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }

    @Test
    void originalKnownHeaderAndInitialPositionAreAtomic() throws Exception {
        verifyKnownInitialInvariant(MigratedPostgres.create());
    }

    static void verifyKnownInitialInvariant(DataSource db) throws Exception {
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var current = stream();
        assertThat(states.createState(current)).isTrue();
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "UPDATE ingestion_stream_state SET source_incarnation=? WHERE stream_name=?")) {
            connection.setAutoCommit(false);
            statement.setString(1, "fixture-physical-source");
            statement.setString(2, current.streamName());
            assertThat(statement.executeUpdate()).isOne();
            assertThatThrownBy(connection::commit).isInstanceOf(SQLException.class)
                    .hasMessageContaining("original typed initial position evidence");
            connection.rollback();
        }
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(db, current, new PartitionExtent("orders", 0, 0, 10));
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO ingestion_stream_offsets (stream_name,topic,partition_id,committed_offset,updated_at)
                VALUES (?, 'orders', 1, 0, now())
                """)) {
            connection.setAutoCommit(false);
            statement.setString(1, current.streamName());
            assertThat(statement.executeUpdate()).isOne();
            assertThatThrownBy(connection::commit).isInstanceOf(SQLException.class)
                    .hasMessageContaining("original typed initial position");
            connection.rollback();
        }
        assertThat(offsets.loadOffsets(current.streamName())).containsExactlyEntriesOf(Map.of(FIRST, 0L));
        var journal = new JdbcWriteCommitJournal(db);
        var missingPartition = intent(current, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 1, 0, 1)));
        assertThatThrownBy(() -> journal.recordIntent(missingPartition))
                .hasStackTraceContaining("partition without its original initialized position");
        assertThat(journal.getEntry(missingPartition.queryId())).isEmpty();
        assertThat(journal.getReceipt(missingPartition.queryId())).isEmpty();
        var receipt = intent(current, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4)));
        journal.recordIntent(receipt);
        journal.markCommitted(receipt.queryId());
        assertThat(offsets.acknowledgeCommitted(current, receipt.commitFingerprint()))
                .containsExactlyEntriesOf(Map.of(FIRST, 4L));
    }

    private static String initialEvidence(DataSource db, StreamState stream, TopicPartitionOffset partition)
            throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT initial_position::text FROM ingestion_stream_offsets
                WHERE stream_name=? AND topic=? AND partition_id=?
                """)) {
            statement.setString(1, stream.streamName());
            statement.setString(2, partition.topic());
            statement.setInt(3, partition.partition());
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                return row.getString(1);
            }
        }
    }

    private static Map<TopicPartitionOffset, Long> initializeTogether(DataSource db, StreamState stream,
            CdcSourceInventory inventory, Map<TopicPartitionOffset, CdcInitialPosition> positions,
            CountDownLatch ready) throws InterruptedException {
        ready.countDown();
        if (!ready.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Concurrent initial position fixture did not start");
        }
        return new JdbcStreamOffsetStore(db).freezeObservedPositions(stream, inventory, positions);
    }

    private static Map<TopicPartitionOffset, Long> acknowledgeTogether(DataSource db, StreamState stream,
            String fingerprint, CountDownLatch ready) throws InterruptedException {
        ready.countDown();
        if (!ready.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Concurrent ACK fixture did not start");
        }
        return new JdbcStreamOffsetStore(db).acknowledgeCommitted(stream, fingerprint);
    }

    private static StreamState stream() {
        return new StreamState("receipt-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "fixture.schema.table", "kafka", Map.of("topic", "orders"),
                "debezium-json", Map.of(), "creator", "owner", 1L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static WriteCommitEntry intent(StreamState stream, List<CdcSourceCommitIdentity.OffsetRange> ranges) {
        var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(), ranges,
                Optional.empty(), Optional.empty(), Optional.of(CoordinatorWriteReceiptFixtures.fixtureSource(stream)));
        return CoordinatorWriteReceiptFixtures.cdcIntent(stream, source);
    }

}
