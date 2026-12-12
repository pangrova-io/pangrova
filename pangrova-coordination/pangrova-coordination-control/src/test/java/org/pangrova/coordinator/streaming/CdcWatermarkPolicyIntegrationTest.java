package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.postgresql.ds.PGSimpleDataSource;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.net.InetAddress;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL progression/receipt transaction qualification with an explicit local inventory fixture. */
class CdcWatermarkPolicyIntegrationTest extends ContainerTestBase {

    private static final String PROVIDER = "local_inventory_fixture";
    private static final String INCARNATION = "stable-local-source";
    private static final TopicPartitionOffset FIRST = new TopicPartitionOffset("orders", 0);
    private static final TopicPartitionOffset SECOND = new TopicPartitionOffset("orders", 1);

    @Test
    void allPartitionFrontierAndLateBlock() throws Exception {
        verify(MigratedPostgres.create());
    }

    @Test
    void contiguousRangeLatenessDoesNotDependOnReceiptGrouping() throws Exception {
        verifyContiguousRangeOrder(MigratedPostgres.create());
    }

    static void verifyContiguousRangeOrder(DataSource db) {
        var grouped = activeAtFiveSeconds(db);
        var groupedLate = grouped.commit(INCARNATION, 0, 3, 0, 1,
                known(0, 1, 2, 100, 100), known(0, 2, 3, 94, 94));
        var accepted = Map.of(FIRST, 3L, SECOND, 1L);
        assertThat(grouped.store.acknowledgeCommitted(grouped.stream, groupedLate.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(accepted);
        // The grouped transaction never publishes the first range's candidate maximum.
        assertStatus(grouped, CdcWatermarkState.BLOCKED_LATE, Optional.of(Instant.ofEpochSecond(5)));
        grouped.journal.acknowledgeNoDeferredWork(groupedLate.commitFingerprint());
        grouped.journal.purge(groupedLate.queryId());
        assertThat(grouped.journal.getEntry(groupedLate.queryId())).isEmpty();
        var replacement = grouped.stream.withReacquisition("grouped-recovery-owner");
        new JdbcStreamStateStore(db).saveStateIfEpoch(replacement, grouped.stream.epoch());
        var reopened = new JdbcStreamOffsetStore(db);
        assertThat(reopened.acknowledgeCommitted(replacement, groupedLate.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(accepted);
        assertThat(reopened.watermarkSnapshot(replacement)).hasValueSatisfying(status -> {
            assertThat(status.state()).isEqualTo(CdcWatermarkState.BLOCKED_LATE);
            assertThat(status.historicalFrontier()).contains(Instant.ofEpochSecond(5));
            assertThat(status.currentFrontier()).isEmpty();
        });

        var separate = activeAtFiveSeconds(db);
        var high = separate.commit(INCARNATION, 0, 2, 0, 1, known(0, 1, 2, 100, 100));
        assertThat(separate.store.acknowledgeCommitted(separate.stream, high.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 2L, SECOND, 1L));
        assertStatus(separate, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(15)));
        var late = separate.commit(INCARNATION, 0, 3, 0, 1, known(0, 2, 3, 94, 94));
        assertThat(separate.store.acknowledgeCommitted(separate.stream, late.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(accepted);
        assertStatus(separate, CdcWatermarkState.BLOCKED_LATE, Optional.of(Instant.ofEpochSecond(15)));

        var onBound = activeAtFiveSeconds(db);
        var inOrder = onBound.commit(INCARNATION, 0, 3, 0, 1,
                known(0, 1, 2, 100, 100), known(0, 2, 3, 95, 95));
        assertThat(onBound.store.acknowledgeCommitted(onBound.stream, inOrder.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(accepted);
        assertStatus(onBound, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(15)));
    }

    private static Fixture activeAtFiveSeconds(DataSource db) {
        var f = new Fixture(db);
        var original = f.commit(INCARNATION, 0, 1, 0, 1, known(0, 0, 1, 10, 10), known(1, 0, 1, 20, 20));
        assertThat(f.store.acknowledgeCommitted(f.stream, original.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 1L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(5)));
        return f;
    }

    @Test
    void lostCommitReplyPreservesTheExactOffsetAndFrontierWithoutAnotherWrite() throws Exception {
        verifyLostCommitReply((PGSimpleDataSource) MigratedPostgres.create());
    }

    static void verifyLostCommitReply(PGSimpleDataSource db) throws Exception {
        var fixture = activeAtFiveSeconds(db);
        var original = fixture.commit(INCARNATION, 0, 2, 0, 2,
                known(0, 1, 2, 30, 30), known(1, 1, 2, 28, 28));
        fixture.journal.acknowledgeNoDeferredWork(original.commitFingerprint());
        var expected = Map.of(FIRST, 2L, SECOND, 2L);
        try (var wire = new PostgresCommitWireFault(db.getServerNames()[0], db.getPortNumbers()[0])) {
            wire.armCommitResponseLoss();
            try {
                var throughWire = new JdbcStreamOffsetStore(relayed(db, wire.port()));
                assertThatThrownBy(() -> throughWire.acknowledgeCommitted(fixture.stream, original.commitFingerprint()))
                        .isInstanceOf(StreamingStoreException.class).hasCauseInstanceOf(SQLException.class)
                        .satisfies(failure -> assertThat(((SQLException) failure.getCause()).getSQLState())
                                .isEqualTo("08006"));
                assertThat(wire.awaitActualCommit()).isTrue();
                // Observe real PostgreSQL state, not the return value from the interrupted connection.
                assertThat(fixture.store.loadOffsets(fixture.stream.streamName())).isEqualTo(expected);
                assertStatus(fixture, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(23)));
            } finally {
                wire.allowReconciliation();
            }
        }

        fixture.journal.purge(original.queryId());
        assertThat(fixture.journal.getEntry(original.queryId())).isEmpty();
        var current = fixture.stream.withReacquisition("commit-reply-successor");
        new JdbcStreamStateStore(db).saveStateIfEpoch(current, fixture.stream.epoch());
        var checked = new JdbcWriteCommitJournal(db)
                .findCdcCheckpoint(current.tenantId(), current.streamName(), current.checkpointId()).orElseThrow();
        assertThat(checked.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(checked.commitFingerprint()).isEqualTo(original.commitFingerprint());
        assertThat(checked.cdcSource()).isEqualTo(original.cdcSource());
        var reopened = new JdbcStreamOffsetStore(db);
        var previous = reopened.watermarkSnapshot(current).orElseThrow();
        var rowVersions = acknowledgementRowVersions(db, fixture);
        assertThat(rowVersions).hasSize(5);
        assertThat(reopened.acknowledgeCommitted(current, checked.commitFingerprint())).isEqualTo(expected);
        assertThat(reopened.watermarkSnapshot(current)).contains(previous);
        assertThat(acknowledgementRowVersions(db, fixture)).containsExactlyElementsOf(rowVersions);
    }

    private static PGSimpleDataSource relayed(PGSimpleDataSource original, int port) {
        var relayed = new PGSimpleDataSource();
        relayed.setURL(original.getURL());
        relayed.setServerNames(new String[]{InetAddress.getLoopbackAddress().getHostAddress()});
        relayed.setPortNumbers(new int[]{port});
        relayed.setUser(original.getUser());
        relayed.setPassword(original.getPassword());
        relayed.setCurrentSchema(original.getCurrentSchema());
        relayed.setSslMode("disable");
        relayed.setGssEncMode("disable");
        return relayed;
    }

    /** Identical PostgreSQL MVCC versions also rule out physically reapplying an identical acknowledgement. */
    private static List<String> acknowledgementRowVersions(DataSource db, Fixture fixture) throws SQLException {
        try (var connection = db.getConnection();
                var query = connection.prepareStatement("""
                        SELECT 'offset' AS kind,topic,partition_id,xmin::text AS version
                        FROM ingestion_stream_offsets WHERE stream_name=?
                        UNION ALL
                        SELECT 'progress',topic,partition_id,xmin::text
                        FROM cdc_watermark_partition_progress WHERE policy_id=?
                        UNION ALL
                        SELECT 'policy','',-1,xmin::text FROM cdc_watermark_policies WHERE policy_id=?
                        ORDER BY kind,topic,partition_id
                        """)) {
            query.setString(1, fixture.stream.streamName());
            query.setObject(2, fixture.policy.policyId());
            query.setObject(3, fixture.policy.policyId());
            try (var rows = query.executeQuery()) {
                var versions = new ArrayList<String>();
                while (rows.next()) {
                    versions.add(rows.getString(1) + ':' + rows.getString(2) + ':' + rows.getInt(3)
                            + ':' + rows.getString(4));
                }
                return List.copyOf(versions);
            }
        }
    }

    @Test
    void enrollmentRequiresCompleteOriginalZeroPositionVector() throws Exception {
        verifyInitialOrigin(MigratedPostgres.create());
    }

    static void verifyInitialOrigin(DataSource db) {
        var f = new Fixture(db, false);
        var positive = inventory(INCARNATION, 0, 5, 0, 5);
        assertThatThrownBy(() -> f.store.enrollWatermarkPolicy(f.stream, f.policy))
                .hasMessageContaining("original physical source");
        assertThat(f.store.loadOffsets(f.stream.streamName())).isEmpty();
        assertThatThrownBy(() -> f.store.freezeObservedPositions(f.stream, positive, Map.of(
                FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 5, 0))))
                .hasMessageContaining("complete observed source inventory");
        assertThat(f.store.loadOffsets(f.stream.streamName())).isEmpty();
        assertThat(f.store.freezeObservedPositions(f.stream, positive, Map.of(
                FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 5, 0),
                SECOND, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 5, 0))))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 0L, SECOND, 0L));
        var mismatched = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5),
                new CdcSourceInventory(PROVIDER, INCARNATION, List.of(positive.partitions().get(0))));
        assertThatThrownBy(() -> f.store.enrollWatermarkPolicy(f.stream, mismatched))
                .hasStackTraceContaining("complete verified original zero-position vector");
        f.store.enrollWatermarkPolicy(f.stream, f.policy);

        var nonzero = new Fixture(db, false);
        nonzero.store.freezeObservedPositions(nonzero.stream, positive, Map.of(
                FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 5, 0),
                SECOND, new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, 0, 5, 5)));
        assertThatThrownBy(() -> nonzero.store.enrollWatermarkPolicy(nonzero.stream, nonzero.policy))
                .hasStackTraceContaining("complete verified original zero-position vector");
        assertThat(nonzero.store.watermarkEnrollment(nonzero.stream)).isEmpty();
        assertStatus(f, CdcWatermarkState.INITIALIZING, Optional.empty());
        var receipt = f.commit(INCARNATION, 0, 1, 0, 1, known(0, 0, 1, 10, 10), known(1, 0, 1, 11, 11));
        assertThat(f.store.acknowledgeCommitted(f.stream, receipt.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 1L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(5)));
    }

    static void verify(DataSource db) throws Exception {
        var f = new Fixture(db);
        var first = f.commit(INCARNATION, 0, 2, 0, 0, known(0, 0, 2, 10, 20));
        assertThat(f.store.acknowledgeCommitted(f.stream, first.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 2L, SECOND, 0L));
        assertStatus(f, CdcWatermarkState.INITIALIZING, Optional.empty());
        var second = f.commit(INCARNATION, 0, 2, 0, 1, known(1, 0, 1, 12, 12));
        assertThat(f.store.acknowledgeCommitted(f.stream, second.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 2L, SECOND, 1L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(7)));

        var next = f.commit(INCARNATION, 0, 3, 0, 2,
                known(0, 2, 3, 25, 25), known(1, 1, 2, 18, 18));
        // An actual accepted receipt is not a watermark until its same-transaction offset acknowledgement.
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(7)));
        concurrentAcknowledge(db, f, next, Map.of(FIRST, 3L, SECOND, 2L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(13)));
        assertThat(f.store.acknowledgeCommitted(f.stream, first.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 3L, SECOND, 2L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(13)));

        f.journal.acknowledgeNoDeferredWork(next.commitFingerprint());
        f.journal.purge(next.queryId());
        assertThat(f.journal.getEntry(next.queryId())).isEmpty();
        var replacement = f.stream.withReacquisition("new-owner");
        new JdbcStreamStateStore(db).saveStateIfEpoch(replacement, f.stream.epoch());
        f.stream = replacement;
        assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, next.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 3L, SECOND, 2L));
        assertStatus(f, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(13)));

        var late = f.commit(INCARNATION, 0, 3, 0, 3, known(1, 2, 3, 10, 10));
        assertThat(f.store.acknowledgeCommitted(f.stream, late.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 3L, SECOND, 3L));
        assertStatus(f, CdcWatermarkState.BLOCKED_LATE, Optional.of(Instant.ofEpochSecond(13)));
        assertThat(f.store.watermarkEnrollment(f.stream)).isEmpty();
        var valid = f.commit(INCARNATION, 0, 3, 0, 4, known(1, 3, 4, 100, 100));
        assertThat(f.store.acknowledgeCommitted(f.stream, valid.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 3L, SECOND, 4L));
        assertStatus(f, CdcWatermarkState.BLOCKED_LATE, Optional.of(Instant.ofEpochSecond(13)));
    }

    @Test
    void unknownTimeAndChangedInventoryAndCoverageBlockWithoutLosingOffsets() throws Exception {
        verifyBlocked(MigratedPostgres.create());
    }

    static void verifyBlocked(DataSource db) throws Exception {
        var unknown = new Fixture(db);
        var missing = new RangeEvidence(new OffsetRange("orders", 0, 0, 1), 1, 0, 1, 1,
                Optional.empty(), Optional.empty());
        var missingReceipt = unknown.commit(INCARNATION, 0, 1, 0, 0, missing);
        assertThat(unknown.store.acknowledgeCommitted(unknown.stream, missingReceipt.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 0L));
        assertStatus(unknown, CdcWatermarkState.BLOCKED_UNKNOWN, Optional.empty());

        var changed = new Fixture(db);
        assertThatThrownBy(() -> changed.commit("replaced-local-source", 0, 1, 0, 0,
                known(0, 0, 1, 20, 20)))
                .hasStackTraceContaining("original checkpoint physical source");
        assertThat(changed.store.loadOffsets(changed.stream.streamName()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 0L, SECOND, 0L));
        assertStatus(changed, CdcWatermarkState.INITIALIZING, Optional.empty());

        var coverage = new Fixture(db);
        // The original idle partition's earliest available position moved beyond any verified progress.
        var gap = coverage.commit(INCARNATION, 0, 1, 1, 1, known(0, 0, 1, 20, 20));
        assertThat(coverage.store.acknowledgeCommitted(coverage.stream, gap.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 0L));
        assertStatus(coverage, CdcWatermarkState.BLOCKED_COVERAGE, Optional.empty());

        var control = new Fixture(db);
        var controlOnly = new RangeEvidence(new OffsetRange("orders", 1, 0, 1), 1, 1, 0, 0,
                Optional.empty(), Optional.empty());
        var observedControl = control.commit(INCARNATION, 0, 1, 0, 1, known(0, 0, 1, 20, 20), controlOnly);
        assertThat(control.store.acknowledgeCommitted(control.stream, observedControl.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 1L));
        assertStatus(control, CdcWatermarkState.INITIALIZING, Optional.empty());
        var nowKnown = control.commit(INCARNATION, 0, 1, 0, 2, known(1, 1, 2, 12, 12));
        control.store.acknowledgeCommitted(control.stream, nowKnown.commitFingerprint());
        assertStatus(control, CdcWatermarkState.ACTIVE, Optional.of(Instant.ofEpochSecond(7)));

        var worker = new Fixture(db);
        var original = new CdcSourceCommitIdentity(worker.stream.streamName(), worker.stream.checkpointId(),
                List.of(new OffsetRange("orders", 0, 0, 1)), Optional.empty(), Optional.empty(),
                Optional.of(worker.policy.inventory().physicalSource()));
        var receipt = CoordinatorWriteReceiptFixtures.cdcIntent(worker.stream, original);
        worker.journal.recordIntent(receipt);
        worker.journal.markCommitted(receipt.queryId());
        assertThat(worker.store.acknowledgeCommitted(worker.stream, receipt.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 0L));
        assertStatus(worker, CdcWatermarkState.BLOCKED_UNKNOWN, Optional.empty());
    }

    @Test
    void progressWithoutSameOffsetTransactionCannotEscape() throws Exception {
        verifyAtomic(MigratedPostgres.create());
    }

    static void verifyAtomic(DataSource db) throws Exception {
        var f = new Fixture(db);
        var accepted = f.commit(INCARNATION, 0, 1, 0, 0, known(0, 0, 1, 20, 20));
        // Model an interrupted transaction that updated a candidate partition but never acknowledged offsets.
        try (var connection = db.getConnection(); var update = connection.prepareStatement("""
                UPDATE cdc_watermark_partition_progress SET covered_offset=1,max_event_ns=20000000000,
                    last_receipt_fingerprint=? WHERE policy_id=? AND topic='orders' AND partition_id=0
                """)) {
            connection.setAutoCommit(false);
            update.setString(1, accepted.commitFingerprint());
            update.setObject(2, f.policy.policyId());
            assertThat(update.executeUpdate()).isEqualTo(1);
            assertThatThrownBy(connection::commit).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("exact atomic offset acknowledgement");
            connection.rollback();
        }
        assertThat(f.store.loadOffsets(f.stream.streamName()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 0L, SECOND, 0L));
        assertStatus(f, CdcWatermarkState.INITIALIZING, Optional.empty());
        assertThat(f.store.acknowledgeCommitted(f.stream, accepted.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 1L, SECOND, 0L));
        assertStatus(f, CdcWatermarkState.INITIALIZING, Optional.empty());
    }

    @Test
    void completeInventoryScaleAndNanosecondFrontier() throws Exception {
        verifyScale(MigratedPostgres.create());
    }

    static void verifyScale(DataSource db) {
        int partitions = 513;
        var stream = new StreamState("scale-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "fixture.schema.table", PROVIDER, Map.of(), "debezium-json", Map.of(),
                "creator", "owner", 1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
        assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
        var store = new JdbcStreamOffsetStore(db);
        var journal = new JdbcWriteCommitJournal(db);
        var initial = java.util.stream.IntStream.range(0, partitions)
                .mapToObj(part -> new CdcSourceInventory.PartitionExtent("orders", part, 0, 0)).toList();
        var policy = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5, 123456789),
                new CdcSourceInventory(PROVIDER, INCARNATION, initial));
        var initialPositions = java.util.stream.IntStream.range(0, partitions).boxed()
                .collect(java.util.stream.Collectors.toUnmodifiableMap(part -> new TopicPartitionOffset("orders", part),
                        part -> new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 0, 0)));
        store.freezeObservedPositions(stream, policy.inventory(), initialPositions);
        store.enrollWatermarkPolicy(stream, policy);
        var timestamp = Instant.ofEpochSecond(-1, 123456789);
        var observedExtents = java.util.stream.IntStream.range(0, partitions)
                .mapToObj(part -> new CdcSourceInventory.PartitionExtent("orders", part, 0, 1)).toList();
        var evidence = java.util.stream.IntStream.range(0, partitions).mapToObj(part ->
                part == partitions - 1
                        ? new RangeEvidence(new OffsetRange("orders", part, 0, 1), 1, 1, 0, 0,
                                Optional.empty(), Optional.empty())
                        : new RangeEvidence(new OffsetRange("orders", part, 0, 1), 1, 0, 1, 0,
                                Optional.of(timestamp.plusSeconds(part)),
                                Optional.of(timestamp.plusSeconds(part)))).toList();
        var observed = new CdcWatermarkPolicy(policy.policyId(), policy.allowedLateness(),
                new CdcSourceInventory(PROVIDER, INCARNATION, observedExtents));
        var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(),
                evidence.stream().map(RangeEvidence::range).toList(),
                Optional.of(new CdcCommitEventTimeEvidence(stream.sourceFormat(), evidence)), Optional.of(observed),
                Optional.of(observed.inventory().physicalSource()));
        var intent = CoordinatorWriteReceiptFixtures.cdcIntent(stream, source);
        journal.recordIntent(intent);
        journal.markCommitted(intent.queryId());
        var offsets = store.acknowledgeCommitted(stream, intent.commitFingerprint());
        assertThat(offsets).hasSize(partitions);
        assertThat(offsets.values()).containsOnly(1L);
        assertThat(store.watermarkSnapshot(stream).orElseThrow().state())
                .isEqualTo(CdcWatermarkState.INITIALIZING);
        assertThat(store.watermarkSnapshot(stream).orElseThrow().currentFrontier()).isEmpty();

        var last = partitions - 1;
        var laterExtents = java.util.stream.IntStream.range(0, partitions)
                .mapToObj(part -> new CdcSourceInventory.PartitionExtent("orders", part, 0, part == last ? 2 : 1))
                .toList();
        var laterPolicy = new CdcWatermarkPolicy(policy.policyId(), policy.allowedLateness(),
                new CdcSourceInventory(PROVIDER, INCARNATION, laterExtents));
        var lastRange = new OffsetRange("orders", last, 1, 2);
        var lastTime = timestamp.plusSeconds(last);
        var lastEvent = new RangeEvidence(lastRange, 1, 0, 1, 0, Optional.of(lastTime), Optional.of(lastTime));
        var laterSource = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(), List.of(lastRange),
                Optional.of(new CdcCommitEventTimeEvidence(stream.sourceFormat(), List.of(lastEvent))),
                Optional.of(laterPolicy), Optional.of(laterPolicy.inventory().physicalSource()));
        var later = CoordinatorWriteReceiptFixtures.cdcIntent(stream, laterSource);
        journal.recordIntent(later);
        journal.markCommitted(later.queryId());
        var replacement = stream.withReacquisition("scale-new-owner");
        new JdbcStreamStateStore(db).saveStateIfEpoch(replacement, stream.epoch());
        var reopened = new JdbcStreamOffsetStore(db);
        var advanced = reopened.acknowledgeCommitted(replacement, later.commitFingerprint());
        assertThat(advanced).hasSize(partitions).containsEntry(new TopicPartitionOffset("orders", last), 2L);
        assertThat(advanced.entrySet().stream().filter(entry -> entry.getValue() == 1L)).hasSize(partitions - 1);
        var frontier = timestamp.minus(policy.allowedLateness());
        assertThat(reopened.watermarkSnapshot(replacement).orElseThrow().currentFrontier()).contains(frontier);
        assertThat(reopened.acknowledgeCommitted(replacement, intent.commitFingerprint())).isEqualTo(advanced);
        assertThat(reopened.watermarkSnapshot(replacement).orElseThrow().currentFrontier()).contains(frontier);
    }

    private static void concurrentAcknowledge(DataSource db, Fixture f, WriteCommitEntry accepted,
            Map<TopicPartitionOffset, Long> expected) throws Exception {
        var ready = new CountDownLatch(2);
        var peers = Executors.newFixedThreadPool(2);
        try {
            var first = peers.submit(() -> acknowledgeTogether(db, f.stream, accepted.commitFingerprint(), ready));
            var second = peers.submit(() -> acknowledgeTogether(db, f.stream, accepted.commitFingerprint(), ready));
            assertThat(first.get(10, TimeUnit.SECONDS)).containsExactlyInAnyOrderEntriesOf(expected);
            assertThat(second.get(10, TimeUnit.SECONDS)).containsExactlyInAnyOrderEntriesOf(expected);
        } finally {
            peers.shutdownNow();
            assertThat(peers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Map<TopicPartitionOffset, Long> acknowledgeTogether(DataSource db, StreamState stream,
            String fingerprint, CountDownLatch ready) throws InterruptedException {
        ready.countDown();
        if (!ready.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Concurrent policy ACK fixture did not start");
        }
        return new JdbcStreamOffsetStore(db).acknowledgeCommitted(stream, fingerprint);
    }

    private static void assertStatus(Fixture f, CdcWatermarkState state, Optional<Instant> frontier) {
        var observed = f.store.watermarkSnapshot(f.stream).orElseThrow();
        assertThat(observed.state()).isEqualTo(state);
        assertThat(observed.historicalFrontier()).isEqualTo(frontier);
        assertThat(observed.currentFrontier()).isEqualTo(state == CdcWatermarkState.ACTIVE ? frontier : Optional.empty());
    }

    private static RangeEvidence known(int partition, long start, long end, long earliest, long latest) {
        return new RangeEvidence(new OffsetRange("orders", partition, start, end), end - start, 0, end - start,
                0, Optional.of(Instant.ofEpochSecond(earliest)), Optional.of(Instant.ofEpochSecond(latest)));
    }

    private static CdcSourceInventory inventory(String incarnation, long firstBegin, long firstEnd,
            long secondBegin, long secondEnd) {
        return new CdcSourceInventory(PROVIDER, incarnation, List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, firstBegin, firstEnd),
                new CdcSourceInventory.PartitionExtent("orders", 1, secondBegin, secondEnd)));
    }

    private static final class Fixture {
        private StreamState stream;
        private final JdbcStreamOffsetStore store;
        private final JdbcWriteCommitJournal journal;
        private final CdcWatermarkPolicy policy;

        private Fixture(DataSource db) {
            this(db, true);
        }

        private Fixture(DataSource db, boolean enroll) {
            this.stream = new StreamState("policy-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                    StreamLifecycleState.RUNNING, "fixture.schema.table", PROVIDER, Map.of(), "debezium-json",
                    Map.of(), "creator", "owner", 1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
            assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
            this.store = new JdbcStreamOffsetStore(db);
            this.journal = new JdbcWriteCommitJournal(db);
            this.policy = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5),
                    inventory(INCARNATION, 0, 0, 0, 0));
            if (enroll) {
                store.freezeObservedPositions(stream, policy.inventory(), Map.of(
                        FIRST, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 0, 0),
                        SECOND, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 0, 0)));
                store.enrollWatermarkPolicy(stream, policy);
                store.enrollWatermarkPolicy(stream, policy);
                assertThat(store.watermarkEnrollment(stream)).contains(policy);
            }
        }

        private WriteCommitEntry commit(String incarnation, long firstBegin, long firstEnd, long secondBegin,
                long secondEnd, RangeEvidence... evidence) {
            var observed = new CdcWatermarkPolicy(policy.policyId(), policy.allowedLateness(),
                    inventory(incarnation, firstBegin, firstEnd, secondBegin, secondEnd));
            var observations = new CdcCommitEventTimeEvidence(stream.sourceFormat(), List.of(evidence));
            var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(),
                    observations.ranges().stream().map(RangeEvidence::range).toList(),
                    Optional.of(observations), Optional.of(observed),
                Optional.of(observed.inventory().physicalSource()));
            var intent = CoordinatorWriteReceiptFixtures.cdcIntent(stream, source);
            journal.recordIntent(intent);
            journal.markCommitted(intent.queryId());
            assertThat(journal.getReceipt(intent.queryId()).orElseThrow().cdcSource()).isEqualTo(source);
            return intent;
        }
    }
}
