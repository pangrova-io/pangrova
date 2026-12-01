package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcInitialPosition.Origin;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        var stream = stream();
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var journal = new JdbcWriteCommitJournal(db);
        assertThat(states.createState(stream)).isTrue();
        var intent = intent(stream, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 3, 6)));
        journal.recordIntent(intent);
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                .hasMessageContaining("No exact committed CDC receipt");
        assertThat(offsets.loadOffsets(stream.streamName())).isEmpty();

        journal.markCommitted(intent.queryId());
        // The first interval can advance but the second has a gap; neither is persisted.
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(stream, intent.commitFingerprint()))
                .hasMessageContaining("has a gap");
        assertThat(offsets.loadOffsets(stream.streamName())).isEmpty();

        // Existing predecessor progress is fixture data, not a new journal acknowledgement path.
        offsets.saveOffsets(stream.streamName(), Map.of(SECOND, 3L, OTHER, 9L));
        var expected = Map.of(FIRST, 4L, SECOND, 6L, OTHER, 9L);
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
        var advanced = Map.of(FIRST, 8L, SECOND, 6L, OTHER, 9L);
        assertThat(offsets.acknowledgeCommitted(replacement, newer.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(advanced);
        assertThat(offsets.acknowledgeCommitted(replacement, intent.commitFingerprint()))
                .containsExactlyInAnyOrderEntriesOf(advanced);

        var aborted = intent(replacement, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 8, 9)));
        journal.recordIntent(aborted);
        journal.markAborted(aborted.queryId(), aborted.commitFingerprint());
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(replacement, aborted.commitFingerprint()))
                .hasMessageContaining("No exact committed CDC receipt");
        assertThat(offsets.loadOffsets(stream.streamName())).containsExactlyInAnyOrderEntriesOf(advanced);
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
        var latest = new CdcInitialPosition(Origin.LATEST, 2, 10, 10);
        var earliest = new CdcInitialPosition(Origin.EARLIEST, 3, 7, 3);
        var initial = Map.of(FIRST, latest, SECOND, earliest);
        assertThat(offsets.initializePositions(stream, initial))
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
        assertThat(offsets.initializePositions(stream, Map.of(
                FIRST, new CdcInitialPosition(Origin.LATEST, 2, 100, 100),
                OTHER, new CdcInitialPosition(Origin.GROUP_COMMITTED, 0, 9, 4))))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 15L, SECOND, 3L, OTHER, 4L));
        assertThat(initialEvidence(db, stream, FIRST)).isEqualTo(originalEvidence);
        assertThat(initialEvidence(db, stream, OTHER)).contains("\"origin\": \"GROUP_COMMITTED\"");
        assertThatThrownBy(() -> offsets.saveOffsets(stream.streamName(), Map.of(FIRST, 8L)))
                .hasStackTraceContaining("The original CDC initial position and its progress are immutable");
        assertThatThrownBy(() -> offsets.deleteOffsets(stream.streamName()))
                .hasStackTraceContaining("An initialized CDC checkpoint is retained until its stream is dropped");
        var replacement = stream.withReacquisition("replacement");
        states.saveStateIfEpoch(replacement, stream.epoch());
        assertThatThrownBy(() -> offsets.initializePositions(stream, initial)).isInstanceOf(StaleEpochException.class);
        assertThat(offsets.initializePositions(replacement, initial))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 15L, SECOND, 3L, OTHER, 4L));

        // A known original publication must recover; an initial policy may not skip it.
        var recovering = stream();
        assertThat(states.createState(recovering)).isTrue();
        var pending = intent(recovering, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 4)));
        journal.recordIntent(pending);
        assertThatThrownBy(() -> offsets.initializePositions(recovering, initial))
                .hasMessageContaining("original partition receipt must be reconciled");
        assertThat(offsets.loadOffsets(recovering.streamName())).isEmpty();
        journal.markCommitted(pending.queryId());
        assertThatThrownBy(() -> offsets.initializePositions(recovering, initial))
                .hasMessageContaining("original partition receipt must be reconciled");
        assertThat(offsets.acknowledgeCommitted(recovering, pending.commitFingerprint()))
                .containsExactlyEntriesOf(Map.of(FIRST, 4L));
        assertThat(offsets.initializePositions(recovering, initial))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 4L, SECOND, 3L));
        assertThat(initialEvidence(db, recovering, FIRST)).isNull();

        // Two independently connected owners of the same current revision race initial observations.
        var race = stream();
        assertThat(states.createState(race)).isTrue();
        var other = Map.of(FIRST, new CdcInitialPosition(Origin.LATEST, 2, 20, 20),
                SECOND, new CdcInitialPosition(Origin.EARLIEST, 5, 9, 5));
        var ready = new CountDownLatch(2);
        var peers = Executors.newFixedThreadPool(2);
        try {
            var left = peers.submit(() -> initializeTogether(db, race, initial, ready));
            var right = peers.submit(() -> initializeTogether(db, race, other, ready));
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
        assertThatThrownBy(() -> offsets.initializePositions(race, initial)).isInstanceOf(StaleEpochException.class);
        assertThat(offsets.initializePositions(fresh, other))
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 20L, SECOND, 5L));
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
            Map<TopicPartitionOffset, CdcInitialPosition> positions, CountDownLatch ready) throws InterruptedException {
        ready.countDown();
        if (!ready.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Concurrent initial position fixture did not start");
        }
        return new JdbcStreamOffsetStore(db).initializePositions(stream, positions);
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
                Optional.empty(), Optional.empty());
        return intent(stream, source);
    }

    static WriteCommitEntry intent(StreamState stream, CdcSourceCommitIdentity source) {
        String id = "receipt-" + UUID.randomUUID();
        var authority = CoordinatorWriteReceiptFixtures.receipt();
        byte[] output = {42};
        var fragments = List.of(new byte[]{1});
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, stream.tenantId(),
                "fixture", "schema.table", "INSERT", 1L, output, stream.creatorIdentity(), authority, null, source),
                fragments);
        return new WriteCommitEntry(id, "fixture", "schema.table", WriteCommitState.PENDING, System.currentTimeMillis(),
                fragments, "INSERT", fingerprint, stream.tenantId(), stream.creatorIdentity(), authority,
                1L, output, fingerprint, null, null, 0L, null, null, source);
    }
}
