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
