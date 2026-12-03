package org.pangrova.persistence.streaming.postgresql;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.stream.Stream;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@Tag("integration")
class JdbcStreamOffsetStoreTest extends ContainerTestBase {

    private DataSource dataSource;
    private JdbcStreamOffsetStore offsetStore;
    private JdbcStreamStateStore stateStore;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = SharedPostgresContainer.migratedDataSource("stream_offset");
        stateStore = new JdbcStreamStateStore(dataSource);
        offsetStore = new JdbcStreamOffsetStore(dataSource);
    }

    @Test
    void initializeAndLoadOffsetsRoundTrip() {
        var state = insertParentStream("stream-1");

        TopicPartitionOffset tp0 = new TopicPartitionOffset("orders", 0);
        TopicPartitionOffset tp1 = new TopicPartitionOffset("orders", 1);
        freeze(offsetStore, state, Map.of(tp0, earliest(100), tp1, earliest(200)));

        Map<TopicPartitionOffset, Long> loaded = offsetStore.loadOffsets("stream-1");
        assertThat(loaded).hasSize(2);
        assertThat(loaded.get(tp0)).isEqualTo(100L);
        assertThat(loaded.get(tp1)).isEqualTo(200L);
    }

    @Test
    void loadOffsetsReturnsEmptyForMissing() {
        Map<TopicPartitionOffset, Long> loaded = offsetStore.loadOffsets("nonexistent");
        assertThat(loaded).isEmpty();
    }

    @Test
    void initializationKeepsOriginalPosition() {
        var state = insertParentStream("stream-u");

        TopicPartitionOffset tp = new TopicPartitionOffset("orders", 0);
        var first = new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 200, 50);
        var later = new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 200, 150);
        freeze(offsetStore, state, Map.of(tp, first));
        freeze(offsetStore, state, Map.of(tp, later));

        Map<TopicPartitionOffset, Long> loaded = offsetStore.loadOffsets("stream-u");
        assertThat(loaded.get(tp)).isEqualTo(50L);
    }

    @Test
    void initializePositionsIsAtomicBatch() {
        var state = insertParentStream("stream-batch");

        TopicPartitionOffset tp0 = new TopicPartitionOffset("topic-a", 0);
        TopicPartitionOffset tp1 = new TopicPartitionOffset("topic-a", 1);
        TopicPartitionOffset tp2 = new TopicPartitionOffset("topic-a", 2);

        freeze(offsetStore, state,
                Map.of(tp0, earliest(10), tp1, earliest(20), tp2, earliest(30)));

        Map<TopicPartitionOffset, Long> loaded = offsetStore.loadOffsets("stream-batch");
        assertThat(loaded).hasSize(3);
        assertThat(loaded.get(tp0)).isEqualTo(10L);
        assertThat(loaded.get(tp1)).isEqualTo(20L);
        assertThat(loaded.get(tp2)).isEqualTo(30L);
    }

    @Test
    void deletingStreamRemovesItsOffsets() {
        var state = insertParentStream("stream-del");

        TopicPartitionOffset tp0 = new TopicPartitionOffset("orders", 0);
        TopicPartitionOffset tp1 = new TopicPartitionOffset("orders", 1);
        freeze(offsetStore, state, Map.of(tp0, earliest(100), tp1, earliest(200)));

        assertThat(stateStore.delete(state)).isTrue();

        Map<TopicPartitionOffset, Long> loaded = offsetStore.loadOffsets("stream-del");
        assertThat(loaded).isEmpty();
    }

    @Test
    void incompleteFirstObservationDoesNotEnrollAndKnownIdleObservationIsNoOp() throws SQLException {
        var state = insertParentStream("stream-empty");
        var partition = new TopicPartitionOffset("orders", 0);
        var first = Map.of(partition, earliest(10));
        var observed = inventory(state, first);
        assertThatThrownBy(() -> offsetStore.freezeObservedPositions(state, observed, Map.of()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("complete observed source");
        assertThat(offsetStore.loadOffsets(state.streamName())).isEmpty();
        try (var connection = dataSource.getConnection(); var query = connection.prepareStatement(
                "SELECT source_incarnation FROM ingestion_stream_state WHERE stream_name=?")) {
            query.setString(1, state.streamName());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isNull();
            }
        }
        assertThat(freeze(offsetStore, state, first)).containsExactlyEntriesOf(Map.of(partition, 10L));
        assertThat(offsetStore.freezeObservedPositions(state, observed, Map.of()))
                .containsExactlyEntriesOf(Map.of(partition, 10L));
    }

    @Test
    void multipleStreamsIsolated() {
        var first = insertParentStream("stream-x");
        var second = insertParentStream("stream-y");

        TopicPartitionOffset tp = new TopicPartitionOffset("shared-topic", 0);
        freeze(offsetStore, first, Map.of(tp, earliest(100)));
        freeze(offsetStore, second, Map.of(tp, earliest(999)));

        assertThat(offsetStore.loadOffsets("stream-x").get(tp)).isEqualTo(100L);
        assertThat(offsetStore.loadOffsets("stream-y").get(tp)).isEqualTo(999L);
    }

    @Test
    void initializedPositionCannotRewindOrBeRemovedBeforeDroppingStream() throws SQLException {
        var state = insertParentStream("stream-immutable");
        var partition = new TopicPartitionOffset("orders", 0);
        freeze(offsetStore, state, Map.of(partition, earliest(10)));
        try (var connection = dataSource.getConnection();
                var rewind = connection.prepareStatement("UPDATE ingestion_stream_offsets SET committed_offset=9 "
                        + "WHERE stream_name=? AND topic=? AND partition_id=?");
                var remove = connection.prepareStatement("DELETE FROM ingestion_stream_offsets "
                        + "WHERE stream_name=? AND topic=? AND partition_id=?")) {
            for (var statement : java.util.List.of(rewind, remove)) {
                statement.setString(1, state.streamName());
                statement.setString(2, partition.topic());
                statement.setInt(3, partition.partition());
            }
            assertThatThrownBy(rewind::executeUpdate)
                    .hasMessageContaining("The original CDC initial position and its progress are immutable");
            assertThatThrownBy(remove::executeUpdate)
                    .hasMessageContaining("An initialized CDC checkpoint is retained until its stream is dropped");
        }
        assertThat(offsetStore.loadOffsets(state.streamName())).containsExactlyEntriesOf(Map.of(partition, 10L));
        assertThat(stateStore.delete(state)).isTrue();
        assertThat(offsetStore.loadOffsets(state.streamName())).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("transactionFailures")
    void failedBatchDoesNotCommitOffsets(Throwable failure, SQLException rollbackFailure) {
        var state = insertParentStream("stream-failure");
        var source = JdbcMutationFault.afterMutation(dataSource,
                "INSERT INTO ingestion_stream_offsets", failure, rollbackFailure);
        var failingStore = new JdbcStreamOffsetStore(source);
        Throwable caught = catchThrowable(() -> freeze(failingStore, state,
                Map.of(new TopicPartitionOffset("orders", 0), earliest(10),
                        new TopicPartitionOffset("orders", 1), earliest(20))));

        assertThat(offsetStore.loadOffsets("stream-failure")).isEmpty();
        if (failure instanceof SQLException) {
            assertThat(caught).isInstanceOf(StreamingStoreException.class).hasCause(failure);
        } else {
            assertThat(caught).isSameAs(failure);
        }
        assertThat(failure.getSuppressed()).containsExactly(
                rollbackFailure == null ? new Throwable[0] : new Throwable[]{rollbackFailure});
    }

    private static Stream<Arguments> transactionFailures() {
        return Stream.of(false, true).flatMap(failRollback -> Stream.of(
                new SQLException("after batch"), new IllegalStateException("after batch"),
                new AssertionError("after batch")).map(failure -> Arguments.of(failure,
                        failRollback ? new SQLException("rollback unavailable") : null)));
    }

    private static Map<TopicPartitionOffset, Long> freeze(JdbcStreamOffsetStore offsets, StreamState state,
            Map<TopicPartitionOffset, CdcInitialPosition> positions) {
        return offsets.freezeObservedPositions(state, inventory(state, positions), positions);
    }

    private static CdcSourceInventory inventory(StreamState state,
            Map<TopicPartitionOffset, CdcInitialPosition> positions) {
        return new CdcSourceInventory(state.sourceProvider(), "fixture-physical-source",
                positions.entrySet().stream().map(entry -> new CdcSourceInventory.PartitionExtent(
                        entry.getKey().topic(), entry.getKey().partition(), entry.getValue().beginOffset(),
                        entry.getValue().endOffset())).toList());
    }

    private static CdcInitialPosition earliest(long observedStart) {
        return new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, observedStart, observedStart, observedStart);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private StreamState insertParentStream(String streamName) {
        Instant now = Instant.now();
        StreamState state = new StreamState(
                streamName, "tenant-test", "checkpoint-" + streamName,
                StreamLifecycleState.RUNNING,
                "catalog.schema.t", "kafka",
                Map.of("bootstrap.servers", "b:9092", "topic", "t"),
                "debezium-json",
                Map.of(), "user", "coord",
                0, 0, null,
                0L, 0L, 0L, null,
                now, now);
        stateStore.createState(state);
        return state;
    }
}
