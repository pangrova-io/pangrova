package org.pangrova.persistence.streaming.postgresql;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import org.pangrova.common.exception.StaleEpochException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.commit.CdcBatchCheckpoint;
import org.pangrova.streaming.api.commit.OffsetRange;
import org.pangrova.streaming.api.commit.PrepareToken;
import org.pangrova.streaming.api.commit.SourceId;
import org.pangrova.streaming.api.enums.CdcCommitState;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
class JdbcStreamStateStoreTest extends ContainerTestBase {

    private DataSource dataSource;
    private JdbcStreamStateStore store;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = SharedPostgresContainer.migratedDataSource("stream_state");
        store = new JdbcStreamStateStore(dataSource);
    }

    @Test
    void deletingStreamDropsCachedOffsetsAndKeepsItsExactCommittedCheckpoint() {
        StreamState state = newState("orders", "tenant-a").withLifecycleState(StreamLifecycleState.RUNNING);
        assertThat(store.createState(state)).isTrue();
        var partition = new TopicPartitionOffset("orders", 0);
        var offsets = new JdbcStreamOffsetStore(dataSource);
        offsets.freezeObservedPositions(state, new CdcSourceInventory(state.sourceProvider(), "fixture-physical-source",
                java.util.List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 11, 11))),
                Map.of(partition, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 11, 11, 11)));
        assertThat(offsets.loadOffsets(state.streamName())).containsEntry(partition, 11L);
        var journal = new JdbcCdcCommitStateStore(dataSource);
        var source = new SourceId(state.checkpointId());
        var checkpoint = new CdcBatchCheckpoint(List.of(new OffsetRange("orders", 0, 0L, 10L)));
        var token = new PrepareToken(java.util.UUID.randomUUID(), source, checkpoint, Instant.now().plusSeconds(60));
        assertThat(journal.insert(token, CdcCommitState.COMMITTED)).isTrue();

        var current = store.loadState(state.streamName()).orElseThrow();
        assertThat(current.sourceProvider()).isEqualTo("kafka");
        assertThat(current.checkpointId()).isEqualTo(state.checkpointId()).isNotEqualTo(state.streamName());
        assertThat(store.delete(current)).isTrue();
        assertThat(offsets.loadOffsets(state.streamName())).isEmpty();
        assertThat(journal.findStateById(token.id())).contains(CdcCommitState.COMMITTED);
        assertThat(journal.findLastCommittedOffsets(source)).containsExactlyEntriesOf(Map.of(partition, 11L));

        var replacement = newState(state.streamName(), state.tenantId());
        assertThat(store.createState(replacement)).isTrue();
        assertThat(journal.findLastCommittedOffsets(new SourceId(replacement.checkpointId()))).isEmpty();
    }

    @Test
    void storesTheSelectedSourceAcrossLifecycleUpdates() {
        StreamState source = newState("source-id", "tenant-1").toBuilder()
                .sourceProvider("audit_feed").sourceProperties(Map.of("channel", "changes")).build();
        assertThat(store.createState(source)).isTrue();
        store.saveState(source.withLifecycleState(StreamLifecycleState.RUNNING));
        assertThat(store.loadState(source.streamName()).orElseThrow().sourceProvider()).isEqualTo("audit_feed");
    }

    @Test
    void saveAndLoadRoundTrip() {
        StreamState state = newState("stream-1", "tenant-a");
        store.createState(state);

        Optional<StreamState> loaded = store.loadState("stream-1");
        assertThat(loaded).isPresent();
        StreamState got = loaded.get();
        assertThat(got.streamName()).isEqualTo("stream-1");
        assertThat(got.tenantId()).isEqualTo("tenant-a");
        assertThat(got.lifecycleState()).isEqualTo(StreamLifecycleState.CREATING);
        assertThat(got.targetTable()).isEqualTo("catalog.schema.orders");
        assertThat(got.sourceProperties()).containsEntry("bootstrap.servers", "broker:9092");
        assertThat(got.sourceProperties()).containsEntry("topic", "orders-cdc");
        assertThat(got.sourceFormat()).isEqualTo("debezium-json");
        assertThat(got.streamProperties()).containsEntry("batch_size", "1000");
        assertThat(got.creatorIdentity()).isEqualTo("user-1");
        assertThat(got.coordinatorId()).isEqualTo("coord-1");
        assertThat(got.epoch()).isEqualTo(0L);
        assertThat(got.schemaVersion()).isEqualTo(1);
        assertThat(got.recordsConsumed()).isEqualTo(0L);
        assertThat(got.recordsWritten()).isEqualTo(0L);
        assertThat(got.recordsDeadLettered()).isEqualTo(0L);
    }

    @Test
    void loadStateReturnsEmptyForMissing() {
        assertThat(store.loadState("nonexistent")).isEmpty();
    }

    @Test
    void saveStateUpdatesTheSameIncarnation() {
        StreamState original = newState("stream-u", "tenant-a");
        store.createState(original);

        StreamState updated = original.withLifecycleState(StreamLifecycleState.RUNNING);
        store.saveState(updated);

        StreamState got = store.loadState("stream-u").orElseThrow();
        assertThat(got.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
    }

    @Test
    void listByTenantFiltersCorrectly() {
        store.createState(newState("s-a1", "tenant-a"));
        store.createState(newState("s-a2", "tenant-a"));
        store.createState(newState("s-b1", "tenant-b"));

        List<StreamState> tenantA = store.listByTenant("tenant-a");
        assertThat(tenantA).hasSize(2);
        assertThat(tenantA).allMatch(s -> s.tenantId().equals("tenant-a"));

        List<StreamState> tenantB = store.listByTenant("tenant-b");
        assertThat(tenantB).hasSize(1);
        assertThat(tenantB.get(0).streamName()).isEqualTo("s-b1");
    }

    @Test
    void deleteRemovesEntry() {
        store.createState(newState("s-del", "t"));
        assertThat(store.loadState("s-del")).isPresent();

        boolean deleted = store.delete(store.loadState("s-del").orElseThrow());
        assertThat(deleted).isTrue();
        assertThat(store.loadState("s-del")).isEmpty();
    }

    @Test
    void deleteReturnsFalseForMissing() {
        assertThat(store.delete(newState("nonexistent", "t"))).isFalse();
    }

    @Test
    void saveStateIfEpochSucceedsWithMatchingEpoch() {
        StreamState original = newState("s-cas", "t");
        store.createState(original);

        StreamState updated = original.toBuilder()
                .lifecycleState(StreamLifecycleState.RUNNING)
                .epoch(1)
                .updatedAt(Instant.now())
                .build();
        store.saveStateIfEpoch(updated, 0L);

        StreamState got = store.loadState("s-cas").orElseThrow();
        assertThat(got.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
        assertThat(got.epoch()).isEqualTo(1L);
    }

    @Test
    void saveStateIfEpochThrowsOnStaleEpoch() {
        StreamState original = newState("s-stale", "t");
        store.createState(original);

        StreamState updated = original.toBuilder()
                .lifecycleState(StreamLifecycleState.RUNNING)
                .epoch(1)
                .updatedAt(Instant.now())
                .build();

        assertThatThrownBy(() -> store.saveStateIfEpoch(updated, 999L))
                .isInstanceOf(StaleEpochException.class);

        StreamState got = store.loadState("s-stale").orElseThrow();
        assertThat(got.epoch()).isEqualTo(0L);
        assertThat(got.lifecycleState()).isEqualTo(StreamLifecycleState.CREATING);
    }

    @Test
    void sourcePropertiesWithSpecialCharactersRoundTrip() {
        Map<String, String> props = Map.of(
                "bootstrap.servers", "broker1:9092,broker2:9092",
                "key.with=equals", "value=with=equals",
                "key.with\nnewline", "value\nwith\nnewlines");
        StreamState state = newState("s-special", "t").toBuilder()
                .sourceProperties(props)
                .build();
        store.createState(state);

        StreamState got = store.loadState("s-special").orElseThrow();
        assertThat(got.sourceProperties()).isEqualTo(props);
    }

    @Test
    void eventPropertiesMatchThePostgresCustodyPredicateAfterAnEpochChange() throws Exception {
        var state = newState("events", "t").toBuilder()
                .streamProperties(Map.of("cdc.target.kind", " event_table ", "key", "one=two\nthree"))
                .sourceProperties(Map.of("topic", "events", "group.id", "reader"))
                .build();
        assertThat(store.createState(state)).isTrue();
        var stored = store.loadState("events").orElseThrow();
        assertThat(stored.streamProperties()).containsEntry("cdc.target.kind", "EVENT_TABLE")
                .containsEntry("key", "one=two\nthree");
        store.saveStateIfEpoch(stored.withReacquisition("another"), stored.epoch());
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT source_properties::jsonb->>'topic', stream_properties::jsonb->>'cdc.target.kind'
                FROM ingestion_stream_state WHERE stream_name='events' AND epoch=?
                """)) {
            statement.setLong(1, state.epoch() + 1);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("events");
                assertThat(rows.getString(2)).isEqualTo("EVENT_TABLE");
            }
        }
    }

    @Test
    void rejectsCorruptPropertiesWithoutCoercingOrDroppingEntries() {
        for (String invalid : List.of("key=value", "[]", "null", "{\"a\":1}", "{\"a\":null}",
                "{\"a\":\"b\",\"a\":\"c\"}", "{} {}")) {
            assertThatThrownBy(() -> JdbcStreamStateStore.deserializeMap(invalid))
                    .isInstanceOf(StreamingStoreException.class);
        }
    }

    @Test
    void emptyStreamPropertiesRoundTrip() {
        StreamState state = newState("s-empty-props", "t").toBuilder()
                .streamProperties(Map.of())
                .build();
        store.createState(state);

        StreamState got = store.loadState("s-empty-props").orElseThrow();
        assertThat(got.streamProperties()).isEmpty();
    }

    @Test
    void nullableFieldsRoundTrip() {
        StreamState state = StreamState.builder().sourceProvider("kafka")
                .streamName("s-nulls")
                .tenantId("t")
                .lifecycleState(StreamLifecycleState.CREATING)
                .targetTable("catalog.schema.t")
                .sourceProperties(Map.of("bootstrap.servers", "b:9092", "topic", "t"))
                .sourceFormat("debezium-json")
                .streamProperties(Map.of())
                .creatorIdentity(null)
                .coordinatorId(null)
                .epoch(0)
                .schemaVersion(0)
                .errorMessage(null)
                .lastOffsetCommitTime(null)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
        store.createState(state);

        StreamState got = store.loadState("s-nulls").orElseThrow();
        assertThat(got.creatorIdentity()).isNull();
        assertThat(got.coordinatorId()).isNull();
        assertThat(got.errorMessage()).isNull();
        assertThat(got.lastOffsetCommitTime()).isNull();
    }

    // ── Helpers ──────────────────────────────────────────────────────

    @Test
    void deletedIncarnationCannotBeResurrectedOrOverwriteItsReplacement() {
        var original = newState("recreated", "tenant-a");
        assertThat(store.createState(original)).isTrue();
        assertThat(store.delete(original)).isTrue();
        assertThatThrownBy(() -> store.saveState(original.withError("late failure")))
                .isInstanceOf(StaleEpochException.class);
        assertThat(store.loadState(original.streamName())).isEmpty();

        var replacement = newState("recreated", "tenant-b");
        assertThat(replacement.checkpointId()).isNotEqualTo(original.checkpointId());
        assertThat(store.createState(replacement)).isTrue();
        assertThat(store.createState(original)).isFalse();
        assertThatThrownBy(() -> store.saveState(original.withError("late failure")))
                .isInstanceOf(StaleEpochException.class);
        assertThatThrownBy(() -> store.saveStateIfEpoch(original, replacement.epoch()))
                .isInstanceOf(StaleEpochException.class);
        assertThat(store.delete(original)).isFalse();
        var loaded = store.loadState(original.streamName()).orElseThrow();
        assertThat(loaded.checkpointId()).isEqualTo(replacement.checkpointId());
        assertThat(loaded.tenantId()).isEqualTo("tenant-b");
        assertThat(loaded.errorMessage()).isNull();
    }

    @Test
    void ordinaryUpdateAndDeleteCannotBypassTenantOrEpochFences() {
        var original = newState("fenced", "tenant-a");
        assertThat(store.createState(original)).isTrue();
        var forged = original.toBuilder().tenantId("tenant-b").build();
        assertThatThrownBy(() -> store.saveStateIfEpoch(forged, original.epoch()))
                .isInstanceOf(StaleEpochException.class);
        assertThat(store.delete(forged)).isFalse();
        var reacquired = original.withReacquisition("another-coordinator");
        store.saveStateIfEpoch(reacquired, original.epoch());
        assertThat(reacquired.checkpointId()).isEqualTo(original.checkpointId());
        assertThatThrownBy(() -> store.saveState(original.withError("old owner")))
                .isInstanceOf(StaleEpochException.class);
        assertThat(store.delete(original)).isFalse();
        assertThat(store.loadState(original.streamName()).orElseThrow().epoch()).isEqualTo(reacquired.epoch());
    }

    private static StreamState newState(String name, String tenantId) {
        Instant now = Instant.now();
        return new StreamState(
                name, tenantId, "stream:" + java.util.UUID.randomUUID(),
                StreamLifecycleState.CREATING,
                "catalog.schema.orders", "kafka",
                Map.of("bootstrap.servers", "broker:9092", "topic", "orders-cdc"),
                "debezium-json",
                Map.of("batch_size", "1000"),
                "user-1", "coord-1",
                0, 1, null,
                0L, 0L, 0L, null,
                now, now);
    }
}
