package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamAction;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamStatement;
import org.pangrova.parser.api.ast.statement.stream.CreateStreamStatement;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.StreamDdlContext;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;

import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamDdlLifecycleIntegrationTest {
    private final StreamStateStore states = new Definitions();
    private StreamState state;

    @BeforeEach
    void setUp() throws Exception {
        state = StreamState.builder().sourceProvider("kafka").streamName("orders-stream").tenantId("tenant")
                .lifecycleState(StreamLifecycleState.RUNNING).targetTable("catalog.db.orders")
                .sourceProperties(Map.of()).sourceFormat("debezium-json").creatorIdentity("creator")
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
        assertThat(states.createState(state)).isTrue();
    }

    @Test
    void invalidSourcesAndFormatsAreRejectedBeforePersistence() {
        var ddl = ddl();
        var invalidFormat = new CreateStreamStatement(Identifier.of("unsupported"), false, "kafka",
                Map.of("bootstrap.servers", "unused:9092", "topic", "orders"), "debezium-avro",
                Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(invalidFormat, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("debezium-avro");
        var unknownSource = new CreateStreamStatement(Identifier.of("unsupported"), false, "audit_feed",
                Map.of("channel", "orders"), "debezium-json", Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(unknownSource, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("audit_feed");
        var invalidKafka = new CreateStreamStatement(Identifier.of("unsupported"), false, "kafka",
                Map.of("topic", "orders"), "debezium-json", Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(invalidKafka, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("bootstrap.servers");
        assertThat(states.loadState("unsupported")).isEmpty();
    }

    @Test
    void configurationChangeFencesOldCallbacksAndPreservesCheckpointIdentity() {
        ddl().alter(new AlterStreamStatement(Identifier.of(state.streamName()),
                new AlterStreamAction.SetProperties(Map.of("batch_size", "5"))), state.tenantId());
        var updated = states.loadState(state.streamName()).orElseThrow();
        assertThat(updated.streamProperties()).containsEntry("batch_size", "5");
        assertThat(updated.epoch()).isEqualTo(state.epoch() + 1);
        assertThat(updated.checkpointId()).isEqualTo(state.checkpointId());
        assertThatThrownBy(() -> states.saveState(state.withError("old failure")))
                .isInstanceOf(StaleEpochException.class);
    }

    @Test
    void batchSizeIsValidatedBeforeCreateSetAndResumeWithoutChangingTheCheckpoint() {
        var ddl = ddl();
        String tenant = state.tenantId();
        for (String invalid : List.of("0", "-1", "1001", "1.5", "wrong", "999999999999999999999")) {
            var settings = Map.of("batch_size", invalid);
            assertThatThrownBy(() -> ddl.create(create("invalid-batch", false, settings), tenant, "creator"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
            assertThat(states.loadState("invalid-batch")).isEmpty();
            assertThatThrownBy(() -> ddl.alter(alter(state.streamName(), new AlterStreamAction.SetProperties(settings)),
                    tenant)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
            assertThat(states.loadState(state.streamName())).contains(state);
        }
        ddl.create(create("bounded-batch", false, Map.of("batch_size", "3")), tenant, "creator");
        var original = states.loadState("bounded-batch").orElseThrow();
        assertThat(original.batchOffsetsPerPartition()).isEqualTo(3);
        ddl.alter(alter("bounded-batch", new AlterStreamAction.SetProperties(Map.of("batch_size", "1"))), tenant);
        var changed = states.loadState("bounded-batch").orElseThrow();
        assertThat(changed.batchOffsetsPerPartition()).isOne();
        assertThat(changed.checkpointId()).isEqualTo(original.checkpointId());
        assertThat(changed.epoch()).isEqualTo(original.epoch() + 1);

        var legacy = state.toBuilder().streamName("old-invalid").checkpointId("old-invalid-checkpoint")
                .lifecycleState(StreamLifecycleState.SUSPENDED).streamProperties(Map.of("batch_size", "10000")).build();
        assertThat(states.createState(legacy)).isTrue();
        assertThatThrownBy(() -> ddl.alter(alter("old-invalid", new AlterStreamAction.Resume()), tenant))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
        assertThat(states.loadState("old-invalid")).contains(legacy);
        ddl.alter(alter("old-invalid", new AlterStreamAction.SetProperties(Map.of("batch_size", "1000"))), tenant);
        ddl.alter(alter("old-invalid", new AlterStreamAction.Resume()), tenant);
        var repaired = states.loadState("old-invalid").orElseThrow();
        assertThat(repaired.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
        assertThat(repaired.batchOffsetsPerPartition()).isEqualTo(1_000);
        assertThat(repaired.checkpointId()).isEqualTo(legacy.checkpointId());
    }

    private static CreateStreamStatement create(String streamName, boolean ifNotExists) {
        return create(streamName, ifNotExists, Map.of());
    }

    private static CreateStreamStatement create(String streamName, boolean ifNotExists,
            Map<String, String> properties) {
        return new CreateStreamStatement(Identifier.of(streamName), ifNotExists, "kafka",
                Map.of("bootstrap.servers", "unused:9092", "topic", "orders"), "debezium-json",
                Identifier.of("orders"), properties);
    }

    private static AlterStreamStatement alter(String streamName, AlterStreamAction action) {
        return new AlterStreamStatement(Identifier.of(streamName), action);
    }

    private StreamDdlExecutor ddl() {
        return ddl(states);
    }

    private StreamDdlExecutor ddl(StreamStateStore store) {
        var loader = getClass().getClassLoader();
        return new StreamDdlExecutor(new StreamDdlContext(store, CdcRecordConverterRegistry.discover(loader),
                CdcSourceRegistry.discover(loader)));
    }

    /** Only the DDL executor changes these rows. The adapter enforces its expected epoch. */
    private static final class Definitions implements StreamStateStore {
        private final Map<String, StreamState> current = new java.util.HashMap<>();

        @Override public boolean createState(StreamState state) {
            return current.putIfAbsent(state.streamName(), state) == null;
        }
        @Override public void saveState(StreamState state) {
            saveStateIfEpoch(state, state.epoch());
        }
        @Override public java.util.Optional<StreamState> loadState(String name) {
            return java.util.Optional.ofNullable(current.get(name));
        }
        @Override public List<StreamState> listByTenant(String tenant) {
            return current.values().stream().filter(row -> tenant.equals(row.tenantId())).toList();
        }
        @Override public boolean delete(StreamState state) {
            return current.remove(state.streamName(), state);
        }
        @Override public void saveStateIfEpoch(StreamState state, long expectedEpoch) {
            var prior = current.get(state.streamName());
            if (prior == null || prior.epoch() != expectedEpoch) {
                throw new StaleEpochException(state.streamName(), expectedEpoch);
            }
            current.put(state.streamName(), state);
        }
    }
}
