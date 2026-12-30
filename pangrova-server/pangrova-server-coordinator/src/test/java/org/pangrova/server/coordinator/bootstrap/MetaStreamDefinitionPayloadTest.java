package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.metastore.client.StreamDefinitionClient.Table;
import org.pangrova.streaming.api.checkpoint.StreamDefinition;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaStreamDefinitionPayloadTest {
    private static final UUID ID = UUID.fromString("d7877b14-d7a7-4918-b00b-10b251135f23");
    private static final Scope SCOPE = new Scope("tenant", "owner", 5);
    private static final Instant CREATED = Instant.parse("2026-01-01T00:00:01.123456789Z");
    private static final Instant UPDATED = CREATED.plusSeconds(300);
    private static final Table TARGET = new Table("lake", "sales", "orders");
    // Exact original JSON emitted by the Coordinator's v1 stream declaration writer.
    private static final String ORIGINAL = "{\"version\":1,\"tenant\":\"tenant\",\"owner\":\"owner\",\"name\":\"orders\","
            + "\"checkpoint\":\"d7877b14-d7a7-4918-b00b-10b251135f23\",\"target\":\"lake.sales.orders\","
            + "\"provider\":\"kafka\",\"format\":\"debezium-json\",\"source\":{\"a\":\"1\",\"z\":\"last\"},"
            + "\"properties\":{\"batch_size\":\"9\",\"label\":\"é\"}}";

    @Test
    void durableBytesMatchOriginalWriterRegardlessOfOptionOrder() throws IOException {
        var state = state(false).toBuilder().sourceProperties(Map.of("z", "last", "a", "1"))
                .streamProperties(Map.of("label", "é", "batch_size", "9")).build();
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(StreamDefinition.from(state, ID));
        assertThat(bytes).containsExactly(ORIGINAL.getBytes(StandardCharsets.UTF_8));
        assertThat(MetaStreamDefinitions.decodeOriginal(SCOPE, row(false), bytes)).isEqualTo(state);
    }

    @Test
    void frozenDeclarationDoesNotBorrowMutableOptions() {
        var source = new HashMap<>(Map.of("topic", "orders"));
        var properties = new HashMap<>(Map.of("batch_size", "9"));
        var data = new StreamDefinition(1, "tenant", "owner", "orders", ID, "lake.sales.orders",
                "kafka", "debezium-json", source, properties);
        source.clear();
        properties.clear();
        assertThat(data.source()).containsExactlyEntriesOf(Map.of("topic", "orders"));
        assertThat(data.properties()).containsExactlyEntriesOf(Map.of("batch_size", "9"));
        assertThatThrownBy(() -> data.properties().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void readsExistingBytesWithObservedStateAndOriginalNanosecondTimes() throws IOException {
        var original = ORIGINAL.getBytes(StandardCharsets.UTF_8);
        assertThat(MetaStreamDefinitions.decodeOriginal(SCOPE, row(false), original)).isEqualTo(state(false));
        assertThat(MetaStreamDefinitions.decodeOriginal(SCOPE, row(true), original)).isEqualTo(state(true));
    }

    @Test
    void preservesOptionDefaultsAndInvalidValueDiagnostics() throws IOException {
        var absent = ORIGINAL.substring(0, ORIGINAL.indexOf(",\"properties\"")) + "}";
        var state = MetaStreamDefinitions.decodeOriginal(SCOPE, row(false), absent.getBytes(StandardCharsets.UTF_8));
        assertThat(state.streamProperties()).isEmpty();
        assertThat(state.batchOffsetsPerPartition()).isEqualTo(StreamState.MAX_BATCH_OFFSETS_PER_PARTITION);
        var badSize = ORIGINAL.replace("\"9\"", "\"1001\"");
        assertThatThrownBy(() -> MetaStreamDefinitions.decodeOriginal(SCOPE, row(false),
                badSize.getBytes(StandardCharsets.UTF_8))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batch_size");
        var badVersion = badSize.replace("version\":1", "version\":2");
        assertThatThrownBy(() -> MetaStreamDefinitions.decodeOriginal(SCOPE, row(false),
                badVersion.getBytes(StandardCharsets.UTF_8))).isInstanceOf(IOException.class)
                .hasMessage("Changed stream identity");
    }

    private static Definition row(boolean suspended) {
        return new Definition("orders", ID, 3, suspended, TARGET, null, null,
                CREATED, UPDATED, Optional.empty(), Optional.empty());
    }

    private static StreamState state(boolean suspended) {
        return StreamState.builder().streamName("orders").tenantId("tenant").creatorIdentity("owner")
                .checkpointId("stream:" + ID).targetTable("lake.sales.orders").sourceProvider("kafka")
                .sourceFormat("debezium-json").sourceProperties(Map.of("a", "1", "z", "last"))
                .streamProperties(Map.of("batch_size", "9", "label", "é")).schemaVersion(1)
                .createdAt(CREATED).updatedAt(UPDATED).epoch(3).coordinatorId("")
                .lifecycleState(suspended ? StreamLifecycleState.SUSPENDED : StreamLifecycleState.RUNNING)
                .build();
    }
}
