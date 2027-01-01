package org.pangrova.coordinator.metadata;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.ddl.ManagedIndexDeclarations;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowIndexesTask;
import org.pangrova.coordinator.query.execution.dispatch.task.stream.ShowStreamsTask;
import org.pangrova.coordinator.query.execution.dispatch.task.stream.DescribeStreamTask;
import org.pangrova.coordinator.streaming.enums.EventWorkerCapacity;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.parser.api.ast.statement.stream.ShowStreamsStatement;
import org.pangrova.parser.api.ast.statement.stream.DescribeStreamStatement;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.streaming.api.checkpoint.StreamDefinition;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.StreamDdlContext;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Metadata task execution and Arrow result publication from typed definitions. */
class MetadataStoreShowResultSchemaIntegrationTest extends ContainerTestBase {
    @Test
    void emptyAndMixedIndexListingUsesTheDeclaredSchema() throws Exception {
        verifyIndexSchemas();
    }

    @Test
    void emptyAndPopulatedStreamListingUsesTheDeclaredSchema() throws Exception {
        verifyStreamSchemas();
    }

    static void verifyIndexSchemas() throws Exception {
        var selected = new java.util.ArrayList<IndexDescriptor>();
        try (var results = new MetadataShowResultSchemaTest.ResultHarness()) {
            MetadataTask<ShowIndexesStatement> task = (statement, context) -> ShowIndexesTask.result(statement,
                    selected.stream().sorted(java.util.Comparator.comparing(IndexDescriptor::indexName))
                            .map(index -> ManagedIndexDeclarations.show(index, statement.withStatus())).toList());
            var stmt = new ShowIndexesStatement(Identifier.of("test_cat", "default", "orders"));
            List<String> columns = List.of("index_name", "index_type", "columns", "state",
                    "stale_reason", "created_at", "algorithm", "metric", "index_id", "generation",
                    "build_snapshot_id", "last_indexed_snapshot_id", "updated_at");
            Map<String, ArrowType> types = Map.of("generation", new ArrowType.Int(32, true));
            assertThat(results.execute(stmt, task, columns, types)).isEmpty();

            selected.add(descriptor("scalar", IndexType.BLOOM_FILTER, Map.of()));
            assertThat(results.execute(stmt, task, columns, types)).hasSize(1)
                    .allSatisfy(row -> {
                        assertThat(row.get(0)).isEqualTo("scalar");
                        assertThat(row.get(6)).isEmpty();
                        assertThat(row.get(7)).isEmpty();
                        assertThat(row.subList(8, 13)).containsExactly(
                                "show-index-scalar", "0", "snap-1", "snap-1", Instant.EPOCH.toString());
                    });
            selected.add(descriptor("vector", IndexType.VECTOR, Map.of("algorithm", "hnsw", "metric", "cosine")));
            selected.add(descriptor("inverted", IndexType.INVERTED, Map.of("analyzer", "standard")));
            var rows = results.execute(stmt, task, columns, types);
            assertThat(rows).hasSize(3);
            assertThat(rows.stream().filter(row -> row.get(0).equals("vector")).findFirst().orElseThrow().subList(6, 8))
                    .containsExactly("hnsw", "cosine");
            assertThat(rows.stream().filter(row -> row.get(0).equals("scalar")).findFirst().orElseThrow().subList(6, 8))
                    .containsExactly("", "");
            assertThat(rows.stream().filter(row -> row.get(0).equals("inverted")).findFirst().orElseThrow().subList(6, 8))
                    .containsExactly("standard", "");

        }
    }

    private static IndexDescriptor descriptor(String name, IndexType type, Map<String, String> properties) {
        return new IndexDescriptor("show-index-" + name, name, "test_cat", "default", "orders", List.of("id"),
                type, properties, IndexState.READY, null, 0, "snap-1", "snap-1",
                Instant.EPOCH, Instant.EPOCH, "tenant-a");
    }

    static void verifyStreamSchemas() throws Exception {
        var states = new SelectedRows();
        try (var results = new MetadataShowResultSchemaTest.ResultHarness()) {
            var executor = new StreamDdlExecutor(new StreamDdlContext(states,
                    new CdcRecordConverterRegistry(List.of()), new CdcSourceRegistry(List.of())));
            var show = new ShowStreamsTask(executor);
            var capacity = new java.util.concurrent.atomic.AtomicReference<EventWorkerCapacity>();
            var describe = new DescribeStreamTask(executor, tenant -> {
                assertThat(tenant).isEqualTo("tenant-a");
                return java.util.Objects.requireNonNull(capacity.get());
            });
            var showStatement = new ShowStreamsStatement();
            var describeStatement = new DescribeStreamStatement(Identifier.of("orders-stream"));
            List<String> columns = List.of("stream_name", "tenant_id", "state", "target_table", "source_format",
                    "created_at");
            List<String> descriptionColumns = List.of("stream_name", "tenant_id", "state", "target_table",
                    "source_format", "created_at", "source_provider", "updated_at", "target_kind", "event_worker_capacity");
            assertThat(results.execute(showStatement, show, columns)).isEmpty();
            assertThat(results.execute(describeStatement, describe, descriptionColumns)).isEmpty();

            var state = StreamState.builder().streamName("orders-stream").tenantId("tenant-a").creatorIdentity("owner")
                    .sourceProvider("kafka").sourceProperties(Map.of("topic", "orders"))
                    .sourceFormat("debezium-json").targetTable("test_cat.default.orders")
                    .lifecycleState(StreamLifecycleState.SUSPENDED).streamProperties(Map.of("batch_size", "100"))
                    .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
            states.select(state);
            assertThat(results.execute(showStatement, show, columns)).containsExactly(List.of(
                    "orders-stream", "tenant-a", "SUSPENDED", "test_cat.default.orders", "debezium-json",
                    Instant.EPOCH.toString()));
            assertThat(results.execute(describeStatement, describe, descriptionColumns)).containsExactly(List.of(
                    "orders-stream", "tenant-a", "SUSPENDED", "test_cat.default.orders", "debezium-json",
                    Instant.EPOCH.toString(), "kafka", Instant.EPOCH.toString(), "BUSINESS_ROWS", "NOT_APPLICABLE"));
            assertThat(states.loadState("orders-stream").orElseThrow().sourceProperties()).isEqualTo(
                    state.sourceProperties());
            assertThat(states.loadState("orders-stream").orElseThrow().streamProperties()).isEqualTo(
                    state.streamProperties());
            var failed = state.withError("Source temporarily unavailable").toBuilder()
                    .updatedAt(Instant.EPOCH.plusSeconds(1)).build();
            states.select(failed);
            assertThat(results.execute(describeStatement, describe, descriptionColumns)).containsExactly(List.of(
                    "orders-stream", "tenant-a", "FAILED", "test_cat.default.orders", "debezium-json",
                    Instant.EPOCH.toString(), "kafka", failed.updatedAt().toString(), "BUSINESS_ROWS", "NOT_APPLICABLE"));
            var events = state.toBuilder().streamName("events").checkpointId(StreamDefinition.CHECKPOINT_PREFIX + UUID.randomUUID())
                    .streamProperties(Map.of(StreamState.TARGET_KIND_PROPERTY, "EVENT_TABLE")).build();
            var eventStatement = new DescribeStreamStatement(Identifier.of("events"));
            states.select(events);
            assertThat(results.execute(eventStatement, describe, descriptionColumns).get(0))
                    .endsWith("EVENT_TABLE", "INACTIVE");
            states.select(events.withLifecycleState(StreamLifecycleState.RUNNING));
            for (var sample : List.of(EventWorkerCapacity.BACKPRESSURED, EventWorkerCapacity.AVAILABLE,
                    EventWorkerCapacity.UNOBSERVED, EventWorkerCapacity.DISABLED)) {
                capacity.set(sample);
                assertThat(results.execute(eventStatement, describe, descriptionColumns).get(0))
                        .endsWith("EVENT_TABLE", sample.name());
            }
            capacity.set(null);
            states.select(events.toBuilder().streamName("hidden")
                    .checkpointId(StreamDefinition.CHECKPOINT_PREFIX + UUID.randomUUID()).tenantId("tenant-b")
                    .lifecycleState(StreamLifecycleState.RUNNING).build());
            assertThat(results.execute(new DescribeStreamStatement(Identifier.of("hidden")),
                    describe, descriptionColumns)).isEmpty();
        }
    }

    /** Decode a selected Meta original for the projection. SHOW and DESCRIBE must never write it. */
    private static final class SelectedRows implements StreamStateStore {
        private Optional<StreamState> selected = Optional.empty();

        void select(StreamState row) throws java.io.IOException {
            var checkpoint = UUID.fromString(row.checkpointId().substring(StreamDefinition.CHECKPOINT_PREFIX.length()));
            byte[] original = JsonMapperFactory.writer().writeValueAsBytes(StreamDefinition.from(row, checkpoint));
            var definition = JsonMapperFactory.shared().readValue(original, StreamDefinition.class);
            var state = definition.materialize(row.lifecycleState() == StreamLifecycleState.SUSPENDED,
                    row.epoch(), row.createdAt(), row.updatedAt());
            assertThat(state.checkpointId()).isEqualTo(row.checkpointId());
            assertThat(state.streamProperties()).isEqualTo(row.streamProperties());
            assertThat(state.sourceProperties()).isEqualTo(row.sourceProperties());
            selected = Optional.of(state.toBuilder().lifecycleState(row.lifecycleState()).build());
        }

        @Override public Optional<StreamState> loadState(String name) {
            return selected.filter(row -> row.streamName().equals(name));
        }

        @Override public List<StreamState> listByTenant(String tenant) {
            return selected.filter(row -> row.tenantId().equals(tenant)).stream().toList();
        }

        @Override public boolean createState(StreamState state) { throw new AssertionError("Unexpected create"); }
        @Override public boolean delete(StreamState state) { throw new AssertionError("Unexpected delete"); }
        @Override public void saveState(StreamState state) { throw new AssertionError("Unexpected save"); }
        @Override public void saveStateIfEpoch(StreamState state, long epoch) {
            throw new AssertionError("Unexpected epoch change");
        }
    }
}
