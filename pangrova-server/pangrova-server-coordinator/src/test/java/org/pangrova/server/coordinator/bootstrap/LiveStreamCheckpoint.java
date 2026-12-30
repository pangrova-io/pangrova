package org.pangrova.server.coordinator.bootstrap;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.StreamCheckpointClient;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamWatermarkPolicy;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Real source discovery against the same protected definition that SQL accepted. */
public final class LiveStreamCheckpoint implements AutoCloseable {
    private static final int PARTITIONS = LiveStreamAppend.ENABLED ? 1 : 2;
    private final ObjectLocation frames;
    private final KafkaContainer broker = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));
    private StreamDefinitionClient.Scope scope;
    private StreamDefinitionClient.Definition initial;
    private StreamEnrollment frozen;

    public LiveStreamCheckpoint(ObjectLocation frames) {
        this.frames = frames;
    }

    public void start() throws Exception {
        broker.start();
        try (var admin = Admin.create(Map.of("bootstrap.servers", endpoint()))) {
            admin.createTopics(List.of(new NewTopic("orders", PARTITIONS, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
    }

    StreamDefinitionClient.Scope scope() {
        return scope;
    }

    public String endpoint() {
        return broker.getBootstrapServers();
    }

    public StreamEnrollment observe(StreamCheckpointClient.Current current, StreamDefinitionClient.Definition row,
            MetaCallDeadline workflow) throws IOException {
        scope = current.scope();
        initial = row;
        try (var provider = ObjectStoreProviders.openExplicit(frames.profile())) {
            var state = MetaStreamDefinitions.readOriginal(scope, row, new MetaSourceObjects(frames, provider),
                    workflow, workflow::requireLive);
            assertThat(state.sourceProperties().get("bootstrap.servers")).isEqualTo(endpoint());
            assertThat(state.sourceProvider()).isEqualTo("kafka");
            assertThat(state.sourceFormat()).isEqualTo("debezium-json");
            assertThat(state.targetTable()).isEqualTo("lake.sales.orders");
            assertThat(state.creatorIdentity()).isEqualTo(scope.principal());
            var sources = CdcSourceRegistry.discover(getClass().getClassLoader());
            try (var reader = sources.open(state)) {
                var observed = MetaStreamDiscovery.observe(reader, state.sourceProvider(), row.enrollment(),
                        row.progress(), workflow::requireLive);
                assertThat(observed.getPartitionsList()).hasSize(PARTITIONS).allSatisfy(p -> {
                    assertThat(p.getTopic()).isEqualTo("orders");
                    assertThat(p.getNext()).isZero();
                });
                frozen = observed.toBuilder().setWatermark(StreamWatermarkPolicy.newBuilder()
                        .setPolicyId(current.cursor()).setSeconds(3).setNanos(12)).build();
                return frozen;
            }
        }
    }

    /** Both callers race on the same observed inventory. Only one durable revision can be returned. */
    public StreamCheckpointClient.Result freeze(StreamCheckpointClient client,
            StreamCheckpointClient.Selection exact, Instant deadline) throws Exception {
        var peers = ManagedExecutorFactory.newFixedThreadPool("stream-freeze", 2);
        var start = new CyclicBarrier(2);
        Callable<StreamCheckpointClient.Result> submit = () -> {
            start.await(5, TimeUnit.SECONDS);
            return client.freeze(exact, deadline, MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
        };
        try {
            var left = peers.submit(submit);
            var right = peers.submit(submit);
            var result = left.get(10, TimeUnit.SECONDS);
            assertThat(result).isInstanceOf(StreamCheckpointClient.Confirmed.class);
            assertThat(right.get(10, TimeUnit.SECONDS)).isEqualTo(result);
            return result;
        } finally {
            peers.shutdownNow();
            assertThat(peers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    /** Observe each SQL change through a fresh authorized lookup, independent of the SQL result cache. */
    static final class Lifecycle {
        private final CoordinatorMetaRuntime runtime;
        private final String principal;
        private StreamDefinitionClient.Definition original;

        Lifecycle(CoordinatorMetaRuntime runtime, String principal) {
            this.runtime = runtime;
            this.principal = principal;
        }

        Optional<StreamDefinitionClient.Definition> selected() throws IOException {
            String tenant = LiveMetaQueryHost.TENANT;
            var access = new CoordinatorMetaCatalogAuthority(runtime).read(tenant, principal);
            var subject = new StreamDefinitionClient.Scope(tenant, principal, access.revision());
            var rows = runtime.metadataScope().readList(MetadataListRequest.streamDefinitions(
                    StreamState.READ_SCHEMA, subject, Optional.of("order_changes")),
                    access.deadline(), access.workflow());
            access.requireLive();
            assertThat(rows).hasSizeLessThanOrEqualTo(1);
            return rows.stream().findFirst();
        }

        void verify(String sql, String query, Optional<StreamDefinitionClient.Definition> current) {
            if (sql.startsWith("DROP")) {
                assertThat(current).isEmpty();
                return;
            }
            var row = current.orElseThrow();
            assertThat(row.name()).isEqualTo("order_changes");
            assertThat(row.table()).isEqualTo(new StreamDefinitionClient.Table("lake", "sales", "orders"));
            if (sql.startsWith("CREATE")) {
                var id = ByteBuffer.wrap(HexFormat.of().parseHex(Sha256Digests.sha256Hex(query)));
                assertThat(row.checkpoint()).isEqualTo(new UUID(id.getLong(), id.getLong()));
                assertThat(row.created()).isEqualTo(row.updated());
                assertThat(row.epoch()).isZero();
                assertThat(row.suspended()).isFalse();
                assertThat(row.enrollment()).isEmpty();
                original = row;
            } else {
                if (original != null) {
                    assertThat(row.checkpoint()).isEqualTo(original.checkpoint());
                    assertThat(row.original()).isEqualTo(original.original());
                    assertThat(row.created()).isEqualTo(original.created());
                }
                boolean paused = sql.endsWith("SUSPEND") || sql.startsWith("DESCRIBE");
                assertThat(row.suspended()).isEqualTo(paused);
                assertThat(row.epoch()).isEqualTo(paused ? 1 : 2);
            }
            assertThat(row.progress()).isEmpty();
        }
    }

    public void verifyRestored(SelectedMetaScope metadata) throws IOException {
        var duration = java.time.Duration.ofSeconds(5);
        var deadline = MetaCallDeadline.absoluteAfter(duration);
        var restored = metadata.readList(MetadataListRequest.streamDefinitions(
                StreamState.READ_SCHEMA, scope, java.util.Optional.of(initial.name())),
                deadline, MetaCallDeadline.start(deadline, duration));
        assertThat(restored).hasSize(1);
        var row = restored.get(0);
        requireOriginal(row);
        assertThat(row.progress()).isEmpty();
        System.out.println("PASS restored stream checkpoint, Kafka offsets, policy and no fabricated progress");
    }

    void requireOriginal(StreamDefinitionClient.Definition row) {
        assertThat(row.checkpoint()).isEqualTo(initial.checkpoint());
        assertThat(row.epoch()).isEqualTo(initial.epoch());
        assertThat(row.original()).isEqualTo(initial.original());
        assertThat(row.enrollment()).contains(frozen);
    }

    @Override
    public void close() {
        broker.close();
    }
}
