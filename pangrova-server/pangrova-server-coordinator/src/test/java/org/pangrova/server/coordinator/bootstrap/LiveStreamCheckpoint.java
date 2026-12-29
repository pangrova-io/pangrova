package org.pangrova.server.coordinator.bootstrap;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Real source discovery against the same protected definition that SQL accepted. */
public final class LiveStreamCheckpoint implements AutoCloseable {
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
            admin.createTopics(List.of(new NewTopic("orders", 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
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
            var sources = CdcSourceRegistry.discover(getClass().getClassLoader());
            try (var reader = sources.open(state)) {
                var observed = MetaStreamDiscovery.observe(reader, state.sourceProvider(), row.enrollment(),
                        row.progress(), workflow::requireLive);
                assertThat(observed.getPartitionsList()).hasSize(2).allSatisfy(p -> {
                    assertThat(p.getTopic()).isEqualTo("orders");
                    assertThat(p.getNext()).isZero();
                });
                frozen = observed.toBuilder().setWatermark(StreamWatermarkPolicy.newBuilder()
                        .setPolicyId(current.cursor()).setSeconds(3).setNanos(12)).build();
                return frozen;
            }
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
        assertThat(row.checkpoint()).isEqualTo(initial.checkpoint());
        assertThat(row.epoch()).isEqualTo(initial.epoch());
        assertThat(row.original()).isEqualTo(initial.original());
        assertThat(row.enrollment()).contains(frozen);
        assertThat(row.progress()).isEmpty();
        System.out.println("PASS restored stream checkpoint, two Kafka offsets, policy and no fabricated progress");
    }

    @Override
    public void close() {
        broker.close();
    }
}
