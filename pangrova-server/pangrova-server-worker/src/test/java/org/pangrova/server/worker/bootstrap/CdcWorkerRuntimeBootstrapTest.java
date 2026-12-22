package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcWorkerRuntimeBootstrapTest {

    @Test
    void packagedRuntimePluginsAreDiscoveredThroughTheProductionRegistries() {
        ClassLoader loader = getClass().getClassLoader();
        var sources = CdcSourceRegistry.discover(loader);
        // Validation is local and does not open a Kafka reader or connect to a broker.
        sources.validateTaskSource("kafka", "orders", CdcWorkerRuntimeBootstrap.sourceProperties(
                request("orders"), "localhost:9092", Map.of()));

        var formats = CdcRecordConverterRegistry.discover(loader);
        assertThat(formats.supportedFormats())
                .containsExactlyInAnyOrder("canal-json", "debezium-json", "maxwell-json");
        var payloads = Map.of(
                "canal-json", """
                        {"database":"inventory","table":"items","type":"INSERT","data":[{"id":1}]}
                        """,
                "debezium-json", """
                        {"op":"c","source":{"db":"inventory","table":"items"},"after":{"id":1}}
                        """,
                "maxwell-json", """
                        {"database":"inventory","table":"items","type":"insert","data":{"id":1}}
                        """);
        payloads.forEach((format, payload) -> {
            var record = new SourceRecord("orders", 0, 1, new byte[]{1},
                    payload.getBytes(StandardCharsets.UTF_8), 0);
            var envelopes = formats.get(format).decode(record).envelopes();
            assertThat(envelopes).singleElement().satisfies(event -> {
                assertThat(event.tableName()).isEqualTo("inventory.items");
                assertThat(event.operation()).isEqualTo(CdcOperation.INSERT);
                assertThat(event.after().get("id")).isEqualTo(1);
            });
        });
    }

    @Test
    void pinsAdmittedTopicAndAutoCommitWhilePassingSecurityProperties() {
        Map<String, String> configured = Map.of(
                "worker.cdc.kafka.properties.security.protocol", "SASL_SSL",
                "worker.cdc.kafka.properties.sasl.mechanism", "SCRAM-SHA-512",
                "worker.cdc.kafka.properties.topic", "attacker-topic");

        Map<String, String> properties = CdcWorkerRuntimeBootstrap.sourceProperties(
                request("orders"), "broker:9092", configured);

        assertThat(properties).containsEntry("bootstrap.servers", "broker:9092")
                .containsEntry("topic", "orders")
                .containsEntry("enable.auto.commit", "false")
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsKey("group.id");
    }

    @Test
    void rejectsTasksSpanningMultipleSourceTopics() {
        assertThatThrownBy(() -> CdcWorkerRuntimeBootstrap.sourceProperties(
                request("orders", "audit"), "broker:9092", Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("multiple source topics");
    }

    private static TaskRequest request(String... topics) {
        var binding = CdcIngestBinding.newBuilder()
                .addAllowedOperations(org.pangrova.protocol.v2.CdcWriteOperation.CDC_WRITE_OPERATION_INSERT)
                .setStreamId("stream-1").setTenantId("tenant-a")
                .setSourceOwnershipEpoch("epoch-1")
                .setSourceIncarnation("fixture-physical-source")
                .setSourceProvider("kafka").setFormatId("debezium-json");
        for (String topic : topics) {
            binding.addRanges(CdcSourceRange.newBuilder()
                    .setTopic(topic).setPartition(0)
                    .setStartOffset(10).setEndOffset(20));
        }
        return TaskRequest.newBuilder()
                .setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder()
                        .setQueryOrJobId("query").setTaskId("task")
                        .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1))
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST)
                .setSecurity(SecurityContext.newBuilder()
                        .setTenantId("tenant-a").setPrincipal("test-user"))
                .setCdcIngest(binding)
                .build();
    }
}
