package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetHistoryWireTest {
    private static final String PLAN = "1".repeat(64);
    private static final String MEMBER = "2".repeat(64);
    private static final String MANIFEST = "3".repeat(64);
    private static final DatasetClient.RetainedHistory VERSION = new DatasetClient.RetainedHistory(
            new DatasetVersionId("lake", "events", "frozen", 1), MANIFEST, List.of("event_id"),
            "4".repeat(64), 10000, 2);

    @Test
    void progressBindsTheOriginalBatchToItsCurrentBaseAndAnExplicitMergeMarker() throws Exception {
        var mapper = JsonMapperFactory.create();
        var source = mapper.createObjectNode().put("stream", "orders").put("catalog", "lake")
                .put("schema", "events").put("table", "orders").put("baseSnapshotId", 2)
                .put("originalCommitExecutionId", "cdc-run");
        var initial = mapper.createObjectNode().put("committedRows", 10001).put("committedStages", 2)
                .put("committedBytes", 65536).put("baseVersion", 2).put("baseRowCount", 0)
                .putNull("mergedIntoVersion");
        initial.set("source", source);
        var original = DatasetHistoryWire.progress(mapper.writeValueAsBytes(initial), "orders");
        assertThat(original.mergedIntoVersion()).isNull();
        var merged = initial.deepCopy().put("committedRows", 4).put("committedStages", 1)
                .put("baseVersion", 3).put("baseRowCount", 4).put("mergedIntoVersion", 3);
        assertThat(DatasetHistoryWire.progress(mapper.writeValueAsBytes(merged), "orders"))
                .isEqualTo(new DatasetClient.HistoryProgress(original.source(), 4, 1, 65536, 3, 4, 3L));
        var next = initial.deepCopy().put("baseVersion", 3).put("baseRowCount", 4);
        next.set("source", source.deepCopy().put("baseSnapshotId", 3).put("originalCommitExecutionId", "next"));
        var latest = DatasetHistoryWire.progress(mapper.writeValueAsBytes(next), "orders");
        assertThat(latest.source().baseSnapshotId()).isEqualTo(3);
        assertThat(latest.mergedIntoVersion()).isNull();
        var wrongSource = merged.deepCopy();
        wrongSource.set("source", next.get("source"));
        for (var invalid : List.of(initial.deepCopy().put("extra", 1), initial.deepCopy().without("mergedIntoVersion"),
                initial.deepCopy().put("committedBytes", false), initial.deepCopy().put("committedBytes", 0),
                initial.deepCopy().put("committedRows", 1), initial.deepCopy().put("committedStages", 0),
                initial.deepCopy().put("committedRows", java.math.BigInteger.ONE.shiftLeft(63)),
                initial.deepCopy().put("baseRowCount", 1), merged.deepCopy().put("committedStages", 2),
                merged.deepCopy().put("baseRowCount", 3), merged.deepCopy().putNull("mergedIntoVersion"),
                merged.deepCopy().put("mergedIntoVersion", 3.0), merged.deepCopy().put("mergedIntoVersion", 4),
                wrongSource, next.deepCopy().put("baseRowCount", 0), next.deepCopy().put("baseVersion", 4))) {
            assertThatThrownBy(() -> DatasetHistoryWire.progress(mapper.writeValueAsBytes(invalid), "orders"))
                    .isInstanceOf(PangrovaProtocolException.class);
        }
        assertThatThrownBy(() -> DatasetHistoryWire.progress(mapper.writeValueAsBytes(initial), "other"))
                .isInstanceOf(PangrovaProtocolException.class);
    }

    @Test
    void rangeEnrollmentFreezesOneDefinitionBeforeSelectingEachAuthorizedSource() {
        var lineage = JsonMapperFactory.shared().createArrayNode().add("lake.events.orders");
        var definition = new DatasetHistoryWire.RangeDefinition(java.util.Map.of("lineage", lineage));
        lineage.add("changed");
        var source = new DatasetClient.HistorySource("orders", "lake", "events", "orders", 2, "exec");
        var selected = definition.select(source);
        assertThat(selected.get("source_snapshots")).isEqualTo(java.util.Map.of("lake.events.orders", "2"));
        ((com.fasterxml.jackson.databind.node.ArrayNode) selected.get("lineage")).add("mutable");
        assertThat(definition.select(source).get("lineage").toString()).isEqualTo("[\"lake.events.orders\"]");
        for (String selector : List.of("source_snapshots", "source_event_history")) {
            assertThatThrownBy(() -> new DatasetHistoryWire.RangeDefinition(java.util.Map.of(selector, "changed")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void onlyTheRequestedStreamAndExactLogicalVersionCanBeEnrolled() throws Exception {
        var mapper = JsonMapperFactory.create();
        var source = mapper.createObjectNode().put("stream", "orders").put("catalog", "lake")
                .put("schema", "events").put("table", "orders").put("baseSnapshotId", 2)
                .put("originalCommitExecutionId", "cdc-orders-1");
        var body = mapper.writeValueAsBytes(source);
        assertThat(DatasetHistoryWire.source(body, "orders").baseSnapshotId()).isEqualTo(2);
        assertThatThrownBy(() -> DatasetHistoryWire.source(body, "other")).isInstanceOf(PangrovaProtocolException.class);
        var published = mapper.createObjectNode().put("catalog", "lake").put("schema", "events")
                .put("name", "frozen").put("version", 1).put("manifestSha256", MANIFEST)
                .put("outputSchemaSha256", VERSION.outputSchemaSha256()).put("retentionUntilEpochMs", 10000);
        published.putArray("columns").add("event_id");
        assertThat(DatasetHistoryWire.version(mapper.writeValueAsBytes(published), VERSION.id(), 2))
                .isEqualTo(VERSION);
        var receipt = mapper.createObjectNode();
        receipt.set("source", source);
        receipt.set("history", published);
        var head = DatasetHistoryWire.head(mapper.writeValueAsBytes(receipt), VERSION.id(), "orders");
        assertThat(head.source().originalCommitExecutionId()).isEqualTo("cdc-orders-1");
        assertThat(head.history()).isEqualTo(VERSION);
        source.put("baseSnapshotId", 3);
        assertThat(DatasetHistoryWire.head(mapper.writeValueAsBytes(receipt), VERSION.id(), "orders")
                .history().baseSnapshotId()).isEqualTo(3);
        source.put("baseSnapshotId", 2);
        assertThatThrownBy(() -> DatasetHistoryWire.head(mapper.writeValueAsBytes(receipt), VERSION.id(), "other"))
                .isInstanceOf(PangrovaProtocolException.class);
        published.put("version", 2);
        assertThatThrownBy(() -> DatasetHistoryWire.head(mapper.writeValueAsBytes(receipt), VERSION.id(), "orders"))
                .isInstanceOf(PangrovaProtocolException.class);
        assertThatThrownBy(() -> DatasetHistoryWire.version(mapper.writeValueAsBytes(published), VERSION.id(), 2))
                .isInstanceOf(PangrovaProtocolException.class);
    }

    @Test
    void exactEnrollmentPreservesMapAndCliBaseTokensAndRejectsUnservedGenerations() throws Exception {
        var mapper = JsonMapperFactory.create();
        var selectors = mapper.createObjectNode().put("lake.events.orders", "3");
        var cli = Map.of("source_snapshots", selectors);
        assertThat(DatasetHistoryWire.enrollmentBase(mapper.valueToTree(cli))).isEqualTo(3);
        var map = Map.of("source_snapshots", Map.of("lake.events.orders", "2"));
        assertThat(DatasetHistoryWire.enrollmentBase(mapper.valueToTree(map))).isEqualTo(2);
        for (var invalid : List.of(Map.of(), Map.of("orders", "1"), Map.of("orders", "4"), Map.of("orders", 3),
                Map.of("orders", "03"), Map.of("orders", "3", "other", "3"))) {
            assertThatThrownBy(() -> DatasetHistoryWire.enrollmentBase(
                    mapper.valueToTree(Map.of("source_snapshots", invalid)))).isInstanceOf(IllegalArgumentException.class);
        }
        var source = mapper.createObjectNode().put("stream", "orders").put("catalog", "lake")
                .put("schema", "events").put("table", "orders").put("baseSnapshotId", 3)
                .put("originalCommitExecutionId", "cdc-orders-3");
        assertThat(DatasetHistoryWire.source(mapper.writeValueAsBytes(source), "orders").baseSnapshotId()).isEqualTo(3);
        for (int invalid : List.of(1, 4)) {
            source.put("baseSnapshotId", invalid);
            assertThatThrownBy(() -> DatasetHistoryWire.source(mapper.writeValueAsBytes(source), "orders"))
                    .isInstanceOf(PangrovaProtocolException.class);
        }
    }

    @Test
    void rangeRejectsMissingReorderedOrSubstitutedBatches() throws Exception {
        var mapper = JsonMapperFactory.create();
        var source = mapper.createObjectNode().put("stream", "orders").put("catalog", "lake")
                .put("schema", "events").put("table", "orders").put("baseSnapshotId", 2)
                .put("originalCommitExecutionId", "z");
        var body = mapper.createObjectNode().put("batchCount", 2);
        var batches = body.putArray("batches");
        batches.addObject().put("ordinal", 0).set("source", source);
        var last = source.deepCopy().put("originalCommitExecutionId", "a");
        var second = batches.addObject().put("ordinal", 1);
        second.set("source", last);
        assertThat(DatasetHistoryWire.range(mapper.writeValueAsBytes(body), "orders", Optional.of("z"), "a"))
                .extracting(DatasetClient.HistorySource::originalCommitExecutionId).containsExactly("z", "a");
        assertThatThrownBy(() -> DatasetHistoryWire.range(mapper.writeValueAsBytes(body), "orders",
                Optional.empty(), "z")).isInstanceOf(PangrovaProtocolException.class);
        second.put("ordinal", 2);
        assertThatThrownBy(() -> DatasetHistoryWire.range(mapper.writeValueAsBytes(body), "orders",
                Optional.empty(), "a")).isInstanceOf(PangrovaProtocolException.class);
        second.put("ordinal", 1);
        last.put("table", "another");
        assertThatThrownBy(() -> DatasetHistoryWire.range(mapper.writeValueAsBytes(body), "orders",
                Optional.empty(), "a")).isInstanceOf(PangrovaProtocolException.class);
        batches.remove(1);
        assertThatThrownBy(() -> DatasetHistoryWire.range(mapper.writeValueAsBytes(body), "orders",
                Optional.empty(), "z")).isInstanceOf(PangrovaProtocolException.class);
    }

    @Test
    void admissionChecksTheExactStageBeforeReturningAnEndpoint() {
        var first = new DatasetPhysicalCheckpoint(PLAN, MEMBER, -1, false);
        var stage = new DatasetHistoryWire.Stage(VERSION, Optional.of(first));
        var body = JsonMapperFactory.shared().createObjectNode().put("checkpointToken", first.token());
        var progress = body.putObject("indexProgress").put("baseVersion", 2).put("shardScopeSha256", PLAN)
                .put("shardVersion", 8).put("writerEpoch", 3).put("indexedSstables", 2)
                .put("physicalCohortSha256", MEMBER);
        var read = body.putObject("read").put("manifestSha256", MANIFEST).put("admissionDeadlineEpochMs", 9000)
                .put("readId", "00000000-0000-0000-0000-000000000001");
        read.putObject("resultEndpoint").put("host", "worker").put("port", 9012).put("protocol", "grpc+tls")
                .put("ticket", "original");
        assertThat(stage.decode(body).expiresAtEpochMs()).isEqualTo(9000);
        assertThat(stage.completed()).isEqualTo(new DatasetPhysicalCheckpoint(PLAN, MEMBER, -1, true));
        assertThat(stage.indexProgress()).isEqualTo(new DatasetClient.HistoryIndexProgress(2, PLAN, 8, 3, 2, MEMBER));
        var merged = new DatasetClient.RetainedHistory(VERSION.id(), MANIFEST, VERSION.columns(),
                VERSION.outputSchemaSha256(), VERSION.retentionUntilEpochMs(), 3);
        var next = new DatasetHistoryWire.Stage(merged, Optional.of(first));
        assertThatThrownBy(() -> next.decode(body)).isInstanceOf(PangrovaProtocolException.class);
        progress.put("baseVersion", 3);
        assertThat(next.decode(body).expiresAtEpochMs()).isEqualTo(9000);
        assertThat(next.indexProgress().baseVersion()).isEqualTo(3);
        for (int wrong : List.of(1, 3, 4)) {
            progress.put("baseVersion", wrong);
            assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
        }
        progress.put("baseVersion", 2);
        for (String key : List.of("baseVersion", "shardVersion", "writerEpoch", "indexedSstables",
                "physicalCohortSha256", "shardScopeSha256")) {
            var saved = progress.remove(key);
            assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
            progress.put(key, 0);
            assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
            progress.set(key, saved);
        }
        progress.put("indexedSstables", 64);
        assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
        progress.put("indexedSstables", 2);
        for (var other : List.of(stage.completed(), new DatasetPhysicalCheckpoint(PLAN, MEMBER, 0, false),
                new DatasetPhysicalCheckpoint(PLAN, "5".repeat(64), -1, false))) {
            body.put("checkpointToken", other.token());
            assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
        }
        body.put("checkpointToken", first.token());
        read.put("admissionDeadlineEpochMs", 10001);
        assertThatThrownBy(() -> stage.decode(body)).isInstanceOf(PangrovaProtocolException.class);
    }

    @Test
    void successorRequiresTheOriginalPlanAndExplicitEndOfStream() throws Exception {
        var previous = new DatasetPhysicalCheckpoint(PLAN, MEMBER, -1, true);
        var next = new DatasetPhysicalCheckpoint(PLAN, "5".repeat(64), -1, false);
        var mapper = JsonMapperFactory.create();
        var node = mapper.createObjectNode().put("manifestSha256", MANIFEST).put("planSha256", PLAN)
                .put("checkpointToken", next.token()).put("complete", false);
        assertThat(DatasetHistoryWire.successor(mapper.writeValueAsBytes(node), VERSION, previous)).contains(next);
        node.putNull("checkpointToken");
        assertThatThrownBy(() -> DatasetHistoryWire.successor(mapper.writeValueAsBytes(node), VERSION, previous))
                .isInstanceOf(PangrovaProtocolException.class);
        node.put("complete", true);
        assertThat(DatasetHistoryWire.successor(mapper.writeValueAsBytes(node), VERSION, previous)).isEmpty();
        node.put("planSha256", "6".repeat(64));
        assertThatThrownBy(() -> DatasetHistoryWire.successor(mapper.writeValueAsBytes(node), VERSION, previous))
                .isInstanceOf(PangrovaProtocolException.class);
    }
}
