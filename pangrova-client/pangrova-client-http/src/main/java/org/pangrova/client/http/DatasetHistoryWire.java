package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.net.UriComponents;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.client.http.DatasetMetadataWire.exactLong;
import static org.pangrova.client.http.DatasetMetadataWire.malformed;
import static org.pangrova.client.http.DatasetMetadataWire.requireFields;
import static org.pangrova.client.http.DatasetMetadataWire.text;

/** Whole immutable stages have no ordinal position, public snapshot status or ordinary SQL fallback. */
final class DatasetHistoryWire {
    private static final long MAX_MERGE_ROWS = 10_000;
    private static final int MAX_INDEXED_SSTABLES = 254 / 4;

    private DatasetHistoryWire() {}

    static String sourcePath(String stream) {
        return "/v1/training-datasets/retained-history/sources/" + streamPath(stream);
    }

    static String streamPath(String stream) {
        if (stream == null || stream.isBlank() || stream.length() > 256 || stream.equals(".") || stream.equals("..")) {
            throw new IllegalArgumentException("Invalid event stream");
        }
        return UriComponents.encode(stream);
    }

    static java.util.Map<String, String> rangeRequest(Optional<String> firstExecutionId, String lastExecutionId) {
        var body = new java.util.LinkedHashMap<String, String>();
        firstExecutionId.ifPresent(first -> body.put("firstExecutionId", requireHistoryExecution(first)));
        body.put("lastExecutionId", requireHistoryExecution(lastExecutionId));
        return body;
    }

    static DatasetClient.HistoryBaseMerge merge(byte[] body) {
        try {
            var node = DatasetMetadataWire.tree(body);
            requireFields(node, Set.of("executionId", "baseVersion", "publishedVersion", "rows"));
            var merged = new DatasetClient.HistoryBaseMerge(text(node.get("executionId")),
                    exactLong(node.get("baseVersion")), exactLong(node.get("publishedVersion")),
                    exactLong(node.get("rows")));
            if (!java.util.UUID.fromString(merged.executionId()).toString().equals(merged.executionId())
                    || merged.baseVersion() != 2 || merged.publishedVersion() != 3
                    || merged.rows() < 1 || merged.rows() > MAX_MERGE_ROWS) {
                throw malformed();
            }
            return merged;
        } catch (java.io.IOException | IllegalArgumentException failure) {
            throw DatasetReadWire.invalid("Invalid merge receipt. The publication outcome is unknown");
        }
    }

    static String requireHistoryExecution(String id) {
        if (id == null || id.isBlank() || !id.equals(id.strip()) || id.length() > 256) {
            throw new IllegalArgumentException("Invalid commit execution ID");
        }
        return id;
    }

    /** Take a deep copy before discovery so every enrollment uses the same projection and retention. */
    static final class RangeDefinition {
        private final JsonNode frozen;

        RangeDefinition(java.util.Map<String, ?> definition) {
            frozen = org.pangrova.common.json.JsonMapperFactory.shared().valueToTree(definition);
            if (!frozen.isObject() || frozen.has("source_snapshots") || frozen.has("source_event_history")) {
                throw new IllegalArgumentException("Only the Coordinator selects the committed history sources");
            }
        }

        java.util.Map<String, Object> select(DatasetClient.HistorySource source) {
            var selected = new java.util.LinkedHashMap<String, Object>();
            frozen.properties().forEach(field -> selected.put(field.getKey(), field.getValue().deepCopy()));
            var table = String.join(".", source.catalog(), source.schema(), source.table());
            selected.put("source_snapshots", java.util.Map.of(table, Long.toString(source.baseSnapshotId())));
            return selected;
        }
    }

    static DatasetClient.RealtimeHead head(byte[] body, DatasetVersionId id, String stream) {
        var node = DatasetReadWire.receipt(body);
        try {
            requireFields(node, Set.of("source", "history"));
            return new DatasetClient.RealtimeHead(source(node.get("source"), stream), version(node.get("history"), id));
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static List<DatasetClient.HistorySource> range(byte[] body, String stream, Optional<String> first, String last) {
        var node = DatasetReadWire.receipt(body);
        try {
            requireFields(node, Set.of("batchCount", "batches"));
            var batches = node.get("batches");
            if (!batches.isArray() || batches.isEmpty() || batches.size() > 64
                    || exactLong(node.get("batchCount")) != batches.size()) throw malformed();
            var result = new java.util.ArrayList<DatasetClient.HistorySource>();
            var seen = new java.util.HashSet<String>();
            for (var item : batches) {
                requireFields(item, Set.of("ordinal", "source"));
                var current = source(item.get("source"), stream);
                if (exactLong(item.get("ordinal")) != result.size() || !seen.add(current.originalCommitExecutionId())) {
                    throw malformed();
                }
                if (!result.isEmpty()) {
                    var original = result.get(0);
                    if (!original.catalog().equals(current.catalog()) || !original.schema().equals(current.schema())
                            || !original.table().equals(current.table())) throw malformed();
                }
                result.add(current);
            }
            if (first.filter(id -> !id.equals(result.get(0).originalCommitExecutionId())).isPresent()
                    || !last.equals(result.get(result.size() - 1).originalCommitExecutionId())) throw malformed();
            return List.copyOf(result);
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static DatasetClient.HistorySource source(byte[] body, String stream) {
        return source(DatasetReadWire.receipt(body), stream);
    }

    private static DatasetClient.HistorySource source(JsonNode node, String stream) {
        try {
            requireFields(node, Set.of("stream", "catalog", "schema", "table", "baseSnapshotId",
                    "originalCommitExecutionId"));
            long base = exactLong(node.get("baseSnapshotId"));
            String execution = requireHistoryExecution(text(node.get("originalCommitExecutionId")));
            if (!stream.equals(text(node.get("stream"))) || base <= 0) throw malformed();
            return new DatasetClient.HistorySource(stream, text(node.get("catalog")), text(node.get("schema")),
                    text(node.get("table")), base, execution);
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static DatasetClient.RetainedHistory version(byte[] body, DatasetVersionId id) {
        return version(DatasetReadWire.receipt(body), id);
    }

    private static DatasetClient.RetainedHistory version(JsonNode node, DatasetVersionId id) {
        try {
            requireFields(node, Set.of("catalog", "schema", "name", "version", "manifestSha256", "columns",
                    "outputSchemaSha256", "retentionUntilEpochMs"));
            if (!id.equals(new DatasetVersionId(text(node.get("catalog")), text(node.get("schema")),
                    text(node.get("name")), exactLong(node.get("version"))))) {
                throw malformed();
            }
            return new DatasetClient.RetainedHistory(id, text(node.get("manifestSha256")),
                    DatasetMetadataWire.columns(node.get("columns")), text(node.get("outputSchemaSha256")),
                    exactLong(node.get("retentionUntilEpochMs")));
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static Optional<DatasetPhysicalCheckpoint> successor(byte[] body, DatasetClient.RetainedHistory history,
            DatasetPhysicalCheckpoint completed) {
        var node = DatasetReadWire.receipt(body);
        try {
            requireFields(node, Set.of("manifestSha256", "planSha256", "checkpointToken", "complete"));
            if (!Sha256Digests.equalSha256(history.manifestSha256(), text(node.get("manifestSha256")))
                    || !Sha256Digests.equalSha256(completed.planSha256(), text(node.get("planSha256")))
                    || !node.get("complete").isBoolean()
                    || node.get("complete").booleanValue() != node.get("checkpointToken").isNull()) {
                throw malformed();
            }
            if (node.get("complete").booleanValue()) return Optional.empty();
            var next = start(node);
            if (!next.planSha256().equals(completed.planSha256()) || next.memberId().equals(completed.memberId())) {
                throw malformed();
            }
            return Optional.of(next);
        } catch (IllegalArgumentException failure) {
            throw DatasetReadWire.invalid("Retained history successor differs from its sealed manifest");
        }
    }

    private static DatasetPhysicalCheckpoint start(JsonNode node) {
        var start = DatasetPhysicalCheckpoint.fromToken(text(node.get("checkpointToken")));
        if (start.exhausted() || start.confirmedPosition() != -1) throw malformed();
        return start;
    }

    /** Bound to one admission. The checkpoint becomes a candidate only after Flight and query completion. */
    static final class Stage {
        private final DatasetClient.RetainedHistory history;
        private final Optional<DatasetPhysicalCheckpoint> expected;
        private DatasetPhysicalCheckpoint admitted;
        private DatasetClient.HistoryIndexProgress indexProgress;

        Stage(DatasetClient.RetainedHistory history, Optional<DatasetPhysicalCheckpoint> expected) {
            this.history = history;
            this.expected = expected;
        }

        private static DatasetClient.HistoryIndexProgress progress(JsonNode node) {
            requireFields(node, Set.of("baseVersion", "shardScopeSha256", "shardVersion", "writerEpoch",
                    "indexedSstables", "physicalCohortSha256"));
            var value = new DatasetClient.HistoryIndexProgress(exactLong(node.get("baseVersion")),
                    text(node.get("shardScopeSha256")), exactLong(node.get("shardVersion")),
                    exactLong(node.get("writerEpoch")), exactLong(node.get("indexedSstables")),
                    text(node.get("physicalCohortSha256")));
            // Lance history admits the v2 base and at most 254 members, at least four per indexed SSTable.
            if (value.baseVersion() != 2 || value.shardVersion() <= 0 || value.writerEpoch() <= 0
                    || value.indexedSstables() <= 0 || value.indexedSstables() > MAX_INDEXED_SSTABLES
                    || !Sha256Digests.isSha256Hex(value.shardScopeSha256())
                    || !Sha256Digests.isSha256Hex(value.physicalCohortSha256())) {
                throw malformed();
            }
            return value;
        }

        DatasetReadWire.Opened decode(JsonNode node) {
            try {
                requireFields(node, Set.of("read", "checkpointToken", "indexProgress"));
                var checkpoint = start(node);
                if (!checkpoint.equals(expected.orElse(checkpoint))) throw malformed();
                var opened = DatasetReadWire.snapshot(node.get("read"), history.manifestSha256(),
                        history.retentionUntilEpochMs());
                indexProgress = progress(node.get("indexProgress"));
                admitted = checkpoint;
                return opened;
            } catch (IllegalArgumentException failure) {
                throw DatasetReadWire.invalid("Retained history admission differs from the requested stage");
            }
        }

        DatasetClient.HistoryIndexProgress indexProgress() {
            return indexProgress;
        }

        DatasetPhysicalCheckpoint completed() {
            return new DatasetPhysicalCheckpoint(admitted.planSha256(), admitted.memberId(), -1, true);
        }
    }
}
