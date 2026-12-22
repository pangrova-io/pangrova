package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.net.UriComponents;

import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;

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
    private static final int MAX_ROUTE_LENGTH = 4096;
    private static final int MAX_INDEXED_SSTABLES = 254 / 4;

    private DatasetHistoryWire() {}

    static java.util.Map<String, String> mergeRequest(DatasetClient.RetainedHistory history) {
        if (System.currentTimeMillis() >= history.retentionUntilEpochMs()) throw DatasetReadWire.expired();
        if (history.baseSnapshotId() != 2) throw new IllegalArgumentException("Only the v2 base can be merged");
        return java.util.Map.of("manifestSha256", history.manifestSha256());
    }

    static SubmitQueryResponse submission(byte[] body) {
        try {
            var wire = DatasetReadWire.receipt(body);
            requireSubmission(wire);
            SubmitQueryResponse receipt = JsonMapperFactory.reader().forType(SubmitQueryResponse.class)
                    .readValue(wire);
            var owner = receipt.ownerEndpoint();
            if (owner == null || owner.routeTicket() == null || owner.routeTicket().isEmpty()
                    || !owner.routeTicket().chars().allMatch(c -> c >= '!' && c <= '~')
                    || receipt.resultDisposition() != ResultDisposition.PENDING
                    || receipt.lifecycleState() != org.pangrova.common.client.enums.QueryLifecycleState.QUEUED
                    || receipt.resultEndpoint() != null || !receipt.columnNames().isEmpty()) {
                throw malformed();
            }
            return receipt;
        } catch (java.io.IOException | IllegalArgumentException failure) {
            throw DatasetReadWire.invalid("Background merge requires a signed owner receipt");
        }
    }

    private static void requireSubmission(JsonNode wire) {
        requireFields(wire, wire.has("result_endpoint")
                ? Set.of("query_id", "state", "result_disposition", "column_names", "owner_endpoint",
                        "result_endpoint")
                : Set.of("query_id", "state", "result_disposition", "column_names", "owner_endpoint"));
        var endpoint = wire.path("owner_endpoint");
        requireFields(endpoint, Set.of("coordinator_id", "incarnation", "host", "port", "route_ticket"));
        text(endpoint.path("coordinator_id"));
        text(endpoint.path("incarnation"));
        text(endpoint.path("host"));
        String id = text(wire.path("query_id"));
        if (!java.util.UUID.fromString(id).toString().equals(id) || !"QUEUED".equals(text(wire.path("state")))
                || !"PENDING".equals(text(wire.path("result_disposition")))
                || !wire.path("column_names").isArray() || !wire.path("column_names").isEmpty()
                || text(endpoint.path("route_ticket")).length() > MAX_ROUTE_LENGTH
                || !endpoint.path("port").isIntegralNumber()) {
            throw malformed();
        }
    }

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

    static boolean supportedBase(long base) {
        return base == 2 || base == 3;
    }

    /** Inspect the same JSON submitted for enrollment, including CLI definitions backed by Jackson nodes. */
    static long enrollmentBase(JsonNode definition) {
        var snapshots = definition.path("source_snapshots");
        if (snapshots.isObject() && snapshots.size() == 1) {
            var token = snapshots.properties().iterator().next().getValue().textValue();
            if ("2".equals(token)) return 2;
            if ("3".equals(token)) return 3;
        }
        throw new IllegalArgumentException("Retained history requires one source snapshot token of 2 or 3");
    }

    static java.util.Map<String, ?> headRequest(java.util.Map<String, ?> definition) {
        if (definition.containsKey("source_snapshots")) {
            throw new IllegalArgumentException("Only the Coordinator selects the committed head");
        }
        return java.util.Map.of("definition", java.util.Map.copyOf(definition));
    }

    static DatasetClient.RealtimeHead head(byte[] body, DatasetVersionId id, String stream) {
        var node = DatasetReadWire.receipt(body);
        try {
            requireFields(node, Set.of("source", "history"));
            var source = source(node.get("source"), stream);
            return new DatasetClient.RealtimeHead(source, version(node.get("history"), id, source.baseSnapshotId()));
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

    static DatasetClient.HistoryProgress progress(byte[] body, String stream) {
        var node = DatasetReadWire.receipt(body);
        try {
            requireFields(node, Set.of("source", "committedRows", "committedStages", "committedBytes",
                    "baseVersion", "baseRowCount", "mergedIntoVersion"));
            var source = source(node.get("source"), stream);
            long rows = exactLong(node.get("committedRows"));
            long stages = exactLong(node.get("committedStages"));
            long bytes = exactLong(node.get("committedBytes"));
            long base = exactLong(node.get("baseVersion"));
            long baseRows = exactLong(node.get("baseRowCount"));
            var marker = node.get("mergedIntoVersion");
            Long merged = marker.isNull() ? null : exactLong(marker);
            if (rows <= 0 || stages <= 0 || stages > rows || bytes <= 0
                    || (base == 2 ? baseRows != 0 : baseRows <= 0)) throw malformed();
            requireMergeBinding(source.baseSnapshotId(), rows, stages, base, baseRows, merged);
            return new DatasetClient.HistoryProgress(source, rows, stages, bytes, base, baseRows, merged);
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    private static void requireMergeBinding(long original, long rows, long stages, long base,
            long baseRows, Long merged) {
        if (merged == null) {
            if (base != original) throw malformed();
        } else if (merged != 3 || base != merged || original != 2 || stages != 1 || baseRows != rows) {
            throw malformed();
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
            if (!stream.equals(text(node.get("stream"))) || !supportedBase(base)) throw malformed();
            return new DatasetClient.HistorySource(stream, text(node.get("catalog")), text(node.get("schema")),
                    text(node.get("table")), base, execution);
        } catch (IllegalArgumentException failure) {
            throw DatasetMetadataWire.invalid();
        }
    }

    static DatasetClient.RetainedHistory version(byte[] body, DatasetVersionId id, long base) {
        return version(DatasetReadWire.receipt(body), id, base);
    }

    private static DatasetClient.RetainedHistory version(JsonNode node, DatasetVersionId id, long base) {
        try {
            requireFields(node, Set.of("catalog", "schema", "name", "version", "manifestSha256", "columns",
                    "outputSchemaSha256", "retentionUntilEpochMs"));
            if (!id.equals(new DatasetVersionId(text(node.get("catalog")), text(node.get("schema")),
                    text(node.get("name")), exactLong(node.get("version"))))) {
                throw malformed();
            }
            return new DatasetClient.RetainedHistory(id, text(node.get("manifestSha256")),
                    DatasetMetadataWire.columns(node.get("columns")), text(node.get("outputSchemaSha256")),
                    exactLong(node.get("retentionUntilEpochMs")), base);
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
    static JsonNode stageRequest(DatasetClient.RetainedHistory history, Optional<DatasetPhysicalCheckpoint> from) {
        if (from.isPresent() && (from.get().exhausted() || from.get().confirmedPosition() != -1)) {
            throw new IllegalArgumentException("Expected a whole retained history stage start");
        }
        return org.pangrova.common.json.JsonMapperFactory.shared().createObjectNode()
                .put("manifestSha256", history.manifestSha256())
                .put("checkpointToken", from.map(DatasetPhysicalCheckpoint::token).orElse(null));
    }

    static final class Stage {
        private final DatasetClient.RetainedHistory history;
        private final Optional<DatasetPhysicalCheckpoint> expected;
        private DatasetPhysicalCheckpoint admitted;
        private DatasetClient.HistoryIndexProgress indexProgress;

        Stage(DatasetClient.RetainedHistory history, Optional<DatasetPhysicalCheckpoint> expected) {
            this.history = history;
            this.expected = expected;
        }

        private DatasetClient.HistoryIndexProgress progress(JsonNode node) {
            requireFields(node, Set.of("baseVersion", "shardScopeSha256", "shardVersion", "writerEpoch",
                    "indexedSstables", "physicalCohortSha256"));
            var value = new DatasetClient.HistoryIndexProgress(exactLong(node.get("baseVersion")),
                    text(node.get("shardScopeSha256")), exactLong(node.get("shardVersion")),
                    exactLong(node.get("writerEpoch")), exactLong(node.get("indexedSstables")),
                    text(node.get("physicalCohortSha256")));
            // Bind the stage to the selected generation before returning a Flight endpoint.
            if (value.baseVersion() != history.baseSnapshotId()
                    || value.shardVersion() <= 0 || value.writerEpoch() <= 0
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
