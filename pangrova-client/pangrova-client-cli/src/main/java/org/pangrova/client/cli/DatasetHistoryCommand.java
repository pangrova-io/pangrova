package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Pin one committed batch for a stream or enroll an explicit commit. Export only reopens a pinned selection. */
sealed interface DatasetHistoryCommand {
    String ACTION = "--dataset-action";
    String STREAM = "--dataset-stream";
    String REQUEST = "--dataset-history-request";
    String CHECKPOINT = "--dataset-checkpoint";
    String OUTPUT = "--dataset-output";
    Set<String> OPTIONS = Set.of(STREAM, REQUEST, CHECKPOINT);
    int MAX_REQUEST_BYTES = 16 * 1024 * 1024;

    Object execute(DatasetClient client, Duration timeout) throws IOException;

    record Source(String stream) implements DatasetHistoryCommand {
        @Override public DatasetClient.HistorySource execute(DatasetClient client, Duration timeout) {
            return client.retainedHistorySource(stream);
        }
    }

    record Range(String stream, Optional<String> first, String last) implements DatasetHistoryCommand {
        @Override public java.util.List<DatasetClient.HistorySource> execute(DatasetClient client, Duration timeout) {
            return client.retainedHistoryRange(stream, first, last, timeout);
        }
    }

    record Enrollment(DatasetVersionId id, String execution, Map<String, JsonNode> definition)
            implements DatasetHistoryCommand {
        public Enrollment {
            definition = copyDefinition(definition);
        }

        @Override public Map<String, JsonNode> definition() {
            return copyDefinition(definition);
        }

        @Override public DatasetClient.RetainedHistory execute(DatasetClient client, Duration timeout) {
            return client.enrollRetainedHistory(id, execution, definition(), timeout);
        }
    }

    record Head(DatasetVersionId id, String stream, Map<String, JsonNode> definition) implements DatasetHistoryCommand {
        public Head {
            definition = copyDefinition(definition);
        }

        @Override public Map<String, JsonNode> definition() {
            return copyDefinition(definition);
        }

        @Override public DatasetClient.RealtimeHead execute(DatasetClient client, Duration timeout) {
            return client.pinRealtimeHead(id, stream, definition(), timeout);
        }
    }

    private static Map<String, JsonNode> copyDefinition(Map<String, JsonNode> original) {
        var snapshot = new LinkedHashMap<String, JsonNode>();
        original.forEach((key, node) -> snapshot.put(key, node.deepCopy()));
        return java.util.Collections.unmodifiableMap(snapshot);
    }

    record Receipt(DatasetVersionId id, String manifestSha256, String completedCheckpoint,
            boolean complete, String nextCheckpoint, long observedRows, long bytes, String sha256) {}

    record Export(Enrollment enrollment, Path output, Optional<DatasetPhysicalCheckpoint> start)
            implements DatasetHistoryCommand {
        @Override public Receipt execute(DatasetClient client, Duration timeout) throws IOException {
            try (var file = new PrivateResultFile(output)) {
                var history = enrollment.execute(client, timeout);
                var candidate = client.exportHistoryStageArrowIpc(history, start, file, timeout);
                var next = client.nextHistoryStage(history, candidate.checkpoint(), timeout);
                var integrity = file.seal();
                var receipt = new Receipt(history.id(), history.manifestSha256(), candidate.checkpoint().token(),
                        next.isEmpty(), next.map(DatasetPhysicalCheckpoint::token).orElse(null),
                        candidate.rowCount(), integrity.bytes(), integrity.sha256());
                file.publish();
                return receipt;
            }
        }
    }

    static DatasetHistoryCommand parse(Map<String, String> params) {
        String action = params.getOrDefault(ACTION, "");
        boolean source = action.equals("history-source");
        boolean range = action.equals("history-range");
        boolean export = action.equals("history-export");
        boolean head = action.equals("history-head");
        if (!source && !range && !head && !export && !action.equals("history-enroll")) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("History options require a Dataset history action");
            }
            return null;
        }
        var allowed = new java.util.HashSet<>(PangrovaCli.CONNECTION_OPTIONS);
        if (source || range) {
            allowed.addAll(Set.of(ACTION, STREAM));
            if (range) allowed.addAll(Set.of(REQUEST, "--query-timeout"));
        } else {
            allowed.addAll(DatasetMetadataCommand.OPTIONS);
            allowed.addAll(Set.of(REQUEST, "--query-timeout"));
            if (head) allowed.add(STREAM);
        }
        if (export) {
            allowed.addAll(Set.of(CHECKPOINT, OUTPUT));
            allowed.addAll(DatasetExportCommand.READ_OPTIONS);
        }
        for (String key : params.keySet()) {
            if (!allowed.contains(key)) throw new IllegalArgumentException("History action does not accept " + key);
        }
        if (source) return new Source(required(params, STREAM));
        var request = BoundedRequestInput.parse(Path.of(required(params, REQUEST)), MAX_REQUEST_BYTES,
                JsonNode.class, "Dataset history");
        if (range) {
            if (!request.isObject() || request.size() != (request.has("firstExecutionId") ? 2 : 1)
                    || !request.has("lastExecutionId")) {
                throw new IllegalArgumentException("Expected only original event commit endpoints");
            }
            return new Range(required(params, STREAM), Optional.ofNullable(request.get("firstExecutionId"))
                    .map(DatasetHistoryCommand::executionId), executionId(request.get("lastExecutionId")));
        }
        var id = DatasetMetadataCommand.parseId(params);
        var commit = request.path("originalCommitExecutionId");
        var body = request.path("definition");
        if (!body.isObject()) throw new IllegalArgumentException("Expected a Dataset definition");
        var definition = new LinkedHashMap<String, JsonNode>();
        body.properties().forEach(field -> definition.put(field.getKey(), field.getValue()));
        if (head) {
            if (request.size() != 1 || body.has("source_snapshots")) {
                throw new IllegalArgumentException("Only the Coordinator selects the committed head");
            }
            return new Head(id, required(params, STREAM), definition);
        }
        if (request.size() != 2 || !commit.isTextual() || commit.textValue().isBlank()) {
            throw new IllegalArgumentException("Expected originalCommitExecutionId and a Dataset definition");
        }
        var enrollment = new Enrollment(id, commit.textValue(), definition);
        if (!export) return enrollment;
        var start = Optional.ofNullable(params.get(CHECKPOINT)).map(DatasetPhysicalCheckpoint::fromToken);
        if (start.isPresent() && (start.get().exhausted() || start.get().confirmedPosition() != -1)) {
            throw new IllegalArgumentException("Expected the start of a whole history stage");
        }
        return new Export(enrollment, Path.of(required(params, OUTPUT)), start);
    }

    private static String executionId(JsonNode node) {
        String id = node.textValue();
        if (id == null || id.isBlank() || !id.equals(id.strip()) || id.length() > 256) {
            throw new IllegalArgumentException("Invalid original commit execution ID");
        }
        return id;
    }

    private static String required(Map<String, String> params, String key) {
        String value = params.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing history option " + key);
        return value;
    }
}
