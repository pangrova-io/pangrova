package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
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

    record Progress(String stream) implements DatasetHistoryCommand {
        @Override public DatasetClient.HistoryProgress execute(DatasetClient client, Duration timeout) {
            return client.retainedHistoryProgress(stream);
        }
    }

    record Range(String stream, Optional<String> first, String last) implements DatasetHistoryCommand {
        @Override public java.util.List<DatasetClient.HistorySource> execute(DatasetClient client, Duration timeout) {
            return client.retainedHistoryRange(stream, first, last, timeout);
        }
    }

    record RangeReceipt(List<DatasetClient.HistoryBatchCandidate> batches, long bytes, String sha256) {
        public RangeReceipt {
            batches = List.copyOf(batches);
        }
    }

    record Materialize(DatasetVersionId id, Range range, Map<String, JsonNode> definition, Path output)
            implements DatasetHistoryCommand {
        public Materialize {
            definition = copyDefinition(definition);
        }

        @Override public Map<String, JsonNode> definition() {
            return copyDefinition(definition);
        }

        @Override public RangeReceipt execute(DatasetClient client, Duration timeout) throws IOException {
            try (var file = new PrivateResultFile(output)) {
                var batches = client.exportHistoryRangeArrowIpc(id, range.stream(), range.first(), range.last(),
                        definition(), file, timeout);
                var integrity = file.seal();
                var receipt = new RangeReceipt(batches, integrity.bytes(), integrity.sha256());
                file.publish();
                return receipt;
            }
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
            boolean complete, String nextCheckpoint, long observedRows, long bytes, String sha256,
            DatasetClient.HistoryIndexProgress indexProgress) {}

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
                        candidate.rowCount(), integrity.bytes(), integrity.sha256(), candidate.indexProgress());
                file.publish();
                return receipt;
            }
        }
    }

    static DatasetHistoryCommand parse(Map<String, String> params) {
        String action = params.getOrDefault(ACTION, "");
        var allowed = new java.util.HashSet<>(PangrovaCli.CONNECTION_OPTIONS);
        switch (action) {
            case "history-source", "history-progress" -> allowed.addAll(Set.of(ACTION, STREAM));
            case "history-range" -> allowed.addAll(Set.of(ACTION, STREAM, REQUEST, "--query-timeout"));
            case "history-head", "history-enroll", "history-export", "history-materialize" -> {
                allowed.addAll(DatasetMetadataCommand.OPTIONS);
                allowed.addAll(Set.of(REQUEST, "--query-timeout"));
                if (action.equals("history-head") || action.equals("history-materialize")) allowed.add(STREAM);
                if (action.equals("history-export") || action.equals("history-materialize")) {
                    allowed.addAll(DatasetExportCommand.READ_OPTIONS);
                    allowed.add(OUTPUT);
                }
                if (action.equals("history-export")) allowed.add(CHECKPOINT);
            }
            default -> {
                if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                    throw new IllegalArgumentException("History options require a Dataset history action");
                }
                return null;
            }
        }
        return parseAllowed(params, action, allowed);
    }

    private static DatasetHistoryCommand parseAllowed(Map<String, String> params, String action, Set<String> allowed) {
        for (String key : params.keySet()) {
            if (!allowed.contains(key)) throw new IllegalArgumentException("History action does not accept " + key);
        }
        if (action.equals("history-source")) return new Source(required(params, STREAM));
        if (action.equals("history-progress")) return new Progress(required(params, STREAM));
        var request = BoundedRequestInput.parse(Path.of(required(params, REQUEST)), MAX_REQUEST_BYTES,
                JsonNode.class, "Dataset history");
        if (action.equals("history-range")) return endpoints(params, request, 0);
        var id = DatasetMetadataCommand.parseId(params);
        var body = request.path("definition");
        if (!body.isObject()) throw new IllegalArgumentException("Expected a Dataset definition");
        var definition = new LinkedHashMap<String, JsonNode>();
        body.properties().forEach(field -> definition.put(field.getKey(), field.getValue()));
        if (action.equals("history-materialize")) {
            if (body.has("source_snapshots") || body.has("source_event_history")) {
                throw new IllegalArgumentException("Only the Coordinator selects the committed history sources");
            }
            return new Materialize(id, endpoints(params, request, 1), definition, Path.of(required(params, OUTPUT)));
        }
        if (action.equals("history-head")) {
            if (request.size() != 1 || body.has("source_snapshots")) {
                throw new IllegalArgumentException("Only the Coordinator selects the committed head");
            }
            return new Head(id, required(params, STREAM), definition);
        }
        var enrollment = enrollment(id, request, definition);
        return action.equals("history-export") ? export(params, enrollment) : enrollment;
    }

    private static Enrollment enrollment(DatasetVersionId id, JsonNode request, Map<String, JsonNode> definition) {
        var commit = request.path("originalCommitExecutionId");
        if (request.size() != 2 || !commit.isTextual() || commit.textValue().isBlank()) {
            throw new IllegalArgumentException("Expected originalCommitExecutionId and a Dataset definition");
        }
        return new Enrollment(id, executionId(commit), definition);
    }

    private static Export export(Map<String, String> params, Enrollment enrollment) {
        var start = Optional.ofNullable(params.get(CHECKPOINT)).map(DatasetPhysicalCheckpoint::fromToken);
        if (start.isPresent() && (start.get().exhausted() || start.get().confirmedPosition() != -1)) {
            throw new IllegalArgumentException("Expected the start of a whole history stage");
        }
        return new Export(enrollment, Path.of(required(params, OUTPUT)), start);
    }

    private static Range endpoints(Map<String, String> params, JsonNode request, int extraFields) {
        if (!request.isObject() || request.size() != extraFields + (request.has("firstExecutionId") ? 2 : 1)
                || !request.has("lastExecutionId")) {
            throw new IllegalArgumentException("Expected original event commit endpoints");
        }
        return new Range(required(params, STREAM), Optional.ofNullable(request.get("firstExecutionId"))
                .map(DatasetHistoryCommand::executionId), executionId(request.get("lastExecutionId")));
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
