package org.pangrova.client.http;

import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.constants.HttpStatusCodes;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.dataset.DatasetPage;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import org.pangrova.transport.client.ipc.ArrowIpcSchema;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Strict codec of the current public Dataset metadata contracts. */
final class DatasetMetadataWire {
    static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
    private static final int MAX_SCHEMA_BYTES = 1024 * 1024;
    private static final Set<String> SCHEMA_FIELDS = Set.of("format", "ipcBase64", "ipcSha256", "logicalSchemaSha256");
    private static final Set<String> VERSION_FIELDS = Set.of("catalog", "schema", "name", "version", "state",
            "generation", "manifestSha256", "schemaSha256", "columns", "splitRowCounts", "orderVersion", "epoch",
            "retentionUntilEpochMs", "jobId", "readStrategy", "readCapability", "sourceVersions");
    private static final Set<String> RANGE_FIELDS = Set.of("catalog", "schema", "name", "version",
            "manifestSha256", "split", "epoch", "orderVersion", "start", "stop", "columns");
    private static final Set<String> PAGE_FIELDS = Set.of("range", "pageStop", "fullObjectBytes", "objectCount");
    private static final Set<String> SOURCE_FIELDS = Set.of("sourceId", "format", "snapshot");
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(JsonNode.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private DatasetMetadataWire() {}

    static JsonNode tree(byte[] body) throws IOException {
        return READER.readTree(body);
    }

    static DatasetVersionStatus version(byte[] body, DatasetVersionId expected) {
        try {
            return version(tree(body), expected);
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid();
        }
    }

    private static DatasetVersionStatus version(JsonNode node, DatasetVersionId expected) {
        if (node == null || !node.isObject()) throw malformed();
        var fields = new HashSet<>(VERSION_FIELDS);
        if (node.has("physicalRead")) fields.add("physicalRead");
        requireFields(node, fields);
        DatasetPhysicalRead physical = null;
        if (node.has("physicalRead")) {
            var value = node.get("physicalRead");
            requireFields(value, Set.of("contractVersion", "planSha256", "maxPageRows"));
            physical = new DatasetPhysicalRead(text(value.get("contractVersion")),
                    optionalText(value.get("planSha256")), Math.toIntExact(exactLong(value.get("maxPageRows"))));
        }
        var actual = new DatasetVersionId(text(node.get("catalog")), text(node.get("schema")),
                text(node.get("name")), exactLong(node.get("version")));
        if (!actual.equals(expected)) {
            throw malformed();
        }
        return new DatasetVersionStatus(actual, DatasetVersionState.valueOf(text(node.get("state"))),
                DatasetReadStrategy.valueOf(text(node.get("readStrategy"))),
                DatasetReadCapability.valueOf(text(node.get("readCapability"))),
                optionalText(node.get("manifestSha256")), text(node.get("schemaSha256")),
                columns(node.get("columns")), rowCount(node.get("splitRowCounts")),
                optionalText(node.get("orderVersion")), optionalEpoch(node.get("epoch")),
                exactLong(node.get("retentionUntilEpochMs")), optionalText(node.get("generation")),
                optionalText(node.get("jobId")), sources(node.get("sourceVersions")), physical);
    }

    static byte[] emptySchema(byte[] body, DatasetVersionStatus expected) {
        try {
            if (!(tree(body) instanceof ObjectNode node)) throw malformed();
            var schema = node.remove("arrowSchema");
            requireFields(schema, SCHEMA_FIELDS);
            if (!version(node, expected.id()).equals(expected)
                    || !"ARROW_IPC_SCHEMA_STREAM_V1".equals(text(schema.get("format")))
                    || !Sha256Digests.equalSha256(expected.schemaSha256(), text(schema.get("logicalSchemaSha256")))) {
                throw malformed();
            }
            String encoded = text(schema.get("ipcBase64"));
            if (encoded.length() > 4 * ((MAX_SCHEMA_BYTES + 2) / 3)) throw malformed();
            byte[] stream = Base64.getDecoder().decode(encoded);
            if (stream.length > MAX_SCHEMA_BYTES || !Base64.getEncoder().encodeToString(stream).equals(encoded)
                    || !Sha256Digests.matchesSha256(stream, text(schema.get("ipcSha256")))
                    || !ArrowIpcSchema.columnNames(stream, MAX_SCHEMA_BYTES).equals(expected.columns())) {
                throw malformed();
            }
            return stream;
        } catch (IOException | RuntimeException failure) {
            throw invalid();
        }
    }

    static RangePayload payload(DatasetRangeRequest request) {
        var status = request.versionStatus();
        var id = status.id();
        return new RangePayload(id.catalog(), id.schema(), id.name(), id.version(), status.manifestSha256(),
                "all", status.epoch(), status.orderVersion(), request.start(), request.stop(), request.columns());
    }

    static DatasetPage page(byte[] body, DatasetRangeRequest requested) {
        try {
            JsonNode node = tree(body);
            requireFields(node, PAGE_FIELDS);
            requireRangeEcho(node.get("range"), requested);
            long stop = exactLong(node.get("pageStop"));
            if (stop <= requested.start() || stop > requested.stop()) {
                throw malformed();
            }
            var prefix = new DatasetRangeRequest(requested.versionStatus(), requested.start(), stop,
                    requested.columns());
            return new DatasetPage(prefix, exactLong(node.get("fullObjectBytes")),
                    Math.toIntExact(exactLong(node.get("objectCount"))));
        } catch (IOException | IllegalArgumentException | ArithmeticException failure) {
            throw invalid();
        }
    }

    static void requireRangeEcho(JsonNode node, DatasetRangeRequest requested) {
        requireFields(node, RANGE_FIELDS);
        var status = requested.versionStatus();
        var id = new DatasetVersionId(text(node.get("catalog")), text(node.get("schema")),
                text(node.get("name")), exactLong(node.get("version")));
        if (!status.id().equals(id)
                || !Sha256Digests.equalSha256(status.manifestSha256(), text(node.get("manifestSha256")))
                || !"all".equals(text(node.get("split"))) || exactLong(node.get("epoch")) != status.epoch()
                || !status.orderVersion().equals(text(node.get("orderVersion")))
                || exactLong(node.get("start")) != requested.start()
                || exactLong(node.get("stop")) != requested.stop()) {
            throw malformed();
        }
        var columns = node.get("columns");
        if (!columns.isArray() || columns.size() != requested.columns().size()
                || !requested.columns().equals(columns(columns))) {
            throw malformed();
        }
    }

    /** Only existing public range fields are serialized, not the full version status or any authority. */
    record RangePayload(String catalog, String schema, String name, long version, String manifestSha256,
            String split, int epoch, String orderVersion, long start, long stop, List<String> columns) {
        RangePayload {
            columns = List.copyOf(columns);
        }
    }

    private static List<String> columns(JsonNode node) {
        if (!node.isArray()) throw malformed();
        var columns = new ArrayList<String>(node.size());
        node.forEach(column -> columns.add(text(column)));
        return columns;
    }

    private static List<SourceVersion> sources(JsonNode node) {
        if (!node.isArray() || node.isEmpty() || node.size() > DatasetVersionStatus.MAX_SOURCE_VERSIONS) {
            throw malformed();
        }
        var sources = new ArrayList<SourceVersion>(node.size());
        for (JsonNode member : node) {
            requireFields(member, SOURCE_FIELDS);
            sources.add(new SourceVersion(text(member.get("sourceId")), text(member.get("format")),
                    text(member.get("snapshot"))));
        }
        return sources;
    }

    private static Long rowCount(JsonNode node) {
        if (node.isNull()) return null;
        requireFields(node, Set.of("all"));
        return exactLong(node.get("all"));
    }

    private static Integer optionalEpoch(JsonNode node) {
        if (node.isNull()) return null;
        if (!node.isIntegralNumber() || !node.canConvertToInt()) throw malformed();
        return node.intValue();
    }

    private static String optionalText(JsonNode value) {
        return value.isNull() ? null : text(value);
    }

    static String text(JsonNode value) {
        if (!value.isTextual() || value.textValue().isBlank()) throw malformed();
        return value.textValue();
    }

    static long exactLong(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw malformed();
        return value.longValue();
    }

    static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) throw malformed();
        var actual = new HashSet<String>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(expected)) throw malformed();
    }

    static IllegalArgumentException malformed() {
        return new IllegalArgumentException("Invalid Dataset metadata");
    }

    static PangrovaProtocolException invalid() {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_DATASET_METADATA_RESPONSE.code(),
                "Dataset metadata does not match the requested version contract", HttpStatusCodes.OK);
    }
}
