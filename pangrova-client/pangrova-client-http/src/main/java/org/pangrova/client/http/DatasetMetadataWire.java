package org.pangrova.client.http;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;
import org.pangrova.common.client.metadata.DatasetVersionStatus.ReadCapability;
import org.pangrova.common.client.metadata.DatasetVersionStatus.ReadStrategy;
import org.pangrova.common.client.metadata.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.client.metadata.DatasetVersionStatus.State;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Strict decoder of the current public Dataset version contract. */
final class DatasetMetadataWire {
    static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
    private static final Set<String> VERSION_FIELDS = Set.of("catalog", "schema", "name", "version", "state",
            "generation", "manifestSha256", "schemaSha256", "columns", "splitRowCounts", "orderVersion", "epoch",
            "retentionUntilEpochMs", "jobId", "readStrategy", "readCapability", "sourceVersions");
    private static final Set<String> SOURCE_FIELDS = Set.of("sourceId", "format", "snapshot");
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(JsonNode.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private DatasetMetadataWire() {}

    static DatasetVersionStatus version(byte[] body, DatasetVersionId expected) {
        try {
            JsonNode node = READER.readTree(body);
            requireFields(node, VERSION_FIELDS);
            var actual = new DatasetVersionId(text(node.get("catalog")), text(node.get("schema")),
                    text(node.get("name")), exactLong(node.get("version")));
            if (!actual.equals(expected)) {
                throw malformed();
            }
            return new DatasetVersionStatus(actual, State.valueOf(text(node.get("state"))),
                    ReadStrategy.valueOf(text(node.get("readStrategy"))),
                    ReadCapability.valueOf(text(node.get("readCapability"))),
                    optionalText(node.get("manifestSha256")), text(node.get("schemaSha256")),
                    columns(node.get("columns")), rowCount(node.get("splitRowCounts")),
                    optionalText(node.get("orderVersion")), optionalEpoch(node.get("epoch")),
                    exactLong(node.get("retentionUntilEpochMs")), optionalText(node.get("generation")),
                    optionalText(node.get("jobId")), sources(node.get("sourceVersions")));
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid();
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

    private static String text(JsonNode value) {
        if (!value.isTextual() || value.textValue().isBlank()) throw malformed();
        return value.textValue();
    }

    private static long exactLong(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw malformed();
        return value.longValue();
    }

    private static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) throw malformed();
        var actual = new HashSet<String>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(expected)) throw malformed();
    }

    private static IllegalArgumentException malformed() {
        return new IllegalArgumentException("Invalid Dataset metadata");
    }

    static PangrovaProtocolException invalid() {
        return new PangrovaProtocolException("INVALID_DATASET_METADATA_RESPONSE",
                "Dataset metadata does not match the requested version contract", HttpStatusCodes.OK);
    }
}
