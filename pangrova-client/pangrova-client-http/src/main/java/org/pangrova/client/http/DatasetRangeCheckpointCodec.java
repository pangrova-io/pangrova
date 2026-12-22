package org.pangrova.client.http;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.client.dataset.DatasetRangeCheckpoint;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.util.Objects;

/**
 * The same detached checkpoint JSON encoding used by the Python Dataset client.
 * Decode always requires independently loaded original materialized metadata.
 */
public final class DatasetRangeCheckpointCodec {
    private static final int CHECKPOINT_VERSION = 2;
    private static final ObjectReader READER = JsonMapperFactory.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private DatasetRangeCheckpointCodec() {}

    /** No server-issued ticket, credential, physical object or trainer state is encoded. */
    public static String encode(DatasetRangeCheckpoint checkpoint) {
        Objects.requireNonNull(checkpoint, "Dataset checkpoint");
        try {
            return JsonMapperFactory.writer().writeValueAsString(document(checkpoint));
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode Dataset checkpoint", failure);
        }
    }

    /** Restore only the consumed ordinal against the independently loaded exact logical range. */
    public static DatasetRangeCheckpoint decode(String json, DatasetRangeRequest expected) {
        Objects.requireNonNull(expected, "Dataset checkpoint expected original range");
        Objects.requireNonNull(json, "Dataset checkpoint JSON");
        try {
            JsonNode payload = READER.readTree(json);
            JsonNode nextPosition = payload == null ? null : payload.get("next_position");
            if (nextPosition == null || !nextPosition.isIntegralNumber() || !nextPosition.canConvertToLong()) {
                throw new IllegalArgumentException("Invalid Dataset checkpoint position");
            }
            var checkpoint = new DatasetRangeCheckpoint(expected, nextPosition.longValue());
            // Parsing our own canonical encoding normalizes ordinary integer node widths.
            // Compare the entire published logical identity, projection and original interval.
            if (!READER.readTree(encode(checkpoint)).equals(payload)) {
                throw new IllegalArgumentException("Dataset checkpoint differs from the expected original range");
            }
            return checkpoint;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid Dataset checkpoint JSON", failure);
        }
    }

    private static ObjectNode document(DatasetRangeCheckpoint checkpoint) {
        var request = checkpoint.request();
        var version = request.versionStatus();
        var id = version.id();
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        root.put("checkpoint_version", CHECKPOINT_VERSION);
        var manifest = root.putObject("manifest");
        manifest.put("catalog", id.catalog()).put("schema", id.schema()).put("name", id.name())
                .put("version", id.version()).put("manifest_sha256", version.manifestSha256())
                .put("schema_sha256", version.schemaSha256()).put("order_version", version.orderVersion())
                .put("row_count", version.rowCount()).put("retention_until_epoch_ms", version.retentionUntilEpochMs());
        var manifestColumns = manifest.putArray("columns");
        version.columns().forEach(manifestColumns::add);
        var sources = manifest.putArray("source_versions");
        version.sourceVersions().forEach(source -> sources.addObject()
                .put("source_id", source.sourceId()).put("format", source.format()).put("snapshot", source.snapshot()));
        var range = root.putObject("range").put("start", request.start()).put("stop", request.stop());
        var selectedColumns = range.putArray("columns");
        request.columns().forEach(selectedColumns::add);
        root.put("next_position", checkpoint.nextPosition());
        return root;
    }
}
