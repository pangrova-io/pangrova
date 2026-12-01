package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergWorkerAppendReceipt;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/** Original durable winning fragment semantics, shared by SDK candidate creation and acceptance. */
final class IcebergAppendFiles {
    private static final long MAX_FRAGMENT_BYTES = 64L * 1024 * 1024;
    private static final int MAX_DESCRIPTOR_BYTES = 1024 * 1024;
    private static final List<String> METRIC_MAPS = List.of("column-sizes", "value-counts", "null-value-counts",
            "nan-value-counts", "lower-bounds", "upper-bounds");

    private IcebergAppendFiles() {}

    static List<DataFile> original(WriteCommitEntry intent, IcebergOutputTableHandle handle, Table base) {
        var fragments = intent.fragments();
        verifyOriginal(intent, handle, fragments);
        List<DataFile> files;
        if (IcebergWorkerAppendReceipt.isEnvelope(fragments.get(0))) {
            files = new ArrayList<>();
            for (byte[] raw : fragments) {
                var receipt = IcebergWorkerAppendReceipt.decode(raw);
                var one = collect(base, handle, List.of(receipt.sdkFragment()));
                if (one.size() != 1 || !receipt.object().uri().equals(one.get(0).location())
                        || receipt.object().revision().sizeBytes() != one.get(0).fileSizeInBytes()) {
                    throw new IllegalArgumentException("SDK winner differs from the exact issued Worker object");
                }
                files.add(one.get(0));
            }
        } else {
            files = collect(base, handle, fragments);
        }
        validateFiles(files, base.spec());
        return files;
    }

    private static List<DataFile> collect(Table base, IcebergOutputTableHandle handle, List<byte[]> fragments) {
        var collected = IcebergFragmentParser.collectAllFragments(base, handle, fragments);
        var files = collected.dataFiles();
        if (!"APPEND".equals(collected.operation()) || !collected.deleteFiles().isEmpty()
                || files.isEmpty() || files.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Private Iceberg append requires nonempty original Parquet winners");
        }
        return files;
    }

    private static void verifyOriginal(WriteCommitEntry intent, IcebergOutputTableHandle handle,
            List<byte[]> fragments) {
        if (!"INSERT".equals(intent.writeMode()) || intent.copyFile() != null || intent.cdcSource() != null
                || fragments.isEmpty() || fragments.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Private Iceberg append requires original bounded ordinary winners");
        }
        long bytes = 0;
        for (var fragment : fragments) {
            bytes = Math.addExact(bytes, fragment.length);
            if (bytes > MAX_FRAGMENT_BYTES) {
                throw new IllegalArgumentException("Iceberg winner fragments exceed bounds");
            }
        }
        String expected = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(intent.queryId(),
                intent.tenantId(), intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.baseSnapshotId(), intent.writeOutputBinding(), intent.principal(),
                intent.authorizationReceipt(), intent.copyFile(),
                intent.cdcSource()), fragments);
        if (!Sha256Digests.equalSha256(expected, intent.commitFingerprint())) {
            throw new IllegalArgumentException(
                    "Iceberg winner fragments differ from the original journal fingerprint");
        }
        IcebergCommitHandleVerifier.requireMatches(handle, intent.commitContext());
    }

    private static void validateFiles(List<DataFile> files, PartitionSpec spec) {
        var names = new HashSet<String>();
        for (var file : files) {
            if (file.content() != FileContent.DATA || file.format() != FileFormat.PARQUET
                    || file.fileSizeInBytes() <= 0 || file.recordCount() <= 0
                    || file.specId() != spec.specId()
                    || (file.keyMetadata() != null && file.keyMetadata().hasRemaining())
                    || !names.add(file.location())) {
                throw new IllegalArgumentException("Iceberg original winning data file is unsupported or repeated");
            }
        }
    }

    /**
     * SDK-round-tripped file metadata identity, ignoring only SDK-assigned manifest ordinal and sequence fields
     * already excluded by ContentFileParser. Normalize its unordered field-ID metric maps.
     */
    static String descriptor(ContentFile<?> file, PartitionSpec spec) {
        String json = ContentFileParser.toJson(file, spec);
        if (json.getBytes(StandardCharsets.UTF_8).length > MAX_DESCRIPTOR_BYTES) {
            throw new IllegalArgumentException("Iceberg file metadata exceeds its private descriptor bound");
        }
        try {
            var root = (ObjectNode) CanonicalJsonMapper.readTree(json);
            for (String field : METRIC_MAPS) {
                if (root.has(field)) root.set(field, canonicalMetricMap(root.get(field)));
            }
            return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsBytes(root));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot compare Iceberg SDK file metadata", failure);
        }
    }

    private static JsonNode canonicalMetricMap(JsonNode encoded) {
        var keys = encoded.path("keys");
        var values = encoded.path("values");
        if (!keys.isArray() || !values.isArray() || keys.size() != values.size()) {
            throw new IllegalArgumentException("Malformed Iceberg file metric map");
        }
        var sorted = new TreeMap<Integer, JsonNode>();
        for (int i = 0; i < keys.size(); i++) {
            if (!keys.get(i).canConvertToInt() || sorted.putIfAbsent(keys.get(i).intValue(), values.get(i)) != null) {
                throw new IllegalArgumentException("Malformed Iceberg file metric field ID");
            }
        }
        var normalized = CanonicalJsonMapper.createObjectNode();
        sorted.forEach((id, value) -> normalized.set(Integer.toString(id), value));
        return normalized;
    }
}
