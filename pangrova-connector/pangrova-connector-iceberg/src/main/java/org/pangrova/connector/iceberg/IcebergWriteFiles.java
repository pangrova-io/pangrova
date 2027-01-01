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
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/** Original durable winning fragment semantics, shared by SDK candidate creation and acceptance. */
final class IcebergWriteFiles {
    private static final long MAX_FRAGMENT_BYTES = 64L * 1024 * 1024;
    private static final int MAX_DESCRIPTOR_BYTES = 1024 * 1024;
    private static final List<String> METRIC_MAPS = List.of("column-sizes", "value-counts", "null-value-counts",
            "nan-value-counts", "lower-bounds", "upper-bounds");

    private IcebergWriteFiles() {}

    static List<DataFile> original(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle, Table base,
            IcebergPublicationOperation operation) {
        return original(intent,handle,base,operation,false);
    }

    /** Only the explicitly qualified private refresh may author a real zero-file initial generation. */
    static List<DataFile> original(IcebergOriginalWriteIntent intent,IcebergOutputTableHandle handle,Table base,
            IcebergPublicationOperation operation,boolean privateRefresh) {
        var fragments = intent.fragments();
        verifyOriginal(intent, handle, fragments, operation);
        return reopenedFiles(handle,base,operation,privateRefresh,fragments);
    }

    /** The independent verifier already authenticated the bounded fragments against the original elected journal hash. */
    static List<DataFile> reopenedFiles(IcebergOutputTableHandle handle,Table base,IcebergPublicationOperation operation,
            boolean privateRefresh,List<byte[]> fragments){
        if(privateRefresh && fragments.stream().anyMatch(raw->!issued(raw))){
            throw new IllegalArgumentException("Private refresh requires actual original issued Worker receipts");
        }
        List<DataFile> files;
        if (issued(fragments.get(0))) {
            files = new ArrayList<>();
            for (byte[] raw : fragments) {
                if (org.pangrova.protocol.catalog.IcebergPartitionAppendReceipt.isEnvelope(raw)) {
                    files.addAll(IcebergPartitionAppendFiles.reopen(handle,base.spec(),raw,operation));
                    continue;
                }
                if (empty(raw, operation)) continue;
                var receipt = IcebergWorkerWriteReceipt.decode(raw);
                receipt.requireOperation(operation);
                var one = collect(base, handle, List.of(receipt.sdkFragment()), operation);
                if (one.size() != 1 || !receipt.object().uri().equals(one.get(0).location())
                        || receipt.object().revision().sizeBytes() != one.get(0).fileSizeInBytes()) {
                    throw new IllegalArgumentException("SDK winner differs from the exact issued Worker object");
                }
                files.add(one.get(0));
            }
        } else {
            files = collect(base, handle, fragments, operation);
        }
        if (files.isEmpty() && (!privateRefresh || base.currentSnapshot()!=null || operation!=IcebergPublicationOperation.APPEND
                || !fragments.stream().allMatch(raw->empty(raw,operation)))) {
            throw new IllegalArgumentException("Empty APPEND cannot prepare a physical snapshot");
        }
        validateFiles(files, base.spec());
        return files;
    }

    static org.pangrova.connector.api.write.CommittedWrite committed(
            IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle) {
        var operation = IcebergReservedWritePlan.requireExactOperation(handle);
        var fragments = intent.fragments();
        verifyOriginal(intent, handle, fragments, operation);
        var spec = org.apache.iceberg.PartitionSpecParser.fromJson(
                IcebergTableHandleFactory.parseSchema(handle), handle.partitionSpecJson());
        var files = new ArrayList<DataFile>();
        for (var raw : fragments) {
            if (org.pangrova.protocol.catalog.IcebergPartitionAppendReceipt.isEnvelope(raw)) {
                files.addAll(IcebergPartitionAppendFiles.reopen(handle,spec,raw,operation));
                continue;
            }
            if (empty(raw, operation)) continue;
            var receipt = IcebergWorkerWriteReceipt.decode(raw);
            receipt.requireOperation(operation);
            var one = IcebergFragmentParser.committedOriginalDataFiles(spec, handle, receipt.sdkFragment(), operation);
            if (one.size() != 1 || !receipt.object().uri().equals(one.get(0).location())
                    || receipt.object().revision().sizeBytes() != one.get(0).fileSizeInBytes()) {
                throw new IllegalStateException("Accepted original Iceberg winner differs from its SDK descriptor");
            }
            files.add(one.get(0));
        }
        validateFiles(files, spec);
        long rows = files.stream().mapToLong(DataFile::recordCount).reduce(0L, Math::addExact);
        return org.pangrova.connector.api.write.CommittedWrite.of(
                operation == IcebergPublicationOperation.APPEND, rows);
    }

    /** Stronger than URI/length: for a Worker-issued append each admitted revision must be the elected one. */
    static void requireOriginalAppendReceipts(IcebergOriginalWriteIntent intent,
            org.pangrova.protocol.catalog.CatalogWriteObjectReservation.Plan plan,
            java.util.Map<String, org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt> admitted) {
        if (intent.cdcSource() != null || !"INSERT".equals(intent.writeMode())
                || intent.winners().stream().noneMatch(bytes -> bytes.size() >= Integer.BYTES
                        && issued(bytes.substring(0, Integer.BYTES).toByteArray()))) return;
        if (intent.winners().size() > IcebergCatalogPublication.MAX_MEMBERS
                || intent.winners().stream().mapToLong(com.google.protobuf.ByteString::size).sum() > MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Iceberg winner fragments exceed bounds");
        }
        var winners = org.pangrova.protocol.catalog.IcebergAppendWinner.receipts(plan,
                org.pangrova.protocol.catalog.IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding()),
                intent.fragments());
        org.pangrova.protocol.catalog.IcebergAppendWinner.requireOriginals(winners, admitted);
    }

    static void requireEmptyAppend(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle) {
        var operation = IcebergReservedWritePlan.requireExactOperation(handle);
        var fragments = intent.fragments();
        verifyOriginal(intent, handle, fragments, operation);
        if (operation != IcebergPublicationOperation.APPEND
                || !fragments.stream().allMatch(raw -> empty(raw, operation))) {
            throw new IllegalArgumentException("Original empty APPEND requires all elected zero-row receipts");
        }
    }

    private static boolean issued(byte[] fragment) {
        return IcebergWorkerWriteReceipt.isEnvelope(fragment) || IcebergEmptyAppendReceipt.isEnvelope(fragment)
                || org.pangrova.protocol.catalog.IcebergPartitionAppendReceipt.isEnvelope(fragment);
    }

    private static boolean empty(byte[] fragment, IcebergPublicationOperation operation) {
        if (!IcebergEmptyAppendReceipt.isEnvelope(fragment)) return false;
        IcebergEmptyAppendReceipt.decode(fragment).requireOperation(operation);
        return true;
    }

    private static List<DataFile> collect(Table base, IcebergOutputTableHandle handle, List<byte[]> fragments,
            IcebergPublicationOperation operation) {
        var collected = IcebergFragmentParser.collectOriginalOrdinary(base, handle, fragments, operation);
        var files = collected.dataFiles();
        String expected = operation == IcebergPublicationOperation.APPEND ? "APPEND" : "OVERWRITE";
        if (!expected.equals(collected.operation()) || !collected.deleteFiles().isEmpty()
                || files.isEmpty() || files.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Private Iceberg write requires nonempty original Parquet winners");
        }
        return files;
    }

    private static void verifyOriginal(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle,
            List<byte[]> fragments, IcebergPublicationOperation operation) {
        if (IcebergPublicationOperation.require(intent.writeMode(), intent.baseSnapshotId()) != operation
                || !handle.writeMode().equals(intent.writeMode()) || intent.copyFile() != null
                || intent.cdcSource() != null
                || fragments.isEmpty() || fragments.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Private Iceberg write requires original bounded ordinary winners");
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
