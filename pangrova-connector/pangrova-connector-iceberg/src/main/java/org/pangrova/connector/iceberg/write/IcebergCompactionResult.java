package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.util.JsonUtil;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;

/** Format-owned SDK data descriptors; physical stage evidence is never itself an SDK descriptor or a read grant. */
@Internal
public final class IcebergCompactionResult {
    // The existing CompactionStage SDK wire reference is bounded to 64 KiB,
    // before it is stored as the physical result object.
    private static final int MAX_SDK_REFERENCE_BYTES = 64 * 1024;

    private IcebergCompactionResult() {}

    public static String resultUri(CatalogObjectMembership.Scope scope, CompactionStage.Attempt attempt) {
        return IcebergCompactionAdmission.stageResultUri(scope.tableRoot(), attempt.attemptId());
    }

    public static String dataPrefix(CatalogObjectMembership.Scope scope, CompactionStage.Attempt attempt) {
        return scope.tableRoot() + "/data/compact-" + attempt.attemptId() + "-";
    }

    /** Official SDK descriptor decoding, shared with the existing ordinary SDK commit owner. */
    static DataFile descriptor(String line, PartitionSpec spec) {
        var parsed = JsonUtil.parse(line, node -> ContentFileParser.fromJson(node, spec));
        if (!(parsed instanceof DataFile file) || file.specId() != spec.specId()
                || file.recordCount() < 0 || file.fileSizeInBytes() <= 0) {
            throw new IllegalStateException("Iceberg SDK result differs from its data-file descriptor");
        }
        return file;
    }

    /** Exact ordinary SDK descriptor inventory, including the actual completed drafts at the producing stage. */
    public static void visitInventory(String reference, PartitionSpec spec, int expectedFiles,
            Function<String, Long> expectedSize, Consumer<DataFile> receiver, Runnable checkpoint) {
        var seen = new HashSet<String>();
        var lines = reference.lines().iterator();
        while (lines.hasNext()) {
            checkpoint.run();
            var file = descriptor(lines.next(), spec);
            var size = expectedSize.apply(file.location());
            if (size == null || size != file.fileSizeInBytes()
                    || seen.size() >= expectedFiles || !seen.add(file.location())) {
                throw new IllegalStateException("Iceberg SDK descriptor differs from its exact data inventory");
            }
            receiver.accept(file);
        }
        if (seen.size() != expectedFiles || seen.isEmpty()) {
            throw new IllegalStateException("Iceberg SDK data inventory is incomplete");
        }
    }

    /**
     * Interprets the original, independently reopened settled physical result and its already read exact bytes.
     * The original host must establish settlement, drain and exact read access; this routine opens no objects,
     * reserves no slots, and makes no publication or authority claim. The result object itself is not a DataFile.
     */
    public static List<DataFile> reopen(CompactionStage.Attempt attempt, CatalogObjectMembership.Scope scope,
            MaintenanceStageObjectAuthority.Settled settled, byte[] exactResult, PartitionSpec spec,
            Runnable checkpoint) {
        Objects.requireNonNull(exactResult);
        checkpoint.run();
        requireOriginalResult(attempt, scope, settled, exactResult);
        var sizes = physicalDataSizes(attempt, scope, settled, checkpoint);
        var files = new ArrayList<DataFile>(sizes.size());
        visitInventory(decodeReference(exactResult), spec, sizes.size(), sizes::get, files::add, checkpoint);
        return List.copyOf(files);
    }

    private static void requireOriginalResult(CompactionStage.Attempt attempt, CatalogObjectMembership.Scope scope,
            MaintenanceStageObjectAuthority.Settled settled, byte[] exactResult) {
        var receipt = settled.receipt();
        var original = settled.result();
        var budget = attempt.plan().budget();
        if (!attempt.identity().equals(receipt.identity())
                || !"ICEBERG".equals(attempt.plan().table().format())
                || !scope.tableRoot().equals(attempt.plan().table().location())
                || !resultUri(scope, attempt).equals(original.uri())
                || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                || receipt.outputBytes() > budget.maxOutputBytesPerGroup()
                || exactResult.length == 0 || exactResult.length > MAX_SDK_REFERENCE_BYTES
                || exactResult.length != original.revision().sizeBytes()
                || !Sha256Digests.equalSha256(original.sha256(), Sha256Digests.sha256Hex(exactResult))) {
            throw new IllegalStateException("Iceberg settled result differs from its original exact physical stage");
        }
    }

    private static Map<String, Long> physicalDataSizes(CompactionStage.Attempt attempt,
            CatalogObjectMembership.Scope scope, MaintenanceStageObjectAuthority.Settled settled, Runnable checkpoint) {
        var receipt = settled.receipt();
        var original = settled.result();
        var members = new TreeMap<String, CatalogObjectMembership.Receipt>(Utf8Order::compareUnsigned);
        members.put(original.uri(), original.toMembershipReceipt(scope));
        var sizes = new HashMap<String, Long>();
        String prefix = dataPrefix(scope, attempt);
        for (var data : settled.data()) {
            checkpoint.run();
            if (!data.uri().startsWith(prefix)
                    || members.putIfAbsent(data.uri(), data.toMembershipReceipt(scope)) != null) {
                throw new IllegalStateException("Iceberg settled data differs from its original physical inventory");
            }
            sizes.put(data.uri(), data.revision().sizeBytes());
        }
        var physical = CatalogObjectMembership.retained(scope, members.values().iterator());
        if (!Sha256Digests.equalSha256(receipt.outputInventorySha256(), physical.digest(scope))
                || physical.objectCount(scope) != receipt.outputFiles()) {
            throw new IllegalStateException("Iceberg settled output digest differs from its original physical stage");
        }
        return sizes;
    }

    private static String decodeReference(byte[] exactResult) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(exactResult)).toString();
        } catch (CharacterCodingException failure) {
            throw new IllegalStateException("Iceberg SDK result is not exact UTF-8", failure);
        }
    }
}
