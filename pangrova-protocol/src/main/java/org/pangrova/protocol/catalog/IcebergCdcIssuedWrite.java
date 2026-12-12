package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.net.URI;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** An original single-range SDK CDC task owns DATA only for INSERT or both original RowDelta roles. */
@Internal
public record IcebergCdcIssuedWrite(IcebergIssuedWrite original, String sourceIdentitySha256, boolean appendOnly)
        implements OriginalSdkWriteIssuance {

    public IcebergCdcIssuedWrite(IcebergIssuedWrite original, String sourceIdentitySha256) {
        this(original, sourceIdentitySha256, false);
    }

    public IcebergCdcIssuedWrite {
        Objects.requireNonNull(original);
        if (original.baseSnapshot() <= 0 || !Sha256Digests.isSha256Hex(sourceIdentitySha256)) {
            throw new IllegalArgumentException("Expected original accepted CDC parent and source identity");
        }
        if (!appendOnly) {
            StorageObjectScope.object(URI.create(original.scope().tableRoot()).getScheme(),
                    original.scope().tableRoot(), deleteUri(original));
        }
    }

    /** Derive the exact immutable role set only after binding the original Worker request. */
    public static IcebergCdcIssuedWrite forTask(IcebergIssuedWrite original, TaskRequest task) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST
                || !original.matchesCanonicalSeal(CanonicalTaskAdmissionSeals.create(task).toByteArray())) {
            throw new IllegalArgumentException("Expected the original issued CDC task");
        }
        var allocation = new IcebergCdcIssuedWrite(original, sourceDigest(task.getCdcIngest()),
                isAppendOnly(task.getCdcIngest()));
        allocation.requireCdcSource(task.getCdcIngest());
        return allocation;
    }

    /** The existing INSERT-only source grammar, never inferred from whether the Worker emitted a delete. */
    public static boolean isAppendOnly(CdcIngestBinding binding) {
        return binding.getAllowedOperationsList().equals(List.of(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT));
    }

    private static String sourceDigest(CdcIngestBinding binding) {
        var checksum = binding.getCommitIdentitySha256();
        if (checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256 || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Expected exact original CDC commit identity");
        }
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }

    @Override public boolean requiresExclusiveWriter() { return true; }

    @Override public TaskKind originalTaskKind() { return TaskKind.TASK_KIND_CDC_INGEST; }

    @Override public void requireCdcSource(CdcIngestBinding binding) {
        if (binding.getRangesCount() != 1 || binding.hasRealtimeOutput() || appendOnly != isAppendOnly(binding)
                || !binding.getTargetTableUuid().equals(original.tableUuid().toString())
                || binding.getBaseSnapshotId() != original.baseSnapshot()
                || !binding.getTenantId().equals(original.tenant())
                || !Sha256Digests.equalSha256(sourceIdentitySha256, sourceDigest(binding))) {
            throw new IllegalArgumentException("Original Iceberg allocation differs from its single CDC range");
        }
    }

    private static String deleteUri(IcebergIssuedWrite original) {
        return original.scope().tableRoot() + "/data/attempt-" + original.generation() + "-position-deletes.parquet";
    }

    /** The physical location of one original immutable slot, even when it remains unused. */
    public String uri(IcebergCdcSlotKind slot) {
        return switch (Objects.requireNonNull(slot)) {
            case DATA -> original.uri();
            case POSITION_DELETE -> {
                if (appendOnly) throw new IllegalArgumentException("Original INSERT CDC has no delete slot");
                yield deleteUri(original);
            }
        };
    }

    @Override public String format() { return original.format(); }
    @Override public SourceCatalogDeployment deployment() { return original.deployment(); }
    @Override public String tenant() { return original.tenant(); }
    @Override public String qualifiedTable() { return original.qualifiedTable(); }
    @Override public long baseSnapshot() { return original.baseSnapshot(); }
    @Override public StorageType provider() { return original.provider(); }
    @Override public CatalogObjectMembership.Scope scope() { return original.scope(); }
    @Override public String outputHandleSha256() { return original.outputHandleSha256(); }
    @Override public String uri() { return uri(IcebergCdcSlotKind.DATA); }
    @Override public List<String> uris() {
        return outputSlots().stream().map(this::uri).toList();
    }
    private List<IcebergCdcSlotKind> outputSlots() {
        return appendOnly ? List.of(IcebergCdcSlotKind.DATA)
                : List.of(IcebergCdcSlotKind.DATA, IcebergCdcSlotKind.POSITION_DELETE);
    }

    @Override public String executionId() { return original.executionId(); }
    @Override public String taskId() { return original.taskId(); }
    @Override public String generation() { return original.generation(); }
    @Override public boolean matchesOriginalOwner(String ownerId, String incarnation, long token) {
        return original.matchesOriginalOwner(ownerId, incarnation, token);
    }
    @Override public boolean matchesCanonicalSeal(byte[] seal) { return original.matchesCanonicalSeal(seal); }

    @Override public String allocationSha256() {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, appendOnly ? "pangrova-iceberg-original-cdc-insert-slot-v1"
                : "pangrova-iceberg-original-cdc-row-delta-slots-v1");
        Sha256Digests.updateUtf8Frame(digest, original.allocationSha256());
        Sha256Digests.updateUtf8Frame(digest, sourceIdentitySha256);
        for (IcebergCdcSlotKind slot : outputSlots()) {
            Sha256Digests.updateUtf8Frame(digest, slot.name());
            Sha256Digests.updateUtf8Frame(digest, uri(slot));
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
