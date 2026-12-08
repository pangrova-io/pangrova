package org.pangrova.protocol.write;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowInputTaskBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/**
 * Private original-input task plan using the same attempt binding as ordinary
 * Native Dataset sinks. Only the original host may reserve these slots; this
 * class does not activate a public write or resolve provider credentials.
 */
public final class OriginalArrowInputTaskPlan {
    private static final long MIB = 1024L * 1024;
    private static final int MAX_OBJECTS = 256;
    private static final long MAX_ROWS = 4096;
    private static final long MAX_BYTES = 256 * MIB;
    private static final long MAX_OBJECT_BYTES = 64 * MIB - 64 * 1024;

    private OriginalArrowInputTaskPlan() {}

    /** Bind fixed slots to the exact task after the original execution owner has issued it. */
    public static TaskRequest bind(TaskRequest request, OriginalArrowInputAllocation allocation,
            ArtifactStorageAuthority authority) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasLance() || output.getLance().hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original Arrow input requires its unbound Dataset CREATE");
        }
        var lance = output.getLance();
        if (lance.hasOriginalInputAllocation() && !lance.getOriginalInputAllocation().equals(allocation)) {
            throw new IllegalArgumentException("Original Arrow allocation differs from its original intent");
        }
        var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), request.getAttempt());
        var bound = lance.toBuilder().setTransactionStagingPrefix(prefix).setOriginalInputAllocation(allocation);
        var task = OriginalArrowInputTaskBinding.newBuilder().setTaskAttempt(request.getAttempt())
                .setLogicalAllocationSha256(ProtocolChecksums.sha256(allocation.toByteArray()))
                .setStorageAuthority(authority);
        validateAllocation(bound.build(), allocation);
        var root = requireRoot(bound.build(), authority);
        for (int ordinal = 0; ordinal < allocation.getMaximumObjects(); ordinal++) {
            task.addObjectUris(root + "/segment-" + ordinal + ".arrow");
        }
        var planned = request.toBuilder().setExecutionOptions(request.getExecutionOptions().toBuilder()
                .setWrite(request.getExecutionOptions().getWrite().toBuilder()
                        .setOutputBinding(output.toBuilder().setLance(bound.setOriginalInputTask(task))))).build();
        require(planned);
        return planned;
    }

    /** Reopens the exact immutable allocation for V156 task issuance, not provider access. */
    public static OriginalArrowInputTaskBinding require(TaskRequest request) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !output.hasLance()
                || !output.getLance().hasOriginalInputAllocation() || !output.getLance().hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original Arrow input requires a bound write task");
        }
        var lance = output.getLance();
        var input = lance.getOriginalInputAllocation();
        var task = lance.getOriginalInputTask();
        validateAllocation(lance, input);
        if (!task.getTaskAttempt().equals(request.getAttempt())
                || !lance.getTransactionStagingPrefix().equals(
                        NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), request.getAttempt()))
                || !task.getLogicalAllocationSha256().equals(ProtocolChecksums.sha256(input.toByteArray()))
                || task.getObjectUrisCount() != input.getMaximumObjects()
                || request.getResourceGrant().getSpillBytes() < input.getMaximumTotalBytes()
                || request.getResourceGrant().getObjectStoreWriteBytes() < input.getMaximumTotalBytes()) {
            throw new IllegalArgumentException("Original Arrow input differs from its exact allocated task");
        }
        var root = requireRoot(lance, task.getStorageAuthority());
        for (int i = 0; i < task.getObjectUrisCount(); i++) {
            if (!task.getObjectUris(i).equals(root + "/segment-" + i + ".arrow")) {
                throw new IllegalArgumentException("Original Arrow slot differs from its allocated ordinal");
            }
        }
        return task;
    }

    private static void validateAllocation(LanceWriteBinding lance, OriginalArrowInputAllocation allocation) {
        if (lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                || lance.getExpectedReadVersion() != 0 || lance.getWriteId().isBlank()
                || lance.getGeneration().isBlank() || !allocation.getWriteId().equals(lance.getWriteId())
                || !allocation.getGeneration().equals(lance.getGeneration())
                || !allocation.getDatasetSchemaFenceSha256().equals(lance.getSchemaFenceSha256())
                || lance.getSchemaFenceSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || lance.getSchemaFenceSha256().getDigest().size() != 32
                || !lance.hasOutputHandle() || lance.getOutputHandle().getPayload().isEmpty()
                || !ProtocolChecksums.sha256(lance.getOutputHandle().getPayload())
                        .equals(lance.getOutputHandle().getPayloadChecksum())
                || allocation.getWriteColumnNamesCount() == 0
                || !allocation.getWriteColumnNamesList().equals(lance.getWriteColumnNamesList())
                || !lance.getOutputHandle().getWriteColumnNamesList().equals(lance.getWriteColumnNamesList())
                || allocation.getMaximumRows() <= 0 || allocation.getMaximumRows() > MAX_ROWS
                || allocation.getMaximumObjects() <= 0 || allocation.getMaximumObjects() > MAX_OBJECTS
                || allocation.getMaximumObjectBytes() <= 0 || allocation.getMaximumObjectBytes() > MAX_OBJECT_BYTES
                || allocation.getMaximumTotalBytes() < allocation.getMaximumObjectBytes()
                || allocation.getMaximumTotalBytes() > MAX_BYTES
                || allocation.getLogicalSchemaIpc().isEmpty() || allocation.getLogicalSchemaIpc().size() > 16 * MIB
                || !allocation.getLogicalSchemaSha256().equals(
                        ProtocolChecksums.sha256(allocation.getLogicalSchemaIpc()))) {
            throw new IllegalArgumentException("Original Arrow allocation differs from the admitted CREATE shape");
        }
    }

    private static String requireRoot(LanceWriteBinding lance, ArtifactStorageAuthority authority) {
        ArtifactStorageAuthorityContract.validate(authority);
        var root = lance.getDatasetUri() + "/" + lance.getTransactionStagingPrefix() + "/original-arrow";
        StorageObjectScope.object("s3", lance.getDatasetUri(), root);
        if (!authority.getCatalog().equals(lance.getCatalog()) || !authority.getRequireS3Version()
                || authority.getExactRevisionScopeSha256().size() != 32 || !authority.getRootUri().equals(root)) {
            throw new IllegalArgumentException("Original Arrow input requires its already qualified storage scope");
        }
        return root;
    }
}
