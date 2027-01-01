package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowInputTaskIssuance;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.List;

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

    /** Planner identity shared by the original input task, its registration and winner selection. */
    @Internal
    public record Partition(int stage, int partition) implements Comparable<Partition> {
        public static final int MAX_COUNT = 256;

        public Partition {
            if (stage < 0 || partition < 0) {
                throw new IllegalArgumentException("Original source task partition must be non-negative");
            }
        }

        public static Partition from(TaskAttemptId attempt) {
            return new Partition(attempt.getStageId(), attempt.getPartitionId());
        }

        @Override
        public int compareTo(Partition other) {
            int byStage = Integer.compare(stage, other.stage);
            return byStage != 0 ? byStage : Integer.compare(partition, other.partition);
        }

        /** Validate the selected order without sorting or discarding duplicate identities. */
        public static void requireRoster(List<Partition> roster) {
            if (roster.isEmpty() || roster.size() > MAX_COUNT) {
                throw new IllegalArgumentException("Original source task requires its exact partition roster");
            }
            Partition previous = null;
            for (Partition current : roster) {
                if (current == null || previous != null && previous.compareTo(current) >= 0) {
                    throw new IllegalArgumentException("Original source task partitions must be sorted and unique");
                }
                previous = current;
            }
        }
    }

    /** Bind fixed slots to the exact task after the original execution owner has issued it. */
    public static TaskRequest bind(TaskRequest request, OriginalArrowInputAllocation allocation,
            ArtifactStorageAuthority authority) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasLance() || output.getLance().hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original Arrow input requires its unbound Dataset allocation");
        }
        var bound = bindAllocation(output.getLance(), allocation, request.getAttempt(), authority);
        var planned = request.toBuilder().setExecutionOptions(request.getExecutionOptions().toBuilder()
                .setWrite(request.getExecutionOptions().getWrite().toBuilder()
                        .setOutputBinding(output.toBuilder().setLance(bound)))).build();
        require(planned);
        return planned;
    }

    private static LanceWriteBinding bindAllocation(LanceWriteBinding lance, OriginalArrowInputAllocation allocation,
            TaskAttemptId attempt, ArtifactStorageAuthority authority) {
        if (lance.hasOriginalInputTask()
                || (lance.hasOriginalInputAllocation() && !lance.getOriginalInputAllocation().equals(allocation))) {
            throw new IllegalArgumentException("Original Arrow allocation differs from its original intent");
        }
        var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), attempt);
        var bound = lance.toBuilder().setTransactionStagingPrefix(prefix).setOriginalInputAllocation(allocation);
        var task = OriginalArrowInputTaskIssuance.newBuilder().setTaskAttempt(attempt)
                .setLogicalAllocationSha256(ProtocolChecksums.sha256(allocation.toByteArray()))
                .setStorageAuthority(authority);
        validateAllocation(bound.build(), allocation);
        if (allocation.hasRetainedMedia()) {
            var input = allocation.getRetainedMedia();
            org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(input, bound.build());
            if (!input.getExecutionId().equals(attempt.getQueryOrJobId())) {
                throw new IllegalArgumentException("Retained Blob differs from its original task execution");
            }
        }
        if (allocation.hasRetainedFile()) {
            OriginalArrowInputAllocationCodec.requireRetainedFile(bound.build(), attempt.getQueryOrJobId(),
                    lance.getBaseSnapshot().getTenantId());
        }
        var root = requireRoot(bound.build(), authority);
        for (int ordinal = 0; ordinal < allocation.getMaximumObjects(); ordinal++) {
            task.addObjectUris(root + "/segment-" + ordinal + ".arrow");
        }
        return bound.setOriginalInputTask(task).build();
    }

    /**
     * Reconstruct the metadata binding only, from the original journal allocation and
     * actual producer's retained issuance. The caller still joins its V156 event.
     */
    public static LanceWriteBinding reopen(LanceWriteBinding original, OriginalArrowInputTaskIssuance issued) {
        if (!original.hasOriginalInputAllocation() || original.hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original journal requires its unbound logical input allocation");
        }
        var bound = bindAllocation(original, original.getOriginalInputAllocation(), issued.getTaskAttempt(),
                issued.getStorageAuthority());
        if (!bound.getOriginalInputTask().equals(issued)) {
            throw new IllegalArgumentException("Retained original Arrow issuance differs from its allocation");
        }
        return bound;
    }

    /** Reopens the exact immutable allocation for V156 task issuance, not provider access. */
    public static OriginalArrowInputTaskIssuance require(TaskRequest request) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !output.hasLance()
                || !output.getLance().hasOriginalInputAllocation() || !output.getLance().hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original Arrow input requires a bound write task");
        }
        var lance = output.getLance();
        var task = lance.getOriginalInputTask();
        var input = lance.getOriginalInputAllocation();
        var recovered = reopen(lance.toBuilder().clearOriginalInputTask().build(), task);
        if (!recovered.equals(lance)) {
            throw new IllegalArgumentException(
                    "Original Arrow issuance does not reopen its allocation for this attempt");
        }
        if (!task.getTaskAttempt().equals(request.getAttempt())) {
            throw new IllegalArgumentException(
                    "Original Arrow issuance was sealed by a different task attempt");
        }
        var grant = request.getResourceGrant();
        if (input.hasRetainedFile()) {
            OriginalArrowInputAllocationCodec.requireRetainedFile(lance, request.getAttempt().getQueryOrJobId(),
                    request.getSecurity().getTenantId());
            long bytes = input.getRetainedFile().getRevision().getSizeBytes();
            if (grant.getObjectStoreReadBytes() < bytes
                    || grant.getSpillBytes() < Math.addExact(input.getMaximumTotalBytes(), bytes)
                    || request.getSplitsCount() != 0 || request.getExchangeInputsCount() != 0
                    || request.getOperatorBindingsCount() != 0 || request.getAttempt().getPartitionId() != 0
                    || request.getAttempt().getStageId() != 0) {
                throw new IllegalArgumentException("Retained FILE requires the admitted singleton read and spill");
            }
        }
        if (grant.getSpillBytes() < input.getMaximumTotalBytes()) {
            throw new IllegalArgumentException("Original Arrow allocation requires "
                    + input.getMaximumTotalBytes() + " task spill bytes but the admitted grant is "
                    + grant.getSpillBytes());
        }
        if (grant.getObjectStoreWriteBytes() < input.getMaximumTotalBytes()) {
            throw new IllegalArgumentException("Original Arrow allocation requires "
                    + input.getMaximumTotalBytes() + " object-store write bytes but the admitted grant is "
                    + grant.getObjectStoreWriteBytes());
        }
        return task;
    }

    /** Preflight the same exact unissued connector allocation before deriving a private input root. */
    public static void requireUnissuedAllocation(LanceWriteBinding lance) {
        if (!lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask()) {
            throw new IllegalArgumentException("Original Arrow input requires its unissued connector allocation");
        }
        validateAllocation(lance, lance.getOriginalInputAllocation());
    }

    private static void validateAllocation(LanceWriteBinding lance, OriginalArrowInputAllocation allocation) {
        boolean create = lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                && lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot();
        boolean append = lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                && lance.getExpectedReadVersion() > 0 && lance.hasBaseSnapshot()
                && lance.getBaseSnapshot().getVersion() == lance.getExpectedReadVersion()
                && lance.getBaseSnapshot().getDatasetUri().equals(lance.getDatasetUri())
                && lance.getBaseSnapshot().getCatalog().equals(lance.getCatalog())
                && lance.getBaseSnapshot().getPhysicalSchemaSha256().equals(lance.getSchemaFenceSha256());
        if ((!create && !append) || lance.getWriteId().isBlank()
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
            throw new IllegalArgumentException("Original Arrow allocation differs from the admitted write shape");
        }
    }

    private static String requireRoot(LanceWriteBinding lance, ArtifactStorageAuthority authority) {
        boolean oss = lance.getDatasetUri().startsWith("oss://");
        if (oss) {
            // The actual attempt-local input writer cannot obtain any retained-source read grant.
            // APPEND's accepted parent is separately bound by the original connector and publication owner.
            if ((lance.hasBaseSnapshot() && lance.getBaseSnapshot().getExactRevisionScopeSha256().size() != 32)
                    || !ArtifactStorageAuthorityContract.isOssCandidate(authority)) {
                throw new IllegalArgumentException("Original OSS Blob input requires its private exact allocation");
            }
            ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        } else {
            ArtifactStorageAuthorityContract.validate(authority);
        }
        var root = lance.getDatasetUri() + "/" + lance.getTransactionStagingPrefix() + "/original-arrow";
        StorageObjectScope.object(oss ? "oss" : "s3", lance.getDatasetUri(), root);
        if (!authority.getCatalog().equals(lance.getCatalog()) || authority.getRequireS3Version() == oss
                || authority.getExactRevisionScopeSha256().size() != 32 || !authority.getRootUri().equals(root)) {
            throw new IllegalArgumentException("Original Arrow input requires its already qualified storage scope");
        }
        return root;
    }
}
