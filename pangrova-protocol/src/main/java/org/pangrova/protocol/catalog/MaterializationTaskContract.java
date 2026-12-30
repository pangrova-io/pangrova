package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** An exact single-file full refresh. Neither a general SELECT nor a literal INSERT. */
@Internal
public final class MaterializationTaskContract {
    private static final String PRIVATE_SCHEMA = "__pangrova_materializations";
    private static final int PREFIX_BYTES = 4 + 32 + 32 + Long.BYTES;
    private static final UUID ZERO = new UUID(0, 0);

    private MaterializationTaskContract() {}

    /** Detect reserved names to exclude them from the ordinary writer, never to grant access. */
    public static boolean isPrivateOutput(TaskRequest task) {
        var write = task.getExecutionOptions().getWrite();
        for (String part : write.getTargetTable().toLowerCase(java.util.Locale.ROOT).split("[.]")) {
            if (part.equals(PRIVATE_SCHEMA) || part.startsWith("__pangrova_mat_") || part.startsWith("__pg_dt_")) {
                return true;
            }
        }
        return false;
    }

    /** Shape only. The Worker still requires the signed purpose, selected head and bound sink. */
    static boolean requireIfPrivate(TaskRequest task) {
        if (task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE || !isPrivateOutput(task)) {
            return false;
        }
        prefix(task);
        return true;
    }

    private static void requireInput(TaskRequest task) {
        if (task.getSplitsCount() != 1 || task.getResourceGrant().getObjectStoreReadBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() <= 0) throw denied();
        var split = task.getSplits(0);
        var file = split.getFileDetail();
        if (file.getIceberg().getSnapshotId() <= 0 || file.getIceberg().getDeleteFilesCount() != 0
                || file.getFileFormat() != org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET
                || split.hasExternalIcebergRead()) throw denied();
    }

    /** Only the identity projection is admissible without a separately qualified expression plan. */
    public static ByteString prefix(TaskRequest task) {
        if (task.getSplitsCount()==0) return MaterializationEmptyTaskContract.prefix(task);
        requireInput(task);
        var split = task.getSplits(0);
        var envelope = LiteralInsertTask.envelope(task, "iceberg").toBuilder().addSplits(split).build();
        if (!envelope.equals(task)) throw denied();
        var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
        if (plan.getRelationsCount() != 1 || plan.getExtensionsCount() != 0 || plan.getExtensionUrnsCount() != 0
                || plan.hasAdvancedExtensions() || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var root = plan.getRelations(0).getRoot();
        var read = root.getInput().getRead();
        ManagedReadPlan.requireNamedTable(read, split.getSourceId());
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector();
        var names = deployment.getOutputHandle().getWriteColumnNamesList();
        String destination = candidate(task.getAttempt().getQueryOrJobId());
        if (names.isEmpty() || !names.equals(root.getNamesList()) || !names.equals(read.getBaseSchema().getNamesList())
                || read.getCommon().hasEmit() || !deployment.getCatalog().equals(split.getCatalog())
                || !String.join(".", deployment.getCatalog().getCatalogName(), PRIVATE_SCHEMA, destination)
                        .equals(write.getTargetTable())) {
            throw denied();
        }
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES)
                .put(SubmitTaskRequest.MATERIALIZATION_PREFIX.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(IcebergReadTaskContract.revision(split))
                .putLong(split.getFileDetail().getIceberg().getSnapshotId()).array());
    }

    public static String candidate(String execution) {
        return "__pangrova_mat_" + Sha256Digests.sha256Hex(execution).substring(0, 32);
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        selected(task, approval);
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Parse only for local comparisons. Meta independently checks the signature and both tables. */
    public static boolean isApproval(ByteString approval) {
        return approval.startsWith(SubmitTaskRequest.MATERIALIZATION_PREFIX)
                || approval.startsWith(MaterializationEmptyTaskContract.MARKER);
    }

    public static IcebergWriteTaskContract.Target selected(TaskRequest task, ByteString approval) {
        if (approval.startsWith(MaterializationEmptyTaskContract.MARKER)) {
            return MaterializationEmptyTaskContract.selected(task,approval).output();
        }
        if (!approval.startsWith(prefix(task)) || approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES
                || approval.size() < PREFIX_BYTES + 5 * Long.BYTES + 64) throw denied();
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(PREFIX_BYTES);
        var split = task.getSplits(0);
        var deployment = split.getCatalog();
        var write = task.getExecutionOptions().getWrite();
        long authorization = bytes.getLong();
        long revision = bytes.getLong();
        var source = new UUID(bytes.getLong(), bytes.getLong());
        long head = bytes.getLong();
        digest(bytes);
        digest(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        String name = String.join(".", catalog, text(bytes), text(bytes));
        if (bytes.remaining() < 16) throw denied();
        var target = new UUID(bytes.getLong(), bytes.getLong());
        digest(bytes);
        var binding = digest(bytes);
        digest(bytes);
        var security = task.getSecurity();
        if (authorization <= 0 || head <= 0 || source.equals(ZERO) || target.equals(ZERO) || source.equals(target)) {
            throw denied();
        }
        if (revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId()) || !name.equals(split.getSourceId())
                || !binding.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(security.getTenantId()) || !text(bytes).equals(security.getPrincipal())
                || bytes.remaining() <= 32) {
            throw denied();
        }
        return new IcebergWriteTaskContract.Target(target, -1, PRIVATE_SCHEMA,
                candidate(task.getAttempt().getQueryOrJobId()));
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one original managed materialization projection");
    }
}
