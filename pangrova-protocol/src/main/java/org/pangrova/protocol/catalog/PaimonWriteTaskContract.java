package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.PREFIX_BYTES;
import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** One literal INSERT into an unpublished Paimon schema selected by Meta for the original SQL user. */
@Internal
public final class PaimonWriteTaskContract {
    private static final long UUID_VERSION_MASK = 0xf000L;
    private static final long UUID_VERSION_8 = 0x8000L;
    private static final long UUID_VARIANT_PAYLOAD = 0x3fff_ffff_ffff_ffffL;

    private PaimonWriteTaskContract() {}

    /** Select only the exact source-free Paimon output and plan. */
    public static ByteString prefix(TaskRequest task) {
        return LiteralInsertTask.prefix(task, "paimon", SubmitTaskRequest.PAIMON_WRITE_PREFIX);
    }

    /** Identify the provider before allowing an unapproved task to use another admission path. */
    public static boolean isPaimonWrite(TaskRequest task) {
        var output = task.getExecutionOptions().getWrite().getOutputBinding().getConnector();
        return "paimon".equals(output.getCatalog().getConnectorProvider())
                || "pangrova.io/connector/paimon/output-handle".equals(output.getOutputHandle().getTypeUrl());
    }

    /** Bind the physical task before asking Meta to verify the signed owner and write authorization. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        selected(task, approval);
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Same original parent revision at planning and when reopening the private SDK allocation. */
    public static UUID revision(String declarationSha256, long schemaId, String fingerprint, String schemaSha256) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.paimon.unpublished.v1");
        Sha256Digests.updateUtf8Frame(digest, declarationSha256);
        Sha256Digests.updateUtf8Frame(digest, Long.toString(schemaId));
        Sha256Digests.updateUtf8Frame(digest, fingerprint);
        Sha256Digests.updateUtf8Frame(digest, schemaSha256);
        var id = ByteBuffer.wrap(digest.digest());
        return new UUID(id.getLong() & ~UUID_VERSION_MASK | UUID_VERSION_8,
                id.getLong() & UUID_VARIANT_PAYLOAD | Long.MIN_VALUE);
    }

    /** The selection is evidence only. Execution additionally requires the live Meta proof and SDK role. */
    public record Target(UUID uuid, String schema, String table, long schemaId, String declarationSha256,
            String schemaSha256) {
        /** Compare the decoded private allocation to the original task and signed unpublished declaration. */
        public void requireOriginal(TaskRequest task, OriginalSdkWriteAdmission.PaimonAppend admission) {
            var selection = admission.selection();
            var root = selection.root();
            var catalog = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
            if (selection.parent().isPresent() || selection.snapshot() != 0 || selection.workerBaseSnapshot() != -1
                    || !uuid.equals(root.tableUuid()) || !schema.equals(root.schema()) || !table.equals(root.table())
                    || !root.tenant().equals(task.getSecurity().getTenantId())
                    || !root.deployment().catalog().equals(catalog.getCatalogName())
                    || !root.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                    || root.deployment().revision() != catalog.getCatalogRevision()
                    || root.schemaId() != schemaId || !schemaSha256.equals(selection.seed().sha256())
                    || !selection.revision().equals(revision(declarationSha256, schemaId,
                            root.schemaFingerprint(), schemaSha256))
                    || !admission.original().seal().equals(CanonicalTaskAdmissionSeals.create(task))) throw denied();
        }
    }

    /** Decode only the signed selection. The Worker sends the complete, unmodified envelope to Meta. */
    public static Target selected(TaskRequest task, ByteString approval) {
        if (approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES || !approval.startsWith(prefix(task))) {
            throw denied();
        }
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(PREFIX_BYTES);
        long authorization = number(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        long revision = number(bytes);
        String schema = text(bytes);
        String table = text(bytes);
        var uuid = new UUID(number(bytes), number(bytes));
        long schemaId = number(bytes);
        String declaration = HexFormat.of().formatHex(digest(bytes).toByteArray());
        String schemaDigest = HexFormat.of().formatHex(digest(bytes).toByteArray());
        var output = digest(bytes);
        digest(bytes); // Meta verifies the original write authorization against its own record.
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector().getCatalog();
        if (authorization <= 0 || uuid.equals(new UUID(0, 0)) || schemaId < 0
                || revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId())
                || !String.join(".", catalog, schema, table).equals(write.getTargetTable())
                || !output.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(task.getSecurity().getTenantId())
                || !text(bytes).equals(task.getSecurity().getPrincipal())) throw denied();
        digest(bytes); // The accepted SQL request belongs to the signed subject.
        if (!bytes.hasRemaining()) throw denied();
        return new Target(uuid, schema, table, schemaId, declaration, schemaDigest);
    }

    private static long number(ByteBuffer bytes) {
        if (bytes.remaining() < Long.BYTES) throw denied();
        return bytes.getLong();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one approved initial Paimon literal INSERT");
    }
}
