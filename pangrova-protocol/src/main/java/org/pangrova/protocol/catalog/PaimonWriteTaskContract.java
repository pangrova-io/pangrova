package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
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

/** One literal INSERT into the current Paimon parent selected by Meta for the original SQL user. */
@Internal
public final class PaimonWriteTaskContract {
    private static final long REFERENCE_PREFIX = 0x50414e47524f8000L;
    private static final long SEQUENCE_HIGH_BITS = 3L;

    private PaimonWriteTaskContract() {}

    /** Select only the exact source-free Paimon output and plan. */
    public static ByteString prefix(TaskRequest task) {
        return LiteralInsertTask.prefix(task, "paimon", SubmitTaskRequest.PAIMON_WRITE_PREFIX, true);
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

    /** Meta owns the sequence. Verify its canonical positive v8 encoding without minting another ID. */
    public static void requireReference(UUID reference) {
        long high = reference.getMostSignificantBits();
        if ((high & ~SEQUENCE_HIGH_BITS) != REFERENCE_PREFIX || reference.variant() != 2
                || high == REFERENCE_PREFIX && reference.getLeastSignificantBits() == Long.MIN_VALUE) {
            throw denied();
        }
    }

    /** The selection is evidence only. Execution additionally requires the live Meta proof and SDK role. */
    public record Target(UUID uuid, String schema, String table, long schemaId, String declarationSha256,
            String schemaSha256, UUID reference, long parentSnapshot, ByteString cohortAllocation) {
        /** Compare the decoded private allocation to the original task and signed parent declaration. */
        public void requireOriginal(TaskRequest task, OriginalSdkWriteAdmission.PaimonAppend admission) {
            var selection = admission.selection();
            var root = selection.root();
            var catalog = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
            if (PaimonMutationTaskContract.candidate(task) && (!(admission.allocation() instanceof PaimonFixedIssuedOutputs fixed)
                    || fixed.mode()!=("DELETE".equals(task.getExecutionOptions().getWrite().getWriteMode())
                        ? org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                        : org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode.PRIMARY_KEY_MERGE)
                    || !fixed.requiresExclusiveWriter() || parentSnapshot<=0)) throw denied();
            if (cohortAllocation != null && (admission.allocation().requiresExclusiveWriter()
                    || !cohortAllocation.equals(ByteString.copyFrom(HexFormat.of().parseHex(admission.allocation().allocationSha256()))))) throw denied();
            if (selection.snapshot() != parentSnapshot || selection.parent().isEmpty() != (parentSnapshot == 0)
                    || !uuid.equals(root.tableUuid()) || !schema.equals(root.schema()) || !table.equals(root.table())
                    || !root.tenant().equals(task.getSecurity().getTenantId())
                    || !root.deployment().catalog().equals(catalog.getCatalogName())
                    || !root.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                    || root.deployment().revision() != catalog.getCatalogRevision()
                    || root.schemaId() != schemaId || !schemaSha256.equals(selection.seed().sha256())
                    || !selection.revision().equals(reference)
                    || !admission.original().seal().equals(CanonicalTaskAdmissionSeals.create(task))) throw denied();
        }
    }

    /** Decode only the signed selection. The Worker sends the complete, unmodified envelope to Meta. */
    public static Target selected(TaskRequest task, ByteString approval) {
        boolean mutation=PaimonMutationTaskContract.marked(approval);
        var checked=mutation ? PaimonMutationTaskContract.selectedPrefix(task,approval) : prefix(task);
        if (approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES || !approval.startsWith(checked)) {
            throw denied();
        }
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(checked.size());
        long parentSnapshot = number(bytes);
        long authorization = number(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        long revision = number(bytes);
        String schema = text(bytes);
        String table = text(bytes);
        var uuid = new UUID(number(bytes), number(bytes));
        long schemaId = number(bytes);
        var reference = new UUID(number(bytes), number(bytes));
        requireReference(reference);
        String declaration = HexFormat.of().formatHex(digest(bytes).toByteArray());
        String schemaDigest = HexFormat.of().formatHex(digest(bytes).toByteArray());
        var output = digest(bytes);
        digest(bytes); // Meta verifies the original write authorization against its own record.
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector().getCatalog();
        ByteString cohortAllocation = null;
        if(mutation) PaimonMutationTaskContract.checkOriginalSuffix(task,bytes,parentSnapshot);
        if (!mutation && bytes.hasRemaining() && bytes.get(bytes.position()) == (byte)0xff) {
            if (bytes.remaining() < PaimonInsertRoster.EXTENT
                    || PaimonEmptyLiteralPlan.matches(task.getSubstraitPlan(),
                            write.getOutputBinding().getConnector().getOutputHandle().getWriteColumnNamesList())) {
                throw denied();
            }
            for (byte b : PaimonInsertRoster.TAG.toByteArray()) if (bytes.get() != b) throw denied();
            int count = Byte.toUnsignedInt(bytes.get()), ordinal = Byte.toUnsignedInt(bytes.get());
            if (count < 2 || count > PaimonAppendWinner.MAX_ELECTED || ordinal >= count
                    || ordinal != task.getAttempt().getPartitionId()) throw denied();
            digest(bytes); // The Meta proof independently rebuilds the entire accepted manifest.
            digest(bytes); // Exact participant commitment of that same open root.
            cohortAllocation = digest(bytes);
        }
        if (cohortAllocation == null && task.getAttempt().getPartitionId() != 0) throw denied();
        if (authorization <= 0 || parentSnapshot<0 || parentSnapshot==Long.MAX_VALUE || uuid.equals(new UUID(0, 0)) || schemaId < 0 || schemaId > 1
                || revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId())
                || !String.join(".", catalog, schema, table).equals(write.getTargetTable())
                || !output.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(task.getSecurity().getTenantId())
                || !text(bytes).equals(task.getSecurity().getPrincipal())) throw denied();
        digest(bytes); // The accepted SQL request belongs to the signed subject.
        if (!bytes.hasRemaining()) throw denied();
        return new Target(uuid, schema, table, schemaId, declaration, schemaDigest, reference, parentSnapshot, cohortAllocation);
    }

    private static long number(ByteBuffer bytes) {
        if (bytes.remaining() < Long.BYTES) throw denied();
        return bytes.getLong();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one approved Paimon literal INSERT");
    }
}
