package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Exact requested schema evolution of an accepted source.
 * This intent is not an accepted manifest, physical field-ID proof, write authorization or retention grant.
 * A qualified producer and the ordinary publication barrier must separately prove the target before visibility.
 */
@Experimental
public record SourceSchemaEvolutionIntent(String executionId, SourceSnapshot base, SourceTableState target,
        Change change) {

    public sealed interface Change permits RenameColumn, DropColumn, AddNullableColumn, ChangeColumnType {
        int fieldId();
    }

    /** A top-level rename retains the original field ID; Native must prove that identity. */
    public record RenameColumn(int fieldId, String sourceName, String targetName) implements Change {
        public RenameColumn {
            if (fieldId < 0 || !validText(sourceName) || !validText(targetName) || sourceName.equals(targetName)) {
                throw new IllegalArgumentException("Schema evolution requires an exact named field rename");
            }
        }
    }

    /** A private metadata-only removal; physical historical dependencies remain retained. */
    public record DropColumn(int fieldId, String sourceName) implements Change {
        public DropColumn {
            if (fieldId < 0 || !validText(sourceName)
                    || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(sourceName)) {
                throw new IllegalArgumentException("Schema evolution requires an exact removable user field");
            }
        }
    }

    /**
     * Reservation of one proposed field identity and exact one-field Arrow IPC schema.
     * This is not proof that the proposed ID is the SDK's next persistent allocation.
     * Native must independently verify the original manifest's high-water mark and
     * nullable scalar schema before a candidate can be prepared.
     */
    public record AddNullableColumn(int fieldId, String targetName, byte[] arrowFieldSchema) implements Change {
        private static final int MAX_FIELD_SCHEMA_BYTES = 64 * 1024;

        public AddNullableColumn {
            if (fieldId < 0 || !validText(targetName)
                    || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(targetName)
                    || arrowFieldSchema == null || arrowFieldSchema.length == 0
                    || arrowFieldSchema.length > MAX_FIELD_SCHEMA_BYTES) {
                throw new IllegalArgumentException("Schema addition requires its proposed persistent field and schema");
            }
            arrowFieldSchema = arrowFieldSchema.clone();
        }

        @Override
        public byte[] arrowFieldSchema() {
            return arrowFieldSchema.clone();
        }

        @Override
        public boolean equals(Object other) {
            return this == other || other instanceof AddNullableColumn that
                    && fieldId == that.fieldId && targetName.equals(that.targetName)
                    && Arrays.equals(arrowFieldSchema, that.arrowFieldSchema);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(fieldId, targetName) + Arrays.hashCode(arrowFieldSchema);
        }
    }

    /** A rewrite retires one physical field and allocates a fresh persistent ID at the same logical position. */
    public record ChangeColumnType(int fieldId, String sourceName, byte[] arrowFieldSchema,
            int allocatedFieldId) implements Change {
        public ChangeColumnType {
            if (fieldId < 0 || allocatedFieldId <= fieldId || !validText(sourceName)
                    || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(sourceName)
                    || arrowFieldSchema == null || arrowFieldSchema.length == 0
                    || arrowFieldSchema.length > 64 * 1024) {
                throw new IllegalArgumentException("Type change requires the original field and a fresh allocation");
            }
            arrowFieldSchema = arrowFieldSchema.clone();
        }

        @Override public byte[] arrowFieldSchema() { return arrowFieldSchema.clone(); }

        @Override
        public boolean equals(Object other) {
            return this == other || other instanceof ChangeColumnType that
                    && fieldId == that.fieldId && allocatedFieldId == that.allocatedFieldId
                    && sourceName.equals(that.sourceName) && Arrays.equals(arrowFieldSchema, that.arrowFieldSchema);
        }

        @Override
        public int hashCode() {
            return Objects.hash(fieldId, sourceName, allocatedFieldId, Arrays.hashCode(arrowFieldSchema));
        }
    }

    public SourceSchemaEvolutionIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        Objects.requireNonNull(change);
        if (!validText(executionId) || !matchesAcceptedBase(base)) {
            throw new IllegalArgumentException("Schema evolution requires an exact accepted base");
        }
        requireTarget(base.table(), target);
    }

    /**
     * Stable identity of this exact proposed allocation, derived from the original
     * immutable transition rather than supplied or reallocated by a retrying owner.
     * It is a reservation identifier, not a Native schema observation or grant.
     */
    public String fieldAllocationId() {
        if (change instanceof ChangeColumnType rewrite) {
            return allocation("pangrova-source-type-rewrite-v1:" + rewrite.fieldId(),
                    rewrite.allocatedFieldId(), rewrite.sourceName(), rewrite.arrowFieldSchema());
        }
        if (change instanceof AddNullableColumn addition) {
            return allocation("pangrova-source-nullable-field-allocation-v1",
                    addition.fieldId(), addition.targetName(), addition.arrowFieldSchema());
        }
        throw new IllegalStateException("The selected operation does not reserve a new field identity");
    }

    private String allocation(String domain, int id, String name, byte[] schema) {
        var reference = base.reference();
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {domain, executionId,
            reference.deployment().catalog(), reference.deployment().incarnation(),
            Long.toString(reference.deployment().revision()), reference.tenant(), reference.tableId(),
            reference.datasetUri(), Long.toString(reference.generation()), reference.membershipId(),
            Long.toString(reference.version()), HexFormat.of().formatHex(reference.manifestSha256()),
            Integer.toString(id), name,
            Sha256Digests.sha256Hex(schema), HexFormat.of().formatHex(target.schemaSha256()),
            Sha256Digests.sha256Hex(target.payload())}) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static boolean matchesAcceptedBase(SourceSnapshot base) {
        var table = base.table();
        var reference = base.reference();
        return table.version() > 0 && reference.version() == table.version()
                && reference.tenant().equals(table.key().tenant())
                && reference.tableId().equals(table.tableId())
                && reference.datasetUri().equals(table.datasetUri())
                && reference.generation() == table.generation()
                && MessageDigest.isEqual(reference.schemaSha256(), table.schemaSha256());
    }

    private static void requireTarget(SourceTableState previous, SourceTableState target) {
        if (!previous.key().equals(target.key()) || !previous.tableId().equals(target.tableId())
                || !previous.datasetUri().equals(target.datasetUri()) || previous.generation() != target.generation()
                || previous.rows() != target.rows()
                || target.version() != Math.addExact(previous.version(), 1)
                || target.revision() != Math.addExact(previous.revision(), 1)
                || MessageDigest.isEqual(previous.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(previous.payload(), target.payload())) {
            throw new IllegalArgumentException(
                    "Schema evolution target must differ only within the exact source generation");
        }
    }

    private static boolean validText(String text) {
        return text != null && !text.isBlank() && text.length() <= 1024;
    }
}
