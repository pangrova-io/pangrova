package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;

import java.security.MessageDigest;
import java.util.Objects;

/**
 * Exact requested metadata-only evolution of an accepted source.
 * This intent is not an accepted manifest, physical field-ID proof, write authorization or retention grant.
 * A qualified producer and the ordinary publication barrier must separately prove the target before visibility.
 */
@Experimental
public record SourceSchemaEvolutionIntent(String executionId, SourceSnapshot base, SourceTableState target,
        Change change) {

    public sealed interface Change permits RenameColumn, DropColumn {
        int fieldId();
        String sourceName();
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

    public SourceSchemaEvolutionIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        Objects.requireNonNull(change);
        if (!validText(executionId) || !matchesAcceptedBase(base)) {
            throw new IllegalArgumentException("Schema evolution requires an exact accepted base");
        }
        requireTarget(base.table(), target);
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
