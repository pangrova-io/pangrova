package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.common.api.annotation.Experimental;

import java.security.MessageDigest;
import java.util.Objects;

/**
 * Private original exact scalar index intent. It contains no physical receipt or storage authority.
 * The host resolves the selected immutable source's complete membership independently.
 */
@Experimental
public record SourceScalarIndexIntent(String executionId, SourceSnapshot base, SourceTableState target,
        int fieldId, String fieldName, String indexName, SourceScalarIndexKind kind, Budget budget,
        java.util.Optional<ScalarIndexPublicationMetadata.InvalidatedBtree> rebuild) {

    /** Explicit bounds of the original admitted operation; workers must still reserve their actual resources. */
    public record Budget(long sourceReadBytes, long indexWriteBytes, int maximumIndexMembers,
            long metadataBytes, long observerReadBytes) {
        public Budget {
            if (sourceReadBytes <= 0 || indexWriteBytes <= 0 || maximumIndexMembers <= 0
                    || metadataBytes <= 0 || observerReadBytes <= 0
                    || observerReadBytes > Math.addExact(Math.addExact(sourceReadBytes, indexWriteBytes),
                            metadataBytes)) {
                throw new IllegalArgumentException("Invalid original scalar index resource bounds");
            }
        }
    }

    public SourceScalarIndexIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        Objects.requireNonNull(kind);
        Objects.requireNonNull(budget);
        requireText(executionId);
        requireText(fieldName);
        requireText(indexName);
        if (fieldId < 0) throw new IllegalArgumentException("Scalar index requires its stable original field");
        var previous = base.table();
        var reference = base.reference();
        if (previous.version() <= 0 || previous.rows() <= 0 || previous.version() != reference.version()
                || previous.generation() != reference.generation()
                || !previous.key().tenant().equals(reference.tenant())
                || !previous.tableId().equals(reference.tableId())
                || !previous.datasetUri().equals(reference.datasetUri())
                || !MessageDigest.isEqual(previous.schemaSha256(), reference.schemaSha256())
                || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Scalar index requires its exact original accepted source");
        }
        rebuild.ifPresent(declaration -> {
            if (!declaration.source().equals(SourceRetentionIdentity.from(reference))
                    || !declaration.index().equals(indexName) || !declaration.field().equals(fieldName)
                    || declaration.fieldId() != fieldId || kind != SourceScalarIndexKind.BTREE) {
                throw new IllegalArgumentException("Scalar rebuild differs from its original invalidation");
            }
        });
        requireTarget(previous, target);
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0 || value.length() > 1024) {
            throw new IllegalArgumentException("Scalar index requires its bounded declared identity");
        }
    }

    private static void requireTarget(SourceTableState previous, SourceTableState target) {
        if (!previous.key().equals(target.key()) || !previous.tableId().equals(target.tableId())
                || !previous.datasetUri().equals(target.datasetUri()) || previous.generation() != target.generation()
                || target.version() != Math.addExact(previous.version(), 1)
                || target.revision() != Math.addExact(previous.revision(), 1) || previous.rows() != target.rows()
                || !MessageDigest.isEqual(previous.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(previous.payload(), target.payload())) {
            throw new IllegalArgumentException("Scalar index target must preserve the original source data and schema");
        }
    }
}
