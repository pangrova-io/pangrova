package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.security.MessageDigest;
import java.util.Objects;

/**
 * Private original exact official index intent. It contains no physical receipt or storage authority.
 * The host resolves the selected immutable source's complete membership independently.
 */
@Experimental
public record SourceOfficialIndexIntent(String executionId, SourceSnapshot base, SourceTableState target,
        int fieldId, String fieldName, String indexName, Specification specification, Budget budget) {
    /** The exact first official SDK index cohort; no arbitrary index metadata crosses this SPI. */
    public sealed interface Specification permits IvfFlatL2, Utf8Bm25 {}

    public record IvfFlatL2(int dimensions) implements Specification {
        private static final int MAX_DIMENSIONS = 4096;

        public IvfFlatL2 {
            if (dimensions <= 0 || dimensions > MAX_DIMENSIONS) {
                throw new IllegalArgumentException("Invalid original finite F32 dimensions");
            }
        }
    }

    /** Pinned official single-field row UTF-8 BM25, simple English tokenizer. */
    public record Utf8Bm25() implements Specification {}

    /** Explicit bounds of the original admitted operation; workers must still reserve their actual resources. */
    public record Budget(long sourceReadBytes, long indexWriteBytes, int maximumIndexMembers,
            long metadataBytes, long observerReadBytes) {
        public Budget {
            if (sourceReadBytes <= 0 || indexWriteBytes <= 0 || maximumIndexMembers <= 0
                    || metadataBytes <= 0 || observerReadBytes <= 0
                    || observerReadBytes > Math.addExact(Math.addExact(sourceReadBytes, indexWriteBytes),
                            metadataBytes)) {
                throw new IllegalArgumentException("Invalid original official index resource bounds");
            }
        }
    }

    public SourceOfficialIndexIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        Objects.requireNonNull(specification);
        Objects.requireNonNull(budget);
        requireText(executionId);
        requireText(fieldName);
        requireText(indexName);
        if (fieldId < 0) throw new IllegalArgumentException("Official index requires its stable original field");
        var previous = base.table();
        var reference = base.reference();
        if (previous.version() <= 0 || previous.rows() <= 0 || previous.version() != reference.version()
                || previous.generation() != reference.generation()
                || !previous.key().tenant().equals(reference.tenant())
                || !previous.tableId().equals(reference.tableId())
                || !previous.datasetUri().equals(reference.datasetUri())
                || !MessageDigest.isEqual(previous.schemaSha256(), reference.schemaSha256())
                || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Official index requires its exact original accepted source");
        }
        requireTarget(previous, target);
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0 || value.length() > 1024) {
            throw new IllegalArgumentException("Official index requires its bounded declared identity");
        }
    }

    private static void requireTarget(SourceTableState previous, SourceTableState target) {
        if (!previous.key().equals(target.key()) || !previous.tableId().equals(target.tableId())
                || !previous.datasetUri().equals(target.datasetUri()) || previous.generation() != target.generation()
                || target.version() != Math.addExact(previous.version(), 1)
                || target.revision() != Math.addExact(previous.revision(), 1) || previous.rows() != target.rows()
                || !MessageDigest.isEqual(previous.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(previous.payload(), target.payload())) {
            throw new IllegalArgumentException(
                    "Official index target must preserve the original source data and schema");
        }
    }
}
