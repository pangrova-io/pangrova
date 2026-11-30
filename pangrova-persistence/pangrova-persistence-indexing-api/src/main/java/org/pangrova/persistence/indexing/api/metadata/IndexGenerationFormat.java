package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Versioned cross-runtime identity of the bytes stored in an index artifact. */
@Experimental
public record IndexGenerationFormat(
        String formatId,
        int majorVersion,
        int minorVersion,
        String schemaSha256,
        String writerBuildId) {

    /** Semantic writer identity: composite scalar keys use the declared index column order. */
    public static final String ORDERED_SCALAR_WRITER = "pangrova-scalar-declared-projection-v1";

    /** Native retrieval and single-column scalar artifacts do not depend on this guarantee. */
    public static boolean requiresOrderedWriter(IndexDescriptor descriptor) {
        return !descriptor.indexType().requiresNativeArtifact() && descriptor.columnNames().size() > 1;
    }

    /** Unknown or missing writer provenance cannot establish composite scalar key semantics. */
    public static boolean permitsScalarProjection(IndexDescriptor descriptor, String writerBuildId) {
        return !requiresOrderedWriter(descriptor) || ORDERED_SCALAR_WRITER.equals(writerBuildId);
    }

    public IndexGenerationFormat {
        requireText(formatId, "formatId");
        requireText(writerBuildId, "writerBuildId");
        if (majorVersion <= 0 || minorVersion < 0) {
            throw new IllegalArgumentException("artifact format version is invalid");
        }
        if (!isSha256(schemaSha256)) {
            throw new IllegalArgumentException("schemaSha256 must be a SHA-256 hex digest");
        }
    }

    private static boolean isSha256(String value) {
        return value != null && value.length() == 64
                && value.chars().allMatch(character -> character >= '0' && character <= '9'
                        || character >= 'a' && character <= 'f'
                        || character >= 'A' && character <= 'F');
    }
}
