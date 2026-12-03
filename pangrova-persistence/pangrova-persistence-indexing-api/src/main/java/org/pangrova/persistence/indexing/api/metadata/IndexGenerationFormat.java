package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.api.constants.ScalarIndexArtifactFormat;
import org.pangrova.indexing.api.enums.IndexType;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Versioned cross-runtime identity of the bytes stored in an index artifact. */
@Experimental
public record IndexGenerationFormat(
        String formatId,
        int majorVersion,
        int minorVersion,
        String schemaSha256,
        String writerBuildId) {

    /** Current semantic writer binds both immutable selection and physical source incarnation. */
    public static final String EXACT_SCALAR_SOURCE_OWNER_WRITER = "pangrova-scalar-selected-source-owner-v4";

    private static final IndexGenerationFormat CURRENT_SCALAR = new IndexGenerationFormat(
            ScalarIndexArtifactFormat.ID, ScalarIndexArtifactFormat.MAJOR, ScalarIndexArtifactFormat.MINOR,
            ScalarIndexArtifactFormat.SCHEMA_SHA256, EXACT_SCALAR_SOURCE_OWNER_WRITER);

    /** The only scalar publication format admitted by the current codec and value contract. */
    public static IndexGenerationFormat currentScalar() {
        return CURRENT_SCALAR;
    }

    /** A canonical envelope and semantic writer must both match the expected scalar artifact type. */
    public boolean isExactScalar(IndexType expectedType, String artifactType) {
        return matchesCurrentScalar(expectedType, artifactType, formatId, majorVersion,
                minorVersion, schemaSha256, writerBuildId);
    }

    /** Allows a persistence reader to reject unqualified raw metadata before materializing a format. */
    public static boolean matchesCurrentScalar(IndexType expectedType, String artifactType,
            String formatId, int majorVersion, int minorVersion, String schemaSha256, String writerBuildId) {
        return expectedType != null && !expectedType.requiresNativeArtifact()
                && expectedType.name().equals(artifactType)
                && CURRENT_SCALAR.formatId().equals(formatId)
                && CURRENT_SCALAR.majorVersion() == majorVersion
                && CURRENT_SCALAR.minorVersion() == minorVersion
                && CURRENT_SCALAR.writerBuildId().equals(writerBuildId)
                && Sha256Digests.equalSha256(CURRENT_SCALAR.schemaSha256(), schemaSha256);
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
