package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.Optional;

/** Internal observation marker in the original immutable logical Dataset definition, never public acceptance. */
public final class DatasetTypedMaterializedQualification {
    public static final String FIELD = "private_typed_materialized_inventory_sha256";

    public static final String INDEPENDENT_S3_TARGET = "typed_materialized_s3_target_v2";

    public static final String INDEPENDENT_OSS_TARGET = "typed_materialized_oss_target_v2";

    private DatasetTypedMaterializedQualification() {}

    public static final String INDEPENDENT_OSS_SOURCE = "typed_materialized_oss_source_s3_target_v2";

    public record IndependentTarget(String binding, boolean oss, boolean ossSource) {
        public IndependentTarget(String binding, boolean oss) { this(binding, oss, false); }

        public IndependentTarget {
            if (oss && ossSource) throw new IllegalArgumentException("OSS to OSS requires separate qualification");
        }
    }

    /** One versioned target, never both provider markers. */
    public static Optional<IndependentTarget> independentTarget(String canonicalDefinition) {
        JsonNode root = CanonicalJsonMapper.readValueUnchecked(canonicalDefinition, JsonNode.class);
        var s3 = independentS3Target(canonicalDefinition);
        var oss = root.get(INDEPENDENT_OSS_TARGET);
        var ossSource = root.get(INDEPENDENT_OSS_SOURCE);
        if (ossSource != null) {
            if (oss != null || s3.isPresent() || root.has(FIELD) || !ossSource.isTextual()
                    || !Sha256Digests.isSha256Hex(ossSource.textValue())
                    || !ossSource.textValue().equals(ossSource.textValue().toLowerCase(java.util.Locale.ROOT))) {
                throw new IllegalArgumentException("Invalid independent Iceberg OSS source target binding");
            }
            return Optional.of(new IndependentTarget(ossSource.textValue(), false, true));
        }
        if (oss == null) return s3.map(binding -> new IndependentTarget(binding, false));
        if (root.has(FIELD) || s3.isPresent() || !oss.isTextual() || !Sha256Digests.isSha256Hex(oss.textValue())
                || !oss.textValue().equals(oss.textValue().toLowerCase(java.util.Locale.ROOT))) {
            throw new IllegalArgumentException("Invalid independent typed OSS target binding");
        }
        return Optional.of(new IndependentTarget(oss.textValue(), true));
    }

    /** Checks the original immutable definition before reading its exact provider and binding. */
    public static Optional<IndependentTarget> independentTarget(FeatureCatalogStore.TrainingDatasetVersion logical) {
        if (!Sha256Digests.matchesSha256(logical.definitionJson().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                logical.definitionSha256())) {
            throw new IllegalArgumentException("Typed Dataset definition differs from its frozen digest");
        }
        return independentTarget(logical.definitionJson());
    }

    /** Frozen server-owned target catalog binding, not a public request or signed release by itself. */
    public static Optional<String> independentS3Target(String canonicalDefinition) {
        JsonNode root = CanonicalJsonMapper.readValueUnchecked(canonicalDefinition, JsonNode.class);
        var marker = root.get(INDEPENDENT_S3_TARGET);
        if (marker == null) return Optional.empty();
        if (root.has(FIELD) || !marker.isTextual() || !Sha256Digests.isSha256Hex(marker.textValue())
                || !marker.textValue().equals(marker.textValue().toLowerCase(java.util.Locale.ROOT))) {
            throw new IllegalArgumentException("Invalid independent typed S3 target binding");
        }
        return Optional.of(marker.textValue());
    }

    /** Checks the original immutable definition before reading its bound target. */
    public static Optional<String> independentS3Target(FeatureCatalogStore.TrainingDatasetVersion logical) {
        if (!Sha256Digests.matchesSha256(logical.definitionJson().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                logical.definitionSha256())) {
            throw new IllegalArgumentException("Typed Dataset definition differs from its frozen digest");
        }
        return independentS3Target(logical.definitionJson());
    }

    public static Optional<String> inventory(FeatureCatalogStore.TrainingDatasetVersion logical) {
        return inventory(logical.definitionJson());
    }

    /** Extract only the original server-owned marker, rejecting malformed observations. */
    public static Optional<String> inventory(String canonicalDefinition) {
        JsonNode root = CanonicalJsonMapper.readValueUnchecked(canonicalDefinition, JsonNode.class);
        var marker = root.get(FIELD);
        if (marker == null) return Optional.empty();
        if (!marker.isTextual() || !Sha256Digests.isSha256Hex(marker.textValue())
                || !marker.textValue().equals(marker.textValue().toLowerCase(java.util.Locale.ROOT))) {
            throw new IllegalArgumentException(
                    "Private typed Dataset qualification lacks its exact observed inventory");
        }
        return Optional.of(marker.textValue());
    }
}
