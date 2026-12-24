package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.Optional;

/** Internal observation marker in the original immutable logical Dataset definition, never public acceptance. */
public final class DatasetTypedMaterializedQualification {
    public static final String FIELD = "private_typed_materialized_inventory_sha256";

    private DatasetTypedMaterializedQualification() {}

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
