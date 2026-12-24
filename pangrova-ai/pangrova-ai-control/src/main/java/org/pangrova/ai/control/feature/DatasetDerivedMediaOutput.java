package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

/** Shared frozen output contract. The original media declaration root is the complete output commitment. */
public final class DatasetDerivedMediaOutput {
    private DatasetDerivedMediaOutput() {}

    /** Require the recipe to commit exactly the original immutable paged output declaration. */
    public static void requireHeader(JsonNode recipe, DatasetMediaPageDeclaration.Header header) {
        if (recipe == null || !recipe.isObject() || recipe.has("outputMembers") || recipe.has("nativeGeneratedValue")
                || !recipe.has("outputDeclaration")
                || !DatasetMediaPageDeclaration.readHeader(recipe.required("outputDeclaration")).equals(header)
                || !Sha256Digests.isSha256Hex(recipe.required("outputSchemaSha256").asText())) {
            throw new IllegalArgumentException("Derived paged output requires its exact original declaration root");
        }
    }

    /** New admission and original independent Worker proof both require complete nonempty output objects. */
    public static void requireCompletePage(DatasetExternalMediaManifest.Declaration declaration) {
        declaration.members().forEach(member -> requireComplete(member.offset(), member.length(),
                member.object().sizeBytes()));
    }

    public static void requireProofPage(DatasetExternalMediaManifest proof) {
        proof.members().forEach(member -> requireComplete(member.offset(), member.length(),
                member.object().sizeBytes()));
    }

    public static void requireSchema(JsonNode recipe, String observedSchema) {
        if (!Sha256Digests.equalSha256(recipe.required("outputSchemaSha256").asText(), observedSchema)) {
            throw new IllegalArgumentException("Derived paged output schema differs from its frozen recipe");
        }
    }

    private static void requireComplete(long offset, long length, long objectSize) {
        if (offset != 0 || length <= 0 || length != objectSize) {
            throw new IllegalArgumentException("Derived media requires complete nonempty output bytes");
        }
    }
}
