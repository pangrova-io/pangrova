package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.crypto.Sha256Digests;

/** Shared canonical immutable Dataset definition bytes. */
@Internal
public final class DatasetDefinitionJson {
    private DatasetDefinitionJson() {}

    /** Digest of an immutable nested definition using the same canonical JSON as its enclosing Dataset. */
    public static String fragmentSha256(JsonNode node) {
        return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(canonicalize(node)));
    }

    /** Sorts JSON object fields recursively while preserving ordered array elements. */
    public static JsonNode canonicalize(JsonNode node) {
        if (node.isObject()) {
            var result = CanonicalJsonMapper.createObjectNode();
            var names = new java.util.ArrayList<String>();
            node.fieldNames().forEachRemaining(names::add);
            names.stream().sorted().forEach(name -> result.set(name, canonicalize(node.get(name))));
            return result;
        }
        if (node.isArray()) {
            var result = CanonicalJsonMapper.createArrayNode();
            node.forEach(value -> result.add(canonicalize(value)));
            return result;
        }
        return node;
    }

}
