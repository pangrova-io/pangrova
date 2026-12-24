package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.HashSet;
import java.util.Set;

/** Producer attestation to one canonical source version vector, not a verified cross-source transaction. */
@Internal
public final class DatasetSourceConsistencyEvidence {
    public static final String FIELD = "source_consistency";
    private static final String KIND = "PRODUCER_ATTESTED_VERSION_VECTOR_V1";
    private static final String EVIDENCE = "producer_evidence_sha256";
    private static final String VECTOR = "source_vector_sha256";
    private static final Set<String> FIELDS = Set.of("kind", EVIDENCE, VECTOR);

    private DatasetSourceConsistencyEvidence() {}

    /** Encodes an attestation reference without inspecting or vouching for its external evidence. */
    public static ObjectNode reference(JsonNode sources, String evidenceSha256) {
        if (!sources.isObject() || sources.size() < 2 || sources.size() > DatasetSourceHold.MAX_SOURCES) {
            throw new IllegalArgumentException(
                    "Source consistency evidence requires a bounded exact multi-source vector");
        }
        Sha256Digests.requireSha256(evidenceSha256, "producer consistency evidence");
        return CanonicalJsonMapper.createObjectNode().put("kind", KIND).put(EVIDENCE, evidenceSha256)
                .put(VECTOR, DatasetDefinitionJson.fragmentSha256(sources));
    }

    /** Validates only the immutable association between the producer reference and this exact source vector. */
    public static void requireMatch(JsonNode evidence, JsonNode sources) {
        var fields = new HashSet<String>();
        evidence.fieldNames().forEachRemaining(fields::add);
        if (!evidence.isObject() || !FIELDS.equals(fields) || !KIND.equals(evidence.path("kind").textValue())
                || !evidence.path(EVIDENCE).isTextual() || !evidence.path(VECTOR).isTextual()) {
            throw new IllegalArgumentException("Invalid producer source consistency evidence");
        }
        var expected = reference(sources, evidence.path(EVIDENCE).textValue());
        var digest = evidence.path(VECTOR).textValue();
        if (!Sha256Digests.equalSha256(expected.path(VECTOR).textValue(), digest)) {
            throw new IllegalArgumentException("Producer consistency evidence differs from the exact source vector");
        }
    }
}
