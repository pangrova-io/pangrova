package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Immutable passing evidence stored with the original Dataset media proof, without business payloads. */
public record DatasetExternalMediaQualityDecision(String algorithm, String definitionSha256, String proofRootSha256,
        String policySha256, List<String> allowedUses, Map<String, Integer> splitCounts,
        @JsonInclude(JsonInclude.Include.NON_NULL) DatasetSimilarityReviewEvidence similarityEvidence) {
    public DatasetExternalMediaQualityDecision(String algorithm, String definitionSha256, String proofRootSha256,
            String policySha256, List<String> allowedUses, Map<String, Integer> splitCounts) {
        this(algorithm, definitionSha256, proofRootSha256, policySha256, allowedUses, splitCounts, null);
    }
    public static final String EXACT_MEDIA_V1 = "dataset-media-exact-v1";
    private static final Set<String> USES = Set.of("TRAINING", "EVALUATION");
    private static final Set<String> SPLITS = Set.of("TRAIN", "VALIDATION", "TEST");

    public DatasetExternalMediaQualityDecision {
        if (!EXACT_MEDIA_V1.equals(algorithm)) {
            throw new IllegalArgumentException("Unknown external Dataset media quality algorithm");
        }
        Sha256Digests.requireSha256(definitionSha256, "quality definition identity");
        Sha256Digests.requireSha256(proofRootSha256, "quality proof identity");
        Sha256Digests.requireSha256(policySha256, "quality policy identity");
        allowedUses = List.copyOf(allowedUses).stream().distinct().sorted().toList();
        splitCounts = Map.copyOf(splitCounts);
        boolean outOfRange = splitCounts.values().stream()
                .anyMatch(count -> count < 1 || count > DatasetExternalMediaManifest.MAX_DECLARED_MEMBERS);
        if (allowedUses.isEmpty() || !USES.containsAll(allowedUses) || splitCounts.isEmpty()
                || !SPLITS.containsAll(splitCounts.keySet()) || outOfRange) {
            throw new IllegalArgumentException("Invalid external Dataset media quality evidence");
        }
    }

    @Override public List<String> allowedUses() { return List.copyOf(allowedUses); }

    @Override public Map<String, Integer> splitCounts() { return Map.copyOf(splitCounts); }

    /** Keeps original decision bytes readable without relaxing the exact checks on required fields. */
    public static DatasetExternalMediaQualityDecision readStored(String json) {
        var tree = CanonicalJsonMapper.readExactValueUnchecked(json, JsonNode.class);
        if (!(tree instanceof ObjectNode object)) {
            throw new IllegalArgumentException("Expected an exact Dataset quality decision object");
        }
        if (object.has("similarityEvidence")) {
            DatasetSimilarityReviewEvidence.read(object.get("similarityEvidence"));
            return CanonicalJsonMapper.readExactValueUnchecked(json, DatasetExternalMediaQualityDecision.class);
        }
        object.putNull("similarityEvidence");
        return CanonicalJsonMapper.readExactValueUnchecked(CanonicalJsonMapper.writeValueAsStringUnchecked(object),
                DatasetExternalMediaQualityDecision.class);
    }

    /** Passing metadata may not change the declared usage or attribute members to a different split. */
    public void requirePolicy(JsonNode document) {
        var allowed = new java.util.TreeSet<String>();
        document.path("allowedUses").forEach(element -> allowed.add(element.textValue()));
        var counts = new java.util.HashMap<String, Integer>();
        for (var assignment : document.path("assignments")) {
            counts.merge(assignment.path("split").asText(), 1, Integer::sum);
        }
        if (!allowed.equals(Set.copyOf(allowedUses)) || !counts.equals(splitCounts)
                || !java.util.Objects.equals(similarityEvidence,
                        DatasetSimilarityReviewEvidence.read(document.get("similarityEvidence")))) {
            throw new IllegalStateException("Dataset media quality decision does not match its immutable policy");
        }
    }

    /** Rejects a decision replayed against a different frozen candidate, policy, or complete member count. */
    public void require(String definition, String root, String policy, int memberCount) {
        int measuredCount = splitCounts.values().stream().mapToInt(Integer::intValue).sum();
        if (!Sha256Digests.equalSha256(definitionSha256, definition)
                || !Sha256Digests.equalSha256(proofRootSha256, root)
                || !Sha256Digests.equalSha256(policySha256, policy) || measuredCount != memberCount) {
            throw new IllegalStateException(
                    "Dataset media quality decision differs from its original frozen candidate");
        }
    }
}
