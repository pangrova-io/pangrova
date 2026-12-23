package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Application-attested similarity review; this does not authorize a cohort or imply server model execution. */
public record DatasetSimilarityReviewEvidence(String modelSha256, String reportSha256, String indexGeneration,
        String metric, int threshold, List<String> modalities) {
    private static final int MAX_COSINE_DISTANCE_PPM = 2_000_000;
    private static final Set<String> FIELDS =
            Set.of("modelSha256", "reportSha256", "indexGeneration", "metric", "threshold", "modalities");
    private static final Set<String> MEDIA = Set.of("TEXT", "IMAGE", "AUDIO", "VIDEO", "POINT_CLOUD");

    public DatasetSimilarityReviewEvidence {
        Sha256Digests.requireSha256(modelSha256, "similarity review model");
        Sha256Digests.requireSha256(reportSha256, "similarity review report");
        modalities = List.copyOf(modalities).stream().sorted().toList();
        int maximum = switch (metric) {
            case "HAMMING_64" -> 64;
            case "COSINE_DISTANCE_PPM" -> MAX_COSINE_DISTANCE_PPM;
            default -> throw invalid();
        };
        if (!indexGeneration.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}") || threshold < 0 || threshold > maximum
                || modalities.isEmpty() || modalities.size() > MEDIA.size() || !MEDIA.containsAll(modalities)
                || new HashSet<>(modalities).size() != modalities.size()
                || ("HAMMING_64".equals(metric) && !modalities.equals(List.of("IMAGE")))) {
            throw invalid();
        }
    }

    @Override public List<String> modalities() { return List.copyOf(modalities); }

    /** New publication requires the same lowercase digest form the exact SDK consumes. */
    public void requireCanonicalDigests() {
        if (!Sha256Digests.isSha256Hex(modelSha256) || !Sha256Digests.isSha256Hex(reportSha256)) {
            throw invalid();
        }
    }

    /** Parses one optional immutable producer-supplied review identity without rewriting historical digests. */
    public static DatasetSimilarityReviewEvidence read(JsonNode value) {
        if (value == null) {
            return null;
        }
        var names = new HashSet<String>();
        value.fieldNames().forEachRemaining(names::add);
        var threshold = value.path("threshold");
        var list = value.path("modalities");
        if (!value.isObject() || !names.equals(FIELDS) || !threshold.isIntegralNumber()
                || !threshold.canConvertToInt() || !list.isArray() || list.size() > MEDIA.size()) {
            throw invalid();
        }
        var modalities = new ArrayList<String>();
        for (var modality : list) {
            if (!modality.isTextual()) {
                throw invalid();
            }
            modalities.add(modality.textValue());
        }
        return new DatasetSimilarityReviewEvidence(text(value, "modelSha256"), text(value, "reportSha256"),
                text(value, "indexGeneration"), text(value, "metric"), threshold.intValue(), modalities);
    }

    private static String text(JsonNode value, String key) {
        var result = value.path(key).textValue();
        if (result == null) {
            throw invalid();
        }
        return result;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid bounded Dataset similarity review evidence");
    }
}
