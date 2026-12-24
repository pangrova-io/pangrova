package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.HexFormat;
import java.util.Set;

/** Application-attested similarity review; this does not authorize a cohort or imply server model execution. */
public record DatasetSimilarityReviewEvidence(String modelSha256, String reportSha256, String indexGeneration,
        String metric, int threshold, List<String> modalities,
        @JsonInclude(JsonInclude.Include.NON_NULL) String sourceBindingSha256) {
    private static final int MAX_COSINE_DISTANCE_PPM = 2_000_000;
    private static final Set<String> FIELDS =
            Set.of("modelSha256", "reportSha256", "indexGeneration", "metric", "threshold", "modalities");
    private static final Set<String> MEDIA = Set.of("TEXT", "IMAGE", "AUDIO", "VIDEO", "POINT_CLOUD");

    public DatasetSimilarityReviewEvidence(String modelSha256, String reportSha256, String indexGeneration,
            String metric, int threshold, List<String> modalities) {
        this(modelSha256, reportSha256, indexGeneration, metric, threshold, modalities, null);
    }

    public DatasetSimilarityReviewEvidence {
        Sha256Digests.requireSha256(modelSha256, "similarity review model");
        Sha256Digests.requireSha256(reportSha256, "similarity review report");
        if (sourceBindingSha256 != null && !Sha256Digests.isSha256Hex(sourceBindingSha256)) {
            throw invalid();
        }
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

    /** Historical evidence is still readable, but only new source-bound evidence can qualify publication. */
    public void requireSourceBinding() {
        if (sourceBindingSha256 == null) {
            throw new IllegalArgumentException("New similarity evidence requires an exact retained content binding");
        }
    }

    /** Commits the attested report/model and every original member identity and selected byte digest.
     * The retained version, coordinates and access authority remain bound by the original proof root.
     */
    public String sourceFingerprint(Map<String, String> selectedDigests) {
        requireCanonicalDigests();
        if (selectedDigests.isEmpty() || selectedDigests.size() > 256
                || selectedDigests.values().stream().anyMatch(value -> !Sha256Digests.isSha256Hex(value))) {
            throw invalid();
        }
        var digest = Sha256Digests.sha256();
        for (String field : List.of("dataset-similarity-source-binding-v1", modelSha256, reportSha256,
                indexGeneration, metric, Integer.toString(threshold), Integer.toString(modalities.size()))) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        modalities.forEach(modality -> Sha256Digests.updateUtf8Frame(digest, modality));
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(selectedDigests.size()));
        selectedDigests.entrySet().stream().sorted(Map.Entry.comparingByKey(
                org.pangrova.common.text.Utf8Order::compareUnsigned)).forEach(entry -> {
                    Sha256Digests.updateUtf8Frame(digest, entry.getKey());
                    Sha256Digests.updateUtf8Frame(digest, entry.getValue());
                });
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Canonical independent bounded page of actual selected slice digests, not a physical proof digest. */
    public static String pagedSourcePage(int ordinal, Map<String, String> selected) {
        if (ordinal < 0 || ordinal >= DatasetMediaPageDeclaration.MAX_MEMBERS
                / DatasetExternalMediaManifest.MAX_PAGE_MEMBERS || selected.isEmpty()
                || selected.size() > DatasetExternalMediaManifest.MAX_PAGE_MEMBERS
                || selected.values().stream().anyMatch(value -> !Sha256Digests.isSha256Hex(value))) {
            throw invalid();
        }
        var digest = Sha256Digests.sha256();
        frame(digest, "dataset-paged-similarity-slice-page-v1", Integer.toString(ordinal),
                Integer.toString(selected.size()));
        selected.entrySet().stream().sorted(Map.Entry.comparingByKey(
                org.pangrova.common.text.Utf8Order::compareUnsigned)).forEach(entry ->
                        frame(digest, entry.getKey(), entry.getValue()));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Each original page advances precisely once; the producer can precompute the same content commitment. */
    public static String pagedSourceChain(String previous, String page) {
        if (previous == null) previous = framedHash("dataset-paged-similarity-slice-seed-v1");
        if (!Sha256Digests.isSha256Hex(previous) || !Sha256Digests.isSha256Hex(page)) throw invalid();
        return framedHash("dataset-paged-similarity-slice-chain-v1", previous, page);
    }

    /** Source-bound application-attested review, never formal ANN execution evidence. */
    public String pagedSourceFingerprint(int members, String chain) {
        requireCanonicalDigests();
        if (members < 1 || members > DatasetMediaPageDeclaration.MAX_MEMBERS
                || !Sha256Digests.isSha256Hex(chain)) throw invalid();
        var digest = Sha256Digests.sha256();
        frame(digest, "dataset-paged-similarity-source-binding-v1", modelSha256, reportSha256, indexGeneration,
                metric, Integer.toString(threshold), Integer.toString(modalities.size()));
        modalities.forEach(modality -> frame(digest, modality));
        frame(digest, Integer.toString(members), chain);
        return HexFormat.of().formatHex(digest.digest());
    }

    void framePagedPolicy(java.security.MessageDigest digest) {
        frame(digest, "application-attested-paged-similarity-v1", modelSha256, reportSha256, indexGeneration,
                metric, Integer.toString(threshold), Integer.toString(modalities.size()));
        modalities.forEach(modality -> frame(digest, modality));
        frame(digest, sourceBindingSha256);
    }

    private static String framedHash(String... values) {
        var digest = Sha256Digests.sha256();
        frame(digest, values);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void frame(java.security.MessageDigest digest, String... values) {
        for (String value : values) Sha256Digests.updateUtf8Frame(digest, value);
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
        var boundFields = new HashSet<>(FIELDS);
        boundFields.add("sourceBindingSha256");
        if (!value.isObject() || (!names.equals(FIELDS) && !names.equals(boundFields))
                || !threshold.isIntegralNumber()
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
                text(value, "indexGeneration"), text(value, "metric"), threshold.intValue(), modalities,
                names.contains("sourceBindingSha256") ? text(value, "sourceBindingSha256") : null);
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
