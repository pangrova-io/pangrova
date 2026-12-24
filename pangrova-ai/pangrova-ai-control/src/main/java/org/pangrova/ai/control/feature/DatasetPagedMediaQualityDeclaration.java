package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Frozen original quality assignment pages; declarations alone never qualify a Dataset publication. */
@Internal
public final class DatasetPagedMediaQualityDeclaration {
    public static final String FORMAT = "dataset-media-quality-declarations-v2";
    private static final Set<String> SPLITS = Set.of("TRAIN", "VALIDATION", "TEST");
    private static final Set<String> USES = Set.of("TRAINING", "EVALUATION");

    private static final byte SLICE_CHAIN_SEED = 12;
    private static final byte SLICE_CHAIN_DOMAIN = 11;

    private DatasetPagedMediaQualityDeclaration() {}

    public record Header(String format, String revision, List<String> allowedUses, Map<String, Integer> minimumCounts,
            int memberCount, String rootSha256,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            ValidatorPlan validatorPlan,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            DatasetSimilarityReviewEvidence similarityEvidence) {
        public Header(String format, String revision, List<String> allowedUses, Map<String, Integer> minimumCounts,
                int memberCount, String rootSha256) {
            this(format, revision, allowedUses, minimumCounts, memberCount, rootSha256, null, null);
        }

        public Header(String format, String revision, List<String> allowedUses, Map<String, Integer> minimumCounts,
                int memberCount, String rootSha256, ValidatorPlan validatorPlan) {
            this(format, revision, allowedUses, minimumCounts, memberCount, rootSha256, validatorPlan, null);
        }

        public Header {
            requireIdentifier(revision);
            if (similarityEvidence != null) {
                similarityEvidence.requireCanonicalDigests();
                similarityEvidence.requireSourceBinding();
            }
            allowedUses = List.copyOf(allowedUses).stream().sorted().toList();
            minimumCounts = Map.copyOf(minimumCounts);
            if (!FORMAT.equals(format) || memberCount < 1 || memberCount > DatasetMediaPageDeclaration.MAX_MEMBERS
                    || allowedUses.isEmpty() || allowedUses.size() > USES.size() || !USES.containsAll(allowedUses)
                    || allowedUses.stream().distinct().count() != allowedUses.size() || minimumCounts.isEmpty()
                    || !SPLITS.containsAll(minimumCounts.keySet())
                    || minimumCounts.values().stream().anyMatch(count -> count < 1 || count > memberCount)
                    || minimumCounts.values().stream().mapToLong(Integer::longValue).sum() > memberCount) {
                throw new IllegalArgumentException("Invalid immutable paged quality policy");
            }
            if (!Sha256Digests.isSha256Hex(rootSha256)) {
                throw new IllegalArgumentException("Invalid canonical paged quality assignment root");
            }
        }

        @Override
        public List<String> allowedUses() {
            return List.copyOf(allowedUses);
        }

        @Override
        public Map<String, Integer> minimumCounts() {
            return Map.copyOf(minimumCounts);
        }

        public int pages() {
            return (memberCount + DatasetExternalMediaManifest.MAX_PAGE_MEMBERS - 1)
                    / DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        }

        public int depth() {
            return Integer.SIZE - Integer.numberOfLeadingZeros(pages() - 1);
        }
    }

    private static final int MAX_COHORTS_PER_MEMBER = 16;
    private static final Set<String> COHORT_KINDS = Set.of("DOCUMENT", "EPISODE", "DRIVE", "REVIEWED_NEAR_DUPLICATE");

    /** Immutable producer-attested validation plan. The original assignment Merkle root commits every observation. */
    public record ValidatorPlan(String producerIdentitySha256, String validatorArtifactSha256,
            FrozenMediaValidatorReport.Thresholds thresholds) {
        public ValidatorPlan {
            if (!Sha256Digests.isSha256Hex(producerIdentitySha256)
                    || !Sha256Digests.isSha256Hex(validatorArtifactSha256) || thresholds == null) {
                throw new IllegalArgumentException("Invalid immutable producer-attested paged validator plan");
            }
        }

        /** Qualifies the same authenticated original Dataset owner as the inline producer report. */
        public void requireProducer(String tenant, String principal) {
            if (!Sha256Digests.equalSha256(producerIdentitySha256,
                    FrozenMediaValidatorReport.producerIdentity(tenant, principal))) {
                throw new IllegalArgumentException("Paged validator requires the original authenticated producer");
            }
        }
    }

    /** Producer-attested cohort identity; review digest is not a computed ANN result. */
    public record Cohort(String id, String kind, String evidenceSha256) {
        public Cohort {
            requireIdentifier(id);
            if (kind == null || !COHORT_KINDS.contains(kind) || !Sha256Digests.isSha256Hex(evidenceSha256)) {
                throw new IllegalArgumentException("Invalid original reviewed cohort identity");
            }
        }
    }

    public record Assignment(String memberId, String groupId, String split,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
            List<Cohort> cohorts,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            FrozenMediaValidatorReport.Observation validatorObservation) {
        public Assignment(String memberId, String groupId, String split) {
            this(memberId, groupId, split, List.of(), null);
        }

        public Assignment(String memberId, String groupId, String split, List<Cohort> cohorts) {
            this(memberId, groupId, split, cohorts, null);
        }

        @Override public List<Cohort> cohorts() { return List.copyOf(cohorts); }

        public Assignment {
            requireIdentifier(memberId);
            requireIdentifier(groupId);
            if (validatorObservation != null && !memberId.equals(validatorObservation.memberId())) {
                throw new IllegalArgumentException("Validator observation differs from its original member");
            }
            cohorts = List.copyOf(cohorts).stream()
                    .sorted((left, right) -> Utf8Order.compareUnsigned(left.id(), right.id())).toList();
            if (cohorts.size() > MAX_COHORTS_PER_MEMBER
                    || cohorts.stream().map(Cohort::id).distinct().count() != cohorts.size()) {
                throw new IllegalArgumentException("Duplicate or oversized original overlapping cohort memberships");
            }
            if (split == null || !SPLITS.contains(split)) {
                throw new IllegalArgumentException("Invalid original media quality split");
            }
        }
    }

    public record Page(List<Assignment> assignments, List<String> siblings) {
        public Page {
            assignments = List.copyOf(assignments).stream()
                    .sorted((a, b) -> Utf8Order.compareUnsigned(a.memberId(), b.memberId())).toList();
            siblings = List.copyOf(siblings);
            if (assignments.isEmpty() || assignments.size() > DatasetExternalMediaManifest.MAX_PAGE_MEMBERS
                    || assignments.stream().map(Assignment::memberId).distinct().count() != assignments.size()
                    || siblings.size() > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH
                    || siblings.stream().anyMatch(value -> !Sha256Digests.isSha256Hex(value))) {
                throw new IllegalArgumentException("Invalid bounded original quality assignment page");
            }
        }

        @Override
        public List<Assignment> assignments() {
            return List.copyOf(assignments);
        }

        @Override
        public List<String> siblings() {
            return List.copyOf(siblings);
        }

        /** Canonical assignment wire, independent from the original media declaration's committed bytes. */
        public String canonicalWire() {
            var tree = CanonicalJsonMapper.readValueUnchecked(
                    CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("assignments", assignments)),
                    JsonNode.class);
            return CanonicalJsonMapper.writeValueAsStringUnchecked(DatasetDefinitionJson.canonicalize(tree));
        }

        /** Verify the immutable quality commitment against exactly this original media page. */
        public String require(Header header, DatasetMediaPageDeclaration.Page media) {
            int ordinal = media.ordinal();
            if (ordinal >= header.pages() || siblings.size() != header.depth()
                    || !assignments.stream().map(Assignment::memberId).toList().equals(
                            media.declaration().members().stream()
                                    .map(DatasetExternalMediaManifest.DeclaredMember::memberId).toList())) {
                throw new IllegalArgumentException("Paged quality must cover its exact original media page");
            }
            if (assignments.stream().anyMatch(assignment ->
                    (assignment.validatorObservation() != null) != (header.validatorPlan() != null))) {
                throw new IllegalArgumentException("Validator plan must cover every original declared member");
            }
            if (header.validatorPlan() != null) {
                var thresholds = header.validatorPlan().thresholds();
                assignments.forEach(assignment -> {
                    var observation = assignment.validatorObservation();
                    observation.requireTimeShape(thresholds);
                    if (thresholds.timeCoverage() != null) thresholds.timeCoverage().bucket(observation.eventTime());
                });
            }
            String leaf = leafSha256(ordinal, assignments.size(), canonicalWire());
            String current = leaf;
            for (int level = 0; level < siblings.size(); level++) {
                String sibling = siblings.get(level);
                int position = ordinal >>> level;
                if (((position ^ 1) << level) >= header.pages()
                        && !Sha256Digests.equalSha256(sibling, emptySha256(level))) {
                    throw new IllegalArgumentException("Paged quality commitment has noncanonical padding");
                }
                current = (position & 1) == 0 ? combine(current, sibling) : combine(sibling, current);
            }
            if (!Sha256Digests.equalSha256(current, header.rootSha256())) {
                throw new IllegalArgumentException("Paged quality page does not belong to its original policy root");
            }
            return leaf;
        }
    }

    /** Original independently proved media and exact committed assignment page for bounded quality verification. */
    public record ProofPage(DatasetMediaPageDeclaration.Page declaration, DatasetExternalMediaManifest retained,
            String mediaPageSha256, String qualityLeafSha256) {
        public ProofPage {
            java.util.Objects.requireNonNull(declaration);
            java.util.Objects.requireNonNull(retained);
            if (declaration.quality() == null || !Sha256Digests.isSha256Hex(mediaPageSha256)
                    || !Sha256Digests.isSha256Hex(qualityLeafSha256)) {
                throw new IllegalArgumentException("Invalid original paged quality proof input");
            }
            declaration.declaration().require(retained);
        }
    }

    /** Commits only the independently verified ordered slice identity for this original page. */
    public static String slicePageSha256(ProofPage page, Map<String, String> slices) {
        var members = page.retained().members();
        if (members.size() != slices.size()
                || !slices.keySet().equals(members.stream().map(DatasetExternalMediaManifest.Member::memberId)
                        .collect(java.util.stream.Collectors.toUnmodifiableSet()))
                || slices.values().stream().anyMatch(value -> !Sha256Digests.isSha256Hex(value))) {
            throw new IllegalArgumentException("Verified slice roster differs from its exact original quality page");
        }
        var digest = Sha256Digests.sha256();
        digest.update((byte) 10);
        digest.update(ByteBuffer.allocate(8).putInt(page.declaration().ordinal()).putInt(members.size()).array());
        digest.update(HexFormat.of().parseHex(page.mediaPageSha256()));
        digest.update(HexFormat.of().parseHex(page.qualityLeafSha256()));
        for (var member : members) {
            Sha256Digests.updateUtf8Frame(digest, member.memberId());
            Sha256Digests.updateUtf8Frame(digest, slices.get(member.memberId()));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Ordered durable slice roster chain; a publication needs its exact complete global quality decision. */
    public static String sliceChainSha256(String previous, String page) {
        if (previous == null) previous = Sha256Digests.sha256Hex(new byte[] {SLICE_CHAIN_SEED});
        if (!Sha256Digests.isSha256Hex(previous) || !Sha256Digests.isSha256Hex(page)) {
            throw new IllegalArgumentException("Invalid original quality slice chain");
        }
        var digest = Sha256Digests.sha256();
        digest.update(SLICE_CHAIN_DOMAIN);
        digest.update(HexFormat.of().parseHex(previous));
        digest.update(HexFormat.of().parseHex(page));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Same length-framed original immutable policy identity in Java and PostgreSQL. */
    public static String policySha256(Header header) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "dataset-paged-quality-policy-v2");
        Sha256Digests.updateUtf8Frame(digest, header.revision());
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(header.memberCount()));
        Sha256Digests.updateUtf8Frame(digest, header.rootSha256());
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(header.allowedUses().size()));
        header.allowedUses().forEach(use -> Sha256Digests.updateUtf8Frame(digest, use));
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(header.minimumCounts().size()));
        new java.util.TreeMap<>(header.minimumCounts()).forEach((split, count) -> {
            Sha256Digests.updateUtf8Frame(digest, split);
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(count));
        });
        if (header.validatorPlan() != null) {
            var plan = header.validatorPlan();
            Sha256Digests.updateUtf8Frame(digest, plan.thresholds().timeCoverage() == null
                    ? "producer-attested-validator-v1" : "producer-attested-validator-time-v2");
            Sha256Digests.updateUtf8Frame(digest, plan.producerIdentitySha256());
            Sha256Digests.updateUtf8Frame(digest, plan.validatorArtifactSha256());
            var t = plan.thresholds();
            for (long value : new long[] {t.minimumMemberRequiredPpm(), t.minimumRequiredPpm(),
                    t.maximumMemberMissingSensorPpm(), t.maximumMissingSensorPpm(), t.maximumClockDeviationNanos(),
                    t.minimumCategories(), t.minimumSources(), t.minimumRegions(), t.minimumScenes()}) {
                Sha256Digests.updateUtf8Frame(digest, Long.toString(value));
            }
            if (t.timeCoverage() != null) {
                var time = t.timeCoverage();
                for (long value : new long[] {time.windowStartEpochMillis(), time.windowEndEpochMillis(),
                        time.bucketMillis(), time.minimumBuckets()}) {
                    Sha256Digests.updateUtf8Frame(digest, Long.toString(value));
                }
            }
        }
        if (header.similarityEvidence() != null) header.similarityEvidence().framePagedPolicy(digest);
        return HexFormat.of().formatHex(digest.digest());
    }

    public static boolean isPaged(JsonNode node) {
        return node != null && node.isObject() && FORMAT.equals(node.path("format").asText());
    }

    /** Decode an exact original quality header and bind the complete media cardinality. */
    public static Header readHeader(JsonNode node, DatasetMediaPageDeclaration.Header media) {
        if (!isPaged(node)) throw new IllegalArgumentException("Original paged quality header is required");
        var normalized = (com.fasterxml.jackson.databind.node.ObjectNode) node.deepCopy();
        if (!normalized.has("validatorPlan")) {
            normalized.putNull("validatorPlan");
        } else if (!normalized.path("validatorPlan").isObject()) {
            throw new IllegalArgumentException("Invalid original paged validator plan");
        } else {
            normalizeOptionalObject(normalized.path("validatorPlan").path("thresholds"), "timeCoverage");
        }
        if (!normalized.has("similarityEvidence")) {
            normalized.putNull("similarityEvidence");
        } else {
            var review = DatasetSimilarityReviewEvidence.read(normalized.get("similarityEvidence"));
            review.requireSourceBinding();
        }
        var header = CanonicalJsonMapper.readExactValueUnchecked(normalized.toString(), Header.class);
        if (header.memberCount() != media.memberCount()) {
            throw new IllegalArgumentException("Paged quality cardinality differs from its immutable media root");
        }
        return header;
    }

    /** Decode one bounded public quality page; no reported passing result is admissible. */
    public static Page readPage(JsonNode node) {
        if (node == null || !node.isObject() || node.size() != 2
                || !node.path("assignments").isArray()
                || node.path("assignments").size() > DatasetExternalMediaManifest.MAX_PAGE_MEMBERS
                || !node.path("siblings").isArray()
                || node.path("siblings").size() > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) {
            throw new IllegalArgumentException("Invalid bounded paged quality request");
        }
        var decoded = node.deepCopy();
        for (var value : decoded.path("assignments")) {
            if (!(value instanceof com.fasterxml.jackson.databind.node.ObjectNode assignment)) {
                throw new IllegalArgumentException("Invalid original paged quality assignment");
            }
            if (!assignment.has("validatorObservation")) {
                assignment.putNull("validatorObservation");
            } else if (!assignment.path("validatorObservation").isObject()) {
                throw new IllegalArgumentException("Invalid original paged validator observation");
            } else {
                normalizeOptionalObject(assignment.path("validatorObservation"), "eventTime");
            }
            if (!assignment.has("cohorts")) {
                assignment.putArray("cohorts");
            } else if (!assignment.path("cohorts").isArray() || assignment.path("cohorts").isEmpty()
                    || assignment.path("cohorts").size() > MAX_COHORTS_PER_MEMBER) {
                throw new IllegalArgumentException("Invalid bounded original overlapping cohorts");
            }
        }
        return CanonicalJsonMapper.readExactValueUnchecked(decoded.toString(), Page.class);
    }

    /** Strict decoding retains absent optional v1 metadata without accepting explicitly null v2 evidence. */
    public static void normalizeOptionalObject(JsonNode value, String field) {
        if (!(value instanceof com.fasterxml.jackson.databind.node.ObjectNode object)) {
            throw new IllegalArgumentException("Invalid original validator metadata");
        }
        if (!object.has(field)) {
            object.putNull(field);
        } else if (!object.path(field).isObject()) {
            throw new IllegalArgumentException("Invalid original optional validator evidence");
        }
    }

    /** Domain-separated canonical quality leaf, never an original media proof leaf. */
    public static String leafSha256(int ordinal, int count, String wire) {
        var digest = Sha256Digests.sha256();
        digest.update((byte) 7);
        digest.update(ByteBuffer.allocate(8).putInt(ordinal).putInt(count).array());
        digest.update(Sha256Digests.sha256().digest(wire.getBytes(StandardCharsets.UTF_8)));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Domain-separated ordered quality commitment branch. */
    public static String combine(String left, String right) {
        if (!Sha256Digests.isSha256Hex(left) || !Sha256Digests.isSha256Hex(right)) {
            throw new IllegalArgumentException("Invalid paged quality commitment branch");
        }
        var digest = Sha256Digests.sha256();
        digest.update((byte) 8);
        digest.update(HexFormat.of().parseHex(left));
        digest.update(HexFormat.of().parseHex(right));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Canonical empty subtree for the independent quality declaration commitment. */
    public static String emptySha256(int level) {
        if (level < 0 || level > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) {
            throw new IllegalArgumentException("Invalid paged quality commitment depth");
        }
        String root = Sha256Digests.sha256Hex(new byte[] {9});
        for (int i = 0; i < level; i++) root = combine(root, root);
        return root;
    }

    private static void requireIdentifier(String value) {
        if (value == null || value.isBlank() || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > 128) {
            throw new IllegalArgumentException("Invalid frozen media quality identifier");
        }
    }
}
