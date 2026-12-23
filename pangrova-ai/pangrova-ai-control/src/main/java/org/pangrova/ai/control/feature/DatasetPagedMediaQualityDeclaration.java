package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.text.Utf8Order;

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

    private DatasetPagedMediaQualityDeclaration() {}

    public record Header(String format, String revision, List<String> allowedUses, Map<String, Integer> minimumCounts,
            int memberCount, String rootSha256) {
        public Header {
            requireIdentifier(revision);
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

    public record Assignment(String memberId, String groupId, String split) {
        public Assignment {
            requireIdentifier(memberId);
            requireIdentifier(groupId);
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

    public static boolean isPaged(JsonNode node) {
        return node != null && node.isObject() && FORMAT.equals(node.path("format").asText());
    }

    /** Decode an exact original quality header and bind the complete media cardinality. */
    public static Header readHeader(JsonNode node, DatasetMediaPageDeclaration.Header media) {
        if (!isPaged(node)) throw new IllegalArgumentException("Original paged quality header is required");
        var header = CanonicalJsonMapper.readExactValueUnchecked(node.toString(), Header.class);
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
        return CanonicalJsonMapper.readExactValueUnchecked(node.toString(), Page.class);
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
