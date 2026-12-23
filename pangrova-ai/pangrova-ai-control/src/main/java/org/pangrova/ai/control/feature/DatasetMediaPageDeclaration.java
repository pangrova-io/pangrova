package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

import static org.pangrova.ai.control.feature.DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;

/** Immutable ordered page declarations for the original Dataset version, not a storage capability. */
@Internal
public final class DatasetMediaPageDeclaration {
    public static final String FORMAT = "dataset-media-declarations-v2";
    public static final int MAX_MEMBERS = 100_000_000;
    public static final int MAX_PROOF_DEPTH = 24;

    private DatasetMediaPageDeclaration() {}

    public record Header(String format, int memberCount, String rootSha256) {
        public Header {
            if (!FORMAT.equals(format) || memberCount < 1 || memberCount > MAX_MEMBERS) {
                throw new IllegalArgumentException("Invalid paged Dataset media declaration header");
            }
            Sha256Digests.requireSha256(rootSha256, "paged Dataset declaration root");
        }

        /** Exact immutable page cardinality; each non-terminal page has the original fixed width. */
        public int pageCount() {
            return (memberCount + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS;
        }

        /** Small bounded proof depth even for the largest admitted declaration. */
        public int depth() {
            return Integer.SIZE - Integer.numberOfLeadingZeros(pageCount() - 1);
        }

        /** The last page may contain fewer than the original fixed number of members. */
        public int membersAt(int ordinal) {
            if (ordinal < 0 || ordinal >= pageCount()) {
                throw new IllegalArgumentException("Declaration page outside its immutable root");
            }
            return Math.min(MAX_PAGE_MEMBERS, memberCount - ordinal * MAX_PAGE_MEMBERS);
        }
    }

    /** Owner-only durable progress, never a media read capability or proof of unverified bytes. */
    public record Progress(Header header, int declaredPages, int verifiedPages, String state,
            long authorityGeneration, int authorityCheckedPages, int qualityProofPages, boolean qualityRequired,
            int qualityScannedMembers, DerivedProgress derivedAuthority) {
        public Progress(Header header, int declaredPages, int verifiedPages, String state, long authorityGeneration,
                int authorityCheckedPages, int qualityProofPages, boolean qualityRequired, int qualityScannedMembers) {
            this(header, declaredPages, verifiedPages, state, authorityGeneration, authorityCheckedPages,
                    qualityProofPages, qualityRequired, qualityScannedMembers, new DerivedProgress(0, 0, 0, 0, 0));
        }

        public Progress {
            if (header == null || declaredPages < 0 || declaredPages > header.pageCount()
                    || verifiedPages < 0 || verifiedPages > declaredPages
                    || !validAuthorityProgress(authorityGeneration, authorityCheckedPages, verifiedPages)
                    || qualityScannedMembers < 0 || qualityScannedMembers > header.memberCount()
                    || (!qualityRequired && qualityScannedMembers != 0)
                    || (qualityRequired && "PUBLISHED".equals(state) && qualityScannedMembers != header.memberCount())
                    || !validQualityProgress(qualityRequired, qualityProofPages, verifiedPages, state)
                    || derivedAuthority == null
                    || !List.of("DEFINED", "PUBLISHING", "PUBLISHED").contains(state)
                    || ("PUBLISHED".equals(state) && verifiedPages != header.pageCount())) {
                throw new IllegalArgumentException("Invalid original Dataset declaration progress");
            }
        }
    }

    /** Bounded original derived source authorization progress; not a read grant. */
    public record DerivedProgress(long generation, int inputPages, int predecessorPages,
            int inputCheckedPages, int predecessorCheckedPages) {
        public DerivedProgress {
            int limit = (MAX_MEMBERS + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS;
            if (generation < 0 || inputPages < 0 || inputPages > limit || predecessorPages < 0
                    || predecessorPages > limit || inputCheckedPages < 0 || inputCheckedPages > inputPages
                    || predecessorCheckedPages < 0 || predecessorCheckedPages > predecessorPages
                    || (inputCheckedPages < inputPages && predecessorCheckedPages != 0)
                    || (generation == 0 && (inputCheckedPages != 0 || predecessorCheckedPages != 0))) {
                throw new IllegalArgumentException("Invalid original derived source authority progress");
            }
        }
    }

    private static boolean validAuthorityProgress(long generation, int checked, int proved) {
        return generation >= 0 && checked >= 0 && checked <= proved
                && (generation != 0 || checked == 0);
    }

    private static boolean validQualityProgress(boolean required, int qualityPages, int proved, String state) {
        return qualityPages >= 0 && qualityPages <= proved && (required || qualityPages == 0)
                && (!required || !"PUBLISHED".equals(state) || qualityPages == proved);
    }

    /** Exact current original-owner authorization check, not a provider proof or public read capability. */
    public record AuthorityCheck(long revision, String subjectSha256, long generation,
            int checkedPages, int provedPages) {
        public AuthorityCheck {
            if (revision <= 0 || generation <= 0 || checkedPages < 0 || checkedPages > provedPages
                    || provedPages > (MAX_MEMBERS + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid original paged media authority check");
            }
            Sha256Digests.requireSha256(subjectSha256, "paged media authority subject");
        }
    }

    /** The submitted immutable page, normalized exactly as its historical inline declaration. */
    public record Page(int ordinal, DatasetExternalMediaManifest.Declaration declaration, List<String> siblings,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            DatasetPagedMediaQualityDeclaration.Page quality) {
        public Page(int ordinal, DatasetExternalMediaManifest.Declaration declaration, List<String> siblings) {
            this(ordinal, declaration, siblings, null);
        }

        public Page {
            if (ordinal < 0 || declaration == null || declaration.members().size() > MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid bounded Dataset declaration page");
            }
            siblings = List.copyOf(siblings);
            if (siblings.size() > MAX_PROOF_DEPTH
                    || siblings.stream().anyMatch(digest -> !Sha256Digests.isSha256Hex(digest))) {
                throw new IllegalArgumentException("Invalid Dataset declaration membership path");
            }
        }

        /** The same strict canonical JSON bytes are persisted alongside the validated original declaration page. */
        public String canonicalWire() {
            var tree = CanonicalJsonMapper.readValueUnchecked(
                    CanonicalJsonMapper.writeValueAsStringUnchecked(declaration), JsonNode.class);
            return CanonicalJsonMapper.writeValueAsStringUnchecked(DatasetDefinitionJson.canonicalize(tree));
        }

        /** Verify the commitment before authorizing or persisting a bounded page. */
        public String require(Header header) {
            if (declaration.members().size() != header.membersAt(ordinal)
                    || siblings.size() != header.depth()) {
                throw new IllegalArgumentException("Dataset declaration page differs from its immutable shape");
            }
            var leaf = leafSha256(ordinal, declaration.members().size(), canonicalWire());
            String current = leaf;
            for (int level = 0; level < siblings.size(); level++) {
                String sibling = siblings.get(level);
                int position = ordinal >>> level;
                if (((position ^ 1) << level) >= header.pageCount()
                        && !Sha256Digests.equalSha256(sibling, emptySha256(level))) {
                    throw new IllegalArgumentException("Dataset declaration commitment has noncanonical padding");
                }
                current = (position & 1) == 0 ? combine(current, sibling) : combine(sibling, current);
            }
            if (!Sha256Digests.equalSha256(current, header.rootSha256())) {
                throw new IllegalArgumentException("Dataset declaration page does not belong to its immutable root");
            }
            return leaf;
        }
    }

    /** Distinct from a legacy external-media declaration containing an inline members array. */
    public static boolean isPaged(JsonNode node) {
        return node != null && node.isObject() && node.has("format");
    }

    /** Decode an exact immutable header; unknown fields are not a second declaration format. */
    public static Header readHeader(JsonNode node) {
        if (!isPaged(node)) throw new IllegalArgumentException("Original paged declaration header is required");
        return CanonicalJsonMapper.readExactValueUnchecked(node.toString(), Header.class);
    }

    /** Canonical leaf: one discriminator byte, two big-endian int32 fields and the SHA-256 of the page bytes. */
    public static String leafSha256(int ordinal, int count, String canonicalWire) {
        var digest = Sha256Digests.sha256();
        digest.update((byte) 0);
        digest.update(ByteBuffer.allocate(2 * Integer.BYTES).putInt(ordinal).putInt(count).array());
        digest.update(Sha256Digests.sha256().digest(canonicalWire.getBytes(StandardCharsets.UTF_8)));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Canonical branch: one discriminator byte followed by left and right raw 32-byte hashes. */
    public static String combine(String left, String right) {
        Sha256Digests.requireSha256(left, "left declaration page commitment");
        Sha256Digests.requireSha256(right, "right declaration page commitment");
        var digest = Sha256Digests.sha256();
        digest.update((byte) 1);
        digest.update(HexFormat.of().parseHex(left));
        digest.update(HexFormat.of().parseHex(right));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Padding uses a domain-separated empty leaf and recursively identical children. */
    public static String emptySha256(int level) {
        if (level < 0 || level > MAX_PROOF_DEPTH) throw new IllegalArgumentException("Invalid declaration tree level");
        String hash = HexFormat.of().formatHex(Sha256Digests.sha256().digest(new byte[]{2}));
        for (int i = 0; i < level; i++) hash = combine(hash, hash);
        return hash;
    }
}
