package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.IndexMember;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Joins SDK-assigned physical IDs to originally admitted fragments, without granting write or publication. */
@Internal
public final class LanceSdkScalarIndexRoster {
    static final int MAX_FRAGMENTS = 64;
    private static final long MAX_FRAGMENT_ID = 0xffff_ffffL;
    private static final UUID NIL = new UUID(0, 0);

    private LanceSdkScalarIndexRoster() {}

    /** Exact coverage from the previously accepted source manifest, not from the index producer. */
    public record Fragment(long id, long rows) {
        public Fragment {
            if (id < 0 || id > MAX_FRAGMENT_ID || rows <= 0) {
                throw new IllegalArgumentException("Invalid original BTree fragment scope");
            }
        }
    }

    /** Joined local SDK output from one original fragment; no storage credential or provider version. */
    public record Segment(Fragment fragment, UUID sdkId, List<IndexMember> members) {
        public Segment {
            Objects.requireNonNull(fragment);
            if (sdkId == null || sdkId.equals(NIL)) {
                throw new IllegalArgumentException("SDK BTree segment has no physical identity");
            }
            members = List.copyOf(members).stream().sorted(Comparator.comparing(IndexMember::relativePath))
                    .toList();
            if (members.isEmpty() || members.size() > LanceScalarIndexProposal.MAX_MEMBERS) {
                throw new IllegalArgumentException("SDK BTree segment has no bounded closed members");
            }
            String prefix = "_indices/" + sdkId + "/";
            var unique = new HashSet<String>();
            for (var member : members) {
                var path = member.relativePath();
                if (!path.startsWith(prefix) || path.indexOf('/', prefix.length()) >= 0
                        || !path.endsWith(".lance") || !unique.add(path)) {
                    throw new IllegalArgumentException("BTree member is outside its actual SDK segment");
                }
            }
        }
    }

    public static final class Joined {
        private final List<Segment> segments;
        private final long rows;
        private final long bytes;
        private final String sha256;

        private Joined(List<Segment> segments, long rows, long bytes, String sha256) {
            this.segments = List.copyOf(segments);
            this.rows = rows;
            this.bytes = bytes;
            this.sha256 = sha256;
        }

        public List<Segment> segments() { return segments; }
        public long rows() { return rows; }
        public long bytes() { return bytes; }
        public String sha256() { return sha256; }

        public List<IndexMember> indexMembers() {
            return segments.stream().flatMap(segment -> segment.members().stream())
                    .sorted(Comparator.comparing(IndexMember::relativePath)).toList();
        }
    }

    /** Require an exact bijection under the original aggregate grant, independent of Worker arrival order. */
    public static Joined join(String proposalSha256, UUID logicalIndex, UUID transaction, long expectedRows,
            List<Fragment> original, List<Segment> actual, LanceScalarIndexProposal.Budget grant) {
        if (!Sha256Digests.isSha256Hex(proposalSha256) || logicalIndex == null || transaction == null
                || logicalIndex.equals(NIL) || transaction.equals(NIL) || logicalIndex.equals(transaction)
                || expectedRows <= 0 || original.size() < 2 || original.size() > MAX_FRAGMENTS
                || original.size() != actual.size() || actual.size() > grant.indexMembers()) {
            throw new IllegalArgumentException("SDK BTree roster differs from its original bounded request");
        }
        var remaining = new HashMap<Long, Fragment>();
        for (var fragment : original) {
            if (remaining.putIfAbsent(fragment.id(), fragment) != null) {
                throw new IllegalArgumentException("Original BTree coverage repeats an admitted fragment");
            }
        }
        var ids = new HashSet<UUID>();
        var segments = List.copyOf(actual).stream()
                .sorted(Comparator.comparingLong(segment -> segment.fragment().id())).toList();
        long rows = 0;
        long bytes = 0;
        int files = 0;
        var digest = Sha256Digests.sha256();
        for (var token : List.of("pangrova-sdk-btree-physical-roster-v1", proposalSha256, logicalIndex.toString(),
                transaction.toString(), Integer.toString(segments.size()))) {
            Sha256Digests.updateUtf8Frame(digest, token);
        }
        for (var segment : segments) {
            if (!segment.fragment().equals(remaining.remove(segment.fragment().id()))
                    || !ids.add(segment.sdkId()) || segment.sdkId().equals(logicalIndex)
                    || segment.sdkId().equals(transaction)) {
                throw new IllegalArgumentException("SDK BTree roster repeats or replaces an original identity");
            }
            rows = Math.addExact(rows, segment.fragment().rows());
            for (var token : List.of(Long.toString(segment.fragment().id()), Long.toString(segment.fragment().rows()),
                    segment.sdkId().toString(), Integer.toString(segment.members().size()))) {
                Sha256Digests.updateUtf8Frame(digest, token);
            }
            files = Math.addExact(files, segment.members().size());
            for (var member : segment.members()) {
                bytes = Math.addExact(bytes, member.bytes());
                if (bytes > grant.indexBytes() || files > grant.indexMembers()) {
                    throw new IllegalArgumentException("SDK BTree roster exceeds its shared original output grant");
                }
                for (var token : List.of(member.relativePath(), Long.toString(member.bytes()), member.sha256())) {
                    Sha256Digests.updateUtf8Frame(digest, token);
                }
            }
        }
        if (!remaining.isEmpty() || rows != expectedRows) {
            throw new IllegalArgumentException("SDK BTree roster does not cover every original row");
        }
        return new Joined(segments, rows, bytes, HexFormat.of().formatHex(digest.digest()));
    }
}
