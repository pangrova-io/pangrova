package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.access.StageObjectRetention;

import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;

/** Exact slice content derived only from original retained Worker byte evidence. */
final class DatasetMediaSliceDigests {
    private final String rootSha256;
    private final Map<String, String> digests;

    private DatasetMediaSliceDigests(String rootSha256, Map<String, String> digests) {
        this.rootSha256 = rootSha256;
        this.digests = Map.copyOf(digests);
    }

    static DatasetMediaSliceDigests verify(DatasetExternalMediaManifest root,
            BiFunction<DatasetExternalMediaManifest.Member, StageObjectRetention.Window,
                    StageObjectRetention.JoinedWindow> read) {
        Objects.requireNonNull(read);
        // Whole members already have the original content identity. Budget only
        // newly required partial intervals, never scan the whole surrounding object.
        long budget = DatasetExternalMediaManifest.MAX_TOTAL_PROOF_BYTES;
        for (var member : root.members()) {
            if (member.length() <= 0) {
                throw new IllegalArgumentException("Empty media cannot qualify an exact content digest");
            }
            if (!whole(member)) {
                if (member.length() > budget) {
                    throw new IllegalArgumentException("Exact media slice digest exceeds the publication proof budget");
                }
                budget -= member.length();
            }
        }
        var values = new HashMap<String, String>();
        for (var member : root.members()) {
            if (whole(member)) {
                values.put(member.memberId(), member.objectSha256());
                continue;
            }
            var challenge = new StageObjectRetention.Challenge(member.object(), member.objectSha256(),
                    root.retainThrough().toEpochMilli());
            var digest = Sha256Digests.sha256();
            long offset = member.offset();
            long remaining = member.length();
            while (remaining > 0) {
                int length = (int) Math.min(remaining, StageObjectRetention.Window.MAX_BYTES);
                var window = new StageObjectRetention.Window(offset, length);
                var observed = read.apply(member, window).require(challenge, window);
                digest.update(observed.bytes());
                offset += length;
                remaining -= length;
            }
            values.put(member.memberId(), HexFormat.of().formatHex(digest.digest()));
        }
        return new DatasetMediaSliceDigests(root.sha256(), values);
    }

    String sha256(DatasetExternalMediaManifest root) {
        requireRoot(root);
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "dataset-media-slice-digests-v1");
        Sha256Digests.updateUtf8Frame(digest, rootSha256);
        for (var member : root.members()) {
            Sha256Digests.updateUtf8Frame(digest, member.memberId());
            Sha256Digests.updateUtf8Frame(digest, digests.get(member.memberId()));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Independently observed exact selected bytes; never caller-supplied digests or a different page roster. */
    Map<String, String> verifiedRoster(DatasetExternalMediaManifest root) {
        requireRoot(root);
        return Map.copyOf(digests);
    }

    void requireReportedDigests(DatasetExternalMediaManifest root, Map<String, String> reported) {
        requireRoot(root);
        if (!digests.keySet().equals(reported.keySet())) {
            throw new IllegalArgumentException("External validator digest roster differs from the retained media root");
        }
        for (var entry : digests.entrySet()) {
            if (!Sha256Digests.equalSha256(entry.getValue(), reported.get(entry.getKey()))) {
                throw new IllegalArgumentException(
                        "External validator digest differs from verified retained slice bytes");
            }
        }
    }

    void requireSimilarityBinding(DatasetExternalMediaManifest root,
            org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence review) {
        requireRoot(root);
        review.requireSourceBinding();
        if (!Sha256Digests.equalSha256(review.sourceBindingSha256(), review.sourceFingerprint(digests))) {
            throw new IllegalArgumentException(
                    "External similarity evidence differs from verified retained slice bytes");
        }
    }

    void requireDistinct(DatasetExternalMediaManifest root) {
        requireRoot(root);
        var seen = new HashSet<String>();
        for (var member : root.members()) {
            String digest = digests.get(member.memberId());
            if (!Sha256Digests.isSha256Hex(digest) || !seen.add(digest)) {
                throw new IllegalArgumentException("Frozen media quality blocked publication: DUPLICATE_SLICE_CONTENT");
            }
        }
    }

    private void requireRoot(DatasetExternalMediaManifest root) {
        if (!Sha256Digests.equalSha256(rootSha256, root.sha256()) || digests.size() != root.members().size()) {
            throw new IllegalArgumentException("Exact slice digests differ from their original retained media root");
        }
    }

    private static boolean whole(DatasetExternalMediaManifest.Member member) {
        return member.offset() == 0 && member.length() == member.object().sizeBytes();
    }
}
