package org.pangrova.ai.control.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;

/** Separate committed proof tree for the original ordered Dataset declaration; old v1 roots are unchanged. */
@Internal
public final class DatasetMediaPagedProof {
    public static final String FORMAT = "dataset-proof-external-s3-v2";
    private static final byte LEAF_DOMAIN = 3;
    private static final byte BRANCH_DOMAIN = 4;
    private static final byte EMPTY_DOMAIN = 5;
    private static final byte ROOT_DOMAIN = 6;

    private DatasetMediaPagedProof() {}

    /** Binds the independently verified original page bytes and its exact ordinal. */
    public static String leaf(int ordinal, String proofPageSha256) {
        Sha256Digests.requireSha256(proofPageSha256, "verified media page digest");
        var digest = Sha256Digests.sha256();
        digest.update(LEAF_DOMAIN);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(ordinal).array());
        digest.update(HexFormat.of().parseHex(proofPageSha256));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Domain-separated ordered proof tree branch. */
    public static String combine(String left, String right) {
        Sha256Digests.requireSha256(left, "left media proof node");
        Sha256Digests.requireSha256(right, "right media proof node");
        var digest = Sha256Digests.sha256();
        digest.update(BRANCH_DOMAIN);
        digest.update(HexFormat.of().parseHex(left));
        digest.update(HexFormat.of().parseHex(right));
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Canonical padding never creates a real media member. */
    public static String empty(int level) {
        if (level < 0 || level > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) {
            throw new IllegalArgumentException("Invalid media proof tree level");
        }
        String hash = HexFormat.of().formatHex(Sha256Digests.sha256().digest(new byte[]{EMPTY_DOMAIN}));
        for (int i = 0; i < level; i++) hash = combine(hash, hash);
        return hash;
    }

    /** Visible proof root binds the original immutable definition, retention horizon, cardinality and page tree. */
    public static String root(String definitionSha256, Instant retainThrough, int memberCount, String treeSha256) {
        Sha256Digests.requireSha256(definitionSha256, "original media definition");
        Sha256Digests.requireSha256(treeSha256, "original media proof tree");
        if (memberCount < 1 || memberCount > DatasetMediaPageDeclaration.MAX_MEMBERS) {
            throw new IllegalArgumentException("Invalid original paged media proof count");
        }
        var digest = Sha256Digests.sha256();
        digest.update(ROOT_DOMAIN);
        Sha256Digests.updateUtf8Frame(digest, definitionSha256);
        Sha256Digests.updateUtf8Frame(digest, retainThrough.toString());
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(memberCount));
        Sha256Digests.updateUtf8Frame(digest, treeSha256);
        return HexFormat.of().formatHex(digest.digest());
    }
}
