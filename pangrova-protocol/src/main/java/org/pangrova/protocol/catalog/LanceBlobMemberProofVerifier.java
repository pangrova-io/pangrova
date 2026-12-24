package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;

/** Exact original sparse member commitment. No provider credentials, retention or admission decision. */
public final class LanceBlobMemberProofVerifier {
    private static final int DEPTH = 256;
    private static final int HASH_BYTES = 32;
    private static final int ENTRY_BYTES = 2 + HASH_BYTES;
    private static final int MAX_OBJECT_BYTES = 64 * 1024 * 1024;
    private static final int MAX_PATH = 1024;
    private static final int DATA = 3;
    private static final int MEDIA = 4;
    private static final byte[] KEY = domain("member-key");
    private static final byte[] LEAF = domain("member-leaf");
    private static final byte[] EMPTY = domain("member-empty");
    private static final byte[] NODE = domain("member-node");
    private static final byte[] ROOT = domain("member-root");
    private static final byte[][] EMPTIES = empties();

    private LanceBlobMemberProofVerifier() {}

    /** Immutable original sparse proof; semantic lookup fields are available without exposing wire ownership. */
    public static final class MemberProof {
        private final LanceBlobMemberProof wire;

        private MemberProof(LanceBlobMemberProof wire) {
            this.wire = Objects.requireNonNull(wire);
        }

        public static MemberProof fromWire(LanceBlobMemberProof wire) {
            return new MemberProof(wire);
        }

        public static java.util.List<MemberProof> fromWireList(java.util.List<LanceBlobMemberProof> supplied) {
            return supplied.stream().map(MemberProof::fromWire).toList();
        }

        public String relativePath() { return wire.getRelativePath(); }
        public long createdVersion() { return wire.getCreatedVersion(); }
        public String createdIntentSha256() {
            return HexFormat.of().formatHex(wire.getCreatedIntentSha256().toByteArray());
        }

        /** The only two eligible original retained creator roles. */
        public String role() {
            return switch (wire.getRole()) {
                case DATA -> "DATA";
                case MEDIA -> "MEDIA";
                default -> throw invalid();
            };
        }

        public void requireShape(AcceptedSourceSnapshot reference) {
            LanceBlobMemberProofVerifier.requireShape(reference, wire);
        }

        /** Return the same exact original creator receipt only after the canonical sparse proof verifies. */
        public ExactReceipt verifyExact(AcceptedSourceSnapshot reference, AcceptedSourceClosure.ExtentPack extent,
                ExactReceipt receipt) {
            LanceBlobMemberProofVerifier.requireExact(reference, extent.root(), wire, receipt);
            return receipt;
        }

        LanceBlobMemberProof wire() { return wire; }

        @Override public boolean equals(Object other) {
            return other instanceof MemberProof that && wire.equals(that.wire);
        }

        @Override public int hashCode() { return wire.hashCode(); }
    }

    /** Validate the exact original proof before any caller performs its bounded catalog lookup. */
    static void requireShape(AcceptedSourceSnapshot reference, LanceBlobMemberProof proof) {
        Objects.requireNonNull(reference);
        Objects.requireNonNull(proof);
        String path = proof.getRelativePath();
        if (!proof.getUnknownFields().asMap().isEmpty() || !validPath(path, proof.getRole())
                || proof.getCreatedVersion() <= 0 || proof.getCreatedVersion() > reference.version()
                || proof.getCreatedIntentSha256().size() != HASH_BYTES
                || (proof.getCreatedVersion() == reference.version()
                        && !HexFormat.of().formatHex(proof.getCreatedIntentSha256().toByteArray())
                                .equals(reference.membershipId()))) {
            throw invalid();
        }
        decode(proof.getSparseProof().toByteArray());
    }

    /**
     * Rebuild the exact original root from the catalog's canonical receipt and a bounded sparse proof.
     * The caller must separately retain the accepted publication and bind the receipt to its original creator.
     */
    static LanceReadObjectReceipt requireExact(AcceptedSourceSnapshot reference, LanceBlobExtentRoot root,
            LanceBlobMemberProof proof, ExactReceipt receipt) {
        LanceBlobExtentProfile.requireRoot(root, reference);
        requireShape(reference, proof);
        var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
        var exact = receipt.toMembershipReceipt(scope);
        long bytes = exact.bytes();
        if (!exact.uri().equals(reference.datasetUri() + "/" + proof.getRelativePath())
                || bytes <= 0 || bytes > MAX_OBJECT_BYTES) {
            throw invalid();
        }
        // The original producer hashes the canonical protobuf receipt, including immutable provider version.
        var encoded = NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), receipt);
        byte[] commitment = commitment(root.getSourceScopeSha256().toByteArray(), root.getVersion(),
                root.getPublicationIntentSha256().toByteArray(), root.getDataObjects(), root.getDataBytes(),
                proof, bytes, encoded);
        if (!MessageDigest.isEqual(commitment, root.getMemberRootSha256().toByteArray())) throw invalid();
        return encoded;
    }

    // The exact Rust member-root framing, also exercised by its fixed cross-language fixture.
    static byte[] commitment(byte[] stableScope, long version, byte[] intent, long count, long totalBytes,
            LanceBlobMemberProof proof, long bytes, LanceReadObjectReceipt encoded) {
        byte[] path = proof.getRelativePath().getBytes(StandardCharsets.UTF_8);
        byte[] key = hash(KEY, stableScope, integer(path.length), path);
        byte[] leaf = hash(LEAF, key, new byte[]{(byte) proof.getRole()}, number(proof.getCreatedVersion()),
                proof.getCreatedIntentSha256().toByteArray(), number(bytes), hash(encoded.toByteArray()));
        byte[] tree = reconstruct(key, leaf, decode(proof.getSparseProof().toByteArray()));
        return hash(ROOT, stableScope, number(version), intent, number(count), number(totalBytes), tree);
    }

    private static boolean validPath(String path, int role) {
        if (path.isEmpty() || path.length() > MAX_PATH
                || (role == DATA ? !path.startsWith("data/") : role != MEDIA || !path.startsWith("_blobs/"))) {
            return false;
        }
        for (int i = 0; i < path.length(); i++) {
            char ch = path.charAt(i);
            if (!validPathCharacter(ch)) return false;
        }
        for (String part : path.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals("..")) return false;
        }
        return true;
    }

    private static boolean validPathCharacter(char ch) {
        return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9'
                || "/._-".indexOf(ch) >= 0;
    }

    private static byte[][] decode(byte[] proof) {
        if (proof.length < 2 || proof.length > 2 + ENTRY_BYTES * DEPTH) throw invalid();
        var input = ByteBuffer.wrap(proof);
        int count = Short.toUnsignedInt(input.getShort());
        if (count > DEPTH || input.remaining() != count * ENTRY_BYTES) throw invalid();
        var siblings = new byte[DEPTH][];
        int previous = -1;
        for (int i = 0; i < count; i++) {
            int depth = Short.toUnsignedInt(input.getShort());
            byte[] sibling = new byte[HASH_BYTES];
            input.get(sibling);
            if (depth >= DEPTH || depth <= previous || MessageDigest.isEqual(sibling, EMPTIES[depth + 1])) {
                throw invalid();
            }
            siblings[depth] = sibling;
            previous = depth;
        }
        return siblings;
    }

    private static byte[] reconstruct(byte[] key, byte[] leaf, byte[][] siblings) {
        byte[] node = leaf;
        for (int depth = DEPTH - 1; depth >= 0; depth--) {
            byte[] sibling = siblings[depth] == null ? EMPTIES[depth + 1] : siblings[depth];
            boolean right = (key[depth / 8] & (0x80 >>> (depth % 8))) != 0;
            node = right ? branch(depth, sibling, node) : branch(depth, node, sibling);
        }
        return node;
    }

    private static byte[][] empties() {
        byte[][] empty = new byte[DEPTH + 1][];
        empty[DEPTH] = hash(EMPTY);
        for (int depth = DEPTH - 1; depth >= 0; depth--) {
            empty[depth] = branch(depth, empty[depth + 1], empty[depth + 1]);
        }
        return empty;
    }

    private static byte[] branch(int depth, byte[] left, byte[] right) {
        return hash(NODE, ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
    }

    private static byte[] domain(String name) {
        return ("pangrova.lance.managed-blob." + name + ".candidate.v1\0").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hash(byte[]... parts) {
        var digest = Sha256Digests.sha256();
        for (byte[] part : parts) digest.update(part);
        return digest.digest();
    }

    private static byte[] integer(int value) {
        return ByteBuffer.allocate(4).putInt(value).array();
    }

    private static byte[] number(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Original Blob member proof differs from its accepted extent root");
    }
}
