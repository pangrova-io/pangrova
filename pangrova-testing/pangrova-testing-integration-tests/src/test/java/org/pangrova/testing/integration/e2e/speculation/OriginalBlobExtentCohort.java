package org.pangrova.testing.integration.e2e.speculation;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.TreeMap;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Independent, bounded qualification oracle, never used to select production members. The complete
 * observed union must produce the actual accepted sparse commitment at every version. An inherited
 * path with the same bytes but a different receipt, creator, or provider version changes that root.
 */
final class OriginalBlobExtentCohort {
    private static final int DEPTH = 256;
    private static final int MAX_FIXTURE_MEMBERS = 1024;
    private static final byte[][] EMPTY = emptyNodes();
    private final TreeMap<String, Leaf> leaves = new TreeMap<>();
    private byte[] scope;
    private String previousIntent = "";
    private long previousVersion;
    private long totalBytes;

    private record Leaf(byte[] key, byte[] hash) {}

    void include(OriginalBlobStageWitness stage) throws java.io.IOException {
        var root = stage.root();
        assertThat(root.getVersion()).isEqualTo(previousVersion + 1);
        assertThat(stage.captured().parentFingerprint()).isEqualTo(previousIntent);
        var intent = root.getPublicationIntentSha256().toByteArray();
        var actualScope = root.getSourceScopeSha256().toByteArray();
        assertThat(intent).hasSize(32);
        assertThat(actualScope).hasSize(32);
        if (scope == null) scope = actualScope;
        else assertThat(actualScope).isEqualTo(scope);
        var originals = stage.members().stream().collect(java.util.stream.Collectors.toMap(
                LanceReadObjectReceipt::getRelativePath, m -> m));
        for (var member : stage.captured().originalInventory().getMembersList()) {
            int role = member.getRoleValue();
            if (role != 3 && role != 4) continue;
            String path = member.getRelativePath();
            assertThat(role == 3 ? path.startsWith("data/") : path.startsWith("_blobs/")).isTrue();
            var receipt = originals.get(path);
            assertThat(receipt).isNotNull();
            assertThat(receipt.getRevision().getVersionId()).isNotEmpty();
            byte[] pathBytes = path.getBytes(StandardCharsets.UTF_8);
            byte[] key = hash("key", scope, ByteBuffer.allocate(4).putInt(pathBytes.length).array(), pathBytes);
            byte[] leaf = hash("leaf", key, new byte[]{(byte) role}, wide(root.getVersion()), intent,
                    wide(member.getSizeBytes()), Sha256Digests.sha256().digest(receipt.toByteArray()));
            assertThat(leaves.putIfAbsent(HexFormat.of().formatHex(key), new Leaf(key, leaf))).isNull();
            assertThat(leaves.size()).isLessThanOrEqualTo(MAX_FIXTURE_MEMBERS);
            totalBytes = Math.addExact(totalBytes, member.getSizeBytes());
        }
        assertThat(root.getDataObjects()).isEqualTo(leaves.size());
        assertThat(root.getDataBytes()).isEqualTo(totalBytes);
        var sorted = leaves.values().toArray(Leaf[]::new);
        byte[] tree = subtree(sorted, 0, sorted.length, 0);
        assertThat(hash("root", scope, wide(root.getVersion()), intent, wide(leaves.size()), wide(totalBytes), tree))
                .isEqualTo(root.getMemberRootSha256().toByteArray());
        previousVersion = root.getVersion();
        previousIntent = HexFormat.of().formatHex(intent);
    }

    private static byte[] subtree(Leaf[] sorted, int lo, int hi, int depth) {
        if (lo == hi) return EMPTY[depth];
        if (depth == DEPTH) {
            if (hi != lo + 1) throw new AssertionError("Conflicting exact Blob paths");
            return sorted[lo].hash();
        }
        int split = lo;
        while (split < hi && (sorted[split].key()[depth / 8] & (0x80 >>> (depth % 8))) == 0) split++;
        return branch(depth, subtree(sorted, lo, split, depth + 1), subtree(sorted, split, hi, depth + 1));
    }

    private static byte[][] emptyNodes() {
        byte[][] empty = new byte[DEPTH + 1][];
        empty[DEPTH] = hash("empty");
        for (int d = DEPTH - 1; d >= 0; d--) empty[d] = branch(d, empty[d + 1], empty[d + 1]);
        return empty;
    }

    private static byte[] branch(int depth, byte[] left, byte[] right) {
        return hash("node", ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
    }

    private static byte[] wide(long value) { return ByteBuffer.allocate(8).putLong(value).array(); }

    private static byte[] hash(String tag, byte[]... parts) {
        var digest = Sha256Digests.sha256();
        digest.update(("pangrova.lance.managed-blob.member-" + tag + ".candidate.v1").getBytes(StandardCharsets.US_ASCII));
        digest.update((byte) 0);
        for (byte[] part : parts) digest.update(part);
        return digest.digest();
    }
}
