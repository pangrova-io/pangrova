package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Scope;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Independent Java qualification of the test-only Rust member proof; no provider grants. */
class LanceBlobMemberRootProofTest {
    private static final int DEPTH = 256;
    private static final String DOMAIN = "pangrova.lance.managed-blob.";
    private static final String CONTENT = "actual source payload fixture";
    private static final String PATH = "data/part-a.lance";
    private static final String ABSENT = "data/part-b.lance";
    private static final byte[] INTENT = sha(utf8("synthetic accepted intent"));

    @Test
    void canonicalOriginalReceiptsBindProviderAndVersionToMemberProof() {
        verifyProvider(StorageType.S3,
                "5938c592bf6ea8378b93370baefd57d5d728ab4c3ecf189746c1ff94020f096e",
                "f18f838980e02392120c3c2c5b98f1a252541774ba8f503caa85b0411e732ea5",
                "00010000f244c9f48e9baf6384376292b15b04a1d67ac24b37801e54d3482bc81f58997f");
        verifyProvider(StorageType.OSS,
                "6c29760934d77bfea9b3f3ef5177f92d942d0bdd5b8d0a12319680d28dbb0d55",
                "b325fc628e7ec6fde639401ad53ca9917bcd061b65d69981999d6e5596860612",
                "0001000082e3bf9591b30b5f82fa12e02461bd6dbd388d547cf0df093f732374f12f221c");
    }

    private static void verifyProvider(StorageType provider, String receiptGolden, String rootGolden,
            String absentGolden) {
        String name = provider.name().toLowerCase(Locale.ROOT);
        String dataset = name + "://bucket/db/t";
        String providerScope = Sha256Digests.sha256Hex("synthetic original " + name + " scope");
        byte[] source = sha(utf8("synthetic accepted " + name + " root"));
        var receipt = receipt(provider, providerScope, dataset, "v-01", CONTENT);
        byte[] encoded = NativeDatasetReadReceiptCodec.encodeObject(dataset, receipt).toByteArray();
        assertThat(sha(encoded)).isEqualTo(hex(receiptGolden));
        assertThat(NativeDatasetReadReceiptCodec.decodeObject(dataset,
                NativeDatasetReadReceiptCodec.encodeObject(dataset, receipt))).isEqualTo(receipt);
        byte[] key = key(source, PATH);
        byte[] leaf = leaf(key, sha(encoded));
        byte[] root = hex(rootGolden);
        assertThat(root(source, reconstruct(key, leaf, new byte[]{0, 0}))).isEqualTo(root);
        byte[] absence = hex(absentGolden);
        assertThat(root(source, reconstruct(key(source, ABSENT), empty()[DEPTH], absence))).isEqualTo(root);
        var next = receipt(provider, providerScope, dataset, "v-02", CONTENT);
        var changed = receipt(provider, providerScope, dataset, "v-01", "other source payload fixture");
        for (var wrong : new ExactReceipt[]{next, changed}) {
            byte[] wire = NativeDatasetReadReceiptCodec.encodeObject(dataset, wrong).toByteArray();
            assertThat(root(source, reconstruct(key, leaf(key, sha(wire)), new byte[]{0, 0})))
                    .isNotEqualTo(root);
        }
        assertThat(root(source, reconstruct(key, empty()[DEPTH], new byte[]{0, 0}))).isNotEqualTo(root);
        assertThat(root(sha(utf8("foreign accepted root")), reconstruct(key, leaf, new byte[]{0, 0})))
                .isNotEqualTo(root);
        assertThatThrownBy(() -> reconstruct(key, leaf, Arrays.copyOf(absence, absence.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] repeated = ByteBuffer.allocate(70).putShort((short) 2)
                .put(absence, 2, 34).put(absence, 2, 34).array();
        assertThatThrownBy(() -> reconstruct(key, leaf, repeated)).isInstanceOf(IllegalArgumentException.class);
        byte[] redundant = ByteBuffer.allocate(36).putShort((short) 1).putShort((short) 0)
                .put(empty()[1]).array();
        assertThatThrownBy(() -> reconstruct(key, leaf, redundant)).isInstanceOf(IllegalArgumentException.class);
        StorageType other = provider == StorageType.S3 ? StorageType.OSS : StorageType.S3;
        var foreign = new ExactReceipt(receipt.uri(), new ExactObjectRevision(other, providerScope,
                "db/t/" + PATH, "v-01", 100), receipt.sha256());
        assertThatThrownBy(() -> foreign.toMembershipReceipt(new Scope(providerScope, dataset)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ExactReceipt receipt(StorageType provider, String scope, String dataset, String version,
            String content) {
        var value = new ExactReceipt(dataset + "/" + PATH,
                new ExactObjectRevision(provider, scope, "db/t/" + PATH, version, 100),
                Sha256Digests.sha256Hex(content));
        value.toMembershipReceipt(new Scope(scope, dataset));
        return value;
    }

    private static byte[] key(byte[] scope, String path) {
        return sha(domain("member-key"), scope, integer(path.length()), utf8(path));
    }

    private static byte[] leaf(byte[] key, byte[] receipt) {
        return sha(domain("member-leaf"), key, new byte[]{3}, number(1), INTENT, number(100), receipt);
    }

    private static byte[] root(byte[] scope, byte[] subtree) {
        return sha(domain("member-root"), scope, number(1), INTENT, number(1), number(100), subtree);
    }

    private static byte[] reconstruct(byte[] key, byte[] leaf, byte[] proof) {
        if (proof.length < 2 || proof.length > 2 + 34 * DEPTH) {
            throw new IllegalArgumentException("Invalid proof length");
        }
        var wire = ByteBuffer.wrap(proof);
        int count = Short.toUnsignedInt(wire.getShort());
        if (proof.length != 2 + 34 * count) {
            throw new IllegalArgumentException("Invalid proof extent");
        }
        byte[][] empty = empty();
        byte[][] siblings = new byte[DEPTH][];
        int previous = -1;
        for (int i = 0; i < count; i++) {
            int depth = Short.toUnsignedInt(wire.getShort());
            byte[] sibling = new byte[32];
            wire.get(sibling);
            if (depth >= DEPTH || depth <= previous || Arrays.equals(sibling, empty[depth + 1])) {
                throw new IllegalArgumentException("Noncanonical proof");
            }
            siblings[depth] = sibling;
            previous = depth;
        }
        byte[] node = leaf;
        for (int depth = DEPTH - 1; depth >= 0; depth--) {
            byte[] sibling = siblings[depth] == null ? empty[depth + 1] : siblings[depth];
            boolean right = (key[depth / 8] & (128 >>> (depth % 8))) != 0;
            node = right ? branch(depth, sibling, node) : branch(depth, node, sibling);
        }
        return node;
    }

    private static byte[][] empty() {
        byte[][] values = new byte[DEPTH + 1][];
        values[DEPTH] = sha(domain("member-empty"));
        for (int depth = DEPTH - 1; depth >= 0; depth--) {
            values[depth] = branch(depth, values[depth + 1], values[depth + 1]);
        }
        return values;
    }

    private static byte[] branch(int depth, byte[] left, byte[] right) {
        return sha(domain("member-node"), ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
    }

    private static byte[] domain(String value) {
        return utf8(DOMAIN + value + ".candidate.v1\0");
    }

    private static byte[] number(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    private static byte[] integer(int value) {
        return ByteBuffer.allocate(4).putInt(value).array();
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hex(String value) {
        return HexFormat.of().parseHex(value);
    }

    private static byte[] sha(byte[]... parts) {
        var digest = Sha256Digests.sha256();
        for (byte[] part : parts) {
            digest.update(part);
        }
        return digest.digest();
    }
}
