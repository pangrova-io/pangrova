package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;

import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fixed Rust receipt golden plus ordinary typed accepted member proofs; no provider IO. */
class LanceBlobMemberProofVerifierTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final String PATH = "data/part-a.lance";

    @Test
    void matchesOriginalRustCanonicalReceiptAndRootForBothProviders() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            String name = provider.name().toLowerCase(Locale.ROOT);
            String uri = name + "://bucket/db/t";
            var receipt = fixtureReceipt(provider, uri);
            var wire = NativeDatasetReadReceiptCodec.encodeObject(uri, receipt);
            String expectedReceipt = provider == StorageType.S3
                    ? "5938c592bf6ea8378b93370baefd57d5d728ab4c3ecf189746c1ff94020f096e"
                    : "6c29760934d77bfea9b3f3ef5177f92d942d0bdd5b8d0a12319680d28dbb0d55";
            String expectedRoot = provider == StorageType.S3
                    ? "f18f838980e02392120c3c2c5b98f1a252541774ba8f503caa85b0411e732ea5"
                    : "b325fc628e7ec6fde639401ad53ca9917bcd061b65d69981999d6e5596860612";
            assertThat(Sha256Digests.sha256Hex(wire.toByteArray())).isEqualTo(expectedReceipt);
            var intent = digest("synthetic accepted intent");
            var proof = proof(intent, 1);
            var value = LanceBlobMemberProofVerifier.commitment(digest("synthetic accepted " + name + " root").toByteArray(),
                    1, intent.toByteArray(), 1, 100, proof, 100, wire);
            assertThat(HEX.formatHex(value)).isEqualTo(expectedRoot);
        }
    }

    @Test
    void typedAcceptedMemberBindsActualReceiptAndCanonicalSparseShape() {
        var provider = StorageType.S3;
        String uri = "s3://bucket/db/t";
        var receipt = fixtureReceipt(provider, uri);
        var intent = digest("successor");
        var ref = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, uri, 2, "_pangrova/prepared/" + HEX.formatHex(intent.toByteArray()) + ".manifest",
                digest("manifest").toByteArray(), digest("schema").toByteArray(), 10, "V2",
                HEX.formatHex(intent.toByteArray()), 3, receipt.revision().scopeSha256());
        var prior = digest("creating original");
        var proof = proof(prior, 1);
        var stable = LanceBlobExtentProfile.sourceScope(ref);
        var wire = NativeDatasetReadReceiptCodec.encodeObject(uri, receipt);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(3)
                .setSourceScopeSha256(ByteString.copyFrom(stable)).setPublicationIntentSha256(intent)
                .setDataObjects(1).setDataBytes(100).setBlobFieldId(0).setRowRootSha256(digest("row"))
                .setMemberRootSha256(ByteString.copyFrom(LanceBlobMemberProofVerifier.commitment(stable, 2,
                        intent.toByteArray(), 1, 100, proof, 100, wire)))
                .setPackIndexSha256(digest("index")).setPackIndexBytes(12).setPackBytes(100)
                .setPackSha256(digest("pack")).build();
        assertThat(LanceBlobMemberProofVerifier.requireExact(ref, root, proof, receipt)).isEqualTo(wire);
        var changed = new ExactReceipt(receipt.uri(), new ExactObjectRevision(provider, receipt.revision().scopeSha256(),
                receipt.revision().objectKey(), "v-02", receipt.revision().sizeBytes()), receipt.sha256());
        assertThatThrownBy(() -> LanceBlobMemberProofVerifier.requireExact(ref, root, proof, changed))
                .isInstanceOf(IllegalArgumentException.class);
        for (var other : List.of(proof.toBuilder().setCreatedIntentSha256(digest("other")).build(),
                proof.toBuilder().setCreatedVersion(2).build(),
                proof.toBuilder().setRole(4).build(),
                proof.toBuilder().setSparseProof(ByteString.copyFrom(new byte[]{0, 1})).build())) {
            assertThatThrownBy(() -> LanceBlobMemberProofVerifier.requireExact(ref, root, other, receipt))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> LanceBlobMemberProofVerifier.requireExact(ref,
                root.toBuilder().setDataBytes(101).build(), proof, receipt)).isInstanceOf(IllegalArgumentException.class);
    }

    private static ExactReceipt fixtureReceipt(StorageType provider, String uri) {
        String name = provider.name().toLowerCase(Locale.ROOT);
        String scope = Sha256Digests.sha256Hex("synthetic original " + name + " scope");
        return new ExactReceipt(uri + "/" + PATH, new ExactObjectRevision(provider, scope, "db/t/" + PATH,
                "v-01", 100), Sha256Digests.sha256Hex("actual source payload fixture"));
    }

    private static LanceBlobMemberProof proof(ByteString intent, long version) {
        return LanceBlobMemberProof.newBuilder().setRelativePath(PATH).setRole(3).setCreatedVersion(version)
                .setCreatedIntentSha256(intent).setSparseProof(ByteString.copyFrom(new byte[]{0, 0})).build();
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }
}
