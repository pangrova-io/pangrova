package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Validates the typed protected-read filter and selected synthetic manifest policy, not execution rows. */
class LanceProtectedReadPolicyTest {
    private static final ReadRoute ROUTE = ReadRoute.newBuilder()
            .setClusterIncarnation(ByteString.copyFromUtf8("cluster"))
            .setGroupId(ByteString.copyFromUtf8("group"))
            .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1"))
            .setOwnerEpoch(1).setDirectoryRevision(2).setAuthorityEpoch(3).build();
    private static final SourcePublicationIntentCodec.SourceIdentity SOURCE =
            new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "default", "events",
                    "physical-table", "s3://bucket/tables/physical-table.lance", "install-a", 1, 2,
                    "01".repeat(32));
    private static final ByteString DECLARATION = ByteString.copyFromUtf8("{\"version\":1}");
    private static final String DECLARATION_SHA = Sha256Digests.sha256Hex(DECLARATION.toByteArray());
    private static final List<LanceProtectedRead.Field> FIELDS =
            List.of(new LanceProtectedRead.Field(2, "score"), new LanceProtectedRead.Field(7, "id"));
    private static final LanceProtectedRead.BigintOperand EQUALS =
            new LanceProtectedRead.BigintOperand(7, "id", 44);
    private static final Optional<LanceProtectedRead.BigintOperand> MASK =
            Optional.of(new LanceProtectedRead.BigintOperand(2, "score", 0));
    private static final String FINGERPRINT = "0a".repeat(32);
    private static final String MANIFEST_SHA = "0b".repeat(32);
    private static final String MANIFEST_SCOPE = "0c".repeat(32);
    private static final String TABLE_ROOT = "s3://bucket/tables/physical-table.lance";
    private static final UUID TABLE = UUID.fromString("07070707-0707-0707-0707-070707070707");

    @Test
    void specificationRejectsNonCanonicalFilterFieldsAndAuthorityBounds() {
        assertThatThrownBy(() -> new LanceProtectedRead.Field(-1, "id"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceProtectedRead.Field(0, ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceProtectedRead.Field(0, "a\0b"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceProtectedRead.BigintOperand(-1, "id", 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceProtectedRead.BigintOperand(0, "id OR true", 1))
                .isInstanceOf(IllegalArgumentException.class);
        var many = IntStream.range(0, 257).mapToObj(index -> new LanceProtectedRead.Field(index, "f" + index))
                .toList();
        for (var fields : List.of(
                List.<LanceProtectedRead.Field>of(),
                many,
                List.of(new LanceProtectedRead.Field(2, "score"), new LanceProtectedRead.Field(7, "SCORE")),
                List.of(new LanceProtectedRead.Field(7, "id"), new LanceProtectedRead.Field(2, "score")),
                List.of(new LanceProtectedRead.Field(2, "score"), new LanceProtectedRead.Field(2, "id")))) {
            assertThatThrownBy(() -> specification(ROUTE, fields, EQUALS, MASK, 8, 5, 3))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> specification(ROUTE, FIELDS,
                new LanceProtectedRead.BigintOperand(9, "other", 1), Optional.empty(), 8, 5, 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> specification(ROUTE, FIELDS, EQUALS,
                Optional.of(new LanceProtectedRead.BigintOperand(9, "other", 1)), 8, 5, 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> specification(ROUTE, FIELDS, EQUALS,
                Optional.of(new LanceProtectedRead.BigintOperand(7, "id", 1)), 8, 5, 3))
                .isInstanceOf(IllegalArgumentException.class);
        for (var route : List.of(ReadRoute.getDefaultInstance(), ROUTE.toBuilder().setOwnerEpoch(0).build(),
                ROUTE.toBuilder().setDirectoryRevision(0).build(), ROUTE.toBuilder().setAuthorityEpoch(0).build())) {
            assertThatThrownBy(() -> specification(route, FIELDS, EQUALS, MASK, 8, 5, 3))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (var bounds : List.of(new long[] {0, 5, 3}, new long[] {8, 0, 3}, new long[] {8, 5, 0},
                new long[] {8, Long.MAX_VALUE, 3})) {
            assertThatThrownBy(() -> specification(ROUTE, FIELDS, EQUALS, MASK, bounds[0], bounds[1], bounds[2]))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void signedPolicyRoundTripsCanonicalBodyAndRejectsMalformedOrRepackagedBytes() throws Exception {
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var spec = specification(ROUTE, FIELDS, EQUALS, MASK, 8, 5, 3);
        var signed = signed(spec, keys);
        var canonical = signed.canonical();
        assertThat(LanceProtectedRead.Signed.decode(ByteString.copyFrom(canonical))).isEqualTo(signed);
        assertThat(LanceProtectedRead.Signed.decode(ByteString.copyFrom(canonical)).canonical())
                .containsExactly(canonical);
        assertThat(HexFormat.of().formatHex(Sha256Digests.sha256().digest(spec.signingBody())))
                .isNotEqualTo(HexFormat.of().formatHex(Sha256Digests.sha256().digest(
                        specification(ROUTE, FIELDS, EQUALS, MASK, 9, 5, 3).signingBody())));
        var verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(keys.getPublic());
        verifier.update(spec.signingBody());
        assertThat(verifier.verify(signed.signature().toByteArray())).isTrue();

        assertThatThrownBy(() -> new LanceProtectedRead.Signed(spec, ByteString.copyFrom(new byte[64])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceProtectedRead.Signed(spec, ByteString.copyFrom(new byte[63])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.Signed.decode(ByteString.EMPTY))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.Signed.decode(
                ByteString.copyFrom(new byte[24 * 1024 + 1])))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.Signed.decode(
                ByteString.copyFrom(Arrays.copyOf(canonical, canonical.length - 1))))
                .isInstanceOf(IllegalArgumentException.class);
        var trailing = new byte[canonical.length + 1];
        System.arraycopy(canonical, 0, trailing, 0, canonical.length);
        assertThatThrownBy(() -> LanceProtectedRead.Signed.decode(ByteString.copyFrom(trailing)))
                .isInstanceOf(IllegalArgumentException.class);
        var zeroSignature = canonical.clone();
        Arrays.fill(zeroSignature, canonical.length - 64, canonical.length, (byte) 0);
        assertThatThrownBy(() -> LanceProtectedRead.Signed.decode(ByteString.copyFrom(zeroSignature)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void selectionBindsTheExactSignedPolicyManifestAndDeclaration() throws Exception {
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signed = signed(specification(ROUTE, FIELDS, EQUALS, MASK, 8, 5, 3), keys);
        var wire = selectionWire(0x504c5031, signed, FINGERPRINT, MANIFEST_SHA);
        var selected = LanceProtectedRead.selection(wire, TABLE, 8, 5, DECLARATION, metadata(MANIFEST_SHA));
        assertThat(selected.policy()).isEqualTo(signed);
        assertThat(selected.fingerprint()).isEqualTo(FINGERPRINT);
        assertThat(selected.manifestSha256()).isEqualTo(MANIFEST_SHA);
        assertThat(selected.uuid()).isEqualTo(TABLE);
        assertThat(selected.version()).isEqualTo(8);
        assertThat(selected.headRevision()).isEqualTo(5);
        assertThat(selected.declaration()).isEqualTo(DECLARATION);
        assertThat(selected.manifest().sha256()).isEqualTo(MANIFEST_SHA);

        assertThatThrownBy(() -> LanceProtectedRead.selection(
                selectionWire(0x504c5030, signed, FINGERPRINT, MANIFEST_SHA),
                TABLE, 8, 5, DECLARATION, metadata(MANIFEST_SHA)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                selectionWire(0x504c5031, signed, FINGERPRINT, MANIFEST_SHA), TABLE, 0, 5, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                selectionWire(0x504c5031, signed, FINGERPRINT, MANIFEST_SHA), TABLE, 8, 0, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                wire, TABLE, 8, 5, ByteString.EMPTY, metadata(MANIFEST_SHA)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                ByteString.copyFrom(new byte[25 * 1024 + 1]), TABLE, 8, 5, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                wire, TABLE, 8, 5, DECLARATION, metadata("0d".repeat(32))))
                .isInstanceOf(IllegalArgumentException.class);
        var different = signed(specification(ROUTE, FIELDS, EQUALS, MASK, 8, 5, 3, "0e".repeat(32)), keys);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                selectionWire(0x504c5031, different, FINGERPRINT, MANIFEST_SHA), TABLE, 8, 5, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
        var trailing = wire.toByteArray();
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                ByteString.copyFrom(Arrays.copyOf(trailing, trailing.length + 1)), TABLE, 8, 5, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceProtectedRead.selection(
                ByteString.copyFrom(Arrays.copyOf(trailing, trailing.length - 1)), TABLE, 8, 5, DECLARATION,
                metadata(MANIFEST_SHA))).isInstanceOf(IllegalArgumentException.class);
    }

    private static Function<String, ExactReceipt> metadata(String sha256) {
        return fingerprint -> new ExactReceipt(TABLE_ROOT + "/_pangrova/prepared/" + fingerprint + ".manifest",
                new ExactObjectRevision(StorageType.S3, MANIFEST_SCOPE,
                        "tables/physical-table.lance/_pangrova/prepared/" + fingerprint + ".manifest",
                        "manifest-v1", 64), sha256);
    }

    private static LanceProtectedRead.Specification specification(ReadRoute route,
            List<LanceProtectedRead.Field> fields, LanceProtectedRead.BigintOperand equals,
            Optional<LanceProtectedRead.BigintOperand> mask, long version, long authorizationRevision,
            long enrollmentRevision) {
        return specification(route, fields, equals, mask, version, authorizationRevision, enrollmentRevision,
                DECLARATION_SHA);
    }

    private static LanceProtectedRead.Specification specification(ReadRoute route,
            List<LanceProtectedRead.Field> fields, LanceProtectedRead.BigintOperand equals,
            Optional<LanceProtectedRead.BigintOperand> mask, long version, long authorizationRevision,
            long enrollmentRevision, String declarationSha256) {
        return new LanceProtectedRead.Specification(route, SOURCE, "02".repeat(32), declarationSha256,
                "04".repeat(32), "05".repeat(32), version, false, "06".repeat(32), "07".repeat(32),
                authorizationRevision, enrollmentRevision, fields, equals, mask);
    }

    private static LanceProtectedRead.Signed signed(LanceProtectedRead.Specification specification, KeyPair keys)
            throws Exception {
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(specification.signingBody());
        return new LanceProtectedRead.Signed(specification, ByteString.copyFrom(signer.sign()));
    }

    private static ByteString selectionWire(int magic, LanceProtectedRead.Signed policy, String fingerprint,
            String manifestSha256) throws Exception {
        var policyBytes = policy.canonical();
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(magic);
            out.writeShort(policyBytes.length);
            out.write(policyBytes);
            out.write(HexFormat.of().parseHex(fingerprint));
            out.write(HexFormat.of().parseHex(manifestSha256));
        }
        return ByteString.copyFrom(bytes.toByteArray());
    }
}
