package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact actual Rust Current cell golden, not a second Java encoder. */
class CatalogCellVerifierTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final String CELL = "0032000000000000000001000000000000000013000001040100086c616b652de59cb000056c616e6365000b"
            + "636174616c6f672d696e6302020100000000000000070002000874656e616e742d610006e7a79fe688b70100"
            + "056c616e63650000000203030201222222222222222222222222222222222222222222222222222222222222"
            + "22220019707269766174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d766572"
            + "73696f6e000000000000002a3333333333333333333333333333333333333333333333333333333333333333"
            + "4444444444444444444444444444444444444444444444444444444444444444555555555555555555555555"
            + "5555555555555555555555555555555555555555277680039b228348f8af89b8198875b1edfe418efd9683af"
            + "2e9e8319dbcb877f";
    private static final String COMMITMENT = "1c8b9c3b5a068d957725f1419e1e4eef073d729c29ffa50c7790591f7c44c479";
    private static final String KEY =
            "2601002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f76"
            + "3100010100086c616b652de59cb0";

    private static final String MANAGED_CELL =
            "0032000000000000000009000000000000000013000001080100046c616b65000769636562657267000b696365626572"
            + "672d696e6302020100000000000000010001000874656e616e742d610100076963656265726700000001030302010009"
            + "6e61746976652d6e73012222222222222222222222222222222222222222222222222222222222222222001970726976"
            + "6174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d76657273696f6e000000000000002a"
            + "333333333333333333333333333333333333333333333333333333333333333344444444444444444444444444444444"
            + "444444444444444444444444444444445555555555555555555555555555555555555555555555555555555555555555"
            + "8490a33a0f2e577bf26f51a4c8b655e857d3710118f69b9859a18b4d4b3ce609";
    private static final String MANAGED_COMMITMENT =
            "86a5823b866340e36564bf2d2886697b897e3281c729273816cbaec268b6ea8a";
    private static final String MANAGED_KEY =
            "2601002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f763100010100046c616b65";
    private static final String EXTERNAL_CELL =
            "0032000000000000000009000000000000000013000000fd0100046c616b65000769636562657267000b696365626572"
            + "672d696e6302020100000000000000010001000874656e616e742d610100076963656265726700000001030302020122"
            + "222222222222222222222222222222222222222222222222222222222222220019707269766174652f636f6e6669672f"
            + "64657363726970746f720011696d6d757461626c652d76657273696f6e000000000000002a3333333333333333333333"
            + "333333333333333333333333333333333333333333444444444444444444444444444444444444444444444444444444"
            + "444444444455555555555555555555555555555555555555555555555555555555555555550aee83e21917bb87c1e94a"
            + "c30426087d70a0057fed1a2052a9f46c3db7c66529";
    private static final String EXTERNAL_COMMITMENT =
            "2ddad5026f2cff8dad1bfa3a39e619694da34c45249b2686edc0fb5abc54a9c2";

    @Test
    void exactRustCurrentCatalogAndRelativeKey() {
        var verified = CatalogCellVerifier.verify(golden());
        assertThat(verified.name()).isEqualTo("lake-地");
        assertThat(verified.incarnation()).isEqualTo("catalog-inc");
        assertThat(verified.recordRevision()).isEqualTo(19);
        assertThat(verified.descriptorRevision()).isEqualTo(7);
        assertThat(verified.provider()).isEqualTo("lance");
        assertThat(verified.type()).isEqualTo(CatalogCellVerifier.CatalogType.CONNECTOR);
        assertThat(verified.state()).isEqualTo(CatalogCellVerifier.CatalogState.ACTIVE);
        assertThat(verified.tenants()).containsExactly("tenant-a", "租户");
        assertThat(verified.storage().orElseThrow().revision()).isEqualTo(2);
        assertThat(verified.storage().orElseThrow().oss())
                .isEqualTo(CatalogCellVerifier.CatalogRouting.REQUIRE_STANDARD_BINDING);
        assertThat(verified.config().revision().provider()).isEqualTo(StorageType.S3);
        assertThat(verified.config().revision().versionId()).isEqualTo("immutable-version");
        assertThat(verified.config().revision().sizeBytes()).isEqualTo(42);
        assertThat(verified.config().contentSha256()).isEqualTo("33".repeat(32));
        assertThat(verified.configurationFingerprintSha256()).isEqualTo("44".repeat(32));
        assertThat(HEX.formatHex(verified.relativeCurrentKey().toByteArray())).isEqualTo(KEY);
    }

    @Test
    void rejectsWrongWireIdentityAndChecksummedWrongCellKind() throws Exception {
        var wire = golden();
        assertThatThrownBy(() -> CatalogCellVerifier.verify(wire.toBuilder().setCatalogName("other").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(wire.toBuilder().setDescriptorRevision(8).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(wire.toBuilder().clearDescriptorRevision().build()))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] corrupt = HEX.parseHex(CELL);
        corrupt[25] ^= 1;
        assertThatThrownBy(() -> CatalogCellVerifier.verify(wire.toBuilder()
                .setCanonicalCatalogCell(ByteString.copyFrom(corrupt)).build())).isInstanceOf(IllegalArgumentException.class);
        byte[] revisionOnly = HEX.parseHex(CELL);
        revisionOnly[24] = 2;
        var sha = MessageDigest.getInstance("SHA-256");
        sha.update("PANGROVA-META-STORAGE-V1\0".getBytes(StandardCharsets.US_ASCII));
        byte[] checksum = sha.digest(Arrays.copyOf(revisionOnly, revisionOnly.length - 32));
        System.arraycopy(checksum, 0, revisionOnly, revisionOnly.length - 32, 32);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(wire.toBuilder()
                .setCanonicalCatalogCell(ByteString.copyFrom(revisionOnly)).build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void checksummedZeroFingerprintIsNotAnOriginalDescriptor() throws Exception {
        byte[] raw = HEX.parseHex(CELL);
        byte[] fingerprint = HEX.parseHex("44".repeat(32));
        for (int i = 24; i < raw.length - 64; i++) {
            if (Arrays.equals(raw, i, i + 32, fingerprint, 0, 32)) {
                Arrays.fill(raw, i, i + 32, (byte) 0);
                break;
            }
        }
        var sha = MessageDigest.getInstance("SHA-256");
        sha.update("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0".getBytes(StandardCharsets.US_ASCII));
        byte[] commitment = sha.digest(Arrays.copyOfRange(raw, 25, raw.length - 32));
        sha.update("PANGROVA-META-STORAGE-V1\0".getBytes(StandardCharsets.US_ASCII));
        byte[] checksum = sha.digest(Arrays.copyOf(raw, raw.length - 32));
        System.arraycopy(checksum, 0, raw, raw.length - 32, 32);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(golden().toBuilder()
                .setDescriptorSha256(ByteString.copyFrom(commitment)).setCanonicalCatalogCell(ByteString.copyFrom(raw))
                .build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exactRustManagedIcebergOwnerFeatureAndKey() {
        var verified = CatalogCellVerifier.verify(managedGolden());
        assertThat(verified.name()).isEqualTo("lake");
        assertThat(verified.provider()).isEqualTo("iceberg");
        assertThat(verified.incarnation()).isEqualTo("iceberg-inc");
        assertThat(verified.descriptorRevision()).isEqualTo(1);
        assertThat(verified.storage().orElseThrow().provider()).isEqualTo("iceberg");
        var owner = verified.nativeFormatOwner().orElseThrow();
        assertThat(owner.internalMetaManaged()).isTrue();
        assertThat(owner.namespaceId().toStringUtf8()).isEqualTo("native-ns");
        assertThat(HEX.formatHex(verified.relativeCurrentKey().toByteArray())).isEqualTo(MANAGED_KEY);
    }

    @Test
    void exactRustExternalProviderOwnerIsNotMetaManaged() {
        var verified = CatalogCellVerifier.verify(externalGolden());
        var owner = verified.nativeFormatOwner().orElseThrow();
        assertThat(owner.internalMetaManaged()).isFalse();
        assertThat(owner.namespaceId().isEmpty()).isTrue();
    }

    @Test
    void managedOwnerRequiresManagedFeatureAndValidOwnerTag() throws Exception {
        byte[] wrongFeature = HEX.parseHex(MANAGED_CELL);
        ByteBuffer.wrap(wrongFeature, 4, 8).putLong(256);
        byte[] checksum = digest("PANGROVA-META-STORAGE-V1\0",
                Arrays.copyOf(wrongFeature, wrongFeature.length - 32));
        System.arraycopy(checksum, 0, wrongFeature, wrongFeature.length - 32, 32);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(managedGolden().toBuilder()
                .setCanonicalCatalogCell(ByteString.copyFrom(wrongFeature)).build()))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] badOwner = HEX.parseHex(MANAGED_CELL);
        int ownerTag = HEX.parseHex(MANAGED_CELL).length - 0;
        for (int i = 24; i < badOwner.length - 32; i++) {
            if (badOwner[i] == 1 && i + 1 < badOwner.length && badOwner[i + 1] == 0) {
                int length = (badOwner[i + 1] & 0xff) << 8 | (badOwner[i + 2] & 0xff);
                if (length == 9 && new String(badOwner, i + 3, length, StandardCharsets.UTF_8)
                        .equals("native-ns")) {
                    badOwner[i] = 3;
                    break;
                }
            }
        }
        byte[] descriptorCommit = digest("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0",
                Arrays.copyOfRange(badOwner, 25, badOwner.length - 32));
        byte[] badChecksum = digest("PANGROVA-META-STORAGE-V1\0",
                Arrays.copyOf(badOwner, badOwner.length - 32));
        System.arraycopy(badChecksum, 0, badOwner, badOwner.length - 32, 32);
        assertThatThrownBy(() -> CatalogCellVerifier.verify(managedGolden().toBuilder()
                .setDescriptorSha256(ByteString.copyFrom(descriptorCommit))
                .setCanonicalCatalogCell(ByteString.copyFrom(badOwner)).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(ownerTag).isPositive();
    }

    private static byte[] digest(String domain, byte[] bytes) throws Exception {
        var sha = MessageDigest.getInstance("SHA-256");
        sha.update(domain.getBytes(StandardCharsets.US_ASCII));
        return sha.digest(bytes);
    }

    static CoordinatorCatalogRecord managedGolden() {
        return CoordinatorCatalogRecord.newBuilder().setCatalogName("lake").setCatalogIncarnation("iceberg-inc")
                .setDescriptorRevision(1).setDescriptorSha256(ByteString.copyFrom(HEX.parseHex(MANAGED_COMMITMENT)))
                .setCanonicalCatalogCell(ByteString.copyFrom(HEX.parseHex(MANAGED_CELL))).build();
    }

    static CoordinatorCatalogRecord externalGolden() {
        return CoordinatorCatalogRecord.newBuilder().setCatalogName("lake").setCatalogIncarnation("iceberg-inc")
                .setDescriptorRevision(1).setDescriptorSha256(ByteString.copyFrom(HEX.parseHex(EXTERNAL_COMMITMENT)))
                .setCanonicalCatalogCell(ByteString.copyFrom(HEX.parseHex(EXTERNAL_CELL))).build();
    }

    static CoordinatorCatalogRecord golden() {
        return CoordinatorCatalogRecord.newBuilder().setCatalogName("lake-地").setCatalogIncarnation("catalog-inc")
                .setDescriptorRevision(7).setDescriptorSha256(ByteString.copyFrom(HEX.parseHex(COMMITMENT)))
                .setCanonicalCatalogCell(ByteString.copyFrom(HEX.parseHex(CELL))).build();
    }
}
