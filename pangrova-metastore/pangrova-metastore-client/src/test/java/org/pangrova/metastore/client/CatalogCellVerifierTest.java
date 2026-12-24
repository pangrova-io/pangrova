package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;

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

    static CoordinatorCatalogRecord golden() {
        return CoordinatorCatalogRecord.newBuilder().setCatalogName("lake-地").setCatalogIncarnation("catalog-inc")
                .setDescriptorRevision(7).setDescriptorSha256(ByteString.copyFrom(HEX.parseHex(COMMITMENT)))
                .setCanonicalCatalogCell(ByteString.copyFrom(HEX.parseHex(CELL))).build();
    }
}
