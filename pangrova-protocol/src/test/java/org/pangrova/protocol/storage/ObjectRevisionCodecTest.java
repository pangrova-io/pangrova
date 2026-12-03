package org.pangrova.protocol.storage;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ObjectRevisionCodecTest {
    private static final String SCOPE = "a".repeat(64);

    @Test
    void actualWireRoundTripsBothProvidersAndExplicitZeroObjectSize() throws Exception {
        for (StorageType provider : new StorageType[]{StorageType.S3, StorageType.OSS}) {
            var value = new ExactObjectRevision(provider, SCOPE, "root/item", "version+/=1", 0);
            var message = ObjectRevisionCodec.encode(value);
            assertThat(message.hasSizeBytes()).isTrue();
            assertThat(ObjectRevisionCodec.decode(ExactObjectRevisionRef.parseFrom(message.toByteArray())))
                    .isEqualTo(value);
        }
    }

    /** Same text-only canonical vectors consumed by the Native ExactObjectRouteTest. */
    @Test
    void artifactWireMatchesTheNativeReaderVectors() throws Exception {
        verifyArtifactWire(StorageType.S3,
                "b034da842a56d333281d7937bdbb7a0928b52484d03ba16c4b0017d1dc114cae",
                "08011220b034da842a56d333281d7937bdbb7a0928b52484d03ba16c4b0017d1dc114cae"
                    + "1a2577617265686f7573652f67656e65726174696f6e2d3030312f61727469666163742e"
                    + "62696e22086f726967696e616c2811");
        verifyArtifactWire(StorageType.OSS,
                "7c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03",
                "080212207c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03"
                    + "1a2577617265686f7573652f67656e65726174696f6e2d3030312f61727469666163742e"
                    + "62696e22086f726967696e616c2811");
    }

    private static void verifyArtifactWire(StorageType provider, String scope, String wireHex) throws Exception {
        var receipt = new ExactObjectRevision(provider, scope, "warehouse/generation-001/artifact.bin", "original", 17);
        var message = ObjectRevisionCodec.encode(receipt);
        assertThat(HexFormat.of().formatHex(message.toByteArray())).isEqualTo(wireHex);
        assertThat(ObjectRevisionCodec.decode(ExactObjectRevisionRef.parseFrom(HexFormat.of().parseHex(wireHex))))
                .isEqualTo(receipt);
    }

    @Test
    void rejectsNewUnknownProviderUnknownFieldsAbsentSizeOrOverflowWithoutFallback() {
        var message = ObjectRevisionCodec.encode(new ExactObjectRevision(StorageType.S3,
                SCOPE, "root/item", "version", 1));
        for (var invalid : new ExactObjectRevisionRef[]{
                message.toBuilder().setProviderValue(99).build(),
                message.toBuilder().clearProvider().build(),
                message.toBuilder().clearSizeBytes().build(),
                message.toBuilder().setSizeBytes(-1).build(),
                message.toBuilder().setScopeSha256(ByteString.copyFromUtf8("bad")).build(),
                message.toBuilder().setUnknownFields(UnknownFieldSet.newBuilder().addField(99,
                        UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build()).build(),
                message.toBuilder().setVersionId("null").build()}) {
            assertThatThrownBy(() -> ObjectRevisionCodec.decode(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void legacyS3VersionNeverConvertsToAnOssReceiptOrSynthesizesMissingIdentity() {
        assertThat(ObjectRevisionCodec.legacyS3(StorageType.S3, SCOPE, "root/item", "old-s3", 6).provider())
                .isEqualTo(StorageType.S3);
        assertThatThrownBy(() -> ObjectRevisionCodec.legacyS3(StorageType.OSS, SCOPE, "root/item", "old-s3", 6))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ObjectRevisionCodec.legacyS3(StorageType.S3, SCOPE, "root/item", "", 6))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
