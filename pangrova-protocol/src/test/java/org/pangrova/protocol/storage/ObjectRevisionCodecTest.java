package org.pangrova.protocol.storage;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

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
