package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergIssuedAppendTest {
    @Test
    void originalHandleDigestUsesTheExistingSerializedPayloadWithoutChangingItsRepresentation() {
        var payload = ByteString.copyFromUtf8("original immutable connector handle");
        var output = SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                .setPayloadChecksum(ProtocolChecksums.sha256(payload));
        byte[] encoded = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.newBuilder().setOutputHandle(output)).build().toByteArray();

        assertThat(IcebergIssuedAppend.originalOutputHandleSha256(encoded))
                .isEqualTo(Sha256Digests.sha256Hex(payload.toByteArray()));
    }

    @Test
    void originalHandleCannotBeResolvedFromWrongKindMissingChecksumOrMalformedBytes() {
        var absent = WriteOutputBinding.getDefaultInstance().toByteArray();
        var missing = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.getDefaultInstance()).build().toByteArray();
        for (byte[] encoded : new byte[][] {absent, missing}) {
            assertThatThrownBy(() -> IcebergIssuedAppend.originalOutputHandleSha256(encoded))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("handle unavailable");
        }
        var output = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("handle"));
        byte[] incomplete = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.newBuilder().setOutputHandle(output)).build().toByteArray();
        assertThatThrownBy(() -> IcebergIssuedAppend.originalOutputHandleSha256(incomplete))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("digest differs");
        assertThatThrownBy(() -> IcebergIssuedAppend.originalOutputHandleSha256(new byte[] {(byte) 0x80}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Malformed");
    }
}
