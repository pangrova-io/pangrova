package org.pangrova.protocol.write;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.protocol.v2.LanceWriteOperation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceWriteOperationCodecTest {
    @Test
    void distributedAllocationKeepsEachTransactionDistinct() {
        assertThat(LanceWriteOperationCodec.encode(NativeWriteOperation.CREATE))
                .isEqualTo(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE);
        assertThat(LanceWriteOperationCodec.encode(NativeWriteOperation.APPEND))
                .isEqualTo(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND);
        assertThat(LanceWriteOperationCodec.encode(NativeWriteOperation.OVERWRITE))
                .isEqualTo(LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE);
        assertThat(LanceWriteOperationCodec.encode(NativeWriteOperation.UPDATE))
                .isEqualTo(LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE);
        assertThat(LanceWriteOperationCodec.encode(NativeWriteOperation.MERGE))
                .isEqualTo(LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE);
        for (var local : NativeWriteOperation.values()) {
            for (var received : LanceWriteOperation.values()) {
                assertThat(LanceWriteOperationCodec.matches(local, received))
                        .isEqualTo(local != NativeWriteOperation.DELETE
                                && LanceWriteOperationCodec.encode(local) == received);
            }
        }
    }

    @Test
    void deletionRemainsAnIndependentControlPlaneOperation() {
        assertThatThrownBy(() -> LanceWriteOperationCodec.encode(NativeWriteOperation.DELETE))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("control-plane");
    }
}
