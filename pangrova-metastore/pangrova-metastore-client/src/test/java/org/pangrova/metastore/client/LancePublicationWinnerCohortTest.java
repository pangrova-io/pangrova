package org.pangrova.metastore.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.HexFormat;

/** Wire-format unit tests only: no synthetic receipt claims acceptance or Native execution. */
class LancePublicationWinnerCohortTest {
    private static final byte[] ADMISSION = HexFormat.of().parseHex("19".repeat(32));
    private static final byte[] TRANSACTION = HexFormat.of().parseHex("77".repeat(32));
    private static final byte[] STAGE = HexFormat.of().parseHex("3f".repeat(32));

    @Test
    void ordinaryAndFrozenStageCohortsEndAtTheSameFollowingSdkJoinField() throws Exception {
        for (boolean frozen : new boolean[] {false, true}) {
            var bytes = frame(frozen ? 0x8001 : 1, 1, 1, STAGE, STAGE);
            try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                var result = LancePublicationReceipt.readWinnerCohort(in);
                assertThat(result)
                        .containsExactly(
                                new QueryJournalWrite.LanceWinner(
                                        HexFormat.of().formatHex(ADMISSION),
                                        1,
                                        HexFormat.of().formatHex(TRANSACTION)));
                assertThat(in.readInt()).isEqualTo(0x12345678);
                assertThat(in.read()).isEqualTo(-1);
            }
        }
    }

    @Test
    void divergentMissingOrUnobservedProjectionCannotProduceAJoinedStageReceipt() throws Exception {
        for (byte[] frame :
                new byte[][] {
                    frame(0x8001, 1, 1, STAGE, TRANSACTION),
                    frame(0x8001, 1, 1, new byte[32], new byte[32]),
                    frame(0x8001, 1, 1, STAGE, new byte[8]),
                    frame(0x8000, 0, 0, STAGE, STAGE),
                    frame(0x4001, 0, 0, STAGE, STAGE),
                    frame(1, 1, -1, STAGE, STAGE)
                }) {
            try (var in = new DataInputStream(new ByteArrayInputStream(frame))) {
                assertThatThrownBy(() -> LancePublicationReceipt.readWinnerCohort(in))
                        .isInstanceOfSatisfying(
                                io.grpc.StatusRuntimeException.class,
                                failure ->
                                        assertThat(failure.getStatus().getCode())
                                                .isEqualTo(io.grpc.Status.Code.DATA_LOSS));
            }
        }
    }

    private static byte[] frame(int marker, int count, long rows, byte[] frozen, byte[] actual)
            throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeShort(marker);
            for (int i = 0; i < count; i++) {
                out.write(ADMISSION);
                out.writeLong(rows);
                out.write(TRANSACTION);
            }
            if ((marker & 0x8000) != 0) {
                out.write(frozen);
                out.write(actual);
            }
            out.writeInt(0x12345678);
        }
        return bytes.toByteArray();
    }
}
