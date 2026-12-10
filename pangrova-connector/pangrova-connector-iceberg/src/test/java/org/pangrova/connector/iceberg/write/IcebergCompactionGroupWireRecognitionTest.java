package org.pangrova.connector.iceberg.write;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary-wire recognition routes a Worker stage, so it must answer for any admitted group. */
class IcebergCompactionGroupWireRecognitionTest {
    private static final int HEADER_BYTES = Integer.BYTES + Long.BYTES + Integer.BYTES;
    private static final String DIGEST = Sha256Digests.sha256Hex("retained-scope");

    @Test
    void ordinaryWireBoundToItsOwnInventoryIsRecognised() {
        assertThat(IcebergCompactionGroupCodec.isOrdinaryReference(group(frame(1)))).isTrue();
    }

    @Test
    void sortedHeaderAndExactHeaderLengthAreNotOrdinary() {
        assertThat(IcebergCompactionGroupCodec.isOrdinaryReference(group(frame(2)))).isFalse();
        assertThat(IcebergCompactionGroupCodec.isOrdinaryReference(group(new byte[HEADER_BYTES]))).isFalse();
    }

    @Test
    void inventoryDigestMustCoverTheSameWire() {
        var other = Sha256Digests.sha256Hex("another inventory".getBytes(StandardCharsets.UTF_8));
        assertThat(IcebergCompactionGroupCodec.isOrdinaryReference(group(frame(1), other))).isFalse();
    }

    @Test
    void referenceThatIsNotBase64IsRejectedWithoutFailure() {
        var group = new CompactionPlan.Group(0, scope(), DIGEST, "not base64 !!", 1, 4096L, 1024L);
        assertThat(IcebergCompactionGroupCodec.isOrdinaryReference(group)).isFalse();
    }

    private static byte[] frame(int wireVersion) {
        byte[] task = "{\"file\":\"data/a.parquet\"}".getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(HEADER_BYTES + Integer.BYTES + task.length)
                .putInt(wireVersion).putLong(7L).putInt(1).putInt(task.length).put(task).array();
    }

    private static CompactionPlan.Group group(byte[] wire) {
        return group(wire, Sha256Digests.sha256Hex(wire));
    }

    private static CompactionPlan.Group group(byte[] wire, String inventory) {
        return new CompactionPlan.Group(0, scope(), inventory, Base64.getEncoder().encodeToString(wire),
                1, 4096L, 1024L);
    }

    private static CompactionPlan.Scope scope() {
        return new CompactionPlan.Scope(DIGEST, DIGEST, OptionalInt.empty());
    }
}
