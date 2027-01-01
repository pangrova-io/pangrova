package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class TrainingDatasetLanceHoldTest {
    private static ByteString hash(int n) {
        var value = new byte[32]; Arrays.fill(value, (byte)n); return ByteString.copyFrom(value);
    }

    static TrainingDatasetClient.Row original() {
        var v = TrainingDatasetIcebergHoldTest.fixture();
        var old = v.holds().get(0);
        var original = new TrainingDatasetClient.LanceHold("dataset-source-owner", "physical-123", 7,
                hash(5), hash(6), hash(8));
        var hold = new TrainingDatasetClient.Hold(old.source(), old.identity(), TrainingDatasetClient.Phase.PINNED,
                Optional.empty(), Optional.empty(), Optional.of(original));
        return new TrainingDatasetClient.Row(v.key(), v.principal(), v.expires(), v.document(), List.of(hold),
                ByteString.copyFromUtf8("original"));
    }

    @Test void onlyIntendedOrdinaryLanceCanInstallTheCoLocatedHold() {
        var row = original();
        var old = row.holds().get(0);
        var intended = old.at(TrainingDatasetClient.Phase.INTENDED);
        var installed = intended.pinOrdinaryLance();
        assertEquals(old.at(TrainingDatasetClient.Phase.ABSENT), installed.at(TrainingDatasetClient.Phase.ABSENT));
        assertThrows(RuntimeException.class, old::pinOrdinaryLance);
        assertThrows(RuntimeException.class, () -> old.at(TrainingDatasetClient.Phase.ENTERED).pinOrdinaryLance());
        assertThrows(RuntimeException.class, () -> installed.at(TrainingDatasetClient.Phase.ENTERED));
        var pinned = new TrainingDatasetClient.Row(row.key(), row.principal(), row.expires(), row.document(),
                List.of(installed), row.intent());
        var bytes = pinned.canonical();
        assertEquals(pinned, TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(bytes)));
        int tag = Arrays.mismatch(row.canonical(), bytes);
        assertEquals(0xc3, Byte.toUnsignedInt(bytes[tag]));
        assertEquals(0x23, Byte.toUnsignedInt(row.canonical()[tag]));
        for (int invalid : new int[] {0xc0, 0xc1, 0xc2, 0xe3}) {
            bytes[tag] = (byte) invalid;
            assertThrows(RuntimeException.class, () -> TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(bytes)));
        }
    }

    @Test void exactOrdinaryHistorySurvivesRestartWithoutBecomingAnotherKindOfSource() {
        var row = original();
        var bytes = row.canonical();
        assertEquals(row, TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(bytes)));
        assertEquals("d136f55c0145df7dbe4c645aff67d5dc2f5f31dff5ed9c0bb4a7d6d36fd0951b", Sha256Digests.sha256Hex(bytes));
        var held = row.holds().get(0);
        assertEquals(held.lance(), held.at(TrainingDatasetClient.Phase.ENTERED).lance());
        assertThrows(RuntimeException.class, () -> new TrainingDatasetClient.Hold(held.source(), held.identity(),
                held.phase(), Optional.empty(), TrainingDatasetIcebergHoldTest.fixture().holds().get(0).iceberg(),
                held.lance()));
        assertThrows(RuntimeException.class, () -> TrainingDatasetClient.decodeExactRow(
                ByteString.copyFrom(Arrays.copyOf(bytes, bytes.length + 1))));
    }
}
