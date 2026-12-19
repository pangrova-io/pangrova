package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationRangeJoinTest {
    private static final long RANGE = ExactObjectRangeTransfer.MAX_RANGE_BYTES;

    @Test
    void joinsEachCompletedProviderRangeBeforeChargingTheNextExactRange() {
        var events = new ArrayList<String>();
        var join = new LanceFinalizationRangeJoin(RANGE * 2 + 11, accounting(events));
        join.reserve(RANGE);
        join.reserve(RANGE);
        join.reserve(11);
        join.complete();
        assertThat(events).containsExactly("begin:" + RANGE, "finish:" + RANGE,
                "begin:" + RANGE, "finish:" + RANGE, "begin:11", "finish:11");
    }

    @Test
    void failsClosedOnAnIncompleteOrUnexpectedRangeAndAbortsOnlyTheActiveRead() {
        var events = new ArrayList<String>();
        var join = new LanceFinalizationRangeJoin(RANGE + 11, accounting(events));
        assertThatThrownBy(() -> join.reserve(11)).hasMessageContaining("Unexpected original");
        join.reserve(RANGE);
        assertThatThrownBy(join::complete).hasMessageContaining("full extent");
        join.abort();
        join.abort();
        assertThat(events).containsExactly("begin:" + RANGE, "abort");
    }

    @Test
    void countsEachFrozenOutputExtentIncludingRemappedIndexMembers() {
        var hash = "a".repeat(64);
        var manifest = new LanceCompactionFinalJoin.Metadata("s3://bucket/table/_versions/2.manifest", 9, hash);
        var transaction = new LanceCompactionFinalJoin.Metadata("s3://bucket/table/_transactions/2.txn", 11, hash);
        assertThat(LanceFinalizationRangeJoin.expectedRanges(new LanceCompactionFinalJoin.Frozen(
                manifest, transaction))).isEqualTo(2);

        var index = new LanceCompactionFinalJoin.RemappedIndex(UUID.fromString("12345678-90ab-4cde-8f01-23456789abcd"),
                3, List.of(new MaintenanceStageObjectAuthority.Output("s3://bucket/table/_indices/a", RANGE, hash),
                        new MaintenanceStageObjectAuthority.Output("s3://bucket/table/_indices/b", RANGE + 11, hash)));
        assertThat(LanceFinalizationRangeJoin.expectedRanges(new LanceCompactionFinalJoin.Frozen(
                manifest, transaction, index))).isEqualTo(5);
    }

    private static LanceCompactionFinalTransfer.ReadAccounting accounting(ArrayList<String> events) {
        return new LanceCompactionFinalTransfer.ReadAccounting() {
            @Override public void begin(long bytes) { events.add("begin:" + bytes); }
            @Override public void finish(long bytes) { events.add("finish:" + bytes); }
            @Override public void abort() { events.add("abort"); }
        };
    }
}
