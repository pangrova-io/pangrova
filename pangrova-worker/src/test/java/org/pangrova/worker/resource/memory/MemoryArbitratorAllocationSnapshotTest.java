package org.pangrova.worker.resource.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class MemoryArbitratorAllocationSnapshotTest {
    @Test
    void fullyReservedNodeReportsCriticalPressureAndCannotAdmitBytes() {
        var arbitrator = new MemoryArbitrator(4096, 4096);
        assertThat(arbitrator.getAvailableMemory()).isZero();
        assertThat(arbitrator.requestMemory("query", 1)).isZero();
        assertThat(arbitrator.getPressure()).isEqualTo(org.pangrova.common.enums.MemoryPressure.CRITICAL);
        assertThatThrownBy(() -> new MemoryArbitrator(1024, 1025))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void querySnapshotObservesActualReservationsAndRemainsImmutableAfterRelease() {
        var arbitrator = new MemoryArbitrator(4096, 0);
        var pool = new RootMemoryPool("actual-pool", 4096);
        assertThat(arbitrator.reserve(pool, 128)).isEqualTo(128);
        assertThat(arbitrator.requestMemory("buffer:actual-attempt", 512)).isEqualTo(512);
        var captured = arbitrator.queryAllocationsSnapshot();
        assertThat(captured)
                .containsExactlyEntriesOf(java.util.Map.of("buffer:actual-attempt", 512L));
        assertThat(arbitrator.snapshot())
                .containsExactlyEntriesOf(java.util.Map.of("actual-pool", 128L));
        assertThatThrownBy(() -> captured.put("changed", 1L))
                .isInstanceOf(UnsupportedOperationException.class);
        arbitrator.release("buffer:actual-attempt", 512);
        assertThat(arbitrator.queryAllocationsSnapshot()).isEmpty();
        assertThat(captured)
                .containsExactlyEntriesOf(java.util.Map.of("buffer:actual-attempt", 512L));
        assertThat(arbitrator.getUsedMemory()).isEqualTo(128);
        arbitrator.release(pool, 128);
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void sameNameAndUnkeyedReleasesCannotSpendAnotherPoolOrQuery() {
        var arbitrator = new MemoryArbitrator(1024, 0);
        var first = new RootMemoryPool("shared-label", 128);
        var second = new RootMemoryPool("shared-label", 256);
        assertThat(arbitrator.reserve(first, 512)).isEqualTo(128);
        assertThat(arbitrator.reserve(second, 256)).isEqualTo(256);
        assertThat(arbitrator.requestMemory("query", 64)).isEqualTo(64);
        assertThat(arbitrator.reserve(16)).isEqualTo(16);
        assertThat(arbitrator.snapshot()).containsEntry("shared-label", 384L);
        arbitrator.release(first, Long.MAX_VALUE);
        arbitrator.release(first, Long.MAX_VALUE);
        arbitrator.releaseReservation(Long.MAX_VALUE);
        assertThat(arbitrator.snapshot()).containsEntry("shared-label", 256L);
        assertThat(arbitrator.queryAllocationsSnapshot()).containsEntry("query", 64L);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(320);
    }
}
