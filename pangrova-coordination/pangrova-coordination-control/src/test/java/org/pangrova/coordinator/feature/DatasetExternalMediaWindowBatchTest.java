package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetExternalMediaWindowBatchTest {
    @Test
    void onlyMergesAdjacentOrOverlappingWindowsWithoutReadingAnyGap() {
        var groups = DatasetExternalMediaWindowBatch.forMember(
                List.of(at("later", 20, 1), at("overlap", 12, 4), at("head", 10, 3), at("adjacent", 16, 2)), 10, 20);
        assertThat(groups).extracting(DatasetExternalMediaWindowBatch.ReadGroup::window)
                .containsExactly(new Window(10, 8), new Window(20, 1));
    }

    @Test
    void preservesOriginalWorkerRangeAndChargesOverlapsAgainstTheReplyBudget() {
        var groups = DatasetExternalMediaWindowBatch.forMember(
                List.of(at("first", 0, Window.MAX_BYTES), at("second", Window.MAX_BYTES, 1)),
                0, Window.MAX_BYTES + 1);
        assertThat(groups).hasSize(2);
        var oversized = IntStream.range(0, 5)
                .mapToObj(index -> at("overlap-" + index, 0, Window.MAX_BYTES)).toList();
        assertThatThrownBy(() -> DatasetExternalMediaWindowBatch.validated(oversized))
                .hasMessageContaining("byte budget");
    }

    @Test
    void rejectsDuplicateIdsLateInvalidExtentAndSignedOverflow() {
        assertThatThrownBy(() -> DatasetExternalMediaWindowBatch.validated(List.of(at("same", 1, 1), at("same", 2, 1))))
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> DatasetExternalMediaWindowBatch.forMember(
                List.of(at("valid", 10, 1), at("outside", 19, 2)), 10, 10))
                .hasMessageContaining("admitted member");
        assertThatThrownBy(() -> at("overflow", Long.MAX_VALUE, 1)).hasMessageContaining("address range");
    }

    private static DatasetExternalMediaWindowBatch.Request at(String id, long offset, int length) {
        return new DatasetExternalMediaWindowBatch.Request(id, new Window(offset, length));
    }
}
