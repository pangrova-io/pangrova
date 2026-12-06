package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingExportPartitionPlannerTest {
    @Test
    void heavyScanCohortScalesDeterministicallyWithoutRepeatingOrDroppingSplits() {
        long target = TrainingExportPartitionPlanner.TARGET_SCAN_WORK;
        var splits = List.of(split("a", target), split("b", target), split("c", target), split("d", target));
        var first = TrainingExportPartitionPlanner.allocate(1, splits);
        var second = TrainingExportPartitionPlanner.allocate(1, List.of(splits.get(3), splits.get(1),
                splits.get(0), splits.get(2)));
        assertThat(first).isEqualTo(second);
        assertThat(first.pages()).hasSize(4);
        assertThat(first.pages().stream().flatMap(List::stream)).containsExactlyElementsOf(splits);
    }

    @Test
    void keepsConnectorRangeIndivisibleAndOriginalTopologyLowerBound() {
        var large = split("large", 8 * TrainingExportPartitionPlanner.TARGET_SCAN_WORK);
        assertThat(TrainingExportPartitionPlanner.allocate(1, List.of(large)).pages())
                .containsExactly(List.of(large));
        assertThat(TrainingExportPartitionPlanner.allocate(3, List.of(large)).pages()).hasSize(3);
        assertThat(TrainingExportPartitionPlanner.allocate(1, List.of()).pages()).containsExactly(List.of());
        assertThatThrownBy(() -> TrainingExportPartitionPlanner.allocate(1, List.of(large, large)))
                .hasMessageContaining("more than once");
    }

    @Test
    void countsManifestPartitionWorkWithoutInventingObjectBytes() {
        var heavy = partition("z-large", 20_000_000L);
        var medium = partition("b-medium", 10_000_000L);
        var small = partition("a-small", 100L);
        var splits = List.of(small, medium, heavy);
        var allocation = TrainingExportPartitionPlanner.allocate(1, splits);
        assertThat(allocation.pages()).hasSize(3);
        assertThat(allocation.pages().stream().flatMap(List::stream)).containsExactlyInAnyOrderElementsOf(splits);
        assertThat(TrainingExportPartitionPlanner.allocate(1, List.of(heavy, small, medium)))
                .isEqualTo(allocation);
    }

    private static GenerationSplit partition(String id, long physicalRows) {
        return GenerationSplit.of(id, DataSplit.newBuilder().setDataObjectId(id)
                .setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setPhysicalRows(physicalRows)))
                .build().toByteArray());
    }

    private static GenerationSplit split(String id, long bytes) {
        return GenerationSplit.of(id, DataSplit.newBuilder().setDataObjectId(id).setLength(bytes).build().toByteArray());
    }
}
