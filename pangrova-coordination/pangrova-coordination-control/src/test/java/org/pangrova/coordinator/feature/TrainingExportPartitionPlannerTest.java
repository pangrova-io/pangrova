package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingExportPartitionPlannerTest {
    @Test
    void heavyScanCohortScalesDeterministicallyWithoutRepeatingOrDroppingSplits() {
        long target = TrainingExportPartitionPlanner.TARGET_SCAN_BYTES;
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
        var large = split("large", 8 * TrainingExportPartitionPlanner.TARGET_SCAN_BYTES);
        assertThat(TrainingExportPartitionPlanner.allocate(1, List.of(large)).pages())
                .containsExactly(List.of(large));
        assertThat(TrainingExportPartitionPlanner.allocate(3, List.of(large)).pages()).hasSize(3);
        assertThat(TrainingExportPartitionPlanner.allocate(1, List.of()).pages()).containsExactly(List.of());
        assertThatThrownBy(() -> TrainingExportPartitionPlanner.allocate(1, List.of(large, large)))
                .hasMessageContaining("more than once");
    }

    private static GenerationSplit split(String id, long bytes) {
        return GenerationSplit.of(id, DataSplit.newBuilder().setDataObjectId(id).setLength(bytes).build().toByteArray());
    }
}
