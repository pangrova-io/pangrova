package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergNativeSortWorkerRoleTest {
    @Test
    void deleteAwareIsAnIndependentExplicitRoleAndDoesNotReplaceOrdinary() {
        assertThat(WorkerCompactionStageRole.selected("iceberg-delete-aware"))
                .singleElement().isInstanceOf(IcebergDeleteAwareWorkerRole.class);
        assertThat(WorkerCompactionStageRole.selected("iceberg-ordinary"))
                .singleElement().isInstanceOf(IcebergWorkerCompactionStageRole.class);
    }

    @Test
    void selectsTheIndependentRoleWithItsExactLocalAllocation() {
        var configuration = PangrovaConfiguration.fromYaml(Map.of(
                WorkerOptions.COMPACTION_SORT_HOST_ARROW_BYTES.key(), "16384",
                WorkerOptions.COMPACTION_SORT_VELOX_MEMORY_BYTES.key(), "65536",
                WorkerOptions.COMPACTION_SORT_SDK_SPOOL_BYTES.key(), "4096",
                WorkerOptions.COMPACTION_SORT_VELOX_SPILL_BYTES.key(), "32768",
                WorkerOptions.COMPACTION_SORT_DRIVER_SLOTS.key(), "2"));
        assertThat(WorkerCompactionStageRole.selected("iceberg-native-sort"))
                .singleElement().isInstanceOf(IcebergNativeSortWorkerRole.class);
        assertThat(IcebergNativeSortWorkerRole.configuredBudget(configuration))
                .isEqualTo(new NativeSortBudget(16384, 65536, 4096, 32768, 2));
        assertThat(WorkerCompactionStageRole.selected(configuration.getString(WorkerOptions.COMPACTION_STAGE_ROLES)))
                .noneMatch(IcebergNativeSortWorkerRole.class::isInstance);
    }
}
