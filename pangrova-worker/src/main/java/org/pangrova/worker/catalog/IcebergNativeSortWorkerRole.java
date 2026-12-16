package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** Explicit Worker deployment role. An original typed grant must independently match all five allocations. */
@Internal
public final class IcebergNativeSortWorkerRole implements WorkerCompactionStageRole {
    @Override public String name() { return "iceberg-native-sort"; }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var budget = configuredBudget(config);
        var client = new IcebergStageControlClient(channel);
        return catalogs.compactionResources(IcebergCompactionCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration), directory, fileLimit, spoolLimit)
                .withRole(format -> format.withNativeSort(budget));
    }

    static NativeSortBudget configuredBudget(PangrovaConfiguration config) {
        return new NativeSortBudget(config.getOptional(WorkerOptions.COMPACTION_SORT_HOST_ARROW_BYTES).orElseThrow(),
                config.getOptional(WorkerOptions.COMPACTION_SORT_VELOX_MEMORY_BYTES).orElseThrow(),
                config.getOptional(WorkerOptions.COMPACTION_SORT_SDK_SPOOL_BYTES).orElseThrow(),
                config.getOptional(WorkerOptions.COMPACTION_SORT_VELOX_SPILL_BYTES).orElseThrow(),
                config.getOptional(WorkerOptions.COMPACTION_SORT_DRIVER_SLOTS).orElseThrow());
    }
}
