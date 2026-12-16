package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** Independent original Worker role for exact unsorted delete-aware compaction. */
@Internal
public final class IcebergDeleteAwareWorkerRole implements WorkerCompactionStageRole {
    @Override public String name() { return "iceberg-delete-aware"; }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new IcebergStageControlClient(channel);
        return catalogs.compactionResources(IcebergCompactionCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration), directory, fileLimit, spoolLimit)
                .withRole(IcebergCompactionCatalogFormat::withDeleteAware);
    }
}
