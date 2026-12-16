package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** The original registered Worker channel, projected into the separately installed Iceberg format role. */
@Internal
public final class IcebergWorkerCompactionStageRole implements WorkerCompactionStageRole {
    @Override public String name() { return "iceberg-ordinary"; }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new IcebergStageControlClient(channel);
        return catalogs.compactionResources(IcebergCompactionCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration),
                directory, fileLimit, spoolLimit);
    }
}
