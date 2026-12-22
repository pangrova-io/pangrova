package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** Independently provisioned fixed-primary-key MOW stage role on the original registered task channel. */
@Internal
public final class PaimonMowWorkerRole implements WorkerCompactionStageRole {
    @Override public String name() { return "paimon-fixed-mow"; }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new PaimonStageControlClient(channel);
        return catalogs.compactionResources(PaimonCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration), directory, fileLimit, spoolLimit)
                .withRole(PaimonCatalogFormat::withMowCompaction);
    }
}
