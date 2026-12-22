package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** Independently provisioned LOOKUP MOR stage role on the original registered task channel. */
@Internal
public final class PaimonLookupMorWorkerRole implements WorkerCompactionStageRole {
    @Override public String name() { return "paimon-lookup-mor"; }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new PaimonStageControlClient(channel);
        return catalogs.compactionResources(PaimonCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration), directory, fileLimit, spoolLimit)
                .withRole(PaimonCatalogFormat::withLookupMorCompaction);
    }
}
