package org.pangrova.worker.catalog;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

/** Configured independently of plugin discovery; the existing source-stage SPI still admits S3 only. */
@Internal
public final class LanceOrdinaryWorkerCompactionStageRole implements WorkerCompactionStageRole {
    @Override public String name() { return "lance-ordinary"; }

    @Override public boolean needsRegisteredWorkerCertificate() { return true; }

    @Override public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new LanceCompactionStageControlClient(channel);
        return catalogs.compactionResources(LanceCompactionCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration), directory, fileLimit, spoolLimit);
    }
}
