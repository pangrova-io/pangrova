package org.pangrova.worker.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;

/** The original registered Worker channel, projected into the separately installed Paimon format role. */
@Internal
public final class PaimonWorkerCompactionStageRole implements WorkerCompactionStageRole {
    @Override public String name() { return ConnectorFormat.PAIMON.connectorId(); }

    @Override
    public CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config) {
        var client = new PaimonStageControlClient(channel);
        return catalogs.compactionResources(PaimonCatalogFormat.class,
                (declaration, tenant) -> client.access(declaration),
                directory, fileLimit, spoolLimit);
    }
}
