package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;

import java.io.IOException;
import java.util.Map;

/** Same original artifact's official SDK final metadata, not a serving or Worker qualification. */
@Internal
public final class IcebergSdkCompactionFinalizationFormat implements IcebergCompactionFinalizationFormat {
    @Override
    public IcebergCompactionAdmission.FinalCandidate prepare(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, Map<String, String> resolvedCatalog,
            MetadataResources resources) throws IOException {
        var limits = limits(source, resources);
        return IcebergRetainedCompactionCandidate.prepare(source, settlements, storage(source, resolvedCatalog),
                resources.spool(), limits);
    }

    @Override
    public IcebergCompactionAdmission.FinalCandidate verify(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request request,
            Map<String, String> resolvedCatalog, MetadataResources resources) throws IOException {
        var limits = limits(source, resources);
        return IcebergRetainedCompactionCandidate.verify(source, settlements, request, storage(source, resolvedCatalog),
                resources.spool(), limits);
    }

    private static IcebergReservedFileIO.Limits limits(IcebergCompactionAdmission.FinalMetadataSource source,
            MetadataResources resources) {
        source.settled().requireActive().run();
        resources.requireWithin(source.settled().input().plan().budget());
        return new IcebergReservedFileIO.Limits(resources.fileBytes(), resources.spoolBytes(),
                resources.windowBytes(), resources.readStreams());
    }

    private static ObjectStoreAccessorProvider storage(IcebergCompactionAdmission.FinalMetadataSource source,
            Map<String, String> resolvedCatalog) {
        var declaration = source.settled().declaration();
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration, source.metadata().plan().scope(),
                resolvedCatalog);
        return ObjectStoreProviders.openExplicit(profile);
    }
}
