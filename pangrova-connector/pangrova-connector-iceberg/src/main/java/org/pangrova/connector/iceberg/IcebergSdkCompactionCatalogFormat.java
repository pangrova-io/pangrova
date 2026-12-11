package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

/** Isolated stage-only rewrite. Only the separately provisioned Native role accepts a matching sorted grant. */
@Internal
public final class IcebergSdkCompactionCatalogFormat implements IcebergCompactionCatalogFormat {
    // One stream per active ordinary stage. The same bounded working set is checked in preflight and open.
    private static final int WINDOW_BYTES = 64 * 1024;
    private static final int STREAMS = 1;

    private final Optional<CompactionWorkerResources.NativeSortBudget> nativeSort;

    public IcebergSdkCompactionCatalogFormat() {
        this.nativeSort = Optional.empty();
    }

    private IcebergSdkCompactionCatalogFormat(CompactionWorkerResources.NativeSortBudget budget) {
        this.nativeSort = Optional.of(budget);
    }

    @Override public IcebergCompactionCatalogFormat withNativeSort(CompactionWorkerResources.NativeSortBudget budget) {
        return new IcebergSdkCompactionCatalogFormat(budget);
    }

    @Override
    public boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration, TaskRequest request,
            CompactionStageCodec.Work work, long spoolLimit) {
        return IcebergCompactionWorkerResources.supports(declaration, request.getSecurity().getTenantId(), request,
                work, sdkSpool(spoolLimit), WINDOW_BYTES, STREAMS, nativeSort);
    }

    @Override
    public CompactionWorkerResources workerCompactionResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolvedCatalog, IcebergCompactionAdmission.WorkerAccess stages, Path drafts,
            long fileLimit, long spoolLimit) {
        long sdkSpool = sdkSpool(spoolLimit);
        return new IcebergCompactionWorkerResources(declaration, tenant, resolvedCatalog, stages, drafts,
                new IcebergReservedFileIO.Limits(Math.min(fileLimit, sdkSpool), sdkSpool, WINDOW_BYTES, STREAMS),
                nativeSort);
    }

    private long sdkSpool(long configuredCeiling) {
        // Native spill cannot be borrowed to pay for SDK drafts. An ordinary role has no narrower split.
        long ownerCeiling = nativeSort.map(CompactionWorkerResources.NativeSortBudget::sdkSpoolBytes)
                .orElse(configuredCeiling);
        return IcebergReservedFileIO.Limits.boundedSpool(configuredCeiling, ownerCeiling);
    }
}
