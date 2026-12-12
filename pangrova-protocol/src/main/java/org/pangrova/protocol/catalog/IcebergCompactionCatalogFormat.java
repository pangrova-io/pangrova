package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;

/** Ordinary stage-only Iceberg resources: original issuance and bounded physical output, never publication. */
@Internal
public interface IcebergCompactionCatalogFormat
        extends CompactionCatalogFormat<IcebergCompactionAdmission.WorkerAccess> {
    /** A distinct local role pinned to all five provisioned resources; does not confer an original task grant. */
    IcebergCompactionCatalogFormat withNativeSort(NativeSortBudget budget);

    /** An independently supplied original unsorted delete-aware role; no default stage is changed. */
    IcebergCompactionCatalogFormat withDeleteAware();
}
