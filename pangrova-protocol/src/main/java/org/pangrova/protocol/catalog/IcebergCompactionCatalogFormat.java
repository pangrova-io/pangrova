package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;

/** Ordinary stage-only Iceberg resources: original issuance and bounded physical output, never publication. */
@Internal
public interface IcebergCompactionCatalogFormat
        extends CompactionCatalogFormat<IcebergCompactionAdmission.WorkerAccess> {}
