package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;

/** Private ordinary format SPI, explicitly installed only by the trusted maintenance Worker host. */
@Internal
public interface LanceCompactionCatalogFormat extends CompactionCatalogFormat<ManagedSourceCatalog> {}
