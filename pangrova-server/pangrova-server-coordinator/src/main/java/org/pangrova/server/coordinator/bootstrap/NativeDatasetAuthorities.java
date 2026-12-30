package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;

import java.util.function.Predicate;

/** Catalog operations belong to the selected deployment. Native control only supplies live Worker eligibility. */
interface NativeDatasetAuthorities {

    ManagedSourceCatalog catalog(SourceCatalogDeployment deployment, EligibleReads eligible);

    record EligibleReads(Predicate<PaimonOssLogicalReadSource> logicalRoot,
                         Predicate<PaimonAcceptedSnapshotPlacementSource> history,
                         Predicate<RetainedIcebergSnapshot> equality,
                         Predicate<RetainedIcebergSnapshot> mixed) {}
}
