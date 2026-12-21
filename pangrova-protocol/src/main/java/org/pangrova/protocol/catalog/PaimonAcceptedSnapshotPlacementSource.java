package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

/** Canonical placement scope only; each split proves its immutable publication in the read contract. */
@Internal
public record PaimonAcceptedSnapshotPlacementSource(CatalogExecutionBinding catalog, String tenant,
        String tableRoot, String relation, boolean lookupMorRead) {}
