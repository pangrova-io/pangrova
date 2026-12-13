package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.maintenance.CompactionCatalogFormat;

/** Private ordinary format SPI, explicitly installed only by the trusted maintenance Worker host. */
@Internal
public interface LanceCompactionCatalogFormat
        extends CompactionCatalogFormat<LanceCompactionCatalogFormat.WorkerAccess> {
    /** Opens only the original run's complete bounded read metadata, before an issued V249 stage exists. */
    LanceCompactionAuthority.StageSource openPlanningSource(SourceCatalogDeclaration declaration,
            CompactionPlanningRequest request, PlanningAccess original);

    /** Encode only format-owned replacement metadata; this does not publish or authorize adoption. */
    SourceTableState finalizationReplacement(LanceCompactionAuthority.Admission admission,
            LanceCompactionVerifiedClosure.Observed observed);

    /** The existing admitted stage reopens its source inventory and bounded output session together. */
    interface WorkerAccess {
        LanceCompactionAuthority.Stage open(CompactionStageRequest issued);
    }

    /** Exact host-owned original read-only catalog callback; no mutable catalog service crosses this role. */
    interface PlanningAccess {
        LanceCompactionAuthority.StageSource open(CompactionPlanningRequest request);
    }
}
