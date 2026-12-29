package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.util.Optional;

/** Catalog-owned projections for retained datasets and already issued compaction work. */
interface PaimonCatalogServices {
    PaimonSourceAuthority datasetSourceAuthority();

    PaimonCompactionAuthority.WorkerAccess stageAccess(SourceCatalogDeployment deployment);

    Optional<PreparedRecovery> preparedRecovery(TableControlRecord table, TableMaintenanceRun run,
            CoordinatorCompactionDeployment.PreparedRecoveryPolicy qualification);

    Optional<PreparedRecovery> metadataPreparationRecovery(TableControlRecord table, TableMaintenanceRun run,
            CoordinatorCompactionDeployment.PreparedRecoveryPolicy qualification);

    @FunctionalInterface
    interface PreparedRecovery {
        boolean publish(ExecutionAnchor claim, LeaseEntry successor, Runnable checkpoint);
    }
}
