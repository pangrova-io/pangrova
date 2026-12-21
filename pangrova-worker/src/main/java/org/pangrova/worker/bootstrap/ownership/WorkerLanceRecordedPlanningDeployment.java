package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.worker.catalog.CatalogLanceRecordedPlanningOwner;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.http.endpoint.LanceRecordedPlanningResource;

import java.util.Objects;

/** Explicit release projection for the existing read-only Native Worker planning route. */
@Internal
public record WorkerLanceRecordedPlanningDeployment(LanceRecordedPlanningQualification qualification,
        CatalogLanceRecordedPlanningOwner.OriginalResolver original, int maxConcurrent) {
    public WorkerLanceRecordedPlanningDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(original);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded planning concurrency");
    }

    /** Builds the private endpoint against the current Worker and its independently verified inventory. */
    public LanceRecordedPlanningResource endpoint(WorkerComponentRefs refs) {
        if (!refs.nativeAvailable() || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Lance recorded planning requires the actual Native catalog runtime");
        }
        qualification.requireInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var owner = catalogs.lanceRecordedPlanningOwner(refs.nodeMemoryPool(), refs.memoryArbitrator(),
                refs.taskManager(), (certificate, command) -> {
                    var issued = original.requireOriginal(certificate, command);
                    qualification.requireStorage(issued.retained().accepted().getDatasetUri());
                    return issued;
                });
        return new LanceRecordedPlanningResource(owner, maxConcurrent);
    }
}
