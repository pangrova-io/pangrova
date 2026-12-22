package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.worker.catalog.CatalogLanceFinalizationOwner;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.LanceFinalizationSpillSettings;
import org.pangrova.worker.http.endpoint.LanceFinalizationResource;

import java.util.Objects;
import java.util.Optional;

/** Explicit original release and resolver for one private Worker role; no implicit startup qualification. */
@Internal
public record WorkerLanceFinalizationDeployment(LanceFinalizationQualification qualification,
        CatalogLanceFinalizationOwner.OriginalResolver original, int maxConcurrent,
        Optional<LanceFinalizationSpillSettings> indexedSpill) {
    public WorkerLanceFinalizationDeployment(LanceFinalizationQualification qualification,
            CatalogLanceFinalizationOwner.OriginalResolver original, int maxConcurrent) {
        this(qualification, original, maxConcurrent, Optional.empty());
    }

    public WorkerLanceFinalizationDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(original);
        Objects.requireNonNull(indexedSpill);
        if ((qualification.indexed() && qualification.role() == LanceFinalizationRole.PRODUCER)
                != indexedSpill.isPresent()) {
            throw new IllegalArgumentException("Only the indexed Lance producer requires dedicated local spill");
        }
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded Lance finalization concurrency");
    }

    /** Assemble after Native inventory and the original local admission owner have been established. */
    public LanceFinalizationResource endpoint(WorkerComponentRefs refs, String workerId) {
        if (!refs.nativeAvailable() || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Lance finalization requires the actual Native catalog runtime");
        }
        qualification.requireInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var owner = catalogs.lanceFinalizationOwner(refs.nodeMemoryPool(), refs.memoryArbitrator(), workerId,
                refs.taskManager(), (certificate, command) -> {
                    qualification.requireRole(command.role());
                    var issued = original.requireIssued(certificate, command);
                    qualification.requireStorage(issued.context().source().datasetUri());
                    qualification.requireOperation(issued.context().role().assignment());
                    return issued;
                }, indexedSpill);
        return new LanceFinalizationResource(owner, maxConcurrent);
    }
}
