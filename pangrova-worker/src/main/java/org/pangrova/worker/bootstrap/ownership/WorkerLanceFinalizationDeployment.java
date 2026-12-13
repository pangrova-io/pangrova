package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.worker.catalog.CatalogLanceFinalizationOwner;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.http.endpoint.LanceFinalizationResource;

import java.util.Objects;
import java.util.function.BiFunction;

/** Explicit original release and resolver for one private Worker role; no implicit startup qualification. */
@Internal
public record WorkerLanceFinalizationDeployment(LanceFinalizationQualification qualification,
        BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authority,
        CatalogLanceFinalizationOwner.OriginalResolver original, int maxConcurrent) {
    public WorkerLanceFinalizationDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(original);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded Lance finalization concurrency");
    }

    /** Assemble after Native inventory and the original local admission owner have been established. */
    public LanceFinalizationResource endpoint(WorkerComponentRefs refs, String workerId) {
        if (!refs.nativeAvailable() || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Lance finalization requires the actual Native catalog runtime");
        }
        qualification.requireInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var owner = catalogs.lanceFinalizationOwner(authority, refs.nodeMemoryPool(), refs.memoryArbitrator(), workerId,
                refs.taskManager().currentAdmissionOwner(), (certificate, command) -> {
                    qualification.requireRole(command.role());
                    return original.requireIssued(certificate, command);
                });
        return new LanceFinalizationResource(owner, maxConcurrent);
    }
}
