package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Independent opt-in for one ordinary Iceberg original, never inferred from a Worker or another format. */
@Internal
public record IcebergCompactionQualification(CatalogExecutionBinding catalog, String tenant,
        IcebergCompactionFinalizationFormat.MetadataResources metadata, Map<Peer, NativeSortBudget> nativeSort,
        Set<Peer> deleteAware) {
    public IcebergCompactionQualification(CatalogExecutionBinding catalog, String tenant,
            IcebergCompactionFinalizationFormat.MetadataResources metadata) {
        this(catalog, tenant, metadata, Map.of(), Set.of());
    }

    public IcebergCompactionQualification(CatalogExecutionBinding catalog, String tenant,
            IcebergCompactionFinalizationFormat.MetadataResources metadata, Map<Peer, NativeSortBudget> nativeSort) {
        this(catalog, tenant, metadata, nativeSort, Set.of());
    }

    public record Peer(String workerId, WorkerExecutionIdentity incarnation) {
        public Peer {
            Objects.requireNonNull(incarnation);
            if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
                throw new IllegalArgumentException("Expected an exact provisioned Worker");
            }
        }
    }

    public IcebergCompactionQualification {
        Objects.requireNonNull(metadata);
        nativeSort = Map.copyOf(nativeSort);
        deleteAware = Set.copyOf(deleteAware);
        if (!ConnectorFormat.ICEBERG.connectorId().equals(catalog.getConnectorProvider())
                || catalog.getCatalogName().isBlank()
                || catalog.getCatalogRevision() <= 0 || catalog.getCatalogIncarnationId().isBlank()
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32
                || tenant == null || tenant.isBlank() || !tenant.equals(tenant.strip())) {
            throw new IllegalArgumentException(
                    "An exact independently qualified Iceberg catalog and tenant are required");
        }
        catalog = catalog.toBuilder().build();
    }

    @Override
    public CatalogExecutionBinding catalog() {
        return catalog.toBuilder().build();
    }

    boolean matchesCatalog(CatalogExecutionBinding binding) {
        return catalog.equals(binding);
    }
}
