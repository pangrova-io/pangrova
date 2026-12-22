package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.util.Objects;
import java.util.Set;

/** The already qualified exact Paimon MOW catalog, tenant and independently provisioned Worker incarnations. */
@Internal
public record PaimonMowCompactionQualification(CatalogExecutionBinding catalog, String tenant, Set<Peer> workers) {
    public PaimonMowCompactionQualification {
        Objects.requireNonNull(catalog);
        workers = Set.copyOf(workers);
        if (!ConnectorFormat.PAIMON.connectorId().equals(catalog.getConnectorProvider())
                || catalog.getCatalogName().isBlank()
                || catalog.getCatalogRevision() <= 0 || catalog.getCatalogIncarnationId().isBlank()
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32
                || tenant == null || tenant.isBlank() || !tenant.equals(tenant.strip()) || workers.isEmpty()) {
            throw new IllegalArgumentException("Expected one independently qualified Paimon MOW original");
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

    public record Peer(String workerId, WorkerExecutionIdentity identity) {
        public Peer {
            Objects.requireNonNull(identity);
            if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
                throw new IllegalArgumentException("Expected one exact provisioned MOW Worker");
            }
        }
    }

    boolean matches(SourceCatalogDeclaration declaration, String selectedTenant) {
        var deployment = declaration.deployment();
        return tenant.equals(selectedTenant) && catalog.getConnectorProvider().equals(declaration.provider())
                && catalog.getCatalogName().equals(deployment.catalog())
                && catalog.getCatalogIncarnationId().equals(deployment.incarnation())
                && catalog.getCatalogRevision() == deployment.revision()
                && CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), declaration)
                && (declaration.allowedTenants().isEmpty() || declaration.allowedTenants().contains(tenant));
    }
}
