package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

import java.util.Objects;
import java.util.Set;

/** A closed-by-default registration supplied by the already qualified deployment, not catalog discovery. */
@Internal
public record PaimonDynamicHashCompactionQualification(CatalogExecutionBinding catalog,
        PaimonRetainedPublication.Root root, Set<Peer> workers) {
    public PaimonDynamicHashCompactionQualification {
        Objects.requireNonNull(catalog);
        Objects.requireNonNull(root);
        workers = Set.copyOf(workers);
        if (!ConnectorFormat.PAIMON.connectorId().equals(catalog.getConnectorProvider())
                || !root.deployment().catalog().equals(catalog.getCatalogName())
                || !root.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                || root.deployment().revision() != catalog.getCatalogRevision() || workers.isEmpty()
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32) {
            throw new IllegalArgumentException("Expected an independently qualified dynamic Paimon original");
        }
        catalog = catalog.toBuilder().build();
    }

    @Override public CatalogExecutionBinding catalog() { return catalog.toBuilder().build(); }

    public record Peer(String workerId, WorkerExecutionIdentity identity) {
        public Peer {
            Objects.requireNonNull(identity);
            if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
                throw new IllegalArgumentException("Expected an original dynamic Paimon Worker incarnation");
            }
        }
    }

    boolean matches(SourceCatalogDeclaration declaration, PaimonRetainedPublication publication) {
        return root.equals(publication.root()) && root.deployment().equals(declaration.deployment())
                && catalog.getConnectorProvider().equals(declaration.provider())
                && CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), declaration)
                && (declaration.allowedTenants().isEmpty() || declaration.allowedTenants().contains(root.tenant()));
    }

    boolean matchesPlacement(CatalogExecutionBinding binding, String tenant, CompactionPlan plan) {
        return catalog.equals(binding) && root.tenant().equals(tenant) && "PAIMON".equals(plan.table().format())
                && root.tableUuid().toString().equals(plan.table().formatTableUuid())
                && root.scope().tableRoot().equals(plan.table().location())
                && root.schemaFingerprint().equals(plan.table().schemaFingerprint());
    }
}
