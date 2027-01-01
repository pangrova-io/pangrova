package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;

import java.util.Objects;

/** Original already recorded metadata-planning scope before a format plan or V249 stage exists. */
@Internal
public record CompactionPlanningRequest(ConnectorMaintenanceRun run, SourceTableKey key, TableIdentity table,
        CompactionPlan.Budget budget, CatalogExecutionBinding catalog, SecurityContext security, long deadlineEpochMs) {
    public CompactionPlanningRequest {
        Objects.requireNonNull(run);
        Objects.requireNonNull(key);
        Objects.requireNonNull(table);
        Objects.requireNonNull(budget);
        Objects.requireNonNull(catalog);
        Objects.requireNonNull(security);
        if (!key.tenant().equals(security.getTenantId()) || security.getPrincipal().isBlank()
                || catalog.getCatalogName().isBlank() || catalog.getCatalogIncarnationId().isBlank()
                || catalog.getCatalogRevision() <= 0 || !catalog.hasConfigurationFingerprint()
                || deadlineEpochMs <= 0) {
            throw new IllegalArgumentException("Original maintenance planning requires its immutable run admission");
        }
    }

    public SourceCatalogDeployment deployment() {
        return new SourceCatalogDeployment(catalog.getCatalogName(), catalog.getCatalogIncarnationId(),
                catalog.getCatalogRevision());
    }

    /** Original catalog identity and configured declaration, as recorded by the host. */
    public boolean matchesDeployment(SourceCatalogDeclaration declaration) {
        return declaration.provider().equals(catalog.getConnectorProvider())
                && declaration.deployment().catalog().equals(catalog.getCatalogName())
                && declaration.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                && declaration.deployment().revision() == catalog.getCatalogRevision()
                && CatalogDeploymentFingerprint.checksum(declaration).equals(catalog.getConfigurationFingerprint());
    }

    public String tenant() { return security.getTenantId(); }
    public String principal() { return security.getPrincipal(); }
    public String catalogSha256() { return Sha256Digests.sha256Hex(catalog.toByteArray()); }
    public String securitySha256() { return Sha256Digests.sha256Hex(security.toByteArray()); }
    public String tableSha256() {
        return CompactionRunIdentity.tableSha256(table, key.table().schema(), key.table().table());
    }
}
