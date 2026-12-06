package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import javax.sql.DataSource;
import java.util.Objects;
import java.util.OptionalLong;

/** Read-only Paimon maintenance admission on the same locked catalog head and lease authorities. */
@Internal
public final class JdbcPaimonCompactionAuthority implements PaimonCompactionAuthority {
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonCatalogSelection selection;

    /** Reuses the serving catalog's deployment and authoritative source selection. */
    public JdbcPaimonCompactionAuthority(DataSource db, SourceCatalogDeployment deployment) {
        this.deployment = Objects.requireNonNull(deployment);
        this.selection = new JdbcPaimonCatalogSelection(db, deployment);
    }

    @Override
    public Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        return selection.read(key.tenant(), (c, declaration) -> {
            var id = selection.activeTable(c, key).orElseThrow(() ->
                    new IllegalStateException("No active retained Paimon table for maintenance"));
            var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id, false);
            JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
            var source = JdbcPaimonAcceptedRequests.requireRevision(c, head.root(),
                    PaimonCompactionAuthority.retainedRevision(run.versionBefore()));
            JdbcPaimonInitialSchemas.requireAcceptedSeed(c, source, head.seed());
            var original = new PaimonAcceptedRequest(source, JdbcPaimonAcceptedRequests.original(c, source));
            return new Admission(key, principal, run, original, head.seed(), declaration);
        });
    }

    @Override
    public Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        return selection.read(key.tenant(), (c, declaration) -> {
            var selected = selection.select(c, key, OptionalLong.empty(), declaration).orElseThrow(() ->
                    new IllegalStateException("No current retained Paimon publication for maintenance"));
            JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
            var original = new PaimonAcceptedRequest(selected.publication(),
                    JdbcPaimonAcceptedRequests.original(c, selected.publication()));
            return new Admission(key, principal, run, original, selected.seed(), selected.declaration());
        });
    }
}
