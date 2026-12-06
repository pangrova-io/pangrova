package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/** Original Paimon maintenance admission on the same locked catalog head and lease authorities. */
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
    public Recorded admit(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) ->
                JdbcPaimonCompactionAdmissions.record(c, current(c, declaration, key, principal, run)));
    }

    @Override
    public Recorded reopenRecorded(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) ->
                JdbcPaimonCompactionAdmissions.reopen(c, original(c, declaration, key, principal, run)));
    }

    @Override
    public Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) -> original(c, declaration, key, principal, run));
    }

    @Override
    public List<CatalogObjectMembership.Receipt> originalMembers(Recorded recorded, long start, int limit) {
        Objects.requireNonNull(recorded);
        var admission = recorded.admission();
        var expected = admission.publication();
        if (start < 0 || start > expected.memberCount() || limit < 1 || limit > MAX_ORIGINAL_MEMBERS_PER_PAGE) {
            throw new IllegalArgumentException("Invalid original Paimon compaction membership page");
        }
        var key = admission.key();
        return selection.read(key.tenant(), (c, declaration) -> {
            var current = selection.activeTable(c, key).orElseThrow(() ->
                    new IllegalStateException("No active retained Paimon table for maintenance"));
            var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), current, false);
            JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, admission.principal(),
                    admission.run(), true);
            // Compare the immutable projection and recorded owner, not current HEAD or a
            // caller's original wire on every page. Admission already binds the wire digest.
            var source = JdbcPaimonAcceptedRequests.requireRevision(c, head.root(),
                    PaimonCompactionAuthority.retainedRevision(admission.run().versionBefore()));
            JdbcPaimonInitialSchemas.requireAcceptedSeed(c, source, head.seed());
            if (!source.equals(expected) || !head.seed().equals(admission.seed())
                    || !declaration.equals(admission.declaration())
                    || !JdbcPaimonCompactionAdmissions.reopen(c, admission).equals(recorded)) {
                throw new IllegalStateException("Paimon member page differs from the recorded maintenance source");
            }
            return JdbcPaimonAcceptedRequests.members(c, source, start, limit);
        });
    }

    private Admission original(Connection c, SourceCatalogDeclaration declaration, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        var id = selection.activeTable(c, key).orElseThrow(() ->
                new IllegalStateException("No active retained Paimon table for maintenance"));
        var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id, false);
        JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
        var source = JdbcPaimonAcceptedRequests.requireRevision(c, head.root(),
                PaimonCompactionAuthority.retainedRevision(run.versionBefore()));
        JdbcPaimonInitialSchemas.requireAcceptedSeed(c, source, head.seed());
        var original = JdbcPaimonAcceptedRequests.accepted(c, source);
        return new Admission(key, principal, run, original, head.seed(), declaration);
    }

    @Override
    public Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) -> current(c, declaration, key, principal, run));
    }

    private Admission current(Connection c, SourceCatalogDeclaration declaration, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        var selected = selection.select(c, key, OptionalLong.empty(), declaration).orElseThrow(() ->
                new IllegalStateException("No current retained Paimon publication for maintenance"));
        JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
        var original = JdbcPaimonAcceptedRequests.accepted(c, selected.publication());
        return new Admission(key, principal, run, original, selected.seed(), selected.declaration());
    }
}
