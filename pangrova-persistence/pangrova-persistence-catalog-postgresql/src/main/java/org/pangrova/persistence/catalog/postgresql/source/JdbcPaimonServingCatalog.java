package org.pangrova.persistence.catalog.postgresql.source;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import javax.sql.DataSource;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Reads the same exclusive heads, publications and owner rows used by append CAS. */
public final class JdbcPaimonServingCatalog implements PaimonServingCatalog {
    private final JdbcPaimonCatalogSelection selection;
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonRetainedPublications retained;

    public JdbcPaimonServingCatalog(DataSource db, SourceCatalogDeployment deployment) {
        this.selection = new JdbcPaimonCatalogSelection(db, deployment);
        this.deployment = Objects.requireNonNull(deployment, "deployment");
        this.retained = new JdbcPaimonRetainedPublications(db);
    }

    @Override public Optional<Selected> select(SourceTableKey key, OptionalLong snapshot) {
        return selection.read(key.tenant(), (c, catalog) -> selection.select(c, key, snapshot, catalog));
    }

    @Override public Optional<Initial> initial(SourceTableKey key) {
        return selection.read(key.tenant(), (c, declaration) -> selection.initial(c, key, declaration));
    }

    @Override public List<SchemaTableName> tables(String tenant) {
        return selection.tables(tenant);
    }

    private PaimonRetainedPublication scoped(PaimonRetainedPublication publication) {
        if (!deployment.equals(publication.root().deployment())) {
            throw new SecurityException("Paimon publication belongs to another deployment");
        }
        return publication;
    }

    @Override public void pin(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        var root = scoped(p).root();
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        selection.read(key.tenant(), (c, catalog) -> {
            if (!selection.activeTable(c, key).equals(Optional.of(root.tableUuid()))) {
                throw new IllegalStateException("Paimon table changed before query admission");
            }
            JdbcPaimonRetainedPublications.pin(c, p, owner);
            return null;
        });
    }
    @Override public void validate(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        retained.validate(scoped(p), owner);
    }
    @Override public void revoke(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        retained.revoke(scoped(p), owner);
    }
    @Override public PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        return retained.acceptedRequest(scoped(p), owner);
    }
    @Override public List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication p,
            SnapshotPinOwner owner, long start, int limit) { return retained.members(scoped(p), owner, start, limit); }
    @Override public List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication p, SnapshotPinOwner owner,
            List<PaimonRetainedFileRead.Candidate> candidates) {
        return retained.requireFiles(scoped(p), owner, candidates);
    }
}
