package org.pangrova.persistence.catalog.postgresql.source;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Predicate;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import javax.sql.DataSource;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource;

/** Reads the same exclusive heads, publications and owner rows used by append CAS. */
public final class JdbcPaimonServingCatalog implements PaimonServingCatalog {
    private final JdbcPaimonCatalogSelection selection;
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonRetainedPublications retained;

    private final java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource>
            paimonOssLogicalRead;
    private final Predicate<PaimonAcceptedSnapshotPlacementSource> snapshotHistory;

    public JdbcPaimonServingCatalog(DataSource db, SourceCatalogDeployment deployment) {
        this(db, deployment, ignored -> false);
    }

    JdbcPaimonServingCatalog(DataSource db, SourceCatalogDeployment deployment,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource>
                    paimonOssLogicalRead) {
        this(db, deployment, paimonOssLogicalRead, ignored -> false);
    }

    JdbcPaimonServingCatalog(DataSource db, SourceCatalogDeployment deployment,
            Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> paimonOssLogicalRead,
            Predicate<PaimonAcceptedSnapshotPlacementSource> snapshotHistory) {
        this.paimonOssLogicalRead = Objects.requireNonNull(paimonOssLogicalRead);
        this.snapshotHistory = Objects.requireNonNull(snapshotHistory);
        this.selection = new JdbcPaimonCatalogSelection(db, deployment);
        this.deployment = Objects.requireNonNull(deployment, "deployment");
        this.retained = new JdbcPaimonRetainedPublications(db);
    }

    @Override
    public boolean supportsOssLogicalRead(
            org.pangrova.protocol.catalog.PaimonOssLogicalReadSource source) {
        var declaration = source.catalog();
        return declaration.getCatalogName().equals(deployment.catalog())
                && declaration.getCatalogIncarnationId().equals(deployment.incarnation())
                && declaration.getCatalogRevision() == deployment.revision() && paimonOssLogicalRead.test(source);
    }

    @Override public boolean supportsSnapshotHistory(Selected boundary) {
        var root = boundary.publication().root();
        return root.deployment().equals(deployment)
                && "s3".equals(java.net.URI.create(root.scope().tableRoot()).getScheme())
                && snapshotHistory.test(PaimonSnapshotHistoryQualification.source(boundary));
    }

    @Override public boolean supportsLookupMorRead(Selected boundary) {
        var root = boundary.publication().root();
        return root.deployment().equals(deployment) && "main".equals(root.branch())
                && "s3".equals(java.net.URI.create(root.scope().tableRoot()).getScheme())
                && snapshotHistory.test(PaimonSnapshotHistoryQualification.lookupMorSource(boundary));
    }

    @Override public boolean supportsManifestMetadata(Selected boundary, MetadataTableKind kind) {
        var root = boundary.publication().root();
        return (kind == MetadataTableKind.FILES || kind == MetadataTableKind.PARTITIONS)
                && root.deployment().equals(deployment)
                && "s3".equals(java.net.URI.create(root.scope().tableRoot()).getScheme())
                && snapshotHistory.test(PaimonSnapshotHistoryQualification.source(boundary, kind));
    }

    @Override public Optional<Selected> select(SourceTableKey key, OptionalLong snapshot) {
        return selection.read(key.tenant(), (c, catalog) -> selection.select(c, key, snapshot, catalog));
    }

    @Override public Optional<PaimonRetainedPublication> retainedGenerationOutput(SourceTableKey key,
            RetainedGenerationOutput.Receipt receipt) {
        if (!key.table().equals(receipt.table())) {
            throw new IllegalArgumentException("Generation owner differs from its original Paimon table");
        }
        receipt.owner().requireMaterializationGeneration();
        return selection.read(key.tenant(), (c, catalog) -> {
            try (var query = c.prepareStatement("""
                    SELECT p.table_uuid,p.branch,p.snapshot_id,o.revoked_at FROM paimon_retained_publication_owners o
                    JOIN paimon_catalog_publications p ON p.fingerprint=o.fingerprint
                    WHERE o.tenant_id=? AND o.owner_id=? FOR SHARE OF o
                    """)) {
                query.setString(1, key.tenant());
                query.setString(2, receipt.owner().id());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var accepted = JdbcPaimonAcceptedRequests.requireSnapshot(c, rows.getObject(1, UUID.class),
                            rows.getString(2), rows.getLong(3));
                    PaimonServingCatalog.requireGenerationReceipt(key, receipt, scoped(accepted));
                    // Terminal owner tombstones remain; an already released generation never acquires again.
                    return rows.getTimestamp(4) == null ? Optional.of(accepted) : Optional.empty();
                }
            }
        });
    }

    @Override public Optional<PaimonRetainedPublication> retainedGeneratedValuePublication(SourceTableKey key,
            long snapshot, SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        owner.requireGeneratedValueGeneration();
        return selection.read(key.tenant(), (c, catalog) -> {
            try (var query = c.prepareStatement("""
                    SELECT p.table_uuid,p.branch,p.snapshot_id,o.fingerprint
                    FROM paimon_retained_publication_owners o
                    JOIN paimon_catalog_publications p ON p.fingerprint=o.fingerprint
                    WHERE o.tenant_id=? AND o.owner_id=? FOR SHARE OF o
                    """)) {
                query.setString(1, key.tenant());
                query.setString(2, owner.id());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var accepted = scoped(JdbcPaimonAcceptedRequests.requireSnapshot(
                            c, rows.getObject(1, UUID.class), rows.getString(2), rows.getLong(3)));
                    var root = accepted.root();
                    var actual = new org.pangrova.connector.api.metadata.table.TableIdentity(
                            "PAIMON", root.tableUuid().toString(), root.scope().tableRoot(), root.schemaFingerprint());
                    if (snapshot != accepted.snapshot() || !identity.equals(actual)
                            || !root.tenant().equals(key.tenant()) || !root.schema().equals(key.table().schema())
                            || !root.table().equals(key.table().table())
                            || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                                    accepted.fingerprint(), rows.getString(4))) {
                        throw new IllegalStateException("Paimon generated owner differs from its original publication");
                    }
                    return Optional.of(accepted);
                }
            }
        });
    }

    @Override public Optional<Initial> initial(SourceTableKey key) {
        return selection.read(key.tenant(), (c, declaration) -> selection.initial(c, key, declaration));
    }

    @Override public Optional<Initial> initialForRead(SourceTableKey key, Initial observed) {
        return selection.read(key.tenant(),
                (c, declaration) -> selection.initialForRead(c, key, declaration, observed));
    }

    @Override public List<PaimonRetainedPublication> historyPage(SourceTableKey key,
            PaimonRetainedPublication boundary, long after, int limit) {
        var root = scoped(boundary).root();
        if (!root.tenant().equals(key.tenant())
                || !new SchemaTableName(root.schema(), root.table()).equals(key.table())) {
            throw new SecurityException("Paimon history boundary belongs to another source");
        }
        return selection.read(key.tenant(), (c, catalog) -> {
            var selected = selection.select(c, key, OptionalLong.of(boundary.snapshot()), catalog).orElseThrow(
                    () -> new IllegalStateException("Paimon history table is no longer enrolled"));
            if (!selected.publication().equals(boundary)) {
                throw new IllegalStateException("Paimon history boundary changed");
            }
            return JdbcPaimonAcceptedRequests.historyPage(c, boundary, after, limit);
        });
    }

    @Override public Optional<SnapshotPinProvider> scalarIndexPins(String tenant) {
        return Optional.of(new JdbcPaimonScalarPins(selection, deployment, tenant));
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
