package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;

/** Internal, single-writer-path backend: the locked database head IS the visible catalog pointer.
 * No external/FS catalog mirrors, implicit registration, provider client, public route or physical GC.
 */
@org.pangrova.common.api.annotation.Internal
public final class JdbcPaimonCatalogAuthority {
    public interface SdkTarget {
        void verify(WriteCommitEntry intent, PaimonCatalogProposal request, SourceCatalogDeclaration expected,
                long schemaId, String schemaFingerprint);
    }

    public record Security(ExecutionTransactionFence fence, CurrentModelAuthority models,
            TableControlWriteAuthority tables, SdkTarget sdk) {
        public Security {
            Objects.requireNonNull(fence);
            Objects.requireNonNull(models);
            Objects.requireNonNull(tables);
            Objects.requireNonNull(sdk);
        }
    }

    private final JdbcConnectionSource connections;
    private final SourceCatalogDeployment deployment;
    private final Security security;
    private final JdbcCatalogWriteGuard guard;

    /** Borrows the database pool and the authorities from the trusted catalog assembly. */
    public JdbcPaimonCatalogAuthority(DataSource data, SourceCatalogDeployment deployment, Security security) {
        this.connections = Objects.requireNonNull(data)::getConnection;
        this.deployment = Objects.requireNonNull(deployment);
        this.security = Objects.requireNonNull(security);
        this.guard = new JdbcCatalogWriteGuard(deployment, security.models(), security.tables());
    }

    /** Only trusted format prepare may supply a closure; rows are re-hashed while being retained. */
    public void prepare(ExecutionAnchor owner, PaimonCatalogProposal p,
            Iterator<CatalogObjectMembership.Receipt> rows) {
        transact(owner, p, (connection, intent, current) -> {
            if (intent.state() == WriteCommitState.ABORTED) throw new IllegalStateException("Aborted Paimon write");
            if (prepared(connection, p)) {
                JdbcPaimonCatalogMembers.verify(p, rows);
                return;
            }
            requireWritable(intent, current);
            try (var insert = connection.prepareStatement("INSERT INTO paimon_catalog_preparations "
                    + "(fingerprint,table_uuid,branch,parent_revision,parent_snapshot,request_digest,request_wire,"
                    + "membership_digest) VALUES(?,?,?,?,?,?,?,?)")) {
                insert.setString(1, p.fingerprint());
                insert.setObject(2, p.tableUuid());
                insert.setString(3, p.branch());
                insert.setObject(4, p.parentRevision());
                insert.setLong(5, p.parentSnapshot());
                insert.setBytes(6, hex(p.requestDigest()));
                insert.setBytes(7, p.requestWire());
                insert.setBytes(8, hex(p.membershipDigest()));
                insert.executeUpdate();
            }
            JdbcPaimonCatalogMembers.retain(connection, p, rows);
        });
    }

    /** Frozen prepared bytes, membership, head and journal outcome are one durable decision. */
    public void publish(ExecutionAnchor owner, PaimonCatalogProposal p) {
        transact(owner, p, (connection, intent, current) -> {
            if (!publish(connection, intent, p, current)) throw new IllegalStateException("Stale Paimon head");
        });
    }

    /**
     * Trusted host supplies the authenticated execution, never selected from the REST body. Only the digest
     * and addressed table come from the SDK. All parent/closure fields are recovered from immutable prepare.
     * False is reserved for a genuine competing parent on an otherwise valid, still-pending write.
     */
    public boolean publishPrepared(ExecutionAnchor owner, PaimonCatalogCommit incoming) {
        Objects.requireNonNull(incoming);
        return transact(owner, (connection, intent) -> JdbcPaimonCatalogRequests.resolve(connection, intent, incoming),
                (connection, intent, proposal, current) -> publish(connection, intent, proposal, current));
    }

    private static boolean publish(Connection connection, WriteCommitEntry intent, PaimonCatalogProposal p,
            boolean current) throws SQLException {
        if (!prepared(connection, p)) throw new IllegalStateException("No authoritative Paimon prepare");
        var proof = new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                p.parentSnapshot() + 1, hex(p.requestDigest()));
        if (accepted(connection, p)) {
            if (!proof.equals(intent.publication()) || intent.state() != WriteCommitState.COMMITTED) {
                throw new IllegalStateException("Catalog and journal disagree on Paimon publication");
            }
            return true;
        }
        if (!current && intent.state() == WriteCommitState.PENDING && intent.publication() == null) return false;
        requireWritable(intent, current);
        UUID next = UUID.randomUUID();
        try (var insert = connection.prepareStatement("INSERT INTO paimon_catalog_publications "
                + "(fingerprint,table_uuid,branch,parent_revision,parent_snapshot,reference_revision,snapshot_id) "
                + "VALUES(?,?,?,?,?,?,?)"); var head = connection.prepareStatement("UPDATE paimon_catalog_heads "
                    + "SET reference_revision=?,accepted_revision=?,snapshot_id=? WHERE table_uuid=? AND branch=? "
                    + "AND reference_revision=? AND snapshot_id=?")) {
            insert.setString(1, p.fingerprint());
            insert.setObject(2, p.tableUuid());
            insert.setString(3, p.branch());
            insert.setObject(4, p.parentRevision());
            insert.setLong(5, p.parentSnapshot());
            insert.setObject(6, next);
            insert.setLong(7, proof.publishedVersion());
            insert.executeUpdate();
            head.setObject(1, next);
            head.setObject(2, next);
            head.setLong(3, proof.publishedVersion());
            head.setObject(4, p.tableUuid());
            head.setString(5, p.branch());
            head.setObject(6, p.parentRevision());
            head.setLong(7, p.parentSnapshot());
            if (head.executeUpdate() != 1) throw new IllegalStateException("Stale Paimon catalog head");
        }
        JdbcWriteCommitJournal.commitPublication(connection, intent, proof);
        return true;
    }

    /** Same authority and CAS lock as publish; an exclusive, prepared, never-accepted claim may be aborted. */
    public void abort(ExecutionAnchor owner, PaimonCatalogProposal p) {
        transact(owner, p, (connection, intent, current) -> {
            if (accepted(connection, p)) throw new IllegalStateException("Cannot abort a published Paimon snapshot");
            if (!prepared(connection, p)) throw new IllegalStateException("No authoritative Paimon prepare");
            JdbcWriteCommitJournal.abortIntent(connection, intent);
        });
    }

    private void transact(ExecutionAnchor owner, PaimonCatalogProposal request, Action action) {
        transact(owner, (connection, intent) -> request, (connection, intent, proposal, current) -> {
            action.execute(connection, intent, current);
            return null;
        });
    }

    private <T> T transact(ExecutionAnchor owner, Resolver resolver, Decision<T> decision) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                fence(connection, owner);
                var intent = JdbcWriteCommitJournal.lockIntent(connection, owner.executionId());
                guard.requireWriteAuthority(connection, intent);
                guard.requireCatalog(connection, intent.tenantId());
                var request = resolver.resolve(connection, intent);
                requireIntent(owner, request, intent);
                boolean current = lockHead(connection, request, intent);
                T outcome = decision.decide(connection, intent, request, current);
                fence(connection, owner);
                connection.commit();
                return outcome;
            } catch (RuntimeException | SQLException failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Paimon catalog transaction outcome is unconfirmed", failure);
        }
    }

    private void fence(Connection c, ExecutionAnchor a) throws SQLException {
        security.fence().requireCurrent(c, a.executionId(), a.ownerId(), a.ownerIncarnation(), a.fencingToken());
    }

    private void requireIntent(ExecutionAnchor a, PaimonCatalogProposal p, WriteCommitEntry intent) {
        long base = p.parentSnapshot() == 0 ? -1 : p.parentSnapshot();
        if (!intent.commitFingerprint().equals(p.fingerprint()) || intent.baseSnapshotId() != base
                || !intent.catalogName().equals(deployment.catalog())
                || intent.ownerId() == null || intent.executionFencingToken() <= 0
                || a.fencingToken() < intent.executionFencingToken()
                || (a.fencingToken() == intent.executionFencingToken()
                        && !sameOwner(a, intent))) {
            throw new SecurityException("Paimon write has no matching current execution and journal authority");
        }
    }

    private static boolean sameOwner(ExecutionAnchor owner, WriteCommitEntry intent) {
        return owner.ownerId().equals(intent.ownerId()) && owner.ownerIncarnation().equals(intent.ownerIncarnation());
    }

    private boolean lockHead(Connection c, PaimonCatalogProposal p, WriteCommitEntry intent) throws SQLException {
        try (var lock = c.prepareStatement("SELECT * FROM paimon_catalog_heads WHERE table_uuid=? AND branch=? "
                + "AND catalog_name=? AND catalog_incarnation=? AND catalog_revision=? AND tenant_id=? FOR UPDATE")) {
            lock.setObject(1, p.tableUuid());
            lock.setString(2, p.branch());
            lock.setString(3, deployment.catalog());
            lock.setString(4, deployment.incarnation());
            lock.setLong(5, deployment.revision());
            lock.setString(6, intent.tenantId());
            try (var row = lock.executeQuery()) {
                if (!row.next() || !p.scope().tableRoot().equals(row.getString("table_root"))
                        || !p.scope().namespaceId().equals(row.getString("storage_namespace"))
                        || !intent.tableName().equals(
                                row.getString("schema_name") + "." + row.getString("table_name"))) {
                    throw new SecurityException("Paimon table is not owned by this exact deployment and tenant");
                }
                security.sdk().verify(intent, p, descriptor(c), row.getLong("schema_id"),
                        row.getString("schema_fingerprint"));
                return p.parentRevision().equals(row.getObject("reference_revision", UUID.class))
                        && p.parentSnapshot() == row.getLong("snapshot_id");
            }
        }
    }

    private SourceCatalogDeclaration descriptor(Connection c) throws SQLException {
        // The tenant/current deployment guard already holds FOR SHARE on this revision.
        try (var read = c.prepareStatement("SELECT provider,properties,allowed_tenants FROM catalog_definitions "
                + "WHERE name=? AND incarnation_id=? AND revision=?")) {
            read.setString(1, deployment.catalog());
            read.setString(2, deployment.incarnation());
            read.setLong(3, deployment.revision());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new SecurityException("Paimon catalog descriptor is no longer current");
                var properties = CanonicalJsonMapper.readValue(row.getString(2),
                        new com.fasterxml.jackson.core.type.TypeReference<java.util.Map<String, String>>() {});
                String allowed = row.getString(3);
                var tenants = allowed == null ? java.util.Set.<String>of() : CanonicalJsonMapper.readValue(allowed,
                        new com.fasterxml.jackson.core.type.TypeReference<java.util.Set<String>>() {});
                return new SourceCatalogDeclaration(deployment, row.getString(1), properties, tenants);
            } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
                throw new IllegalStateException("Invalid stored Paimon deployment descriptor", failure);
            }
        }
    }

    private static boolean prepared(Connection c, PaimonCatalogProposal p) throws SQLException {
        try (var read = c.prepareStatement("SELECT table_uuid,branch,parent_revision,parent_snapshot,request_digest,"
                + "request_wire,membership_digest FROM paimon_catalog_preparations WHERE fingerprint=?")) {
            read.setString(1, p.fingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next()) return false;
                if (!p.tableUuid().equals(row.getObject(1, UUID.class)) || !p.branch().equals(row.getString(2))
                        || !p.parentRevision().equals(row.getObject(3, UUID.class))
                        || p.parentSnapshot() != row.getLong(4)
                        || !java.util.Arrays.equals(hex(p.requestDigest()), row.getBytes(5))
                        || !java.util.Arrays.equals(p.requestWire(), row.getBytes(6))
                        || !java.util.Arrays.equals(hex(p.membershipDigest()), row.getBytes(7))) {
                    throw new IllegalStateException("Paimon durable prepare differs from this replay");
                }
                return true;
            }
        }
    }

    private static boolean accepted(Connection c, PaimonCatalogProposal p) throws SQLException {
        try (var read = c.prepareStatement("SELECT 1 FROM paimon_catalog_publications WHERE fingerprint=?")) {
            read.setString(1, p.fingerprint());
            try (var row = read.executeQuery()) {
                return row.next();
            }
        }
    }

    private static void requireWritable(WriteCommitEntry intent, boolean current) {
        if (!current || intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
            throw new IllegalStateException("Stale Paimon head or non-pending write");
        }
    }

    private static byte[] hex(String digest) { return HexFormat.of().parseHex(digest); }

    @FunctionalInterface private interface Resolver {
        PaimonCatalogProposal resolve(Connection connection, WriteCommitEntry intent) throws SQLException;
    }

    @FunctionalInterface private interface Decision<T> {
        T decide(Connection connection, WriteCommitEntry intent, PaimonCatalogProposal proposal, boolean current)
                throws SQLException;
    }

    @FunctionalInterface private interface Action {
        void execute(Connection connection, WriteCommitEntry intent, boolean current) throws SQLException;
    }
}
