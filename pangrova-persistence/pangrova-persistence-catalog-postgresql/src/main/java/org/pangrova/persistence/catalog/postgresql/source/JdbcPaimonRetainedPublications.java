package org.pangrova.persistence.catalog.postgresql.source;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import static org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonAcceptedRequests.requirePublication;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/**
 * Retention authority for immutable V178 publications. Logical owners call neither a mutable SDK
 * name nor physical deletion. Admission requires the current catalog; revocation uses immutable history.
 * No public connector route or physical-expiry permission is installed.
 */
@Internal
public final class JdbcPaimonRetainedPublications {
    private static final int MAX_PAGE = 256;
    private static final int MAX_OWNER_BYTES = 512;
    private final Connections connections;

    public JdbcPaimonRetainedPublications(DataSource data) {
        connections = Objects.requireNonNull(data)::getConnection;
    }

    /** Observe a known reference revision, not the current same-name table. */
    public PaimonRetainedPublication observe(Root root, UUID revision, long snapshot) {
        return transaction(c -> {
            requireCurrent(c, root);
            return requirePublication(c, root, revision, snapshot);
        });
    }

    /** Restore an already pinned immutable publication without capturing current HEAD or acquiring a new hold. */
    public PaimonRetainedPublication restore(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner) {
        return transaction(c -> {
            requireCurrent(c, reference.deployment(), reference.tenant());
            var accepted = requirePublication(c, reference);
            requireOwner(c, accepted, owner, false);
            return accepted;
        });
    }

    /** Admit only the exact accepted physical source; a revoked owner cannot be recreated. */
    public void pin(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        transaction(c -> {
            requireCurrent(c, expected.root());
            requireExpected(c, expected);
            reserveOwner(c, expected, owner, false);
            requireOwner(c, expected, owner, false);
            return null;
        });
    }

    /** Terminally revoke an uncertain owner, even after DROP/recreate. No physical deletion is granted. */
    public void revoke(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        transaction(c -> {
            requireExpected(c, expected);
            reserveOwner(c, expected, owner, true);
            if (!requireOwner(c, expected, owner, true)) {
                try (var update = c.prepareStatement("UPDATE paimon_retained_publication_owners "
                        + "SET revoked_at=clock_timestamp() WHERE tenant_id=? AND owner_id=? AND revoked_at IS NULL")) {
                    bindOwner(update, expected, owner);
                    if (update.executeUpdate() != 1) throw new IllegalStateException("Paimon owner changed");
                }
            }
            return null;
        });
    }

    /** A retained owner is an admission check, not proof that a Native task drained. */
    public void validate(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        transaction(c -> {
            requireReadable(c, expected, owner);
            return null;
        });
    }

    /** Only admitted bounded physical membership; the ordinal is not a delivered row cursor. */
    public List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication expected, SnapshotPinOwner owner,
            long start, int limit) {
        if (start < 0 || start > expected.memberCount() || limit <= 0 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon membership page");
        }
        return transaction(c -> {
            requireReadable(c, expected, owner);
            return JdbcPaimonAcceptedRequests.members(c, expected, start, limit);
        });
    }

    /** Confirm the SDK-selected immutable receipt at its canonical ordinal under the retained owner. */
    public PaimonRetainedFileRead requireFile(PaimonRetainedPublication expected, SnapshotPinOwner owner,
            PaimonRetainedFileRead.Candidate candidate) {
        if (candidate.ordinal() >= expected.memberCount()) {
            throw new IllegalArgumentException("Paimon selected file ordinal is outside the accepted publication");
        }
        return transaction(c -> {
            requireReadable(c, expected, owner);
            var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, expected.root().deployment());
            if (!CatalogDeploymentFingerprint.matches(candidate.descriptor().getCatalog().getConfigurationFingerprint(),
                    declaration)) {
                throw new SecurityException(
                        "Paimon selected file differs from the current retained catalog declaration");
            }
            var member = JdbcPaimonAcceptedRequests.members(c, expected, candidate.ordinal(), 1).get(0);
            return new PaimonRetainedFileRead(expected, candidate, member);
        });
    }

    /** Exact admitted SDK request bytes independent of the live head. */
    public byte[] requestWire(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        return acceptedRequest(expected, owner).original().requestWire();
    }

    /** Rehydrate original typed evidence for a current retained reader, never lookup by mutable name. */
    public PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        return transaction(c -> {
            requireReadable(c, expected, owner);
            return new PaimonAcceptedRequest(expected, JdbcPaimonAcceptedRequests.original(c, expected));
        });
    }

    private static void requireReadable(Connection c, PaimonRetainedPublication expected, SnapshotPinOwner owner)
            throws SQLException {
        requireCurrent(c, expected.root());
        requireExpected(c, expected);
        requireOwner(c, expected, owner, false);
    }

    private static void requireExpected(Connection c, PaimonRetainedPublication expected) throws SQLException {
        if (!expected.equals(requirePublication(c, expected.root(), expected.revision(), expected.snapshot()))) {
            throw new IllegalStateException("Accepted publication differs from its exact physical root");
        }
    }

    private static void requireCurrent(Connection c, Root root) throws SQLException {
        requireCurrent(c, root.deployment(), root.tenant());
    }

    private static void requireCurrent(Connection c, SourceCatalogDeployment deployment, String tenant)
            throws SQLException {
        try (var query = c.prepareStatement("SELECT 1 FROM catalog_definitions WHERE name=? AND incarnation_id=? "
                + "AND revision=? AND provider='paimon' AND state='ACTIVE' "
                + "AND (allowed_tenants IS NULL OR allowed_tenants='[]'::jsonb OR allowed_tenants ?? ?) FOR SHARE")) {
            query.setString(1, deployment.catalog());
            query.setString(2, deployment.incarnation());
            query.setLong(3, deployment.revision());
            query.setString(4, tenant);
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw new SecurityException("Paimon catalog deployment or tenant is no longer current");
                }
            }
        }
    }

    private static void reserveOwner(Connection c, PaimonRetainedPublication expected, SnapshotPinOwner owner,
            boolean revoke) throws SQLException {
        try (var insert = c.prepareStatement("INSERT INTO paimon_retained_publication_owners "
                + "(tenant_id,owner_id,fingerprint,revoked_at) "
                + "VALUES(?,?,?,CASE WHEN ? THEN clock_timestamp() ELSE NULL END) "
                + "ON CONFLICT(tenant_id,owner_id) DO NOTHING")) {
            bindOwner(insert, expected, owner);
            insert.setString(3, expected.fingerprint());
            insert.setBoolean(4, revoke);
            insert.executeUpdate();
        }
    }

    private static boolean requireOwner(Connection c, PaimonRetainedPublication expected, SnapshotPinOwner owner,
            boolean allowRevoked) throws SQLException {
        try (var query = c.prepareStatement("SELECT fingerprint,revoked_at FROM paimon_retained_publication_owners "
                + "WHERE tenant_id=? AND owner_id=? FOR UPDATE")) {
            bindOwner(query, expected, owner);
            try (var row = query.executeQuery()) {
                if (!row.next() || !expected.fingerprint().equals(row.getString("fingerprint"))) {
                    throw new IllegalStateException("Paimon retained owner belongs to another publication");
                }
                if (row.getTimestamp("revoked_at") != null) {
                    if (!allowRevoked) throw new IllegalStateException("Paimon retained owner was terminally revoked");
                    return true;
                }
                return false;
            }
        }
    }

    private static void bindOwner(java.sql.PreparedStatement statement, PaimonRetainedPublication expected,
            SnapshotPinOwner owner) throws SQLException {
        String id = owner.id();
        if (!SnapshotPinOwner.fromId(id).equals(owner)
                || id.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_OWNER_BYTES) {
            throw new IllegalArgumentException("Noncanonical or oversized Paimon retention owner");
        }
        statement.setString(1, expected.root().tenant());
        statement.setString(2, id);
    }

    private <T> T transaction(Work<T> work) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                T result = work.run(c);
                c.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Paimon retained owner transaction outcome is unconfirmed", failure);
        }
    }

    @FunctionalInterface private interface Connections { Connection open() throws SQLException; }

    @FunctionalInterface private interface Work<T> { T run(Connection c) throws SQLException; }
}
