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
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import static org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonAcceptedRequests.requirePublication;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/**
 * Retention authority for immutable V178 publications. Logical owners call neither a mutable SDK
 * name nor physical deletion. Admission requires the current catalog; revocation uses immutable history.
 * No public connector route or physical-expiry permission is installed.
 */
@Internal
public final class JdbcPaimonRetainedPublications implements PaimonTaskReadAccess {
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

    /** Resolve the exact immutable accepted receipt for terminal owner release, never a read or pin grant. */
    public PaimonRetainedPublication resolveAccepted(UUID tableUuid, long snapshot, String readIdentity) {
        return transaction(c -> {
            var publication = JdbcPaimonAcceptedRequests.requireSnapshot(c, tableUuid, "main", snapshot);
            if (!publication.reference().readIdentity().equals(readIdentity)) {
                throw new IllegalStateException("Accepted Paimon publication differs from the retained reference");
            }
            return publication;
        });
    }

    /** Restore an already pinned immutable publication without capturing current HEAD or acquiring a new hold. */
    public PaimonRetainedPublication restore(PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner) {
        return transaction(c -> {
            requireCurrent(c, reference.deployment(), reference.tenant());
            var accepted = requirePublication(c, reference);
            requireOwner(c, accepted, ownerId(owner), false);
            return accepted;
        });
    }

    /** Admit only the exact accepted physical source; a revoked owner cannot be recreated. */
    public void pin(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        transaction(c -> {
            pin(c, expected, owner);
            return null;
        });
    }

    static void pin(Connection c, PaimonRetainedPublication expected, SnapshotPinOwner owner) throws SQLException {
        pin(c, expected, ownerId(owner));
    }

    static void pin(Connection c, PaimonRetainedPublication expected, String owner) throws SQLException {
        requireCurrent(c, expected.root());
        requireExpected(c, expected);
        reserveOwner(c, expected, owner, false);
        requireOwner(c, expected, owner, false);
    }

    /** Terminally revoke an uncertain owner, even after DROP/recreate. No physical deletion is granted. */
    public void revoke(PaimonRetainedPublication expected, SnapshotPinOwner owner) {
        transaction(c -> {
            revoke(c, expected, ownerId(owner));
            return null;
        });
    }

    static void revoke(Connection c, PaimonRetainedPublication expected, String owner) throws SQLException {
        requireExpected(c, expected);
        reserveOwner(c, expected, owner, true);
        if (!requireOwner(c, expected, owner, true)) {
            try (var update = c.prepareStatement("UPDATE paimon_retained_publication_owners "
                    + "SET revoked_at=clock_timestamp() WHERE tenant_id=? AND owner_id=? AND revoked_at IS NULL")) {
                bindOwner(update, expected, owner);
                if (update.executeUpdate() != 1) throw new IllegalStateException("Paimon owner changed");
            }
        }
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

    /** An exact point read in the original immutable publication, not a storage LIST or HEAD. */
    public List<CatalogObjectMembership.Receipt> memberWindow(PaimonRetainedPublication expected,
            SnapshotPinOwner owner, String uri) {
        return transaction(c -> {
            requireReadable(c, expected, owner);
            return JdbcPaimonAcceptedRequests.memberWindow(c, expected, uri, PaimonRetainedFileRead.MAX_BATCH);
        });
    }

    /** Confirm one SDK-selected immutable receipt through the same bounded cohort transaction. */
    public PaimonRetainedFileRead requireFile(PaimonRetainedPublication expected, SnapshotPinOwner owner,
            PaimonRetainedFileRead.Candidate candidate) {
        return requireFiles(expected, owner, List.of(candidate)).get(0);
    }

    /** Confirm every exact selected ordinal under one current declaration and retained owner transaction. */
    public List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication expected, SnapshotPinOwner owner,
            List<PaimonRetainedFileRead.Candidate> candidates) {
        var batch = List.copyOf(candidates);
        if (batch.isEmpty() || batch.size() > PaimonRetainedFileRead.MAX_BATCH) {
            throw new IllegalArgumentException("Paimon selected file batch exceeds its bounded membership lookup");
        }
        var ordinals = new java.util.HashSet<Long>();
        for (var candidate : batch) {
            for (long ordinal : candidate.ordinals()) {
                if (ordinal >= expected.memberCount() || !ordinals.add(ordinal)
                        || ordinals.size() > PaimonRetainedFileRead.MAX_BATCH) {
                    throw new IllegalArgumentException(
                            "Paimon selected file ordinal is outside, repeats or exceeds the publication batch");
                }
            }
        }
        return transaction(c -> {
            requireReadable(c, expected, owner);
            var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, expected.root().deployment());
            for (var candidate : batch) {
                var fingerprint = candidate.descriptor().getCatalog().getConfigurationFingerprint();
                if (!CatalogDeploymentFingerprint.matches(fingerprint, declaration)) {
                    throw new SecurityException(
                            "Paimon selected file differs from the current retained catalog declaration");
                }
            }
            var members = JdbcPaimonAcceptedRequests.selectedMembers(c, expected, ordinals);
            return batch.stream().map(candidate ->
                    new PaimonRetainedFileRead(expected, candidate,
                            candidate.ordinals().stream().map(members::get).toList())).toList();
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
            return JdbcPaimonAcceptedRequests.accepted(c, expected);
        });
    }

    @Override
    public void requireOriginal(OriginalSdkWriteAdmission.Paimon admission) {
        transaction(c -> {
            if (admission.selection().parent().isPresent()) {
                requireTaskReadable(c, admission);
            } else {
                JdbcOriginalWorkerIssuance.requireActive(c, admission.allocation());
                requireEmptyTask(c, admission.selection());
            }
            return null;
        });
    }

    @Override
    public void requireOriginal(OriginalSdkWriteAdmission.PaimonFixed admission) {
        transaction(c -> {
            if (admission.selection().parent().isPresent()) {
                requireTaskReadable(c, admission);
            } else {
                JdbcOriginalWorkerIssuance.requireActive(c, admission.allocation());
                requireEmptyTask(c, admission.selection());
            }
            return null;
        });
    }

    private static void requireEmptyTask(Connection c, PaimonAppendSelection original) throws SQLException {
        var root = original.root();
        requireCurrent(c, root);
        var head = JdbcPaimonInitialSchemas.head(c, root.deployment(), root.tenant(), root.tableUuid(), false);
        if (!head.root().equals(root) || !head.revision().equals(original.revision())
                || head.snapshot() != 0 || !head.seed().equals(original.seed())) {
            throw new IllegalStateException("Paimon initial task differs from its exact original empty head");
        }
    }

    /** Restore the original accepted bytes under the exact original live task root, not a second pin owner. */
    @Override
    public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission) {
        return transaction(c -> {
            var parent = requireTaskReadable(c, admission);
            return JdbcPaimonAcceptedRequests.accepted(c, parent);
        });
    }

    /** Bounded membership page from the same exact original live task root. */
    @Override
    public List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.Paimon admission,
            long start, int limit) {
        if (start < 0 || limit <= 0 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon task membership page");
        }
        return transaction(c -> {
            var parent = requireTaskReadable(c, admission);
            if (start > parent.memberCount()) throw new IllegalArgumentException("Paimon task member ordinal");
            return JdbcPaimonAcceptedRequests.members(c, parent, start, limit);
        });
    }

    @Override
    public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.PaimonFixed admission) {
        return transaction(c -> JdbcPaimonAcceptedRequests.accepted(c, requireTaskReadable(c, admission)));
    }

    @Override
    public List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.PaimonFixed admission,
            long start, int limit) {
        if (start < 0 || limit <= 0 || limit > MAX_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon fixed task membership page");
        }
        return transaction(c -> {
            var parent = requireTaskReadable(c, admission);
            if (start > parent.memberCount()) throw new IllegalArgumentException("Paimon member ordinal");
            return JdbcPaimonAcceptedRequests.members(c, parent, start, limit);
        });
    }

    private static PaimonRetainedPublication requireTaskReadable(Connection c,
            OriginalSdkWriteAdmission.PaimonFixed owner) throws SQLException {
        UUID event = JdbcOriginalWorkerIssuance.requireActive(c, owner.allocation());
        return requireTaskReadable(c, owner.selection(), owner.allocation().original(), event);
    }

    private static PaimonRetainedPublication requireTaskReadable(Connection c, OriginalSdkWriteAdmission.Paimon owner)
            throws SQLException {
        UUID event = JdbcOriginalWorkerIssuance.requireActive(c, owner.allocation());
        return requireTaskReadable(c, owner.selection(), owner.allocation(), event);
    }

    private static PaimonRetainedPublication requireTaskReadable(Connection c, PaimonAppendSelection selection,
            PaimonIssuedWrite original, UUID event) throws SQLException {
        var parent = selection.parent().orElseThrow();
        requireCurrent(c, parent.root());
        requireExpected(c, parent);
        if (!selection.seed().equals(JdbcPaimonInitialSchemas.require(c, selection.root()))) {
            throw new IllegalStateException("Paimon task source differs from original enrolled SDK schema");
        }
        if (selection.root().followsOriginal(parent.root())) {
            var prior = JdbcPaimonInitialSchemas.acceptedSeed(c, parent);
            if (!selection.parentSeedSha256().equals(prior.sha256())
                    || !selection.parentSchemaUri().equals(prior.objectUri())) {
                throw new IllegalStateException("Paimon parent declaration differs from its exact task admission");
            }
        } else {
            JdbcPaimonInitialSchemas.requireAcceptedSeed(c, parent, selection.seed());
        }
        try (var read = c.prepareStatement("""
                SELECT 1 FROM managed_source_task_read_roots r
                JOIN managed_source_task_drain_evidence e ON e.issuance_event_id=r.issuance_event_id
                    AND e.source_format='PAIMON' AND e.issuance_state='PENDING_RECEIPT'
                WHERE r.issuance_event_id=? AND r.source_format='PAIMON' AND r.fingerprint=?
                  AND r.execution_id=? AND r.task_id=? AND r.attempt_sha256=?
                  AND r.drained_at IS NULL AND r.execution_drained_at IS NULL
                FOR SHARE OF r
                """)) {
            read.setObject(1, event);
            read.setString(2, parent.fingerprint());
            read.setString(3, original.executionId());
            read.setString(4, original.taskId());
            read.setString(5, original.attemptSha256());
            try (var row = read.executeQuery()) {
                if (!row.next() || row.next()) {
                    throw new IllegalStateException("Paimon parent has no exact active original task root");
                }
            }
        }
        return parent;
    }

    private static void requireReadable(Connection c, PaimonRetainedPublication expected, SnapshotPinOwner owner)
            throws SQLException {
        requireReadable(c, expected, ownerId(owner));
    }

    static void requireReadable(Connection c, PaimonRetainedPublication expected, String owner) throws SQLException {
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

    private static void reserveOwner(Connection c, PaimonRetainedPublication expected, String owner,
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

    private static boolean requireOwner(Connection c, PaimonRetainedPublication expected, String owner,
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

    private static String ownerId(SnapshotPinOwner owner) {
        String id = owner.id();
        if (!SnapshotPinOwner.fromId(id).equals(owner)
                || id.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_OWNER_BYTES) {
            throw new IllegalArgumentException("Noncanonical or oversized Paimon retention owner");
        }
        return id;
    }

    private static void bindOwner(java.sql.PreparedStatement statement, PaimonRetainedPublication expected,
            String id) throws SQLException {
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

    @FunctionalInterface private interface Connections {
        Connection open() throws SQLException;
    }

    @FunctionalInterface private interface Work<T> {
        T run(Connection c) throws SQLException;
    }
}
