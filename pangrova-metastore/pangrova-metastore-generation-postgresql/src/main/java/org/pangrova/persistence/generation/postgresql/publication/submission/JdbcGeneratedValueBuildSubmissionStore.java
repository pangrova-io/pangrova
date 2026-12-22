package org.pangrova.persistence.generation.postgresql.publication.submission;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;

import org.pangrova.persistence.generation.postgresql.publication.JdbcGeneratedValueDescriptorStore;
import org.pangrova.persistence.generation.postgresql.job.GeneratedValueSnapshotPinLedger;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;

import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;

/** Atomic canonical generated graph creation and COMMITTED redo-outbox acknowledgement. */
@org.pangrova.common.api.annotation.Internal
public final class JdbcGeneratedValueBuildSubmissionStore implements GeneratedValueBuildSubmissionStore {
    private final DataSource dataSource;
    private final GenerationTransactionAuthority transactionAuthority;
    private final GenerationJobSubmissionTransactions jobSubmissions;

    public JdbcGeneratedValueBuildSubmissionStore(
            DataSource dataSource, GenerationTransactionAuthority transactionAuthority,
            GenerationJobSubmissionTransactions jobSubmissions) {
        this.transactionAuthority = java.util.Objects.requireNonNull(transactionAuthority, "transactionAuthority");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.jobSubmissions = Objects.requireNonNull(jobSubmissions, "jobSubmissions");
    }

    @Override
    public GeneratedValueSnapshotPin reserveSnapshotPin(WriteCommitEntry write,
            GeneratedValueSnapshotPin.Reservation request) {
        return withSnapshotOwner(write, request, (connection, acknowledged) -> acknowledged
                ? GeneratedValueSnapshotPinLedger.requireBound(connection, request)
                : GeneratedValueSnapshotPinLedger.reserve(connection, request));
    }

    @Override
    public GeneratedValueSnapshotPin markSnapshotPinPinned(WriteCommitEntry write,
            GeneratedValueSnapshotPin.Reservation request, java.time.Instant now) {
        return withSnapshotOwner(write, request, (connection, acknowledged) -> acknowledged
                ? GeneratedValueSnapshotPinLedger.requireBound(connection, request)
                : GeneratedValueSnapshotPinLedger.markPinned(connection, request, now));
    }

    private GeneratedValueSnapshotPin withSnapshotOwner(WriteCommitEntry write,
            GeneratedValueSnapshotPin.Reservation request, SnapshotOperation operation) {
        requireOriginalSnapshot(write, request);
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                boolean acknowledged = lockCommittedWrite(connection, write);
                transactionAuthority.requireCurrent(connection, request.tenantId(),
                        request.authority().principal(), request.authority().authorizationScope());
                var result = operation.execute(connection, acknowledged);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Persist generated source hold failed", failure);
        }
    }

    @FunctionalInterface
    private interface SnapshotOperation {
        GeneratedValueSnapshotPin execute(Connection connection, boolean acknowledged) throws SQLException;
    }

    @Override
    public void submitCommittedBuilds(WriteCommitEntry write, List<GeneratedValueBuildSubmission> builds) {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                submit(connection, write, List.copyOf(builds));
                connection.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Persist generated write outbox failed", failure);
        }
    }

    private void submit(Connection connection, WriteCommitEntry write,
            List<GeneratedValueBuildSubmission> builds) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        if (write.state() != WriteCommitState.COMMITTED || builds.isEmpty()) {
            throw new IllegalArgumentException("Generated outbox requires a COMMITTED write and all declared builds");
        }
        if (lockCommittedWrite(connection, write)) {
            return;
        }
        for (var build : builds) {
            requireOriginalAuthority(write, build);
            requireOriginalSnapshot(write, build.snapshot());
            transactionAuthority.requireCurrent(connection, build.dispatchSpec());
        }
        var newDescriptors = new java.util.ArrayList<GeneratedValueBuildSubmission>();
        for (var build : builds) {
            boolean existing = existingGraph(connection, build);
            jobSubmissions.createJob(connection, build.job(), build.dispatchSpec(), build.pages());
            GeneratedValueSnapshotPinLedger.bind(connection, build);
            if (!existing) newDescriptors.add(build);
        }
        for (var build : newDescriptors) {
            JdbcGeneratedValueDescriptorStore.registerWithinTransaction(connection, build.descriptor());
        }
        try (var statement = connection.prepareStatement("UPDATE write_commit_journal "
                + "SET deferred_work_acknowledged=TRUE "
                + "WHERE query_id=? AND commit_fingerprint=? AND state='COMMITTED'")) {
            statement.setString(1, write.queryId());
            statement.setString(2, write.commitFingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Generated outbox lost its exact COMMITTED redo anchor");
            }
        }
    }

    /** Existing immutable graph replay must not move a newer descriptor target back to history. */
    private static boolean existingGraph(Connection connection, GeneratedValueBuildSubmission build)
            throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT state FROM artifact_build_jobs WHERE tenant_id=? AND job_id=? FOR UPDATE")) {
            statement.setString(1, build.job().tenantId());
            statement.setString(2, build.job().jobId());
            try (var result = statement.executeQuery()) {
                if (!result.next()) return false;
                if ("FAILED".equals(result.getString(1)) || "CANCELLED".equals(result.getString(1))) {
                    throw new IllegalStateException("Existing generated graph is terminal");
                }
                return true;
            }
        }
    }

    private static void requireOriginalAuthority(WriteCommitEntry write, GeneratedValueBuildSubmission build) {
        var dispatch = build.dispatchSpec();
        var scope = DeferredAuthorizationScopeCodec.decode(write.authorizationReceipt().authorizationScope());
        if (!write.tenantId().equals(dispatch.tenantId()) || !write.principal().equals(dispatch.principal())
                || !scope.equals(dispatch.authorizationScope())) {
            throw new AuthorizationDeniedException("Generated build differs from its original authenticated authority");
        }
    }

    private static void requireOriginalSnapshot(WriteCommitEntry write, GeneratedValueSnapshotPin.Reservation request) {
        var scope = DeferredAuthorizationScopeCodec.decode(write.authorizationReceipt().authorizationScope());
        if (write.state() != WriteCommitState.COMMITTED || !write.queryId().equals(request.source().queryId())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                        write.commitFingerprint(), request.source().commitFingerprint())
                || !write.tenantId().equals(request.tenantId())
                || !write.principal().equals(request.authority().principal())
                || !scope.equals(request.authority().authorizationScope())
                || !write.authorizationReceipt().declaration().table().toString().equals(request.sourceId())
                || (write.publication() != null
                        && !Long.toString(write.publication().publishedVersion()).equals(request.sourceSnapshot()))) {
            throw new AuthorizationDeniedException("Generated source hold differs from its original committed write");
        }
    }

    private static boolean lockCommittedWrite(Connection connection, WriteCommitEntry write) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT tenant_id,principal,deferred_authorization_scope,"
                + "published_version,manifest_sha256,"
                + "deferred_work_acknowledged "
                + "FROM write_commit_journal WHERE query_id=? AND commit_fingerprint=? "
                + "AND state='COMMITTED' FOR UPDATE")) {
            statement.setString(1, write.queryId());
            statement.setString(2, write.commitFingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !write.tenantId().equals(result.getString("tenant_id"))
                        || !write.principal().equals(result.getString("principal"))
                        || !write.authorizationReceipt().equals(DeferredAuthorizationScopeCodec.decodeWriteReceipt(
                                result.getBytes("deferred_authorization_scope")))) {
                    throw new AuthorizationDeniedException("Generated outbox has no matching authenticated anchor");
                }
                long version = result.getLong("published_version");
                boolean absent = result.wasNull();
                if ((write.publication() == null && !absent) || (write.publication() != null
                        && (absent || write.publication().publishedVersion() != version
                            || !java.security.MessageDigest.isEqual(
                                    write.publication().manifestSha256(), result.getBytes("manifest_sha256"))))) {
                    throw new AuthorizationDeniedException("Generated outbox differs from its accepted publication");
                }
                return result.getBoolean("deferred_work_acknowledged");
            }
        }
    }
}
