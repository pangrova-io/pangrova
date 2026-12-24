package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Public Stage intent backed by the same durable owner fence as V160. */
public final class JdbcStageImportJobStore implements StageImportJobStore {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final String FIND_JOB = """
                SELECT submission_json::text,discovered_at,manifest_sha256,cancel_requested,terminal,
                       child_submission_started,
                       (SELECT abort_code FROM stage_import_manifests m WHERE m.import_id=j.import_id)
                FROM stage_import_jobs j WHERE import_id=? AND intake_sealed
                """;
    private static final String LOCK_JOB = FIND_JOB + " FOR UPDATE";
    private static final int MAX_RUNNABLE = 256;
    private final JdbcConnectionSource connections;
    private final ExecutionTransactionFence executions;

    /** Uses the actual repository connection and backend-issued execution fence. */
    public JdbcStageImportJobStore(DataSource source, ExecutionTransactionFence executions) {
        this.connections = Objects.requireNonNull(source)::getConnection;
        this.executions = Objects.requireNonNull(executions);
    }

    @Override
    public Job submit(Submission submission, UserIdentity identity) {
        if (!submission.principal().equals(identity.principal())) throw denied();
        return transaction(null, connection -> {
            JdbcStageDiscoveryRejections.requireAuthority(connection);
            try (var insert = connection.prepareStatement("""
                    INSERT INTO stage_import_jobs(import_id,tenant_id,principal,execution_id,submission_json)
                    VALUES(?,?,?,?,?::jsonb) ON CONFLICT(import_id) DO NOTHING
                    """)) {
                insert.setObject(1, submission.importId());
                insert.setString(2, submission.tenantId());
                insert.setString(3, submission.principal());
                insert.setString(4, submission.executionId());
                insert.setString(5, encode(submission));
                insert.executeUpdate();
            }
            Job job = required(connection, submission.importId(), true);
            if (!job.submission().equals(submission)) throw denied();
            return job;
        });
    }

    /** Retires only expired undispatched drafts. No provider operation or physical retirement can be issued. */
    public int expireUnsealedIntakes(int limit) {
        return transaction(null, connection -> JdbcStageImportIntake.expire(connection, limit));
    }

    @Override
    public IntakeReceipt intake(Submission submission, IntakePage page, Runnable reauthorize) {
        return transaction(null, connection -> JdbcStageImportIntake.store(connection, submission, page,
                reauthorize));
    }

    @Override
    public Job sealIntake(UUID id, String tenantId, String principal,
            java.util.function.Consumer<Submission> reauthorize) {
        return transaction(null, connection -> {
            JdbcStageImportIntake.seal(connection, id, tenantId, principal, reauthorize);
            return required(connection, id, true);
        });
    }

    @Override
    public Optional<Job> find(UUID id, String tenantId, String principal) {
        return transaction(null, connection -> read(connection, id, false)
                .filter(job -> matches(job, tenantId, principal)));
    }

    @Override
    public Optional<SourcePage> sources(UUID id, String tenantId, String principal, int offset, int limit) {
        StageImportJobStore.requirePage(offset, limit);
        try (var connection = connections.open()) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                var job = read(connection, id, false).filter(value -> matches(value, tenantId, principal));
                var page = job.isEmpty() ? Optional.<SourcePage>empty() : Optional.of(
                        JdbcStageJobSourceProgress.read(connection, job.orElseThrow(), offset, limit));
                connection.commit();
                return page;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new FileStorageException("Stage source progress read failed", failure);
        }
    }

    @Override
    public Job cancel(UUID id, String tenantId, UserIdentity identity) {
        return transaction(null, connection -> {
            var job = required(connection, id, true);
            if (!matches(job, tenantId, identity.principal())) throw denied();
            if (job.terminal().isPresent()) return job;
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_jobs SET cancel_requested=TRUE,next_poll_at=clock_timestamp()
                    WHERE import_id=? AND terminal IS NULL
                    """)) {
                update.setObject(1, id);
                update.executeUpdate();
            }
            return required(connection, id, true);
        });
    }

    @Override
    public List<UUID> runnable(StagePublicationMode mode, int limit) {
        return runnable(mode, limit, false);
    }

    @Override
    public List<UUID> runnable(StagePublicationMode mode, int limit, boolean includeFrozenWrites) {
        Objects.requireNonNull(mode, "Stage publication mode");
        if (includeFrozenWrites && mode != StagePublicationMode.EXACT_VERSIONED) {
            throw new IllegalArgumentException("Only the private exact Stage queue can include frozen writes");
        }
        if (limit < 1 || limit > MAX_RUNNABLE) throw new IllegalArgumentException("Invalid Stage poll bound");
        return transaction(null, connection -> {
            try (var query = connection.prepareStatement("""
                    SELECT job.import_id FROM stage_import_jobs job
                    WHERE job.intake_sealed AND job.terminal IS NULL AND job.next_poll_at<=clock_timestamp()
                        AND job.submission_json->>'publicationMode'=?
                        AND (? OR job.submission_json->>'publicationMode'<>'EXACT_VERSIONED' OR NOT EXISTS (
                            SELECT 1 FROM stage_import_write_bindings frozen WHERE frozen.import_id=job.import_id
                                AND frozen.publication_mode='EXACT_VERSIONED'))
                    ORDER BY job.next_poll_at,job.created_at,job.import_id LIMIT ?
                    """)) {
                query.setString(1, mode.name());
                query.setBoolean(2, includeFrozenWrites);
                query.setInt(3, limit);
                try (var rows = query.executeQuery()) {
                    var ids = new ArrayList<UUID>();
                    while (rows.next()) ids.add(rows.getObject(1, UUID.class));
                    return List.copyOf(ids);
                }
            }
        });
    }

    @Override
    public Job owned(UUID id, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> requireOwned(connection, id, anchor));
    }

    @Override
    public PollState poll(UUID id, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var header = requireOwnedHeader(connection, id, anchor);
            if (header.sealed() || header.terminal()) return fullJob(connection, id, header);
            var next = header.cancelled() ? Optional.<String>empty()
                    : firstMissingSource(connection, id, header.submission());
            return new DiscoveryStep(header.submission(), next, header.cancelled());
        });
    }

    private static Optional<String> firstMissingSource(Connection connection, UUID id, Submission submission)
            throws SQLException {
        // The decoded Java selection supplies the original UTF-16 order even for historically unordered
        // stored JSON. The existing discovery primary key is the only positive-membership authority.
        var requested = connection.createArrayOf("text", submission.relativePaths().toArray(String[]::new));
        try (var query = connection.prepareStatement("""
                SELECT requested.path FROM unnest(?::text[]) WITH ORDINALITY AS requested(path, ordinal)
                WHERE NOT EXISTS (SELECT 1 FROM stage_import_job_discovery observed
                    WHERE observed.import_id=? AND observed.relative_path=requested.path)
                ORDER BY requested.ordinal LIMIT 1
                """)) {
            query.setArray(1, requested);
            query.setObject(2, id);
            try (var rows = query.executeQuery()) {
                return rows.next() ? Optional.of(rows.getString(1)) : Optional.empty();
            }
        } finally {
            requested.free();
        }
    }

    @Override
    public void checkpointDiscovery(UUID id, StageImportManifest.Source discovered, ExecutionAnchor anchor,
            Runnable reauthorize) {
        transaction(anchor, connection -> {
            recordDiscovery(connection, id, discovered, anchor, reauthorize);
            return null;
        });
    }

    @Override
    public Job discover(UUID id, StageImportManifest.Source discovered, ExecutionAnchor anchor) {
        return discover(id, discovered, anchor, () -> {});
    }

    @Override
    public Job discover(UUID id, StageImportManifest.Source discovered, ExecutionAnchor anchor,
            Runnable reauthorize) {
        return transaction(anchor, connection -> {
            recordDiscovery(connection, id, discovered, anchor, reauthorize);
            return required(connection, id, true);
        });
    }

    private static void recordDiscovery(Connection connection, UUID id, StageImportManifest.Source discovered,
            ExecutionAnchor anchor, Runnable reauthorize) throws SQLException {
        reauthorize.run();
        var header = requireOwnedHeader(connection, id, anchor);
        if (header.cancelled() || header.terminal()
                || !header.submission().relativePaths().contains(discovered.relativePath())
                || !header.submission().matchesExpectedSource(discovered)) throw denied();
        try (var query = connection.prepareStatement("""
                SELECT source_json::text FROM stage_import_job_discovery WHERE import_id=? AND relative_path=?
                """)) {
            query.setObject(1, id);
            query.setString(2, discovered.relativePath());
            try (var rows = query.executeQuery()) {
                if (rows.next()) {
                    if (!decode(rows.getString(1), StageImportManifest.Source.class).equals(discovered)) throw denied();
                    return;
                }
            }
        }
        if (header.sealed()) throw denied();
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_job_discovery(import_id,relative_path,source_json)
                VALUES(?,?,?::jsonb)
                """)) {
            insert.setObject(1, id);
            insert.setString(2, discovered.relativePath());
            insert.setString(3, encode(discovered));
            if (insert.executeUpdate() != 1) throw denied();
        }
    }

    @Override
    public Job rejectDiscovery(UUID id, FileStat observed, ExecutionAnchor anchor) {
        return rejectDiscovery(id, observed, anchor, () -> {});
    }

    @Override
    public Job rejectDiscovery(UUID id, FileStat observed, ExecutionAnchor anchor,
            Runnable reauthorize) {
        return transaction(anchor, connection -> {
            reauthorize.run();
            var job = requireOwned(connection, id, anchor);
            var rejection = JdbcStageDiscoveryRejections.rejection(job.submission(), observed);
            if (job.manifest().isPresent() || job.childSubmissionStarted() || job.cancelRequested()
                    || job.discovered().stream().anyMatch(source -> source.relativePath().equals(observed.path()))) {
                throw denied();
            }
            if (job.terminal().isPresent()) {
                var prior = JdbcStageDiscoveryRejections.require(connection, job.submission());
                if (job.terminal().orElseThrow() != StageImportTerminal.ABORTED || !prior.equals(rejection)) {
                    throw denied();
                }
                return job;
            }
            JdbcStageDiscoveryRejections.retain(connection, id, rejection);
            var rejected = required(connection, id, true);
            if (rejected.terminal().filter(value -> value == StageImportTerminal.ABORTED).isEmpty()) throw denied();
            return rejected;
        });
    }

    @Override
    public Job sealDiscovery(UUID id, ExecutionAnchor anchor) {
        return sealDiscovery(id, anchor, () -> {});
    }

    @Override
    public Job sealDiscovery(UUID id, ExecutionAnchor anchor,
            Runnable reauthorize) {
        return transaction(anchor, connection -> {
            reauthorize.run();
            var job = requireOwned(connection, id, anchor);
            requireOpen(job);
            if (job.manifest().isPresent()) return job;
            Instant discoveredAt;
            try (var query = connection.prepareStatement("SELECT clock_timestamp()");
                    var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
                discoveredAt = rows.getTimestamp(1).toInstant();
            }
            var manifest = job.submission().manifest(discoveredAt, job.discovered());
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_jobs SET discovered_at=?,manifest_sha256=?
                    WHERE import_id=? AND discovered_at IS NULL AND NOT cancel_requested AND terminal IS NULL
                    """)) {
                update.setTimestamp(1, java.sql.Timestamp.from(discoveredAt));
                update.setString(2, manifest.sha256());
                update.setObject(3, id);
                if (update.executeUpdate() != 1) throw denied();
            }
            return required(connection, id, true);
        });
    }

    @Override
    public boolean allowChildSubmission(UUID id, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var job = requireOwned(connection, id, anchor);
            if (job.submission().publicationMode() != StagePublicationMode.GOVERNED_CONTENT
                    || job.cancelRequested() || job.terminal().isPresent() || job.manifest().isEmpty()) return false;
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM stage_import_write_bindings b
                    JOIN stage_import_manifests m ON m.import_id=b.import_id
                    WHERE b.import_id=? AND m.manifest_sha256=? AND NOT m.aborted AND m.snapshot_version IS NULL
                    """)) {
                query.setObject(1, id);
                query.setString(2, job.manifest().orElseThrow().sha256());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw denied();
                }
            }
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_jobs SET child_submission_started=TRUE
                    WHERE import_id=? AND NOT cancel_requested AND terminal IS NULL
                    """)) {
                update.setObject(1, id);
                return update.executeUpdate() == 1;
            }
        });
    }

    @Override
    public Job finish(UUID id, StageImportTerminal terminal, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            Job job = requireOwned(connection, id, anchor);
            if (job.terminal().isPresent()) {
                if (job.terminal().orElseThrow() != terminal) throw denied();
                return job;
            }
            requireTerminalEvidence(connection, job, terminal);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_jobs SET terminal=? WHERE import_id=? AND terminal IS NULL
                    """)) {
                update.setString(1, terminal.name());
                update.setObject(2, id);
                if (update.executeUpdate() != 1) throw denied();
            }
            return required(connection, id, true);
        });
    }

    private static void requireTerminalEvidence(Connection connection, Job job, StageImportTerminal terminal)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT manifest_sha256,snapshot_version,aborted
                FROM stage_import_manifests WHERE import_id=? FOR SHARE
                """)) {
            query.setObject(1, job.submission().importId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    if (terminal != StageImportTerminal.ABORTED || !job.cancelRequested()
                        || job.manifest().isPresent()) {
                        throw denied();
                    }
                    return;
                }
                if (job.manifest().isEmpty() || !rows.getString(1).equals(job.manifest().orElseThrow().sha256())) {
                    throw denied();
                }
                boolean published = rows.getObject(2) != null && !rows.getBoolean(3);
                boolean aborted = rows.getBoolean(3) && rows.getObject(2) == null;
                if (terminal == StageImportTerminal.PUBLISHED ? !published : !aborted) throw denied();
            }
        }
    }

    @Override
    public void defer(UUID id, ExecutionAnchor anchor) {
        transaction(anchor, connection -> {
            requireOwnedHeader(connection, id, anchor);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_jobs SET next_poll_at=clock_timestamp()+INTERVAL '1 second'
                    WHERE import_id=? AND terminal IS NULL
                    """)) {
                update.setObject(1, id);
                update.executeUpdate();
            }
            return null;
        });
    }

    private record JobHeader(Submission submission, Instant discoveredAt, String manifestSha256, boolean cancelled,
            String terminalState, boolean childStarted, String abortCode) {
        boolean sealed() { return discoveredAt != null; }
        boolean terminal() { return terminalState != null; }
    }

    private static JobHeader requireOwnedHeader(Connection connection, UUID id, ExecutionAnchor anchor)
            throws SQLException {
        var header = readHeader(connection, id, true).orElseThrow(JdbcStageImportJobStore::denied);
        if (!header.submission().executionId().equals(anchor.executionId())) throw denied();
        return header;
    }

    private static Job requireOwned(Connection connection, UUID id, ExecutionAnchor anchor) throws SQLException {
        return fullJob(connection, id, requireOwnedHeader(connection, id, anchor));
    }

    private static void requireOpen(Job job) {
        if (job.cancelRequested() || job.terminal().isPresent()) throw denied();
    }

    private static boolean matches(Job job, String tenant, String principal) {
        return job.submission().tenantId().equals(tenant) && job.submission().principal().equals(principal);
    }

    private static Job required(Connection connection, UUID id, boolean lock) throws SQLException {
        return read(connection, id, lock).orElseThrow(JdbcStageImportJobStore::denied);
    }

    private static Optional<Job> read(Connection connection, UUID id, boolean lock) throws SQLException {
        var header = readHeader(connection, id, lock);
        return header.isEmpty() ? Optional.empty() : Optional.of(fullJob(connection, id, header.orElseThrow()));
    }

    private static Optional<JobHeader> readHeader(Connection connection, UUID id, boolean lock) throws SQLException {
        try (var query = lock ? connection.prepareStatement(LOCK_JOB) : connection.prepareStatement(FIND_JOB)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var timestamp = rows.getTimestamp(2);
                return Optional.of(new JobHeader(decodeSubmission(rows.getString(1)),
                        timestamp == null ? null : timestamp.toInstant(), rows.getString(3), rows.getBoolean(4),
                        rows.getString(5), rows.getBoolean(6), rows.getString(7)));
            }
        }
    }

    private static Job fullJob(Connection connection, UUID id, JobHeader header) throws SQLException {
        var submission = header.submission();
        var discovered = sources(connection, id);
        if (!discovered.stream().allMatch(submission::matchesExpectedSource)) throw denied();
        Optional<StageImportManifest> manifest = header.sealed() ? Optional.of(
                submission.manifest(header.discoveredAt(), discovered)) : Optional.empty();
        if (manifest.isPresent() && !manifest.orElseThrow().sha256().equals(header.manifestSha256())) throw denied();
        Failure failure = header.abortCode() == null ? null : new ChildFailure(header.abortCode());
        if ("ABORTED".equals(header.terminalState()) && !header.cancelled() && manifest.isEmpty()) {
            if (header.childStarted() || failure != null) throw denied();
            var rejection = JdbcStageDiscoveryRejections.require(connection, submission);
            failure = new DiscoveryFailure(rejection.observed().relativePath(), rejection.failureCode());
        }
        return new Job(submission, discovered, manifest, header.cancelled(), header.childStarted(),
                header.terminal() ? Optional.of(StageImportTerminal.valueOf(header.terminalState()))
                        : Optional.empty(), failure);
    }

    private static List<StageImportManifest.Source> sources(Connection connection, UUID id) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT relative_path,source_json::text FROM stage_import_job_discovery
                WHERE import_id=? ORDER BY relative_path
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                var discovered = new ArrayList<StageImportManifest.Source>();
                while (rows.next()) {
                    var entry = decode(rows.getString(2), StageImportManifest.Source.class);
                    if (!entry.relativePath().equals(rows.getString(1))) throw denied();
                    discovered.add(entry);
                }
                return List.copyOf(discovered);
            }
        }
    }

    static String encode(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new FileStorageException("Cannot encode Stage import job", failure);
        }
    }

    static Submission decodeSubmission(String value) {
        try {
            return JSON.readerFor(Submission.class).with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .readValue(value);
        } catch (JsonProcessingException failure) {
            throw new FileStorageException("Cannot decode typed Stage import selection", failure);
        }
    }

    static <T> T decode(String value, Class<T> type) {
        try {
            return JSON.readValue(value, type);
        } catch (JsonProcessingException failure) {
            throw new FileStorageException("Cannot decode Stage import job", failure);
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage job intent or ownership is not established");
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T transaction(ExecutionAnchor anchor, Work<T> work) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                requireFence(connection, anchor);
                T result = work.run(connection);
                requireFence(connection, anchor);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new FileStorageException("Stage import job transaction failed", failure);
        }
    }

    private void requireFence(Connection connection, ExecutionAnchor anchor) throws SQLException {
        if (anchor != null) {
            executions.requireCurrent(connection, anchor.executionId(), anchor.ownerId(),
                    anchor.ownerIncarnation(), anchor.fencingToken());
        }
    }
}
