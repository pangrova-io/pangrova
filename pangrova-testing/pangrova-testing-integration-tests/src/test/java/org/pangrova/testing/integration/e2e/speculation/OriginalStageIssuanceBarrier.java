package org.pangrova.testing.integration.e2e.speculation;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import java.util.concurrent.ThreadLocalRandom;

/** Test-only fault point inside the exact PostgreSQL issuance transaction, before it may dispatch. */
final class OriginalStageIssuanceBarrier implements AutoCloseable {
    private static final int LOCK_DOMAIN = 18547213;

    private final DataSource isolatedTestDatabase;
    private final Connection holder;
    private final int lockKey;
    private final String name;
    private final String queryId;
    private final int stageId;
    private final long ownerFence;
    private final String orderedOriginal;
    private final String table;
    private boolean installed;

    private OriginalStageIssuanceBarrier(DataSource isolatedTestDatabase, Connection holder, int lockKey,
            String queryId, int stageId, long ownerFence, String table, String orderedOriginal) {
        this.isolatedTestDatabase = isolatedTestDatabase;
        this.holder = holder;
        this.lockKey = lockKey;
        this.name = "fixture_stage_issue_" + lockKey;
        this.queryId = queryId;
        this.stageId = stageId;
        this.ownerFence = ownerFence;
        this.orderedOriginal = orderedOriginal;
        this.table = table;
    }

    static OriginalStageIssuanceBarrier install(DataSource isolatedTestDatabase,
            String queryId, int stageId, long ownerFence) throws SQLException {
        if (!queryId.matches("[a-zA-Z0-9_-]{1,64}") || stageId < 0 || ownerFence <= 0) {
            throw new IllegalArgumentException("The barrier needs one exact original fixture issuance");
        }
        return install(isolatedTestDatabase, queryId, stageId, ownerFence,
                "task_state_journal", """
                    NEW.admission_seal IS NOT NULL AND NEW.query_id='%s'
                        AND NEW.stage_id=%d AND NEW.owner_fencing_token=%d
                    """.formatted(queryId, stageId, ownerFence));
    }

    /** Blocks only the source-free terminal identified by one explicit accepted fixture request. */
    static OriginalStageIssuanceBarrier installForOriginalResult(DataSource database, String keyDigest)
            throws SQLException {
        Sha256Digests.requireSha256(keyDigest, "fixture acceptance key");
        String predicate = """
                NEW.admission_seal IS NOT NULL AND EXISTS (
                    SELECT 1 FROM query_state_journal q JOIN execution_anchor a ON a.execution_id=q.query_id
                    WHERE q.query_id=NEW.query_id AND q.state='QUEUED' AND q.idempotency_key_digest='%s'
                      AND q.live_read_checkpoint IS NOT NULL AND a.recovery_drain_state=0
                      AND a.fencing_token=NEW.owner_fencing_token
                      AND (convert_from(q.live_read_checkpoint, 'UTF8')::jsonb->>'resultStage')::integer=NEW.stage_id)
                """.formatted(keyDigest);
        return install(database, null, -1, 0, "task_state_journal", predicate);
    }

    /** Pauses the untouched compute before its old owner can allocate an output or seal a task. */
    static OriginalStageIssuanceBarrier installForOriginalCompute(DataSource database, String keyDigest)
            throws SQLException {
        Sha256Digests.requireSha256(keyDigest, "fixture acceptance key");
        String predicate = """
                EXISTS (SELECT 1 FROM public.query_state_journal q
                    JOIN public.execution_anchor a ON a.execution_id=q.query_id
                    WHERE q.query_id=NEW.query_id AND q.state='QUEUED' AND q.idempotency_key_digest='%s'
                      AND q.live_read_checkpoint IS NOT NULL AND a.recovery_drain_state=0
                      AND jsonb_array_length(convert_from(q.live_read_checkpoint, 'UTF8')::jsonb->'resultProducers')=1
                      AND (convert_from(q.live_read_checkpoint, 'UTF8')::jsonb->'resultProducers'->>0)::integer
                          =NEW.stage_id)
                """.formatted(keyDigest);
        return install(database, null, -1, 0, "shuffle.shuffle_allocation", predicate);
    }

    private static OriginalStageIssuanceBarrier install(DataSource isolatedTestDatabase,
            String queryId, int stageId, long ownerFence, String table, String orderedOriginal) throws SQLException {
        var holder = isolatedTestDatabase.getConnection();
        var barrier = new OriginalStageIssuanceBarrier(isolatedTestDatabase, holder,
                ThreadLocalRandom.current().nextInt(1, Integer.MAX_VALUE), queryId, stageId, ownerFence,
                table, orderedOriginal);
        try {
            barrier.acquireAndInstall();
            return barrier;
        } catch (SQLException | RuntimeException | Error failure) {
            try {
                holder.close();
            } catch (SQLException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void acquireAndInstall() throws SQLException {
        try (var lock = holder.prepareStatement("SELECT pg_try_advisory_lock(?, ?)")) {
            lock.setInt(1, LOCK_DOMAIN);
            lock.setInt(2, lockKey);
            try (var result = lock.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) {
                    throw new IllegalStateException("Test issuance lock is already held");
                }
            }
        }
        try (var connection = isolatedTestDatabase.getConnection(); var ddl = connection.createStatement()) {
            connection.setAutoCommit(false);
            ddl.execute("SET LOCAL lock_timeout = '5s'");
            ddl.execute("""
                    CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                      IF (%s) THEN
                        PERFORM pg_advisory_xact_lock(%d, %d);
                      END IF;
                      RETURN NEW;
                    END;
                    $$;
                    """.formatted(name, orderedOriginal, LOCK_DOMAIN, lockKey));
            ddl.execute("CREATE TRIGGER " + name + " BEFORE INSERT ON " + table
                    + " FOR EACH ROW EXECUTE FUNCTION " + name + "()");
            connection.commit();
            installed = true;
        }
    }

    /** Observe the actual blocked backend, not a JDBC invocation or downstream HTTP relay. */
    OptionalInt blockedBackend() throws SQLException {
        try (var connection = isolatedTestDatabase.getConnection(); var query = connection.prepareStatement("""
                SELECT pid FROM pg_locks
                WHERE locktype='advisory' AND NOT granted AND classid=?::oid AND objid=?::oid AND objsubid=2
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                """)) {
            query.setInt(1, LOCK_DOMAIN);
            query.setInt(2, lockKey);
            try (var result = query.executeQuery()) {
                if (!result.next()) return OptionalInt.empty();
                int pid = result.getInt(1);
                if (result.next()) throw new IllegalStateException("More than one original issuance transaction");
                return OptionalInt.of(pid);
            }
        }
    }

    void cancelBlockedIssuance() throws SQLException {
        try (var connection = isolatedTestDatabase.getConnection(); var query = connection.prepareStatement("""
                SELECT pg_cancel_backend(pid) FROM pg_locks
                WHERE locktype='advisory' AND NOT granted AND classid=?::oid AND objid=?::oid AND objsubid=2
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                """)) {
            query.setInt(1, LOCK_DOMAIN);
            query.setInt(2, lockKey);
            try (var result = query.executeQuery()) {
                // No row is also valid: the backend may have noticed the dead coordinator already.
                if (result.next() && !result.getBoolean(1) && blockedBackend().isPresent()) {
                    throw new IllegalStateException("Could not cancel the original fixture transaction");
                }
            }
        }
    }

    long originalIssuanceRows() throws SQLException {
        if (queryId == null) throw new IllegalStateException("The HTTP barrier resolves its original ID from the DB");
        try (var connection = isolatedTestDatabase.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM task_state_journal WHERE query_id=? AND stage_id=? AND owner_fencing_token=?
                    AND admission_seal IS NOT NULL
                """)) {
            query.setString(1, queryId);
            query.setInt(2, stageId);
            query.setLong(3, ownerFence);
            try (var result = query.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("No original issuance count");
                return result.getLong(1);
            }
        }
    }

    /** Actual committed Worker admissions for this SQL, including a replacement process' exact fence. */
    List<Issuance> committedTasks() throws SQLException {
        if (queryId == null) throw new IllegalStateException("The HTTP barrier resolves its original ID from the DB");
        return committedTasks(isolatedTestDatabase, queryId);
    }

    static List<Issuance> committedTasks(DataSource database, String queryId) throws SQLException {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT task_id,stage_id,worker_id,coordinator_id,owner_incarnation,owner_fencing_token,admission_seal
                FROM task_state_journal
                WHERE query_id=? AND admission_seal IS NOT NULL
                ORDER BY id
                """)) {
            query.setString(1, queryId);
            try (var rows = query.executeQuery()) {
                var committed = new ArrayList<Issuance>();
                while (rows.next()) {
                    byte[] wire = rows.getBytes("admission_seal");
                    var attempt = parseSeal(wire).getAttempt();
                    if (!attempt.getQueryOrJobId().equals(queryId)
                            || !attempt.getTaskId().equals(rows.getString("task_id"))
                            || attempt.getStageId() != rows.getInt("stage_id")
                            || !attempt.getExecutionOwner().getOwnerId().equals(rows.getString("coordinator_id"))
                            || !attempt.getExecutionOwner().getOwnerIncarnation().equals(
                                    rows.getString("owner_incarnation"))
                            || !attempt.hasWorkerExecutionIdentity()
                            || rows.getString("worker_id") == null || rows.getString("worker_id").isBlank()
                            || attempt.getExecutionOwner().getFencingToken() != rows.getLong("owner_fencing_token")) {
                        throw new IllegalStateException("Recorded Worker admission disagrees with its immutable journal");
                    }
                    var worker = WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
                    committed.add(new Issuance(attempt.getTaskId(), attempt.getStageId(), attempt.getPartitionId(),
                            attempt.getExecutionOwner().getFencingToken(), rows.getString("worker_id"),
                            worker.admissionDomainId(), worker.incarnationId(), Sha256Digests.sha256Hex(wire),
                            Sha256Digests.sha256Hex(attempt.toByteArray())));
                }
                return List.copyOf(committed);
            }
        }
    }

    private static TaskAdmissionSealRequest parseSeal(byte[] wire) {
        try {
            return TaskAdmissionSealRequest.parseFrom(wire);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Recorded Worker admission is not canonical", failure);
        }
    }

    record Issuance(String taskId, int stageId, int partitionId, long ownerFence, String workerId,
            String workerAdmissionDomain, String workerIncarnation, String canonicalSealSha256,
            String canonicalAttemptSha256) {}

    @Override
    public void close() throws SQLException {
        // Releasing our test lock allows the isolated database to retire the test trigger normally.
        try {
            holder.close();
        } catch (SQLException failure) {
            try {
                removeFixture();
            } catch (SQLException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        removeFixture();
    }

    private void removeFixture() throws SQLException {
        if (!installed) return;
        try (var connection = isolatedTestDatabase.getConnection(); var ddl = connection.createStatement()) {
            connection.setAutoCommit(false);
            ddl.execute("SET LOCAL lock_timeout = '5s'");
            ddl.execute("DROP TRIGGER IF EXISTS " + name + " ON " + table);
            ddl.execute("DROP FUNCTION IF EXISTS " + name + "()");
            connection.commit();
            installed = false;
        }
    }
}
