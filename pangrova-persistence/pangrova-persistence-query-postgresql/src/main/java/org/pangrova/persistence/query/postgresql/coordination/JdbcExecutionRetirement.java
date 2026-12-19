package org.pangrova.persistence.query.postgresql.coordination;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Exact execution retirement in the transaction owned by its caller. */
public final class JdbcExecutionRetirement {
    private static final String RELEASE_LOCK =
            "WITH admission AS MATERIALIZED (" + JdbcExecutionIdentityLock.SQL + ") "
            + "SELECT 1 FROM admission CROSS JOIN execution_anchor a WHERE a.execution_id = ? "
            + "AND a.owner_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ? FOR UPDATE OF a";

    private static final String RELEASE_MUTATIONS = """
            WITH owner(execution_id, owner_id, owner_incarnation, fencing_token, local_drain, retired_at)
                    AS MATERIALIZED (
                VALUES (CAST(? AS text), CAST(? AS text), CAST(? AS text), CAST(? AS bigint),
                        CAST(? AS boolean), clock_timestamp())
            ),
            retirement AS MATERIALIZED (
                SELECT owner.*, COALESCE(
                        (j.state='PENDING' AND NOT EXISTS (
                            SELECT 1 FROM write_commit_quarantine q
                            WHERE q.query_id=j.query_id AND q.commit_fingerprint=j.commit_fingerprint
                        ))
                        OR (j.staging_drain_token=0 AND
                            (NOT owner.local_drain OR j.execution_fencing_token<>owner.fencing_token)),
                        FALSE) AS recover_write,
                    (EXISTS (
                        SELECT 1 FROM execution_anchor child WHERE child.quality_parent_id=owner.execution_id
                    ) OR EXISTS (
                        SELECT 1 FROM managed_source_task_read_roots pending
                        WHERE pending.execution_id=owner.execution_id AND
                            (pending.drained_at IS NULL OR pending.owner_fencing_token>owner.fencing_token)
                    ) OR (m.enrolled AND NOT m.ready) OR EXISTS (
                        SELECT 1 FROM stage_import_manifests manifest
                        JOIN stage_import_write_bindings stage ON stage.import_id=manifest.import_id
                        JOIN task_state_journal issued ON issued.query_id=manifest.execution_id
                        WHERE manifest.execution_id=owner.execution_id AND stage.publication_mode='EXACT_VERSIONED'
                            AND issued.state='SCHEDULED'
                            AND issued.task_id='stage-frozen-read-' || CAST(issued.event_id AS text)
                            AND issued.admission_seal IS NOT NULL
                            AND NOT EXISTS (
                                SELECT 1 FROM task_state_journal joined
                                WHERE joined.query_id=issued.query_id AND joined.task_id=issued.task_id
                                    AND joined.worker_id=issued.worker_id
                                    AND joined.coordinator_id=issued.coordinator_id
                                    AND joined.owner_incarnation=issued.owner_incarnation
                                    AND joined.owner_fencing_token=issued.owner_fencing_token
                                    AND joined.state='FINISHED' AND joined.frozen_stage_read_bytes IS NOT NULL
                            )
                    )) AS recover_read,
                    CASE WHEN owner.local_drain AND j.staging_drain_token=0
                        THEN j.commit_fingerprint END AS staging_fingerprint,
                    m.admitted,m.terminal_event,m.retirement_kind,m.task_count,m.coordinator_token,
                    m.remote_generation,m.remote_converged
                FROM owner LEFT JOIN write_commit_journal j ON j.query_id=owner.execution_id
                CROSS JOIN LATERAL materialization.retained_execution_retirement_proof(owner.execution_id,
                    owner.owner_id,owner.owner_incarnation,owner.fencing_token,owner.local_drain) m
            ),
            retained AS (
                UPDATE execution_anchor a SET expires_at=LEAST(a.expires_at, r.retired_at), version=a.version+1,
                    coordinator_work_token = CASE WHEN r.local_drain AND a.coordinator_work_token IS NULL
                        THEN a.fencing_token ELSE a.coordinator_work_token END,
                    coordinator_work_exited = a.coordinator_work_exited OR (r.local_drain
                        AND (a.coordinator_work_token IS NULL OR a.coordinator_work_token=a.fencing_token))
                FROM retirement r
                WHERE a.execution_id=r.execution_id AND a.owner_id=r.owner_id
                  AND a.owner_incarnation=r.owner_incarnation AND a.fencing_token=r.fencing_token
                  AND ((a.expires_at>r.retired_at AND (r.recover_write OR r.recover_read))
                      OR (a.expires_at<=r.retired_at AND r.local_drain AND NOT a.coordinator_work_exited
                          AND (a.coordinator_work_token IS NULL OR a.coordinator_work_token=a.fencing_token)))
                RETURNING 1
            ),
            removed AS (
                DELETE FROM execution_anchor a USING retirement r
                WHERE a.execution_id=r.execution_id AND a.owner_id=r.owner_id
                  AND a.owner_incarnation=r.owner_incarnation AND a.fencing_token=r.fencing_token
                  AND a.expires_at>r.retired_at AND NOT r.recover_write AND NOT r.recover_read
                  AND (a.coordinator_work_token IS NULL OR a.coordinator_work_exited
                      OR (r.local_drain AND a.coordinator_work_token=a.fencing_token))
                RETURNING a.execution_id,a.owner_id,a.owner_incarnation,a.fencing_token,r.staging_fingerprint,
                    r.admitted,r.terminal_event,r.retirement_kind,r.task_count,r.coordinator_token,
                    r.remote_generation,r.remote_converged
            ),
            ordinary_source_hold_drain AS (
                UPDATE materialization.attempts a
                SET ordinary_source_hold_drain_receipt = convert_to(jsonb_build_object(
                    'version', 1, 'attempt', a.attempt_id::text, 'execution', r.execution_id,
                    'owner', r.owner_id, 'ownerIncarnation', r.owner_incarnation,
                    'fencingToken', r.fencing_token, 'retiredAt', retired.retired_at)::text, 'UTF8')
                FROM removed r
                JOIN retirement retired ON retired.execution_id = r.execution_id
                    AND retired.owner_id = r.owner_id AND retired.owner_incarnation = r.owner_incarnation
                    AND retired.fencing_token = r.fencing_token
                WHERE a.execution_anchor = r.execution_id AND a.refresh_kind = 'FULL'
                  AND a.base_generation_id IS NULL AND a.ordinary_source_hold_drain_receipt IS NULL
                  AND EXISTS (SELECT 1 FROM materialization.source_pins p
                      WHERE p.attempt_id = a.attempt_id AND p.endpoint_role = 'TARGET'
                        AND p.evidence_contract = 1 AND p.state = 'ACQUIRED'
                        AND p.acquired_hold IS NOT NULL)
            ),
            retained_execution_drain AS (
                INSERT INTO materialization.retained_execution_drain_receipts
                    (attempt_id,terminal_event_id,retirement_owner,retirement_incarnation,retirement_fencing_token,
                     retirement_kind,coordinator_work_token,task_count,remote_revocation_generation,remote_converged_at,
                     scope_kind)
                SELECT r.admitted,r.terminal_event,r.owner_id,r.owner_incarnation,r.fencing_token,
                    r.retirement_kind,r.coordinator_token,r.task_count,r.remote_generation,r.remote_converged,
                    (SELECT t.scope_kind FROM materialization.retained_execution_terminals t
                        WHERE t.attempt_id=r.admitted AND t.event_id=r.terminal_event)
                FROM removed r WHERE r.admitted IS NOT NULL
            ),
            source_read_roots AS (
                -- Anchor removal closes future issuance. Retain every membership if even one
                -- issued participant has no actual drain, regardless of a logical terminal state.
                UPDATE managed_source_task_read_roots roots SET execution_drained_at=clock_timestamp()
                FROM removed r WHERE roots.execution_id=r.execution_id AND roots.execution_drained_at IS NULL
                  AND roots.drained_at IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM managed_source_task_read_roots pending
                    WHERE pending.execution_id=r.execution_id AND
                        (pending.drained_at IS NULL OR pending.owner_fencing_token>r.fencing_token)
                  )
            ),
            retained_stage_file_pins AS (
                -- Release only when removing the current owner after all physical read roots drained.
                -- A terminal query, expired lease or lost result is not a Worker exit receipt.
                UPDATE managed_source_retained_snapshot_pins pin SET released_at=retired.retired_at
                FROM removed r JOIN retirement retired ON retired.execution_id=r.execution_id
                WHERE pin.owner_namespace='stage-file-read:' || r.execution_id
                  AND pin.owner_generation=0 AND pin.owner_attempt=pin.fingerprint AND pin.released_at IS NULL
            ),
            staging_handoff AS (
                UPDATE write_commit_journal w SET staging_drain_token = r.fencing_token,
                    staging_observed_due_at = clock_timestamp()
                FROM removed r WHERE r.staging_fingerprint IS NOT NULL AND w.query_id = r.execution_id
                  AND w.commit_fingerprint = r.staging_fingerprint AND w.staging_drain_token = 0
            ),
            slots AS MATERIALIZED (
                SELECT release_tenant_query_slot(execution_id, NULL, TRUE) AS released FROM removed
            )
            """;
    private static final String RELEASE_RESULT = """
            SELECT EXISTS (SELECT 1 FROM retained) OR EXISTS (SELECT 1 FROM removed),
                   COALESCE((SELECT bool_and(released) FROM slots), TRUE),
                   EXISTS (SELECT 1 FROM removed)
            """;

    private static final String RELEASE = RELEASE_MUTATIONS + RELEASE_RESULT;
    private static final String RETIRE_QUERY = RELEASE_MUTATIONS + """
            , tasks AS (
                DELETE FROM task_state_journal j USING removed r WHERE j.query_id = r.execution_id
            ), writes AS (
                DELETE FROM write_commit_journal w USING removed r
                WHERE w.query_id = r.execution_id AND
            """ + JdbcWriteCommitJournal.RETIRABLE_WRITE + """
            ), queries AS (
                DELETE FROM query_state_journal q USING removed r, retirement retired
                WHERE q.query_id = r.execution_id
                  AND NOT EXISTS (SELECT 1 FROM query_evidence_retention h WHERE h.execution_id=q.query_id)
                  AND NOT EXISTS (
                    SELECT 1 FROM query_state_journal a
                    WHERE a.query_id = q.query_id AND a.idempotency_key_digest IS NOT NULL
                      AND (
                        NOT EXISTS (
                          SELECT 1 FROM query_state_journal t
                          WHERE t.query_id = a.query_id
                            AND t.state IN ('FINISHED', 'FAILED', 'CANCELLED')
                        )
                        OR a.retention_ms > (EXTRACT(EPOCH FROM retired.retired_at) * 1000)::bigint
                            - GREATEST(a.timestamp_ms, (
                              SELECT MAX(t.timestamp_ms) FROM query_state_journal t
                              WHERE t.query_id = a.query_id
                                AND t.state IN ('FINISHED', 'FAILED', 'CANCELLED')
                            ))
                      )
                  )
            )
            """ + RELEASE_RESULT;

    private JdbcExecutionRetirement() {}

    /** Retires locally drained SQL and its journal through one transaction. */
    public static boolean retireQuery(Connection connection, ExecutionAnchor anchor) throws SQLException {
        return lockRetirement(connection, anchor) && execute(connection, anchor, true, true).removed();
    }

    record Result(boolean completed, boolean removed) {
        static final Result NOT_OWNED = new Result(false, false);
    }

    static void lockAcquisition(Connection connection, String executionId) throws SQLException {
        // Row locks cannot serialize an absent identifier. Hold this transaction-scoped lock
        // before allocating a token so another owner cannot acquire and release the same ID
        // while this transaction is paused between sequence allocation and INSERT.
        JdbcExecutionIdentityLock.lock(connection, executionId);
    }

    static boolean lockRetirement(Connection connection, ExecutionAnchor anchor) throws SQLException {
        try (var statement = connection.prepareStatement(RELEASE_LOCK)) {
            JdbcExecutionIdentityLock.bind(statement, anchor.executionId());
            bindOwner(statement, 3, anchor);
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    static Result releaseLockedAnchor(Connection connection, ExecutionAnchor anchor, boolean localDrain)
            throws SQLException {
        return execute(connection, anchor, localDrain, false);
    }

    private static Result execute(Connection connection, ExecutionAnchor anchor, boolean localDrain,
            boolean retireJournal) throws SQLException {
        try (var statement = retireJournal ? connection.prepareStatement(RETIRE_QUERY)
                : connection.prepareStatement(RELEASE)) {
            statement.setBoolean(bindOwner(statement, 1, anchor), localDrain);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(2)) {
                    connection.rollback();
                    throw new IllegalStateException("cluster admission ownership/count mismatch");
                }
                return new Result(result.getBoolean(1), result.getBoolean(3));
            }
        }
    }

    static int bindOwner(PreparedStatement statement, int parameter, ExecutionAnchor anchor)
            throws SQLException {
        statement.setString(parameter++, anchor.executionId());
        statement.setString(parameter++, anchor.ownerId());
        statement.setString(parameter++, anchor.ownerIncarnation());
        statement.setLong(parameter++, anchor.fencingToken());
        return parameter;
    }
}
