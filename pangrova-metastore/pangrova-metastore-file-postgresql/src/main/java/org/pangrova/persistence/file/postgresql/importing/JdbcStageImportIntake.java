package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.IntakePage;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.IntakeReceipt;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;
import java.util.function.Consumer;

import static org.pangrova.persistence.file.api.importing.StageImportJobStore.MAX_PAGE_SOURCES;

/** Unsealed inputs for the original Stage job, never Worker discovery evidence. */
final class JdbcStageImportIntake {
    private JdbcStageImportIntake() {}

    static int expire(Connection connection, int limit) throws SQLException {
        if (limit < 1 || limit > 32) throw new IllegalArgumentException("Invalid Stage intake expiry batch");
        var removed = new ArrayList<UUID>(limit);
        try (var claim = connection.prepareStatement("""
                WITH expired AS (
                    SELECT import_id FROM stage_import_jobs
                    WHERE NOT intake_sealed AND intake_closed_at IS NULL
                        AND created_at <= statement_timestamp() - interval '24 hours'
                    ORDER BY created_at,import_id LIMIT ? FOR UPDATE SKIP LOCKED
                )
                UPDATE stage_import_jobs job
                SET intake_closed_at=clock_timestamp(),submission_json=job.submission_json - 'selection'
                FROM expired WHERE job.import_id=expired.import_id
                RETURNING job.import_id
                """)) {
            claim.setInt(1, limit);
            try (var rows = claim.executeQuery()) {
                while (rows.next()) removed.add(rows.getObject(1, UUID.class));
            }
        }
        if (!removed.isEmpty()) {
            try (var remove = connection.prepareStatement(
                    "DELETE FROM stage_import_job_intake_pages WHERE import_id=ANY(?)")) {
                var ids = connection.createArrayOf("uuid", removed.toArray(UUID[]::new));
                try {
                    remove.setArray(1, ids);
                    remove.executeUpdate();
                } finally {
                    ids.free();
                }
            }
        }
        return removed.size();
    }

    static IntakeReceipt store(Connection connection, Submission candidate, IntakePage page, Runnable authorize)
            throws SQLException {
        authorize.run();
        if (page.ordinal() == 0) reserve(connection, candidate, page);
        var draft = require(connection, candidate.importId(), candidate.tenantId(), candidate.principal());
        if (draft.sourceCount() != page.sourceCount() || !draft.digest().equals(page.selectionSha256())
                || draft.submission().selection().mode() != page.selection().mode()
                || !sameFrozenIdentity(draft.submission(), candidate)) {
            throw denied();
        }
        if (!candidate.selection().equals(page.selection())) throw denied();
        var id = candidate.importId();
        if (!draft.sealed()) {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO stage_import_job_intake_pages(import_id,ordinal,page_json) VALUES(?,?,?::jsonb)
                    ON CONFLICT (import_id,ordinal) DO NOTHING
                    """)) {
                insert.setObject(1, id);
                insert.setInt(2, page.ordinal());
                insert.setString(3, JdbcStageImportJobStore.encode(page.selection()));
                insert.executeUpdate();
            }
        }
        try (var check = connection.prepareStatement("""
                SELECT page_json::text,(SELECT count(*) FROM stage_import_job_intake_pages WHERE import_id=?)
                FROM stage_import_job_intake_pages WHERE import_id=? AND ordinal=?
                """)) {
            check.setObject(1, id);
            check.setObject(2, id);
            check.setInt(3, page.ordinal());
            try (var row = check.executeQuery()) {
                if (!row.next() || !JdbcStageImportJobStore.decode(row.getString(1), StageSourceSelection.class)
                        .equals(page.selection())) {
                    throw denied();
                }
                return new IntakeReceipt(id, row.getInt(2), draft.pageCount(), draft.sealed());
            }
        }
    }

    private static boolean sameFrozenIdentity(Submission frozen, Submission observed) {
        var candidate = observed.destination();
        // The connector head can move during a multi-request intake. The first durable base stays authoritative.
        var target = new org.pangrova.persistence.file.api.importing.StageImportJobStore.Destination(
                candidate.tableId(), candidate.target(), candidate.physicalTableId(), candidate.catalogIncarnation(),
                candidate.catalogRevision(), frozen.destination().baseVersion());
        return frozen.equals(new Submission(observed.importId(), observed.tenantId(), observed.principal(),
                observed.stageId(), observed.stageRevision(), observed.profileName(), observed.profileIncarnation(),
                observed.profileRevision(), target, observed.backendSha256(), observed.publicationMode(),
                frozen.selection()));
    }

    static void seal(Connection connection, UUID id, String tenant, String principal, Consumer<Submission> authorize)
            throws SQLException {
        var draft = require(connection, id, tenant, principal);
        authorize.accept(draft.submission());
        if (draft.sealed()) return;
        var selection = assemble(connection, draft);
        try (var update = connection.prepareStatement("""
                UPDATE stage_import_jobs SET submission_json=?::jsonb,intake_sealed=true,next_poll_at=clock_timestamp()
                WHERE import_id=? AND NOT intake_sealed
                """)) {
            update.setString(1, JdbcStageImportJobStore.encode(draft.submission().withSelection(selection)));
            update.setObject(2, id);
            if (update.executeUpdate() != 1) throw denied();
        }
    }

    private static StageSourceSelection assemble(Connection connection, Draft draft) throws SQLException {
        var result = new ArrayList<StageSourceSelection.Source>(draft.sourceCount());
        try (var query = connection.prepareStatement("""
                SELECT ordinal,page_json::text FROM stage_import_job_intake_pages WHERE import_id=? ORDER BY ordinal
                """)) {
            query.setObject(1, draft.submission().importId());
            try (var rows = query.executeQuery()) {
                int ordinal = 0;
                while (rows.next()) {
                    if (rows.getInt(1) != ordinal) throw new IllegalArgumentException("Stage intake is missing pages");
                    var selection = JdbcStageImportJobStore.decode(rows.getString(2), StageSourceSelection.class);
                    new IntakePage(ordinal++, draft.sourceCount(), draft.digest(), selection);
                    if (selection.mode() != draft.submission().selection().mode()
                            || !result.isEmpty() && result.get(result.size() - 1).relativePath()
                                    .compareTo(selection.sources().get(0).relativePath()) >= 0) {
                        throw new IllegalArgumentException("Stage intake pages overlap or are not canonically ordered");
                    }
                    result.addAll(selection.sources());
                }
                if (ordinal != draft.pageCount()) throw new IllegalArgumentException("Stage intake is missing pages");
            }
        }
        var complete = new StageSourceSelection(draft.submission().selection().mode(), result);
        if (!Sha256Digests.equalSha256(draft.digest(), complete.intakeSha256())) {
            throw new IllegalArgumentException("Stage intake selection commitment differs");
        }
        return complete;
    }

    private static void reserve(Connection connection, Submission submission, IntakePage page) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_jobs(import_id,tenant_id,principal,execution_id,submission_json,
                      intake_sealed,intake_source_count,intake_selection_sha256,next_poll_at)
                VALUES(?,?,?,?,?::jsonb,false,?,?,'infinity'::timestamptz) ON CONFLICT (import_id) DO NOTHING
                """)) {
            insert.setObject(1, submission.importId());
            insert.setString(2, submission.tenantId());
            insert.setString(3, submission.principal());
            insert.setString(4, submission.executionId());
            insert.setString(5, JdbcStageImportJobStore.encode(submission));
            insert.setInt(6, page.sourceCount());
            insert.setString(7, page.selectionSha256());
            insert.executeUpdate();
        }
    }

    private static Draft require(Connection connection, UUID id, String tenant, String principal) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT submission_json::text,intake_source_count,intake_selection_sha256,intake_sealed
                FROM stage_import_jobs
                WHERE import_id=? AND tenant_id=? AND principal=? AND intake_selection_sha256 IS NOT NULL
                    AND intake_closed_at IS NULL
                    AND (intake_sealed OR created_at > clock_timestamp() - interval '24 hours')
                FOR UPDATE
                """)) {
            query.setObject(1, id);
            query.setString(2, tenant);
            query.setString(3, principal);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw denied();
                return new Draft(JdbcStageImportJobStore.decodeSubmission(row.getString(1)),
                        row.getInt(2), row.getString(3), row.getBoolean(4));
            }
        }
    }

    private record Draft(Submission submission, int sourceCount, String digest, boolean sealed) {
        int pageCount() { return (sourceCount + MAX_PAGE_SOURCES - 1) / MAX_PAGE_SOURCES; }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stage intake differs from its original owner or immutable page");
    }
}
