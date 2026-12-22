package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.NoRewrite;

import java.sql.Connection;
import java.sql.SQLException;

/** The original one-page empty settlement advances only the maintenance run, never the accepted HEAD. */
final class JdbcLanceNoRewrite {
    private static final String ORIGINAL_EMPTY_PAGE = """
            p.run_id=r.run_id AND p.page_ordinal=0 AND p.cursor_token='<start>'
              AND p.group_count=0 AND p.settled_at IS NOT NULL AND p.page_content=CAST(? AS jsonb)
              AND p.plan_fingerprint=?
              AND NOT EXISTS(SELECT 1 FROM compaction_pages extra WHERE extra.run_id=r.run_id AND extra.page_ordinal<>0)
              AND NOT EXISTS(SELECT 1 FROM compaction_prepared_plan_pages prepared WHERE prepared.run_id=r.run_id
                AND (prepared.page_ordinal<>0 OR NOT prepared.terminal OR prepared.page_content<>p.page_content))
              AND NOT EXISTS(SELECT 1 FROM compaction_group_attempts a WHERE a.run_id=r.run_id)
              AND NOT EXISTS(SELECT 1 FROM compaction_group_worker_issuances i WHERE i.run_id=r.run_id)
              AND NOT EXISTS(SELECT 1 FROM managed_source_publications o WHERE o.execution_id=r.run_id::text)
            """;

    private JdbcLanceNoRewrite() {}

    static void complete(Connection c, NoRewrite original, ExecutionAnchor owner) throws SQLException {
        var request = original.request();
        try (var update = c.prepareStatement("""
                UPDATE table_control_maintenance_run r
                   SET state='SKIPPED',version_after=r.version_before,finished_at=clock_timestamp(),
                       details=r.details||jsonb_build_object('reason','NO_ELIGIBLE_COMPACTION',
                           'lance_no_rewrite_plan',p.plan_fingerprint,'lance_no_rewrite_source',?)
                FROM compaction_pages p
                WHERE r.run_id=? AND r.state='RUNNING' AND r.operation='COMPACT'
                  AND r.version_before=? AND r.actor=?
                  AND r.details->>'compaction_execution'='WORKER'
                  AND r.details->>'compaction_owner_id'=? AND r.details->>'compaction_owner_incarnation'=?
                  AND r.details->>'compaction_execution_fence'=?
                  AND
                """ + ORIGINAL_EMPTY_PAGE)) {
            update.setString(1, original.admission().source().reference().membershipId());
            update.setObject(2, request.run().runId());
            update.setString(3, request.run().versionBefore());
            update.setString(4, request.principal());
            update.setString(5, owner.ownerId());
            update.setString(6, owner.ownerIncarnation());
            update.setString(7, Long.toString(owner.fencingToken()));
            update.setString(8, CompactionPlanPageCodec.toJson(original.empty()));
            update.setString(9, original.admission().plan().fingerprint());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Lance no-rewrite requires exactly its original settled empty page");
            }
        }
    }

    static boolean completed(Connection c, NoRewrite original) throws SQLException {
        var request = original.request();
        try (var query = c.prepareStatement("""
                SELECT 1 FROM table_control_maintenance_run r JOIN compaction_pages p ON p.run_id=r.run_id
                 WHERE r.run_id=? AND r.table_id=? AND r.state='SKIPPED' AND r.operation='COMPACT' AND r.actor=?
                   AND r.version_before=? AND r.version_after=r.version_before AND r.finished_at>=p.settled_at
                   AND r.details->>'reason'='NO_ELIGIBLE_COMPACTION'
                   AND r.details->>'maintenance_tenant'=?
                   AND r.details->>'compaction_catalog_sha256'=? AND r.details->>'compaction_table_sha256'=?
                   AND r.details->>'compaction_security_sha256'=? AND r.details->>'compaction_deadline_ms'=?
                   AND r.details->>'lance_no_rewrite_plan'=p.plan_fingerprint
                   AND r.details->>'lance_no_rewrite_source'=?
                   AND
                """ + ORIGINAL_EMPTY_PAGE)) {
            int i = 1;
            query.setObject(i++, request.run().runId());
            query.setObject(i++, request.run().tableId());
            query.setString(i++, request.principal());
            query.setString(i++, request.run().versionBefore());
            query.setString(i++, request.tenant());
            query.setString(i++, request.catalogSha256());
            query.setString(i++, request.tableSha256());
            query.setString(i++, request.securitySha256());
            query.setString(i++, Long.toString(request.deadlineEpochMs()));
            query.setString(i++, original.admission().source().reference().membershipId());
            query.setString(i++, CompactionPlanPageCodec.toJson(original.empty()));
            query.setString(i, original.admission().plan().fingerprint());
            try (var row = query.executeQuery()) {
                return row.next();
            }
        }
    }
}
