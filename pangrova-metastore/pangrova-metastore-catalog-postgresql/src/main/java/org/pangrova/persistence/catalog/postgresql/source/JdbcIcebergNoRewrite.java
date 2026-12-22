package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** The original empty prepared and settled plan is a durable maintenance terminal, not a new publication. */
final class JdbcIcebergNoRewrite {
    private JdbcIcebergNoRewrite() {}

    static void requireEmpty(IcebergCompactionAdmission.PublicationInput input, CompactionPlanPage empty) {
        var plan = input.plan();
        if (!empty.cursor().equals(CompactionPlanPage.Cursor.start(plan)) || !empty.groups().isEmpty()
                || empty.next().isPresent() || !"ICEBERG".equals(plan.source().format())
                || !plan.run().versionBefore().equals(plan.source().token())) {
            throw new IllegalArgumentException("Iceberg empty page differs from its original admitted plan");
        }
    }

    static void lockRun(Connection connection, UUID run) throws SQLException {
        try (var lock = connection.prepareStatement(
                "SELECT run_id FROM table_control_maintenance_run WHERE run_id=? FOR UPDATE")) {
            lock.setObject(1, run);
            try (var row = lock.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Iceberg compaction run is missing");
            }
        }
    }

    static void complete(Connection connection, IcebergCompactionAdmission.PublicationInput input,
            CompactionPlanPage empty) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE table_control_maintenance_run r
                SET state='SKIPPED',version_after=r.version_before,finished_at=clock_timestamp(),
                    details=r.details||jsonb_build_object('reason','NO_ELIGIBLE_COMPACTION',
                        'iceberg_no_rewrite',a.fingerprint,'iceberg_no_rewrite_plan',p.plan_fingerprint)
                FROM iceberg_compaction_admissions a JOIN compaction_pages p ON p.run_id=a.run_id
                WHERE r.run_id=a.run_id AND r.state='RUNNING' AND a.fingerprint=?
                  AND p.page_ordinal=0 AND p.group_count=0 AND p.settled_at IS NOT NULL
                  AND p.page_content=CAST(? AS jsonb)
                """)) {
            update.setString(1, input.original().admission().plan().fingerprint());
            update.setString(2, CompactionPlanPageCodec.toJson(empty));
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Iceberg no-rewrite requires its exact original settled empty page");
            }
        }
    }

    static boolean completed(Connection connection, IcebergCompactionAdmission.PublicationInput input,
            CompactionPlanPage empty) throws SQLException {
        var request = input.request();
        try (var query = connection.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM iceberg_compaction_admissions a
                    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                    JOIN compaction_pages p ON p.run_id=a.run_id AND p.page_ordinal=0
                    WHERE a.fingerprint=? AND p.page_content=CAST(? AS jsonb)
                      AND r.details->>'compaction_catalog_sha256'=?
                      AND r.details->>'compaction_table_sha256'=?
                      AND r.details->>'compaction_security_sha256'=?
                      AND r.details->>'compaction_deadline_ms'=?
                      AND iceberg_compaction_no_rewrite_matches(a,r))
                """)) {
            query.setString(1, input.original().admission().plan().fingerprint());
            query.setString(2, CompactionPlanPageCodec.toJson(empty));
            query.setString(3, request.catalogSha256());
            query.setString(4, request.tableSha256());
            query.setString(5, request.securitySha256());
            query.setString(6, Long.toString(request.deadlineEpochMs()));
            try (var result = query.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }
}
