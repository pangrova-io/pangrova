package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;

/** Same-transaction durable no-rewrite decision; no synthetic Worker or successor publication. */
final class JdbcPaimonNoRewrite {
    private JdbcPaimonNoRewrite() {}

    static void requireEmpty(PaimonCompactionAuthority.Recorded recorded, CompactionPlanPage empty) {
        var owner = recorded.admission();
        var plan = empty.cursor().plan();
        var root = owner.publication().root();
        if (!empty.cursor().equals(CompactionPlanPage.Cursor.start(plan)) || !empty.groups().isEmpty()
                || empty.next().isPresent() || !plan.run().equals(owner.run())
                || !plan.source().equals(PaimonCompactionAuthority.version(owner.publication()))
                || !plan.table().format().equals("PAIMON")
                || !plan.table().formatTableUuid().equals(root.tableUuid().toString())
                || !plan.table().location().equals(root.scope().tableRoot())
                || !plan.table().schemaFingerprint().equals(root.schemaFingerprint())) {
            throw new IllegalArgumentException("Paimon no-rewrite page differs from its exact original admission");
        }
    }

    /** The generic page codec stores this exact empty cursor JSON; plans are typed records. */
    private static String emptyJson(CompactionPlanPage empty) {
        var cursor = new LinkedHashMap<String, Object>();
        cursor.put("plan", empty.cursor().plan());
        cursor.put("ordinal", 0L);
        cursor.put("token", null);
        var page = new LinkedHashMap<String, Object>();
        page.put("cursor", cursor);
        page.put("groups", List.of());
        page.put("next", null);
        return CanonicalJsonMapper.writeValueAsStringUnchecked(page);
    }

    static void complete(Connection c, PaimonCompactionAuthority.Recorded recorded, CompactionPlanPage empty)
            throws SQLException {
        var owner = recorded.admission();
        try (var update = c.prepareStatement("""
                UPDATE table_control_maintenance_run r
                SET state='SKIPPED',version_after=r.version_before,finished_at=clock_timestamp(),
                    details=r.details||jsonb_build_object('reason','NO_ELIGIBLE_COMPACTION',
                        'paimon_no_rewrite',a.fingerprint,'paimon_no_rewrite_plan',p.plan_fingerprint)
                FROM paimon_compaction_admissions a JOIN compaction_pages p ON p.run_id=a.run_id
                WHERE r.run_id=a.run_id AND r.state='RUNNING' AND a.fingerprint=?
                  AND p.page_ordinal=0 AND p.group_count=0 AND p.settled_at IS NOT NULL
                  AND p.page_content=CAST(? AS jsonb)
                """)) {
            update.setString(1, owner.fingerprint());
            update.setString(2, emptyJson(empty));
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Paimon no-rewrite requires the exact original settled empty page");
            }
        }
    }

    static boolean completed(Connection c, PaimonCompactionAuthority.Recorded recorded, CompactionPlanPage empty)
            throws SQLException {
        try (var select = c.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM paimon_compaction_admissions a
                    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                    JOIN compaction_pages p ON p.run_id=a.run_id AND p.page_ordinal=0
                    WHERE a.fingerprint=? AND p.page_content=CAST(? AS jsonb)
                      AND paimon_compaction_no_rewrite_matches(a,r))
                """)) {
            select.setString(1, recorded.admission().fingerprint());
            select.setString(2, emptyJson(empty));
            try (var result = select.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }
}
