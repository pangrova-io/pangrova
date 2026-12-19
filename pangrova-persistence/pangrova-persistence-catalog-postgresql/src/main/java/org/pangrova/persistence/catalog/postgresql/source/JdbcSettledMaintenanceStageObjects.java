package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.MaintenanceStageResultShape;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Reopens one independently drained original Worker output, without opening a live mutation session. */
final class JdbcSettledMaintenanceStageObjects {
    private JdbcSettledMaintenanceStageObjects() {}

    static MaintenanceStageObjectAuthority.Settled read(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope, String resultUri)
            throws SQLException {
        return read(connection, plan, pageOrdinal, receipt, scope, resultUri, ignored -> false);
    }

    static MaintenanceStageObjectAuthority.Settled read(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope, String resultUri,
            java.util.function.Predicate<CompactionPlan.Group> resultOnly) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Historical stage read requires its catalog transaction");
        }
        try (var query = connection.prepareStatement("""
                SELECT page_content::text FROM compaction_pages WHERE run_id=? AND page_ordinal=?
                    AND plan_fingerprint=? AND settled_at IS NOT NULL
                """)) {
            query.setObject(1, plan.run().runId());
            query.setLong(2, pageOrdinal);
            query.setString(3, plan.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original physical stage page is not settled");
                var page = CompactionPlanPageCodec.fromJson(row.getString(1));
                if (!page.cursor().plan().equals(plan) || page.cursor().ordinal() != pageOrdinal) {
                    throw new IllegalStateException("Original physical stage page differs from its plan");
                }
                var group = page.groups().stream().filter(value -> value.ordinal() == receipt.identity().ordinal())
                        .findFirst().orElseThrow(() -> new IllegalStateException("Original stage group is absent"));
                return readVerified(connection, plan, pageOrdinal, group, receipt, scope, resultUri,
                        resultOnly.test(group)).settled();
            }
        }
    }

    /** The existing complete settlement visitor has already reopened the exact page and its group. */
    static MaintenanceStageObjectAuthority.Settled read(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionPlan.Group group, CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope,
            String resultUri) throws SQLException {
        return readVerified(connection, plan, pageOrdinal, group, receipt, scope, resultUri).settled();
    }

    /** Original slot identity is needed only for an exact final SDK publication member. */
    record Slot(UUID reservation, CatalogObjectMembership.ExactReceipt object) {}

    record Verified(String fingerprint, MaintenanceStageObjectAuthority.Settled settled,
            Slot result, List<Slot> data) {
        Verified { data = List.copyOf(data); }
    }

    static Verified readVerified(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionPlan.Group group, CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope,
            String resultUri) throws SQLException {
        return readVerified(connection, plan, pageOrdinal, group, receipt, scope, resultUri, false);
    }

    static Verified readVerified(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionPlan.Group group, CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope,
            String resultUri, boolean resultOnlyQualified) throws SQLException {
        if (connection.getAutoCommit() || pageOrdinal < 0
                || !new CompactionStage.Attempt(plan, group, receipt.identity().attemptId()).identity()
                        .equals(receipt.identity())
                || receipt.outputFiles() < (resultOnlyQualified ? 1 : 2)
                || receipt.outputFiles() > plan.budget().maxOutputFilesPerGroup()
                || receipt.outputBytes() > plan.budget().maxOutputBytesPerGroup()) {
            throw new IllegalArgumentException("Settled maintenance output requires its original bounded plan");
        }
        String owner = originalDrainedOwner(connection, plan, pageOrdinal, receipt, scope);
        var receipts = new ArrayList<CatalogObjectMembership.Receipt>(Math.min(256, receipt.outputFiles()));
        var data = new ArrayList<CatalogObjectMembership.ExactReceipt>(Math.min(256, receipt.outputFiles() - 1));
        var slots = new ArrayList<Slot>(Math.min(256, receipt.outputFiles() - 1));
        Slot result = null;
        try (var query = connection.prepareStatement("""
                SELECT reservation,uri,provider,storage_scope,table_root,object_key,bytes,sha256,state,object_version
                FROM write_commit_reserved_objects WHERE fingerprint=? ORDER BY uri COLLATE "C" LIMIT ?
                """)) {
            query.setString(1, owner);
            query.setLong(2, (long) receipt.outputFiles() + 1);
            query.setFetchSize(Math.min(256, receipt.outputFiles()));
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (receipts.size() == receipt.outputFiles() || !"VERIFIED".equals(rows.getString("state"))
                            || !scope.tableRoot().equals(rows.getString("table_root"))) {
                        throw new IllegalStateException("Original maintenance inventory is not exactly verified");
                    }
                    var target = new ExactObjectRevision.Target(StorageType.valueOf(rows.getString("provider")),
                            rows.getString("storage_scope"), rows.getString("object_key"), rows.getLong("bytes"));
                    var object = new CatalogObjectMembership.ExactReceipt(rows.getString("uri"),
                            target.acknowledged(rows.getString("object_version")),
                            HexFormat.of().formatHex(rows.getBytes("sha256")));
                    receipts.add(object.toMembershipReceipt(scope));
                    var slot = new Slot(rows.getObject("reservation", UUID.class), object);
                    if (resultUri.equals(object.uri())) {
                        result = slot;
                    } else {
                        data.add(object);
                        slots.add(slot);
                    }
                }
            }
        }
        if (result == null || receipts.size() != receipt.outputFiles()
                || !CatalogObjectMembership.retained(scope, receipts.iterator()).digest(scope)
                        .equals(receipt.outputInventorySha256())) {
            throw new IllegalStateException("Settled physical inventory differs from its original terminal result");
        }
        var shape = data.isEmpty() ? MaintenanceStageResultShape.RESULT_ONLY
                : MaintenanceStageResultShape.DATA_AND_RESULT;
        return new Verified(owner, new MaintenanceStageObjectAuthority.Settled(receipt, result.object(), data, shape),
                result, slots);
    }

    private static String originalDrainedOwner(Connection connection, CompactionPlan plan, long pageOrdinal,
            CompactionStage.Receipt receipt, CatalogObjectMembership.Scope scope) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT i.attempt_sha256
                FROM compaction_group_attempts g
                JOIN compaction_pages p USING(run_id,page_ordinal)
                JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
                JOIN iceberg_object_owners o ON o.maintenance_issuance_event=i.issuance_event_id
                    AND o.fingerprint=i.attempt_sha256
                WHERE g.run_id=? AND g.page_ordinal=? AND g.group_ordinal=? AND g.attempt_id=?
                    AND g.attempt_id=i.issuance_event_id AND g.worker_holder=? AND g.worker_epoch=?
                    AND g.input_inventory_sha256=? AND g.output_inventory_sha256=? AND g.receipt_reference=?
                    AND g.output_file_count=? AND g.output_bytes=? AND o.maintenance_scope_sha256=?
                    AND p.plan_fingerprint=? AND g.settled_at IS NOT NULL AND p.settled_at IS NOT NULL
                    AND i.drained_at IS NOT NULL AND EXISTS (
                        SELECT 1 FROM task_state_journal t
                        WHERE t.query_id=i.run_id::text AND t.task_id=i.task_id
                            AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
                            AND (t.compaction_stage_output->>'receiptReference',
                                 t.compaction_stage_output->>'outputInventorySha256',
                                 (t.compaction_stage_output->>'outputFiles')::integer,
                                 (t.compaction_stage_output->>'outputBytes')::bigint)
                                = (g.receipt_reference,g.output_inventory_sha256::text,
                                   g.output_file_count,g.output_bytes))
                """)) {
            var identity = receipt.identity();
            int p = 1;
            query.setObject(p++, plan.run().runId());
            query.setLong(p++, pageOrdinal);
            query.setLong(p++, identity.ordinal());
            query.setObject(p++, identity.attemptId());
            query.setString(p++, plan.run().holder());
            query.setLong(p++, plan.run().epoch());
            query.setString(p++, identity.inputInventorySha256());
            query.setString(p++, receipt.outputInventorySha256());
            query.setString(p++, receipt.receiptReference());
            query.setInt(p++, receipt.outputFiles());
            query.setLong(p++, receipt.outputBytes());
            query.setString(p++, scope.namespaceId());
            query.setString(p, plan.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original physical stage and drain are not settled");
                return row.getString(1);
            }
        }
    }
}
