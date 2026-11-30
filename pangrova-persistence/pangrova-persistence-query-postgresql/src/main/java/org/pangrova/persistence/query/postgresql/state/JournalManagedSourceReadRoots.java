package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.api.journal.ManagedSourceReadSet;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;

/** Source membership roots bound atomically to the existing exact pre-HTTP task issuance. */
final class JournalManagedSourceReadRoots {
    private JournalManagedSourceReadRoots() {}

    static void retain(Connection connection, TaskStateEvent event) throws SQLException {
        var reads = event.issuance().managedSourceReads();
        if (reads == null) return;
        // The existing issuance transaction holds the current execution anchor FOR SHARE.
        // An exact retired execution can never reopen its protected-source admission.
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_task_read_roots "
                + "WHERE execution_id=? AND execution_drained_at IS NOT NULL LIMIT 1")) {
            statement.setString(1, event.queryId());
            try (var result = statement.executeQuery()) {
                if (result.next()) throw new IllegalStateException("Source read execution is already retired");
            }
        }
        for (var membership : reads.memberships()) {
            requireAccepted(connection, membership);
            try (var statement = connection.prepareStatement("INSERT INTO managed_source_task_read_roots "
                    + "(issuance_event_id,execution_id,task_id,owner_incarnation,owner_fencing_token,"
                    + "attempt_sha256,fingerprint) VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING")) {
                statement.setObject(1, event.context().eventId());
                statement.setString(2, event.queryId());
                statement.setString(3, event.taskId());
                statement.setString(4, event.issuance().ownerIncarnation());
                statement.setLong(5, event.issuance().fencingToken());
                statement.setString(6, reads.attemptSha256());
                statement.setString(7, membership.fingerprint());
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_task_read_roots "
                    + "WHERE issuance_event_id=? AND fingerprint=? AND execution_id=? AND task_id=? "
                    + "AND owner_incarnation=? AND owner_fencing_token=? AND attempt_sha256=? "
                    + "AND drained_at IS NULL")) {
                statement.setObject(1, event.context().eventId());
                statement.setString(2, membership.fingerprint());
                statement.setString(3, event.queryId());
                statement.setString(4, event.taskId());
                statement.setString(5, event.issuance().ownerIncarnation());
                statement.setLong(6, event.issuance().fencingToken());
                statement.setString(7, reads.attemptSha256());
                try (var result = statement.executeQuery()) {
                    if (!result.next()) throw new IllegalStateException("Managed source task root is not active");
                }
            }
        }
    }

    private static void requireAccepted(Connection connection, ManagedSourceReadSet.Membership source)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM managed_source_publications p JOIN catalog_definitions c ON c.name=p.catalog_name
                WHERE p.fingerprint=? AND p.catalog_name=? AND p.catalog_incarnation=? AND p.catalog_revision=?
                    AND p.tenant_id=? AND p.table_id=? AND p.generation=? AND p.dataset_uri=?
                    AND p.published_version=? AND p.manifest_relative_path=? AND p.manifest_sha256=?
                    AND p.schema_sha256=? AND p.manifest_size=? AND p.naming_scheme=? AND p.state='ACCEPTED'
                    AND COALESCE(p.exact_revision_scope_sha256,'')=?
                    AND c.incarnation_id=p.catalog_incarnation AND c.revision=? AND c.state='ACTIVE'
                    AND c.provider='lance'
                    AND (c.allowed_tenants IS NULL OR c.allowed_tenants='[]'::jsonb OR c.allowed_tenants ?? p.tenant_id)
                FOR SHARE OF p,c
                """)) {
            int parameter = 1;
            statement.setString(parameter++, source.fingerprint());
            statement.setString(parameter++, source.catalog());
            statement.setString(parameter++, source.incarnation());
            statement.setLong(parameter++, source.originRevision());
            statement.setString(parameter++, source.tenant());
            statement.setString(parameter++, source.tableId());
            statement.setLong(parameter++, source.generation());
            statement.setString(parameter++, source.datasetUri());
            statement.setLong(parameter++, source.version());
            statement.setString(parameter++, source.manifestPath());
            statement.setBytes(parameter++, HexFormat.of().parseHex(source.manifestSha256()));
            statement.setBytes(parameter++, HexFormat.of().parseHex(source.schemaSha256()));
            statement.setLong(parameter++, source.manifestSize());
            statement.setString(parameter++, source.namingScheme());
            statement.setString(parameter++, source.exactRevisionScopeSha256());
            statement.setLong(parameter, source.revision());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Task source is not the exact accepted membership");
            }
        }
    }

    /** Called only by the existing validated execution drain observer, never logical task completion. */
    static void drain(Connection connection, String executionId, String taskId, String ownerIncarnation,
            long fencingToken, String attemptSha256, String receiptSha256) throws SQLException {
        if (!Sha256Digests.isSha256Hex(attemptSha256) || !Sha256Digests.isSha256Hex(receiptSha256)
                || fencingToken <= 0) {
            throw new IllegalArgumentException("Invalid exact managed source task drain evidence");
        }
        try (var statement = connection.prepareStatement("""
                WITH roots AS MATERIALIZED (
                    SELECT * FROM managed_source_task_read_roots WHERE execution_id=? AND task_id=? FOR UPDATE
                ), conflict AS MATERIALIZED (
                    SELECT 1 FROM roots WHERE owner_incarnation<>? OR owner_fencing_token<>? OR attempt_sha256<>?
                ), recorded AS (
                    UPDATE managed_source_task_read_roots target SET drained_at=CURRENT_TIMESTAMP,
                        drain_receipt_sha256=? FROM roots
                    WHERE target.issuance_event_id=roots.issuance_event_id AND target.fingerprint=roots.fingerprint
                      AND target.drained_at IS NULL AND NOT EXISTS (SELECT 1 FROM conflict)
                )
                SELECT NOT EXISTS (SELECT 1 FROM conflict)
                """)) {
            statement.setString(1, executionId);
            statement.setString(2, taskId);
            statement.setString(3, ownerIncarnation);
            statement.setLong(4, fencingToken);
            statement.setString(5, attemptSha256);
            statement.setString(6, receiptSha256);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) {
                    throw new IllegalStateException("Managed source task drain differs from issued attempt");
                }
            }
        }
    }
}
