package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.UUID;

/** The existing maintenance run can complete only in the original accepted HEAD transaction. */
final class JdbcLanceCompactionTerminal {
    private JdbcLanceCompactionTerminal() {}

    static void lock(Connection connection, UUID run) throws SQLException {
        try (var lock = connection.prepareStatement(
                "SELECT run_id FROM table_control_maintenance_run WHERE run_id=? FOR UPDATE")) {
            lock.setObject(1, run);
            try (var row = lock.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Lance maintenance run is missing");
            }
        }
    }

    static void requireReplay(Connection connection, LanceCompactionAuthority.FinalizationAdoption adoption,
            SourceSnapshot accepted, SourcePrepareInvocation observer, byte[] ack,
            CompactionPublicationMetrics verifiedMetrics) throws SQLException {
        var dispatch = adoption.dispatch();
        var request = dispatch.request();
        var reservation = dispatch.reservation();
        var version = LanceCompactionAuthority.version(accepted.table().tableId(),
                accepted.table().version(), accepted.table().revision());
        try (var query = connection.prepareStatement("""
                SELECT r.details->>'compaction_publication_metrics_version' AS metric_version,
                       r.details->>'compaction_publication_input_files' AS metric_input,
                       r.details->>'compaction_publication_output_files' AS metric_output
                FROM table_control_maintenance_run r
                  JOIN managed_source_exact_closure_seals s ON s.fingerprint=r.details->>'lance_compaction_membership'
                WHERE r.run_id=? AND r.table_id=? AND r.state='SUCCEEDED' AND r.actor=?
                  AND r.version_before=? AND r.version_after=? AND r.details->>'maintenance_tenant'=?
                  AND r.details->>'compaction_catalog_sha256'=? AND r.details->>'compaction_table_sha256'=?
                  AND r.details->>'compaction_security_sha256'=? AND r.details->>'compaction_deadline_ms'=?
                  AND s.fingerprint=? AND s.invocation_id=? AND s.response_sha256=?
                  AND r.details->>'lance_compaction_observer_invocation'=s.invocation_id
                """)) {
            int i = 1;
            query.setObject(i++, request.run().runId());
            query.setObject(i++, request.run().tableId());
            query.setString(i++, request.principal());
            query.setString(i++, request.run().versionBefore());
            query.setString(i++, version.token());
            query.setString(i++, request.tenant());
            query.setString(i++, request.catalogSha256());
            query.setString(i++, request.tableSha256());
            query.setString(i++, request.securitySha256());
            query.setString(i++, Long.toString(request.deadlineEpochMs()));
            query.setString(i++, reservation.fingerprint());
            query.setString(i++, observer.invocationId());
            query.setBytes(i, ack);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Lance maintenance terminal differs");
                // Earlier valid publications did not store counts. Any newer metric fields must be complete and exact.
                var fields = new HashMap<String, String>();
                putPresent(fields, "compaction_publication_metrics_version", row.getString("metric_version"));
                putPresent(fields, "compaction_publication_input_files", row.getString("metric_input"));
                putPresent(fields, "compaction_publication_output_files", row.getString("metric_output"));
                var recorded = CompactionPublicationMetrics.fromDetails(fields);
                if (recorded.isPresent() && !recorded.orElseThrow().equals(verifiedMetrics)) {
                    throw new IllegalStateException("Lance publication counts differ from its original receipt");
                }
            }
        }
    }

    private static void putPresent(HashMap<String, String> fields, String key, String value) {
        if (value != null) fields.put(key, value);
    }

    static void complete(Connection connection, LanceCompactionAuthority.Admission admitted,
            SourcePublicationReservation reservation, SourceTableState next, SourcePrepareInvocation observer,
            byte[] joinedResponse, ExecutionAnchor owner, CompactionPublicationMetrics metrics) throws SQLException {
        if (connection.getAutoCommit() || !reservation.executionId().equals(owner.executionId())
                || !reservation.executionId().equals(observer.executionId())
                || !reservation.fingerprint().equals(observer.fingerprint())) {
            throw new IllegalStateException("Lance terminal requires its original maintenance transaction");
        }
        var plan = admitted.plan();
        var version = LanceCompactionAuthority.version(next.tableId(), next.version(), next.revision());
        try (var update = connection.prepareStatement("""
                UPDATE table_control_maintenance_run r
                SET state='SUCCEEDED',version_after=?,finished_at=clock_timestamp(),
                    details=(r.details-'_worker_result')
                        ||jsonb_build_object('lance_compaction_membership',?,
                        'lance_compaction_observer_invocation',?)||CAST(? AS jsonb)
                WHERE r.run_id=? AND r.state='RUNNING' AND r.version_before=?
                  AND r.details->>'compaction_owner_id'=?
                  AND r.details->>'compaction_owner_incarnation'=?
                  AND r.details->>'compaction_execution_fence'=?
                  AND EXISTS (
                    SELECT 1
                    FROM managed_source_publications p
                    JOIN managed_source_exact_closure_seals seal ON seal.fingerprint=p.fingerprint
                    JOIN managed_source_heads h ON h.catalog_name=p.catalog_name
                      AND h.catalog_incarnation=p.catalog_incarnation AND h.tenant_id=p.tenant_id
                      AND h.table_id=p.table_id AND h.generation=p.generation AND h.dataset_uri=p.dataset_uri
                    WHERE p.fingerprint=? AND p.execution_id=? AND p.state='ACCEPTED'
                      AND p.published_version=? AND h.visible_version=p.published_version AND h.revision=?
                      AND seal.invocation_id=? AND seal.response_sha256=?)
                """)) {
            int i = 1;
            update.setString(i++, version.token());
            update.setString(i++, reservation.fingerprint());
            update.setString(i++, observer.invocationId());
            update.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(metrics.details()));
            update.setObject(i++, plan.run().runId());
            update.setString(i++, plan.run().versionBefore());
            update.setString(i++, owner.ownerId());
            update.setString(i++, owner.ownerIncarnation());
            update.setString(i++, Long.toString(owner.fencingToken()));
            update.setString(i++, reservation.fingerprint());
            update.setString(i++, reservation.executionId());
            update.setLong(i++, next.version());
            update.setLong(i++, next.revision());
            update.setString(i++, observer.invocationId());
            update.setBytes(i, joinedResponse);
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Lance maintenance run lost its original accepted head or readback");
            }
        }
    }
}
