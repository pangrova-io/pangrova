package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.MergedBase;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Command;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Original initialization and its single independently observed merged successor. */
final class JdbcRealtimeEventAcceptedSource {
    private JdbcRealtimeEventAcceptedSource() {}

    static void require(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() == 1) {
            requireRoute(connection, deployment, reference);
            JdbcLanceOrdinaryFinalSlots.sealedTransaction(connection, reference);
            requireEmptyClosure(connection, reference);
        } else {
            requireInitialized(connection, deployment, reference);
        }
    }

    private static void requireRoute(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (!deployment.equals(reference.deployment()) || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Realtime source differs from its original exact deployment");
        }
        var route = JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                reference.tenant(), reference.datasetUri());
        if (!reference.exactRevisionScopeSha256().equals(route.revisionScopeSha256())) {
            throw new IllegalStateException("Realtime source differs from its original exact provider");
        }
    }

    private static void requireEmptyClosure(Connection connection, AcceptedSourceSnapshot reference)
            throws SQLException {
        if (JdbcSourceExactClosures.accepted(connection, reference).orElseThrow().dataObjects() != 0) {
            throw new IllegalStateException("Realtime initialization must retain its empty original source closure");
        }
    }

    /** Original independent two-slot observation and accepted head metadata are both retained. */
    static SourceTableKey requireInitialized(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        return initialized(connection, deployment, reference).key();
    }

    record Initialized(SourceTableKey key, ExactReceipt transaction) {}

    static Initialized initialized(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() != 2) {
            throw new IllegalArgumentException("Original realtime initialized source requires v2");
        }
        requireRoute(connection, deployment, reference);
        requireEmptyClosure(connection, reference);
        try (var query = connection.prepareStatement("""
                SELECT i.schema_name,i.table_name,m.transaction_relative_path,m.transaction_provider,
                    m.transaction_scope_sha256,m.transaction_object_key,m.transaction_version_id,
                    m.transaction_size,m.transaction_sha256
                FROM managed_source_publications p
                JOIN managed_source_mutation_preparations m USING(fingerprint)
                JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations issued ON issued.invocation_id=m.invocation_id
                JOIN managed_source_prepare_invocations observed
                  ON observed.invocation_id=m.index_observation_invocation_id
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.base_version=1 AND p.published_version=2
                  AND p.row_count=0 AND s.data_count=0 AND i.operation='INITIALIZE_REALTIME_EVENT'
                  AND s.invocation_id=issued.invocation_id AND issued.state='DRAINED'
                  AND issued.response_sha256=m.response_sha256 AND issued.fingerprint=p.fingerprint
                  AND m.index_observation_response IS NOT NULL AND s.response_sha256=m.response_sha256
                  AND s.candidate_observation_sha256=sha256(m.index_observation_response)
                  AND observed.state='DRAINED' AND observed.response_sha256=s.candidate_observation_sha256
                  AND observed.fingerprint=p.fingerprint
                  AND (SELECT count(*) FROM managed_source_mutation_outputs w
                      WHERE w.fingerprint=p.fingerprint AND w.state='VERIFIED')=2
                  AND EXISTS(SELECT 1 FROM managed_source_mutation_outputs w
                      JOIN managed_source_exact_closure_receipts r ON r.fingerprint=w.fingerprint
                      WHERE w.fingerprint=p.fingerprint AND w.kind='MANIFEST' AND w.state='VERIFIED'
                        AND r.relative_path=w.relative_path AND r.provider=w.provider
                        AND r.scope_sha256=w.scope_sha256 AND r.object_key=w.object_key
                        AND r.version_id=w.version_id AND r.size_bytes=w.bytes AND r.content_sha256=w.sha256)
                  AND EXISTS(SELECT 1 FROM managed_source_mutation_outputs w
                      WHERE w.fingerprint=p.fingerprint AND w.kind='TRANSACTION' AND w.state='VERIFIED'
                        AND m.transaction_relative_path=w.relative_path AND m.transaction_provider=w.provider
                        AND m.transaction_scope_sha256=w.scope_sha256 AND m.transaction_object_key=w.object_key
                        AND m.transaction_version_id=w.version_id AND m.transaction_size=w.bytes
                        AND m.transaction_sha256=w.sha256)
                FOR SHARE OF p,m,i,s,issued,observed
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No original accepted MemWAL initialization");
                var key = new SourceTableKey(reference.tenant(), new SchemaTableName(
                        row.getString("schema_name"), row.getString("table_name")));
                var revision = new ExactObjectRevision(StorageType.valueOf(row.getString("transaction_provider")),
                        row.getString("transaction_scope_sha256"), row.getString("transaction_object_key"),
                        row.getString("transaction_version_id"), row.getLong("transaction_size"));
                var transaction = new ExactReceipt(reference.datasetUri() + "/"
                        + row.getString("transaction_relative_path"), revision, row.getString("transaction_sha256"));
                if (row.next()) throw new IllegalStateException("Ambiguous original MemWAL initialization");
                return new Initialized(key, transaction);
            }
        }
    }

    /** Return only the original initialized or independently reopened merged generation at the supplied version. */
    static Retained retained(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() == 2) {
            var original = initialized(connection, deployment, reference);
            return new Retained(original.key(), original.transaction(), Optional.empty());
        }
        return merged(connection, deployment, reference).orElseThrow(() ->
                new IllegalStateException("Realtime history requires a sealed original merge generation"));
    }

    record Retained(SourceTableKey key, ExactReceipt transaction, Optional<MergedBase> merged) {
        List<ExactReceipt> data() { return merged.map(base -> List.of(base.data())).orElseGet(List::of); }
    }

    static Optional<Retained> merged(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() != 3 || !reference.datasetUri().startsWith("s3://")) return Optional.empty();
        requireRoute(connection, deployment, reference);
        var retained = observer(connection, reference);
        if (retained.isEmpty()) return Optional.empty();
        var observer = retained.orElseThrow();
        var origin = observer.command().source();
        var original = initialized(connection, deployment, origin);
        if (!original.key().equals(observer.key()) || !origin.tableId().equals(reference.tableId())
                || !origin.datasetUri().equals(reference.datasetUri()) || origin.generation() != reference.generation()
                || !origin.exactRevisionScopeSha256().equals(reference.exactRevisionScopeSha256())
                || !Arrays.equals(origin.schemaSha256(), reference.schemaSha256())) {
            throw new IllegalStateException("Realtime merge does not descend from the selected initialized table");
        }

        var outputs = outputs(connection, reference);
        var data = outputs.data();
        var selected = JdbcSourceExactClosures.selectAcceptedMembers(connection, reference,
                List.of(new Required(data.uri(), data.revision().sizeBytes())));
        if (selected.closure().dataObjects() != 1 || !selected.receipts().equals(List.of(data))
                || !selected.closure().manifest().equals(outputs.manifest())
                || !selected.closure().dataMembershipSha256().equals(selected.selectedMembershipSha256())) {
            throw new IllegalStateException("Realtime merge differs from the sealed original object versions");
        }
        observer.command().requireObserved(outputs.manifest(), outputs.transaction(), data);
        return Optional.of(new Retained(observer.key(), outputs.transaction(),
                Optional.of(new MergedBase(outputs.manifest(), data))));
    }

    private record Observer(SourceTableKey key, Command command) {}

    /** V373 commits all four invocations atomically. Revalidate the independent observer tied to the seal. */
    private static Optional<Observer> observer(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT p.schema_name,p.table_name,p.execution_id,p.inherited_membership,
                    m.plan_sha256,m.transaction_uuid,m.stage_sha256,
                    a.worker_id,a.worker_sha256,a.request_bytes,a.response_bytes
                FROM managed_source_publications p
                JOIN managed_realtime_merge_plans m USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_realtime_merge_calls a USING(fingerprint,invocation_id)
                JOIN managed_source_prepare_invocations i USING(fingerprint,invocation_id)
                JOIN managed_realtime_merge_calls writer ON writer.fingerprint=p.fingerprint AND writer.phase=1
                JOIN write_commit_receipts r ON r.commit_fingerprint=m.commit_fingerprint
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.base_version=2 AND p.published_version=3
                  AND NOT p.realtime_initialization AND p.exact_receipt_protocol=3
                  AND p.row_count BETWEEN 1 AND 10000 AND p.payload=m.target_payload
                  AND p.object_count=3 AND p.registered_count=3 AND s.data_count=1
                  AND r.state='COMMITTED' AND r.write_mode='CDC_EVENT_APPEND' AND r.base_snapshot_id=2
                  AND r.realtime_merge_base=p.inherited_membership AND r.realtime_merge_stages=1
                  AND r.realtime_merge_predecessor IS NULL AND r.realtime_merge_rows=p.row_count
                  AND a.phase=3 AND a.worker_id<>writer.worker_id AND a.worker_sha256<>writer.worker_sha256
                  AND i.state='DRAINED' AND i.execution_id=p.execution_id
                  AND i.request_sha256=sha256(a.request_bytes) AND i.response_sha256=sha256(a.response_bytes)
                  AND i.response_sha256=s.response_sha256
                FOR SHARE OF p
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var command = Command.retained(row.getBytes("request_bytes"));
                command.retainedReply(row.getBytes("response_bytes"));
                if (!command.observing() || !command.fingerprint().equals(reference.membershipId())
                        || !command.source().membershipId().equals(row.getString("inherited_membership"))
                        || !command.executionId().equals(row.getString("execution_id"))
                        || !command.stageDigest().equals(row.getString("stage_sha256"))
                        || !command.transactionId().equals(row.getObject("transaction_uuid", UUID.class))
                        || !Arrays.equals(command.planDigest(), row.getBytes("plan_sha256"))
                        || !command.workerId().equals(row.getString("worker_id"))
                        || !Arrays.equals(command.workerDigest(), row.getBytes("worker_sha256"))) {
                    throw new IllegalStateException("Realtime merge differs from its original observer");
                }
                var key = new SourceTableKey(reference.tenant(), new SchemaTableName(
                        row.getString("schema_name"), row.getString("table_name")));
                if (row.next()) throw new IllegalStateException("Ambiguous original realtime merge observer");
                return Optional.of(new Observer(key, command));
            }
        }
    }

    private static JdbcRealtimeMergeCalls.Outputs outputs(Connection c, AcceptedSourceSnapshot reference)
            throws SQLException {
        var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
        var receipts = new EnumMap<SourceMutationOutputKind, ExactReceipt>(SourceMutationOutputKind.class);
        try (var query = c.prepareStatement("""
                SELECT w.kind,w.relative_path,w.provider,w.scope_sha256,w.object_key,w.version_id,w.bytes,w.sha256
                FROM managed_realtime_merge_outputs w
                JOIN managed_source_objects o USING(fingerprint,relative_path)
                WHERE w.fingerprint=? AND w.state='VERIFIED' AND w.provider='S3'
                  AND o.size_bytes=w.bytes AND o.purpose='SOURCE' AND o.deleted_at IS NULL
                  AND (w.kind<>'DATA' OR EXISTS (
                      SELECT 1 FROM managed_source_exact_closure_members d
                      WHERE d.fingerprint=w.fingerprint AND d.receipt_fingerprint=w.fingerprint
                        AND d.relative_path=w.relative_path))
                FOR SHARE OF o
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    var kind = SourceMutationOutputKind.valueOf(row.getString("kind"));
                    var revision = new ExactObjectRevision(StorageType.valueOf(row.getString("provider")),
                            row.getString("scope_sha256"), row.getString("object_key"), row.getString("version_id"),
                            row.getLong("bytes"));
                    var receipt = new ExactReceipt(reference.datasetUri() + "/" + row.getString("relative_path"),
                            revision, row.getString("sha256"));
                    receipt.toMembershipReceipt(scope);
                    if (receipts.put(kind, receipt) != null) {
                        throw new IllegalStateException("Duplicate retained realtime merge output");
                    }
                }
            }
        }
        if (receipts.size() != 3) throw new IllegalStateException("Incomplete retained realtime merge outputs");
        return new JdbcRealtimeMergeCalls.Outputs(receipts.get(SourceMutationOutputKind.MANIFEST),
                receipts.get(SourceMutationOutputKind.TRANSACTION), receipts.get(SourceMutationOutputKind.DATA));
    }
}
