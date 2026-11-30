package org.pangrova.persistence.file.postgresql.importing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Fenced Stage-only preparation, independent of relational COPY execution. */
public final class JdbcStageImportStore implements StageImportStore {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final String HOLD_KIND = "STAGE_IMPORT";
    private static final int MAX_CONTROL_RESULT_BYTES = 65_536;
    private final JdbcConnectionSource connections;
    private final ExecutionTransactionFence executions;
    private final CurrentAuthority authority;
    private final SecureRandom random = new SecureRandom();

    /** Mandatory actual authority ports; neither caller booleans nor a one-time login prove current access. */
    public interface CurrentAuthority {
        void requireCurrent(Connection connection, StageImportManifest manifest, UserIdentity identity)
                throws SQLException;
        void requireAttempt(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt)
                throws SQLException;
        void requireVerified(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
                StageImportManifest.VerifiedCopy receipt) throws SQLException;
        void requireJoined(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
                byte[] canonicalResult, boolean succeeded) throws SQLException;
        void requirePredecessorDrained(Connection connection, StageImportManifest manifest,
                StageImportAccess.Attempt predecessor, byte[] canonicalDrain) throws SQLException;
        void requireBinding(Connection connection, State state, StageWriteIntent binding, UserIdentity identity)
                throws SQLException;
        void requireCommitted(Connection connection, State state, SnapshotPublication publication,
                UserIdentity identity) throws SQLException;
        void requireAborted(Connection connection, State state, UserIdentity identity) throws SQLException;
    }

    public JdbcStageImportStore(DataSource source, ExecutionTransactionFence executions,
            CurrentAuthority authority) {
        this.connections = Objects.requireNonNull(source)::getConnection;
        this.executions = Objects.requireNonNull(executions);
        this.authority = Objects.requireNonNull(authority);
    }

    @Override
    public State seal(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            requireIdentity(connection, manifest, identity, anchor);
            try (var insert = connection.prepareStatement("""
                    INSERT INTO stage_import_manifests
                        (import_id,tenant_id,execution_id,manifest_sha256,manifest_json,table_id)
                    VALUES(?,?,?,?,?::jsonb,?) ON CONFLICT(import_id) DO NOTHING
                    """)) {
                insert.setObject(1, manifest.importId());
                insert.setString(2, manifest.tenantId());
                insert.setString(3, manifest.executionId());
                insert.setString(4, manifest.sha256());
                insert.setString(5, encode(manifest));
                insert.setString(6, manifest.destinationTableId());
                if (insert.executeUpdate() == 1) insertSources(connection, manifest);
            }
            return lockedState(connection, manifest.importId(), manifest.sha256(), identity, anchor);
        });
    }

    private static void insertSources(Connection connection, StageImportManifest manifest) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_manifest_sources
                    (import_id,source_sha256,relative_path,immutable_version,etag,size_bytes)
                VALUES(?,?,?,?,?,?)
                """)) {
            for (var entry : manifest.sources()) {
                insert.setObject(1, manifest.importId());
                insert.setString(2, entry.sha256());
                insert.setString(3, entry.relativePath());
                insert.setString(4, entry.immutableVersion());
                insert.setString(5, entry.etag());
                insert.setLong(6, entry.sizeBytes());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    @Override
    public State read(UUID id, String digest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> lockedState(connection, id, digest, identity, anchor));
    }

    @Override
    public StageImportAccess.Ticket issue(UUID id, String digest, String sourceSha256,
            StageImportAccess.Attempt attempt, UserIdentity identity, ExecutionAnchor anchor) {
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        try {
            String hash = Sha256Digests.sha256Hex(nonce);
            return transaction(anchor, connection -> {
                var state = lockedState(connection, id, digest, identity, anchor);
                requireOpen(state);
                state.manifest().requireSource(sourceSha256);
                if (state.joinedSources().contains(sourceSha256)
                        || attempt.cleanupOnly() && pendingMultipart(connection, id).stream()
                                .noneMatch(value -> Sha256Digests.equalSha256(value.sourceSha256(), sourceSha256))) {
                    throw denied();
                }
                requireAttempt(connection, state.manifest(), attempt, anchor, true);
                try (var insert = connection.prepareStatement("""
                        INSERT INTO stage_import_copy_admissions
                            (nonce_sha256,import_id,source_sha256,manifest_sha256,attempt_json,execution_id,
                             task_id,owner_id,owner_incarnation,owner_fencing_token,deadline_epoch_ms)
                        VALUES(?,?,?,?,?::jsonb,?,?,?,?,?,?)
                        """)) {
                    int column = 1;
                    insert.setString(column++, hash);
                    insert.setObject(column++, id);
                    insert.setString(column++, sourceSha256);
                    insert.setString(column++, digest);
                    insert.setString(column++, encode(attempt));
                    insert.setString(column++, attempt.executionId());
                    insert.setString(column++, attempt.taskId());
                    insert.setString(column++, attempt.ownerId());
                    insert.setString(column++, attempt.ownerIncarnation());
                    insert.setLong(column++, attempt.fencingToken());
                    insert.setLong(column++, attempt.deadlineEpochMs());
                    if (insert.executeUpdate() != 1) throw denied();
                }
                return new StageImportAccess.Ticket(Base64.getUrlEncoder().withoutPadding().encodeToString(nonce));
            });
        } finally {
            java.util.Arrays.fill(nonce, (byte) 0);
        }
    }

    @Override
    public StageImportAccess.Redemption redeem(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            if (admission.redeemed()) throw denied();
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_copy_admissions SET redeemed=TRUE
                    WHERE nonce_sha256=? AND NOT redeemed
                    """)) {
                update.setString(1, admission.nonceHash());
                if (update.executeUpdate() != 1) throw denied();
            }
            return new StageImportAccess.Redemption(admission.state().manifest(),
                    admission.state().manifest().requireSource(request.sourceSha256()));
        });
    }

    @Override
    public State current(StageImportAccess.Request request, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, false);
            if (!admission.redeemed()) throw denied();
            return admission.state();
        });
    }

    @Override
    public StageImportManifest.CopyReceipt prepare(StageImportAccess.Request request,
            StageImportManifest.CopyReceipt receipt, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, receipt.sourceSha256(), request);
            if (request.attempt().cleanupOnly()) throw denied();
            var manifest = admission.state().manifest();
            manifest.requireReceipt(receipt);
            var existing = prepared(admission.state(), request.sourceSha256());
            if (existing.isPresent()) {
                if (!existing.orElseThrow().equals(receipt)) throw denied();
                return receipt;
            }
            try (var insert = connection.prepareStatement("""
                    INSERT INTO stage_import_copy_receipts
                        (import_id,tenant_id,source_sha256,blob_tenant_scope,content_sha256,content_bytes,
                         mime_type,backend_sha256,prepared_nonce_sha256) VALUES(?,?,?,?,?,?,?,?,?)
                    """)) {
                insert.setObject(1, request.importId());
                insert.setString(2, manifest.tenantId());
                insert.setString(3, receipt.sourceSha256());
                insert.setString(4, receipt.object().tenantScope());
                insert.setString(5, receipt.object().checksum());
                insert.setLong(6, receipt.object().size());
                insert.setString(7, receipt.mimeType());
                insert.setString(8, receipt.backendSha256());
                insert.setString(9, admission.nonceHash());
                if (insert.executeUpdate() != 1) throw denied();
            }
            return receipt;
        });
    }

    @Override
    public StageImportManifest.VerifiedCopy verify(StageImportAccess.Request request,
            StageImportManifest.VerifiedCopy receipt, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, receipt.receipt().sourceSha256(), request);
            if (request.attempt().cleanupOnly() || pendingMultipart(connection, request.importId()).stream()
                    .anyMatch(value -> Sha256Digests.equalSha256(
                                        value.sourceSha256(), request.sourceSha256()))) {
                throw denied();
            }
            if (!prepared(admission.state(), request.sourceSha256()).filter(receipt.receipt()::equals).isPresent()) {
                throw denied();
            }
            authority.requireVerified(connection, admission.state().manifest(), request.attempt(), receipt);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_copy_receipts SET governed_file_uri=?,verified_nonce_sha256=?
                    WHERE import_id=? AND source_sha256=? AND joined_result_sha256 IS NULL
                      AND (governed_file_uri IS NULL OR governed_file_uri=?)
                    """)) {
                update.setString(1, receipt.governedFileUri());
                update.setString(2, admission.nonceHash());
                update.setObject(3, request.importId());
                update.setString(4, request.sourceSha256());
                update.setString(5, receipt.governedFileUri());
                if (update.executeUpdate() != 1) throw denied();
            }
            return receipt;
        });
    }

    @Override
    public void openMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartHandle handle,
            UserIdentity identity, ExecutionAnchor anchor) {
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, request.sourceSha256(), request);
            if (request.attempt().cleanupOnly()) throw denied();
            requireMultipartObject(admission.state(), request.sourceSha256(), handle);
            try (var insert = connection.prepareStatement("""
                    INSERT INTO managed_blob_multipart_transfers
                        (backend_sha256,provider_upload_id,blob_tenant_scope,content_sha256,content_bytes,
                         owner_kind,owner_id,source_sha256,origin_execution_id,origin_task_id,origin_nonce_sha256)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(backend_sha256,provider_upload_id) DO NOTHING
                    """)) {
                int column = 1;
                insert.setString(column++, handle.backendSha256());
                insert.setString(column++, handle.uploadId());
                insert.setString(column++, handle.object().tenantScope());
                insert.setString(column++, handle.object().checksum());
                insert.setLong(column++, handle.object().size());
                insert.setString(column++, HOLD_KIND);
                insert.setString(column++, request.importId().toString());
                insert.setString(column++, request.sourceSha256());
                insert.setString(column++, request.attempt().executionId());
                insert.setString(column++, request.attempt().taskId());
                insert.setString(column++, admission.nonceHash());
                if (insert.executeUpdate() == 0) {
                    var row = multipartRow(connection, request, handle);
                    if (!row.originNonce().equals(admission.nonceHash()) || row.disposition() != null) throw denied();
                }
            }
            return null;
        });
    }

    @Override
    public void resolveMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartResolution resolution,
            UserIdentity identity, ExecutionAnchor anchor) {
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, request.sourceSha256(), request);
            var handle = resolution.handle();
            requireMultipartObject(admission.state(), request.sourceSha256(), handle);
            var row = multipartRow(connection, request, handle);
            if (row.disposition() != null) {
                if (!row.disposition().equals(resolution.disposition().name())
                        || !Objects.equals(row.authoredVersion(), resolution.authoredVersion())
                        || !request.attempt().taskId().equals(row.resolvedTask())) throw denied();
                return null;
            }
            if (!row.originNonce().equals(admission.nonceHash())) {
                // A replacement Worker cannot continue a predecessor's multipart upload or claim its version.
                // It may only establish exact abort after the predecessor's physical owner actually drained.
                if (resolution.disposition() != ManagedBlobStorage.MultipartDisposition.ABORTED) throw denied();
                try (var query = connection.prepareStatement("""
                        SELECT 1 FROM stage_import_copy_admissions WHERE nonce_sha256=? AND import_id=?
                            AND source_sha256=? AND closed_result_sha256 IS NOT NULL
                        """)) {
                    query.setString(1, row.originNonce());
                    query.setObject(2, request.importId());
                    query.setString(3, request.sourceSha256());
                    try (var rows = query.executeQuery()) {
                        if (!rows.next()) throw denied();
                    }
                }
            } else if (request.attempt().cleanupOnly()) {
                throw denied();
            }
            try (var update = connection.prepareStatement("""
                    UPDATE managed_blob_multipart_transfers
                    SET disposition=?,authored_version=?,resolved_task_id=?,resolved_at=clock_timestamp()
                    WHERE backend_sha256=? AND provider_upload_id=? AND disposition IS NULL
                    """)) {
                update.setString(1, resolution.disposition().name());
                update.setString(2, resolution.authoredVersion());
                update.setString(3, request.attempt().taskId());
                update.setString(4, handle.backendSha256());
                update.setString(5, handle.uploadId());
                if (update.executeUpdate() != 1) throw denied();
            }
            return null;
        });
    }

    private record MultipartRow(String originNonce, String disposition, String authoredVersion,
                                String resolvedTask) {}

    private static MultipartRow multipartRow(Connection connection, StageImportAccess.Request request,
            ManagedBlobStorage.MultipartHandle handle) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT origin_nonce_sha256,disposition,authored_version,resolved_task_id
                FROM managed_blob_multipart_transfers
                WHERE backend_sha256=? AND provider_upload_id=? AND blob_tenant_scope=? AND content_sha256=?
                    AND content_bytes=? AND owner_kind=? AND owner_id=? AND source_sha256=?
                    AND origin_execution_id=? FOR UPDATE
                """)) {
            query.setString(1, handle.backendSha256());
            query.setString(2, handle.uploadId());
            query.setString(3, handle.object().tenantScope());
            query.setString(4, handle.object().checksum());
            query.setLong(5, handle.object().size());
            query.setString(6, HOLD_KIND);
            query.setString(7, request.importId().toString());
            query.setString(8, request.sourceSha256());
            query.setString(9, request.attempt().executionId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
                return new MultipartRow(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4));
            }
        }
    }

    private static void requireMultipartObject(State state, String source,
            ManagedBlobStorage.MultipartHandle handle) {
        var receipt = prepared(state, source).orElseThrow(JdbcStageImportStore::denied);
        if (!receipt.object().equals(handle.object()) || !receipt.backendSha256().equals(handle.backendSha256())) {
            throw denied();
        }
    }

    @Override
    public java.util.List<PendingMultipart> pendingMultipart(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockedState(connection, id, digest, identity, anchor);
            return pendingMultipart(connection, id);
        });
    }

    private static java.util.List<PendingMultipart> pendingMultipart(Connection connection, UUID id)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT source_sha256,backend_sha256,provider_upload_id,blob_tenant_scope,content_sha256,content_bytes
                FROM managed_blob_multipart_transfers WHERE owner_kind=? AND owner_id=? AND disposition IS NULL
                ORDER BY source_sha256
                """)) {
            query.setString(1, HOLD_KIND);
            query.setString(2, id.toString());
            var pending = new ArrayList<PendingMultipart>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    pending.add(new PendingMultipart(rows.getString(1), new ManagedBlobStorage.MultipartHandle(
                            new BlobObjectId(rows.getString(4), rows.getString(5), rows.getLong(6)),
                            rows.getString(2), rows.getString(3))));
                }
            }
            return java.util.List.copyOf(pending);
        }
    }

    @Override
    public void join(StageImportAccess.Request request, byte[] canonicalResult, boolean succeeded,
            UserIdentity identity, ExecutionAnchor anchor) {
        byte[] result = boundedResult(canonicalResult);
        String resultSha256 = Sha256Digests.sha256Hex(result);
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, false);
            if (admission.closedDigest() != null) {
                if (!Sha256Digests.equalSha256(admission.closedDigest(), resultSha256)
                        || !Objects.equals(admission.closedSuccess(), succeeded)) throw denied();
                return null;
            }
            authority.requireJoined(connection, admission.state().manifest(), request.attempt(),
                    result, succeeded);
            if (succeeded) {
                if (request.attempt().cleanupOnly()
                        || pendingMultipart(connection, request.importId()).stream()
                                .anyMatch(value -> Sha256Digests.equalSha256(
                                        value.sourceSha256(), request.sourceSha256()))) {
                    throw denied();
                }
                try (var update = connection.prepareStatement("""
                        UPDATE stage_import_copy_receipts SET joined_result_sha256=?,joined_nonce_sha256=?
                        WHERE import_id=? AND source_sha256=? AND verified_nonce_sha256=?
                          AND joined_result_sha256 IS NULL
                        """)) {
                    update.setString(1, resultSha256);
                    update.setString(2, admission.nonceHash());
                    update.setObject(3, request.importId());
                    update.setString(4, request.sourceSha256());
                    update.setString(5, admission.nonceHash());
                    if (update.executeUpdate() != 1) throw denied();
                }
            }
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_copy_admissions SET closed_result_sha256=?,closed_succeeded=?,
                        closed_result_bytes=?,closed_kind='RESULT'
                    WHERE nonce_sha256=? AND closed_result_sha256 IS NULL
                    """)) {
                update.setString(1, resultSha256);
                update.setBoolean(2, succeeded);
                update.setBytes(3, result);
                update.setString(4, admission.nonceHash());
                if (update.executeUpdate() != 1) throw denied();
            }
            return null;
        });
    }

    @Override
    public java.util.List<StageImportAccess.Attempt> openAttempts(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockedState(connection, id, digest, identity, anchor);
            var result = new ArrayList<StageImportAccess.Attempt>();
            try (var query = connection.prepareStatement("""
                    SELECT attempt_json::text FROM stage_import_copy_admissions
                    WHERE import_id=? AND closed_result_sha256 IS NULL ORDER BY task_id
                    """)) {
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) result.add(decode(rows.getString(1), StageImportAccess.Attempt.class));
                }
            }
            return java.util.List.copyOf(result);
        });
    }

    @Override
    public void closePredecessor(UUID id, String digest, StageImportAccess.Attempt predecessor,
            byte[] canonicalDrain, UserIdentity identity, ExecutionAnchor anchor) {
        byte[] drain = boundedResult(canonicalDrain);
        transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            requireOpen(state);
            if (!anchor.executionId().equals(predecessor.executionId())
                    || anchor.fencingToken() < predecessor.fencingToken()
                    || anchor.fencingToken() == predecessor.fencingToken()
                    && (!anchor.ownerId().equals(predecessor.ownerId())
                        || !anchor.ownerIncarnation().equals(predecessor.ownerIncarnation()))) {
                throw denied();
            }
            String nonce;
            try (var query = connection.prepareStatement("""
                    SELECT nonce_sha256,attempt_json::text,closed_result_sha256 FROM stage_import_copy_admissions
                    WHERE import_id=? AND task_id=? FOR UPDATE
                    """)) {
                query.setObject(1, id);
                query.setString(2, predecessor.taskId());
                try (var rows = query.executeQuery()) {
                    if (!rows.next() || !decode(rows.getString(2), StageImportAccess.Attempt.class)
                            .equals(predecessor)) {
                        throw denied();
                    }
                    if (rows.getString(3) != null) {
                        if (!rows.getString(3).equals(Sha256Digests.sha256Hex(drain))) throw denied();
                        return null;
                    }
                    nonce = rows.getString(1);
                }
            }
            authority.requirePredecessorDrained(connection, state.manifest(), predecessor, drain);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_copy_admissions SET closed_result_sha256=?,closed_succeeded=FALSE,
                        closed_result_bytes=?,closed_kind='PREDECESSOR_SEAL'
                    WHERE nonce_sha256=? AND closed_result_sha256 IS NULL
                    """)) {
                update.setString(1, Sha256Digests.sha256Hex(drain));
                update.setBytes(2, drain);
                update.setString(3, nonce);
                if (update.executeUpdate() != 1) throw denied();
            }
            return null;
        });
    }

    private static byte[] boundedResult(byte[] result) {
        if (result == null || result.length == 0 || result.length > MAX_CONTROL_RESULT_BYTES) throw denied();
        return result.clone();
    }

    @Override
    public State bindWrite(UUID id, String digest, StageWriteIntent binding, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            requireOpen(state);
            if (state.writeBinding().isPresent()) {
                if (!state.writeBinding().orElseThrow().equals(binding)) throw denied();
                return state;
            }
            if (state.joinedSources().size() != state.manifest().sources().size()
                    || binding.expectedRows() != state.manifest().sources().size()
                    || !binding.destinationTableId().equals(state.manifest().destinationTableId())) throw denied();
            if (!pendingMultipart(connection, id).isEmpty()) throw denied();
            authority.requireBinding(connection, state, binding, identity);
            try (var insert = connection.prepareStatement("""
                    INSERT INTO stage_import_write_bindings(import_id,child_execution_id,binding_json)
                    VALUES(?,?,?::jsonb)
                    """)) {
                insert.setObject(1, id);
                insert.setString(2, binding.childExecutionId());
                insert.setString(3, encode(binding));
                insert.executeUpdate();
            }
            try (var hold = connection.prepareStatement("""
                    INSERT INTO query_evidence_retention(execution_id,owner_kind,owner_id) VALUES(?,?,?)
                    """)) {
                hold.setString(1, binding.childExecutionId());
                hold.setString(2, HOLD_KIND);
                hold.setString(3, id.toString());
                hold.executeUpdate();
            }
            return lockedState(connection, id, digest, identity, anchor);
        });
    }

    @Override
    public State publish(UUID id, String digest, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            if (state.published().isPresent()) {
                if (!state.published().orElseThrow().equals(publication)) throw denied();
                return state;
            }
            requireOpen(state);
            var binding = state.writeBinding().orElseThrow(JdbcStageImportStore::denied);
            if (!publication.tableId().equals(binding.destinationTableId())
                    || !Sha256Digests.equalSha256(publication.manifestSha256(), digest)
                    || publication.snapshotVersion() != Math.addExact(binding.baseVersion(), 1)) throw denied();
            lockTable(connection, state.manifest().tenantId(), publication.tableId());
            authority.requireCommitted(connection, state, publication, identity);
            retainRoots(connection, state, publication, binding);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_manifests
                    SET snapshot_version=?,commit_identity=?,snapshot_manifest_sha256=?
                    WHERE import_id=? AND snapshot_version IS NULL AND NOT aborted
                    """)) {
                update.setLong(1, publication.snapshotVersion());
                update.setString(2, publication.commitFingerprint());
                update.setString(3, publication.snapshotManifestSha256());
                update.setObject(4, id);
                if (update.executeUpdate() != 1) throw denied();
            }
            releaseEvidence(connection, id, binding);
            return lockedState(connection, id, digest, identity, anchor);
        });
    }

    private static void retainRoots(Connection connection, State state, SnapshotPublication publication,
            StageWriteIntent binding) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_snapshot_blob_roots
                    (import_id,tenant_id,table_id,snapshot_version,blob_tenant_scope,content_sha256,
                     content_bytes,backend_sha256)
                SELECT DISTINCT import_id,tenant_id,?,?,blob_tenant_scope,content_sha256,content_bytes,backend_sha256
                FROM stage_import_copy_receipts WHERE import_id=? AND joined_result_sha256 IS NOT NULL
                """)) {
            insert.setString(1, publication.tableId());
            insert.setLong(2, publication.snapshotVersion());
            insert.setObject(3, state.manifest().importId());
            if (insert.executeUpdate() <= 0) throw denied();
        }
        try (var inherited = connection.prepareStatement("""
                INSERT INTO stage_import_snapshot_blob_roots
                    (import_id,tenant_id,table_id,snapshot_version,blob_tenant_scope,content_sha256,
                     content_bytes,backend_sha256)
                SELECT DISTINCT ?,tenant_id,table_id,?,blob_tenant_scope,content_sha256,content_bytes,backend_sha256
                FROM stage_import_snapshot_blob_roots WHERE tenant_id=? AND table_id=? AND snapshot_version=?
                ON CONFLICT DO NOTHING
                """)) {
            inherited.setObject(1, state.manifest().importId());
            inherited.setLong(2, publication.snapshotVersion());
            inherited.setString(3, state.manifest().tenantId());
            inherited.setString(4, publication.tableId());
            inherited.setLong(5, binding.baseVersion());
            inherited.executeUpdate();
        }
    }

    @Override
    public State abort(UUID id, String digest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            if (state.aborted()) return state;
            requireOpen(state);
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM stage_import_copy_admissions WHERE import_id=? AND closed_result_sha256 IS NULL
                    """)) {
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    if (rows.next()) throw new IllegalStateException("Stage attempt drain is not proved");
                }
            }
            if (!pendingMultipart(connection, id).isEmpty()) {
                throw new IllegalStateException("Stage managed multipart transfer remains unresolved");
            }
            authority.requireAborted(connection, state, identity);
            try (var update = connection.prepareStatement("""
                    UPDATE stage_import_manifests SET aborted=TRUE,abort_code=?
                    WHERE import_id=? AND snapshot_version IS NULL
                    """)) {
                update.setString(1, abortCode(connection, state));
                update.setObject(2, id);
                if (update.executeUpdate() != 1) throw denied();
            }
            if (state.writeBinding().isPresent()) releaseEvidence(connection, id, state.writeBinding().orElseThrow());
            return lockedState(connection, id, digest, identity, anchor);
        });
    }

    /** Retains only the exact terminal child error code before its journal hold is released. */
    private static String abortCode(Connection connection, State state) throws SQLException {
        if (state.writeBinding().isEmpty()) return null;
        try (var query = connection.prepareStatement("""
                SELECT state,terminal_outcome #>> '{error,errorCode}'
                FROM query_state_journal WHERE query_id=? ORDER BY id DESC LIMIT 1 FOR SHARE
                """)) {
            query.setString(1, state.writeBinding().orElseThrow().childExecutionId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !"FAILED".equals(rows.getString(1))) return null;
                String actual = rows.getString(2);
                return actual != null && actual.matches("[A-Za-z0-9_.-]{1,128}")
                        ? actual : "STAGE_CHILD_WRITE_FAILED";
            }
        }
    }

    private static void releaseEvidence(Connection connection, UUID id, StageWriteIntent binding) throws SQLException {
        try (var delete = connection.prepareStatement("""
                DELETE FROM query_evidence_retention WHERE execution_id=? AND owner_kind=? AND owner_id=?
                """)) {
            delete.setString(1, binding.childExecutionId());
            delete.setString(2, HOLD_KIND);
            delete.setString(3, id.toString());
            if (delete.executeUpdate() != 1) throw new IllegalStateException("Stage write evidence hold was lost");
        }
    }

    private State lockedState(Connection connection, UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) throws SQLException {
        StageImportManifest manifest;
        Optional<SnapshotPublication> publication;
        boolean aborted;
        try (var query = connection.prepareStatement("""
                SELECT manifest_json::text,manifest_sha256,snapshot_version,commit_identity,
                       snapshot_manifest_sha256,aborted
                FROM stage_import_manifests WHERE import_id=? FOR UPDATE
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Sha256Digests.equalSha256(digest, rows.getString(2))) throw denied();
                manifest = decode(rows.getString(1), StageImportManifest.class);
                if (!Sha256Digests.equalSha256(digest, manifest.sha256())) throw denied();
                var version = rows.getObject(3, Long.class);
                publication = version == null ? Optional.empty() : Optional.of(new SnapshotPublication(
                        manifest.destinationTableId(), version, rows.getString(4), digest, rows.getString(5)));
                aborted = rows.getBoolean(6);
            }
        }
        requireIdentity(connection, manifest, identity, anchor);
        var prepared = new ArrayList<StageImportManifest.CopyReceipt>();
        var verified = new ArrayList<StageImportManifest.VerifiedCopy>();
        var joined = new HashSet<String>();
        try (var query = connection.prepareStatement("""
                SELECT source_sha256,blob_tenant_scope,content_sha256,content_bytes,mime_type,backend_sha256,
                       governed_file_uri,joined_result_sha256
                FROM stage_import_copy_receipts WHERE import_id=? ORDER BY source_sha256
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var receipt = new StageImportManifest.CopyReceipt(rows.getString(1),
                            new BlobObjectId(rows.getString(2), rows.getString(3), rows.getLong(4)),
                            rows.getString(6), rows.getString(5));
                    manifest.requireReceipt(receipt);
                    prepared.add(receipt);
                    if (rows.getString(7) != null) {
                        verified.add(new StageImportManifest.VerifiedCopy(receipt, rows.getString(7)));
                    }
                    if (rows.getString(8) != null) joined.add(receipt.sourceSha256());
                }
            }
        }
        Optional<StageWriteIntent> binding;
        try (var query = connection.prepareStatement("""
                SELECT binding_json::text FROM stage_import_write_bindings WHERE import_id=?
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                binding = rows.next() ? Optional.of(decode(rows.getString(1), StageWriteIntent.class))
                        : Optional.empty();
            }
        }
        return new State(manifest, prepared, verified, joined, binding, publication, aborted);
    }

    private record Admission(String nonceHash, State state, boolean redeemed, String closedDigest,
                             Boolean closedSuccess) {}

    private Admission admission(Connection connection, StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor, boolean requireLive) throws SQLException {
        var state = lockedState(connection, request.importId(), request.manifestSha256(), identity, anchor);
        if (requireLive) requireOpen(state);
        state.manifest().requireSource(request.sourceSha256());
        requireAttempt(connection, state.manifest(), request.attempt(), anchor, requireLive);
        String hash;
        try {
            hash = Sha256Digests.sha256Hex(Base64.getUrlDecoder().decode(request.ticket().bearer()));
        } catch (IllegalArgumentException malformed) {
            throw denied();
        }
        try (var query = connection.prepareStatement("""
                SELECT attempt_json::text,redeemed,closed_result_sha256,closed_succeeded
                FROM stage_import_copy_admissions
                WHERE nonce_sha256=? AND import_id=? AND source_sha256=? AND manifest_sha256=? FOR UPDATE
                """)) {
            query.setString(1, hash);
            query.setObject(2, request.importId());
            query.setString(3, request.sourceSha256());
            query.setString(4, request.manifestSha256());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !decode(rows.getString(1), StageImportAccess.Attempt.class)
                        .equals(request.attempt()) || requireLive && rows.getString(3) != null) throw denied();
                return new Admission(hash, state, rows.getBoolean(2), rows.getString(3),
                        rows.getObject(4, Boolean.class));
            }
        }
    }

    private void requireIdentity(Connection connection, StageImportManifest manifest, UserIdentity identity,
            ExecutionAnchor anchor) throws SQLException {
        if (identity == null || !manifest.principal().equals(identity.principal())
                || !manifest.executionId().equals(anchor.executionId())) throw denied();
        authority.requireCurrent(connection, manifest, identity);
    }

    private void requireAttempt(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
            ExecutionAnchor anchor, boolean requireLive) throws SQLException {
        if (!attempt.executionId().equals(manifest.executionId())
                || !attempt.ownerId().equals(anchor.ownerId())
                || !attempt.ownerIncarnation().equals(anchor.ownerIncarnation())
                || attempt.fencingToken() != anchor.fencingToken()) throw denied();
        if (requireLive) {
            try (var query = connection.prepareStatement("SELECT extract(epoch FROM clock_timestamp())*1000");
                 var rows = query.executeQuery()) {
                rows.next();
                if (rows.getLong(1) >= attempt.deadlineEpochMs()) throw denied();
            }
            authority.requireAttempt(connection, manifest, attempt);
        }
    }

    private static void requireRedeemed(Admission admission, String source, StageImportAccess.Request request) {
        if (!admission.redeemed() || !Sha256Digests.equalSha256(source, request.sourceSha256())) throw denied();
    }

    private static Optional<StageImportManifest.CopyReceipt> prepared(State state, String source) {
        return state.prepared().stream()
                .filter(receipt -> Sha256Digests.equalSha256(receipt.sourceSha256(), source)).findFirst();
    }

    private static void requireOpen(State state) {
        if (state.aborted() || state.published().isPresent()) throw denied();
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stage import exact source, ownership or authority is not established");
    }

    static void lockTable(Connection connection, String tenantId, String tableId) throws SQLException {
        try (var lock = connection.prepareStatement("""
                SELECT pg_advisory_xact_lock(207578819,hashtext(json_build_array(?::text,?::text)::text))
                """)) {
            lock.setString(1, tenantId);
            lock.setString(2, tableId);
            lock.execute();
        }
    }

    private static String encode(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Stage evidence encoding failed", failure);
        }
    }

    private static <T> T decode(String value, Class<T> type) {
        try {
            return JSON.readValue(value, type);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Stage evidence decoding failed", failure);
        }
    }

    @FunctionalInterface
    private interface Work<T> { T run(Connection connection) throws SQLException; }

    private <T> T transaction(ExecutionAnchor anchor, Work<T> work) {
        Objects.requireNonNull(anchor);
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                executions.requireCurrent(connection, anchor.executionId(), anchor.ownerId(),
                        anchor.ownerIncarnation(), anchor.fencingToken());
                T result = work.run(connection);
                executions.requireCurrent(connection, anchor.executionId(), anchor.ownerId(),
                        anchor.ownerIncarnation(), anchor.fencingToken());
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new FileStorageException("Stage import transaction failed", failure);
        }
    }
}
