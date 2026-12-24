package org.pangrova.persistence.file.postgresql.importing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.blob.enums.ManagedMultipartDisposition;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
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
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Fenced Stage-only preparation, independent of relational COPY execution. */
public final class JdbcStageImportStore implements StageImportStore {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    static final String HOLD_KIND = "STAGE_IMPORT";
    private final JdbcConnectionSource connections;
    private final ExecutionTransactionFence executions;
    private final StageImportTransactionAuthority authority;
    private final Optional<ObjectLocation> exactDestination;
    private final SecureRandom random = new SecureRandom();

    public JdbcStageImportStore(DataSource source, ExecutionTransactionFence executions,
            StageImportTransactionAuthority authority) {
        this(source, executions, authority, Optional.empty());
    }

    /** Explicit private producer assembly; the ordinary Stage runtime never selects this constructor. */
    public JdbcStageImportStore(DataSource source, ExecutionTransactionFence executions,
            StageImportTransactionAuthority authority, ObjectLocation exactDestination) {
        this(source, executions, authority, Optional.of(exactDestination));
        if (exactDestination.baseKey().isEmpty() || !exactDestination.profile().credentials().isEmpty()) {
            throw new IllegalArgumentException("Stage publication requires a dedicated credential-free managed root");
        }
        exactDestination.exactTarget("publication/validation", 0);
    }

    private JdbcStageImportStore(DataSource source, ExecutionTransactionFence executions,
            StageImportTransactionAuthority authority, Optional<ObjectLocation> exactDestination) {
        this.connections = Objects.requireNonNull(source)::getConnection;
        this.executions = Objects.requireNonNull(executions);
        this.authority = Objects.requireNonNull(authority);
        this.exactDestination = Objects.requireNonNull(exactDestination);
    }

    @Override
    public State seal(StageImportManifest manifest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            requireIdentity(connection, manifest, identity, anchor);
            boolean inserted;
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
                inserted = insert.executeUpdate() == 1;
            }
            if (inserted) {
                JdbcStageImportSourceRoster.insert(connection, manifest);
            }
            var sealed = lockedState(connection, manifest.importId(), manifest.sha256(), identity, anchor);
            if (!inserted) {
                JdbcStageImportSourceRoster.requireUnchanged(connection, sealed.manifest());
            }
            return sealed;
        });
    }

    @Override
    public State read(UUID id, String digest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> lockedState(connection, id, digest, identity, anchor));
    }

    /** Resolve one logical source only under a terminal original job. This never grants provider access. */
    public UUID requireDisplacedCandidate(StageImportManifest manifest, String sourceSha256, UserIdentity actor,
            ExecutionAnchor owner) {
        if (exactDestination.isEmpty() || manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED) {
            throw denied();
        }
        manifest.requireSource(sourceSha256);
        return transaction(owner, connection -> {
            requireIdentity(connection, manifest, actor, owner);
            // A sealed JOIN is immutable. Reject ambiguous sources even when only one attempt appears disposable.
            try (var statement = connection.prepareStatement("""
                    SELECT w.candidate_publication_id, w.selected_publication_id
                    FROM stage_import_jobs j
                    JOIN stage_import_exact_publication_reservations r USING(import_id,tenant_id)
                    JOIN stage_import_exact_joined_selections w ON w.candidate_publication_id=r.publication_id
                    WHERE j.tenant_id=? AND j.principal=? AND j.import_id=? AND j.terminal='PUBLISHED'
                      AND j.manifest_sha256=? AND r.source_sha256=?
                    LIMIT 2 FOR SHARE OF j
                    """)) {
                statement.setString(1, manifest.tenantId());
                statement.setString(2, actor.principal());
                statement.setObject(3, manifest.importId());
                statement.setString(4, manifest.sha256());
                statement.setString(5, sourceSha256);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) throw denied();
                    var candidate = rows.getObject(1, UUID.class);
                    if (candidate.equals(rows.getObject(2, UUID.class)) || rows.next()) throw denied();
                    return candidate;
                }
            }
        });
    }

    @Override
    public Optional<DisplacedVersion> inspectDisplacedVersion(UUID importId, String manifestSha256, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner) {
        return displacedVersion(importId, manifestSha256, candidate, actor, owner, Optional.empty());
    }

    @Override
    public boolean reserveDisplacedVersion(UUID importId, String manifestSha256, DisplacedVersion original,
            UserIdentity actor, ExecutionAnchor owner) {
        return displacedVersion(importId, manifestSha256, original.candidate(), actor, owner, Optional.of(original))
                .isPresent();
    }

    private Optional<DisplacedVersion> displacedVersion(UUID importId, String manifestSha256, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner, Optional<DisplacedVersion> reserve) {
        Objects.requireNonNull(candidate);
        if (exactDestination.isEmpty()) return Optional.empty();
        return transaction(owner, connection -> {
            // Use the same parent/manifest order as cancel or settle, then exact physical custody.
            lockPublicJob(connection, importId);
            StageImportManifest manifest;
            try (var select = connection.prepareStatement("""
                    SELECT manifest_json::text,manifest_sha256
                    FROM stage_import_manifests WHERE import_id=? FOR UPDATE
                    """)) {
                select.setObject(1, importId);
                try (var rows = select.executeQuery()) {
                    if (!rows.next() || !Sha256Digests.equalSha256(manifestSha256, rows.getString(2))) throw denied();
                    manifest = decode(rows.getString(1), StageImportManifest.class);
                }
            }
            if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                    || !Sha256Digests.equalSha256(manifestSha256, manifest.sha256())) throw denied();
            requireIdentity(connection, manifest, actor, owner);
            var destination = exactDestination.orElseThrow();
            var found = JdbcStageDisplacedObjectEvidence.find(connection, manifest.tenantId(), importId, candidate);
            if (found.isEmpty()) return Optional.empty();
            var evidence = found.orElseThrow();
            String exactPath = destination.requireRevisionPath(destination.profile().type(), evidence.revision());
            String tenantScope = Sha256Digests.sha256Hex(manifest.tenantId());
            if (!exactPath.equals(StageExactPublication.publicationPath(candidate, tenantScope))) throw denied();
            if (reserve.isPresent() && (!reserve.orElseThrow().equals(evidence)
                    || !JdbcStageDisplacedObjectEvidence.reserve(connection, evidence,
                            destination.profile().bucket()))) {
                return Optional.empty();
            }
            return found;
        });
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
                        || state.manifest().publicationMode() == StagePublicationMode.EXACT_VERSIONED
                            && exactSourceAlreadyJoined(connection, state.manifest(), sourceSha256)
                        || attempt.cleanupOnly() && JdbcStageMultipartEvidence.pending(connection, id).stream()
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

    /** Existing lockedState already validates every successful exact admission's original V214 witness. */
    private static boolean exactSourceAlreadyJoined(Connection connection, StageImportManifest manifest,
            String sourceSha256) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_copy_admissions
                WHERE import_id=? AND execution_id=? AND manifest_sha256=? AND source_sha256=? AND closed_succeeded
                LIMIT 1
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, manifest.executionId());
            query.setString(3, manifest.sha256());
            query.setString(4, sourceSha256);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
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
        requirePublicationMode(request, StagePublicationMode.GOVERNED_CONTENT);
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, receipt.sourceSha256(), request);
            if (request.attempt().cleanupOnly()) throw denied();
            var manifest = admission.state().manifest();
            manifest.requireReceipt(receipt);
            var existing = JdbcStageCopyEvidence.prepared(admission.state(), request.sourceSha256());
            if (existing.isPresent()) {
                if (!existing.orElseThrow().equals(receipt) || JdbcStageExactPublicationRows.exactCohort(
                        connection, request.importId(), request.sourceSha256())) {
                    throw denied();
                }
                return receipt;
            }
            JdbcStageCopyEvidence.insertPrepared(connection, manifest, receipt, admission.nonceHash(), false);
            return receipt;
        });
    }

    /** Private exact publication port bound to the existing Stage request, never a public source/reference route. */
    @org.pangrova.common.api.annotation.Internal
    public StageExactPublication.Authority exactPublication(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return new JdbcStageExactPublication(exactDestination.orElseThrow(JdbcStageImportStore::denied),
                request, exactTransactions(request, identity, anchor));
    }

    @Override
    public StageExactPublication.ActiveReceiver activeExactSingle(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return new JdbcStageExactPublication(exactDestination.orElseThrow(JdbcStageImportStore::denied),
                request, exactTransactions(request, identity, anchor));
    }

    /** Private large-object extension of the same Stage prepared and live nonce authority. */
    @org.pangrova.common.api.annotation.Internal
    public StageExactMultipartPublication.Authority exactMultipartPublication(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return new JdbcStageExactMultipartPublication(exactDestination.orElseThrow(JdbcStageImportStore::denied),
                request, exactTransactions(request, identity, anchor), false);
    }

    @Override
    public StageExactMultipartPublication.ActiveReceiver activeExactMultipart(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return new JdbcStageExactMultipartPublication(exactDestination.orElseThrow(JdbcStageImportStore::denied),
                request, exactTransactions(request, identity, anchor), true);
    }

    private JdbcStageExactPublication.Transactions exactTransactions(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(identity);
        Objects.requireNonNull(anchor);
        return new JdbcStageExactPublication.Transactions() {
            @Override public <T> T run(JdbcStageExactPublication.Work<T> work) {
                return transaction(anchor, connection -> {
                    var admitted = admission(connection, request, identity, anchor, true);
                    requireRedeemed(admitted, request.sourceSha256(), request);
                    return work.run(connection, admitted.state(), admitted.nonceHash());
                });
            }
            @Override public Optional<StageImportAccess.OriginalIssuance> originalIssuance(Connection connection,
                    State state) throws SQLException {
                return authority.originalIssuance(connection, state.manifest(), request.attempt());
            }
            @Override public void retain(JdbcStageOriginalReceipts.Custody custody,
                    JdbcStageOriginalReceipts.Observation observation) {
                JdbcStageOriginalReceipts.retain(connections, custody, observation);
            }
        };
    }

    @Override
    public StageImportManifest.VerifiedCopy verify(StageImportAccess.Request request,
            StageImportManifest.VerifiedCopy receipt, UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.GOVERNED_CONTENT);
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, receipt.receipt().sourceSha256(), request);
            if (request.attempt().cleanupOnly() || JdbcStageExactPublicationRows.exactCohort(
                    connection, request.importId(), request.sourceSha256())
                    || JdbcStageMultipartEvidence.pending(connection, request.importId()).stream()
                    .anyMatch(value -> Sha256Digests.equalSha256(
                                        value.sourceSha256(), request.sourceSha256()))) {
                throw denied();
            }
            if (!JdbcStageCopyEvidence.prepared(admission.state(), request.sourceSha256())
                    .filter(receipt.receipt()::equals).isPresent()) {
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
        requirePublicationMode(request, StagePublicationMode.GOVERNED_CONTENT);
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, request.sourceSha256(), request);
            if (request.attempt().cleanupOnly() || JdbcStageExactPublicationRows.exactCohort(
                    connection, request.importId(), request.sourceSha256())) {
                throw denied();
            }
            JdbcStageMultipartEvidence.requireObject(admission.state(), request.sourceSha256(), handle);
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
                    var row = JdbcStageMultipartEvidence.requireRow(connection, request, handle);
                    if (!row.originNonce().equals(admission.nonceHash()) || row.disposition() != null) throw denied();
                }
            }
            return null;
        });
    }

    @Override
    public void resolveMultipart(StageImportAccess.Request request, ManagedBlobStorage.MultipartResolution resolution,
            UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.GOVERNED_CONTENT);
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, true);
            requireRedeemed(admission, request.sourceSha256(), request);
            var handle = resolution.handle();
            JdbcStageMultipartEvidence.requireObject(admission.state(), request.sourceSha256(), handle);
            var row = JdbcStageMultipartEvidence.requireRow(connection, request, handle);
            if (row.disposition() != null) {
                if (!row.disposition().equals(resolution.disposition().name())
                        || !Objects.equals(row.authoredVersion(), resolution.authoredVersion())
                        || !request.attempt().taskId().equals(row.resolvedTask())) throw denied();
                return null;
            }
            if (!row.originNonce().equals(admission.nonceHash())) {
                // A replacement Worker cannot continue a predecessor's multipart upload or claim its version.
                // It may only establish exact abort after the predecessor's physical owner actually drained.
                if (resolution.disposition() != ManagedMultipartDisposition.ABORTED) throw denied();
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

    @Override
    public java.util.List<PendingMultipart> pendingMultipart(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockedState(connection, id, digest, identity, anchor);
            return JdbcStageMultipartEvidence.pending(connection, id);
        });
    }

    @Override
    public void join(StageImportAccess.Request request, byte[] canonicalResult, boolean succeeded,
            UserIdentity identity, ExecutionAnchor anchor) {
        byte[] result = JdbcStageCopyEvidence.boundedResult(canonicalResult);
        String resultSha256 = Sha256Digests.sha256Hex(result);
        transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, false);
            if (admission.closedDigest() != null) {
                if (!Sha256Digests.equalSha256(admission.closedDigest(), resultSha256)
                        || !Objects.equals(admission.closedSuccess(), succeeded)) throw denied();
                return null;
            }
            var exact = authority.requireJoined(connection, admission.state().manifest(), request.attempt(),
                    request.sourceSha256(), result, succeeded);
            if (!succeeded && exact.isPresent()) throw denied();
            if (succeeded && request.attempt().publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
                joinExact(connection, request, admission, exact.orElseThrow(JdbcStageImportStore::denied),
                        resultSha256);
            } else if (succeeded) {
                if (exact.isPresent()) throw denied();
                if (request.attempt().cleanupOnly()
                        || JdbcStageMultipartEvidence.pending(connection, request.importId()).stream()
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
    public Optional<StageExactPublication.Selection> exactSelection(StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return transaction(anchor, connection -> {
            var admission = admission(connection, request, identity, anchor, false);
            requireRedeemed(admission, request.sourceSha256(), request);
            return currentExactSelection(connection, request, admission).map(
                    JdbcStageExactPublicationRows.JoinedCandidate::selected);
        });
    }

    @Override
    public ManagedFileRevision requireJoinedExactFile(StageImportAccess.Request request, UserIdentity identity,
            ExecutionAnchor anchor) {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        return transaction(anchor, connection -> {
            // This read-only resolver needs one immutable source's evidence, not the entire job ledger.
            var state = lockedState(connection, request.importId(), request.manifestSha256(), identity, anchor,
                    request.sourceSha256(), true);
            var admission = admission(connection, request, state, anchor, false);
            requireOpen(admission.state());
            if (!Boolean.TRUE.equals(admission.closedSuccess()) || admission.closedDigest() == null) throw denied();
            var candidate = currentExactSelection(connection, request, admission)
                    .orElseThrow(JdbcStageImportStore::denied);
            JdbcStageExactPublicationRows.requireJoined(connection, admission.nonceHash(), candidate,
                    admission.closedDigest());
            var prepared = JdbcStageCopyEvidence.prepared(admission.state(), request.sourceSha256())
                    .orElseThrow(JdbcStageImportStore::denied);
            var selected = candidate.selected();
            return new ManagedFileRevision(selected.publicationId(), selected.object(), prepared.mimeType(),
                    selected.revision());
        });
    }

    @Override
    public java.util.List<StageImportManifest.JoinedExactCopy> observeJoinedExactFiles(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> joinedExactFiles(connection,
                lockedState(connection, id, digest, identity, anchor, null, true), false));
    }

    @Override
    public java.util.List<StageImportManifest.JoinedExactCopy> requireJoinedExactFiles(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            return joinedExactFiles(connection, state, true);
        });
    }

    private java.util.List<StageImportManifest.JoinedExactCopy> joinedExactFiles(Connection connection, State state,
            boolean complete) throws SQLException {
        requireOpen(state);
        requireManifestMode(state, StagePublicationMode.EXACT_VERSIONED);
        var location = exactDestination.orElseThrow(JdbcStageImportStore::denied);
        var copies = JdbcStageExactPublicationRows.joinedFiles(connection, state, complete);
        for (var copy : copies) {
            location.requireRevisionPath(location.profile().type(), copy.revision().revision());
        }
        return copies;
    }

    @Override
    public FrozenExactIntent freezeExactIntent(UUID id, String digest, FrozenExactIntent intent,
            UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(intent);
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            return JdbcStageExactIntent.freeze(connection, state, joinedExactFiles(connection, state, true),
                    intent, identity, authority);
        });
    }

    @Override
    public Optional<FrozenExactIntent> observeFrozenExactIntent(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED) throw denied();
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM stage_import_write_bindings WHERE import_id=?
                    """)) {
                query.setObject(1, manifest.importId());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) {
                        requireIdentity(connection, manifest, identity, anchor);
                        return Optional.empty();
                    }
                }
            }
            var state = lockedState(connection, manifest.importId(), manifest.sha256(), identity, anchor, null, true);
            return Optional.of(JdbcStageExactIntent.requireFrozen(connection, state,
                    joinedExactFiles(connection, state, true), identity, authority));
        });
    }

    @Override
    public FrozenExactIntent requireFrozenExactIntent(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            return JdbcStageExactIntent.requireFrozen(connection, state, joinedExactFiles(connection, state, true),
                    identity, authority);
        });
    }

    @Override
    public FrozenExactIntent requireCurrentFrozenWrite(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return requireFrozenWrite(id, digest, identity, anchor, false);
    }

    @Override
    public FrozenNativeClaim claimFrozenNativeWrite(UUID id, String digest, FrozenNativeClaim claim,
            UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(claim);
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            var existing = JdbcStageExactIntent.readClaim(connection, state.manifest());
            if (existing.isPresent()) {
                if (!existing.orElseThrow().equals(claim)) throw denied();
                JdbcStageExactIntent.requireUncancelledJob(connection, state.manifest(), true);
                return claim;
            }
            JdbcStageExactIntent.requireUncancelledJob(connection, state.manifest(), false);
            var actual = observeFrozenRead(connection, state.manifest(), frozen.write(), joined);
            if (!(actual instanceof FrozenReadObservation.Joined read)
                    || !read.issued().equals(claim.readIssuanceId())
                    || !Sha256Digests.equalSha256(frozen.write().rowManifestSha256(), claim.rowManifestSha256())
                    || !frozen.write().childExecutionId().equals(claim.childExecutionId())) {
                throw denied();
            }
            authority.requireCurrentFrozenWriteBase(connection, state.manifest(), frozen.write(), identity);
            JdbcStageExactIntent.insertClaim(connection, state.manifest(), claim);
            try (var hold = connection.prepareStatement("""
                    INSERT INTO query_evidence_retention(execution_id,owner_kind,owner_id) VALUES(?,?,?)
                    """)) {
                hold.setString(1, claim.childExecutionId());
                hold.setString(2, HOLD_KIND);
                hold.setString(3, id.toString());
                if (hold.executeUpdate() != 1) throw denied();
            }
            return claim;
        });
    }

    @Override
    public Optional<FrozenNativeClaim> observeFrozenNativeClaim(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            requireManifestMode(state, StagePublicationMode.EXACT_VERSIONED);
            return JdbcStageExactIntent.readClaim(connection, state.manifest());
        });
    }

    @Override
    public FrozenExactIntent requireStartedFrozenWrite(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return requireFrozenWrite(id, digest, identity, anchor, true);
    }

    private FrozenExactIntent requireFrozenWrite(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor, boolean started) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            JdbcStageExactIntent.requireUncancelledJob(connection, state.manifest(), started);
            if (started && JdbcStageExactIntent.readClaim(connection, state.manifest()).isEmpty()) throw denied();
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            if (started && !(observeFrozenRead(connection, state.manifest(), frozen.write(), joined)
                    instanceof FrozenReadObservation.Joined)) {
                throw denied();
            }
            authority.requireCurrentFrozenWriteBase(connection, state.manifest(), frozen.write(), identity);
            return frozen;
        });
    }

    @Override
    public Optional<StageImportTerminal> observeFrozenWriteTerminal(StageImportManifest manifest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED) throw denied();
            lockPublicJob(connection, manifest.importId());
            requireIdentity(connection, manifest, identity, anchor);
            try (var query = connection.prepareStatement("""
                    SELECT snapshot_version,commit_identity,snapshot_manifest_sha256,aborted
                    FROM stage_import_manifests WHERE import_id=? AND manifest_sha256=? FOR UPDATE
                    """)) {
                query.setObject(1, manifest.importId());
                query.setString(2, manifest.sha256());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) {
                        requireDiscoveryAwaitingSeal(connection, manifest);
                        return Optional.empty();
                    }
                    var version = rows.getObject(1, Long.class);
                    if (rows.getBoolean(4)) {
                        if (version != null) throw denied();
                        return Optional.of(StageImportTerminal.ABORTED);
                    }
                    if (version == null) return Optional.empty();
                    var publication = new SnapshotPublication(manifest.destinationTableId(), version,
                            rows.getString(2), manifest.sha256(), rows.getString(3));
                    var state = lockedState(connection, manifest.importId(), manifest.sha256(), identity, anchor,
                            null, true);
                    JdbcStageExactIntent.requireObservedNativeWrite(connection, state.writeBinding().orElseThrow(),
                            publication);
                    return Optional.of(StageImportTerminal.PUBLISHED);
                }
            }
        });
    }

    /**
     * Recovery probes for a terminal decision before the first private seal. Discovery only recorded the
     * public job digest. Under the original job lock, distinguish that boundary from a missing or replaced
     * private manifest after child handoff. This observation grants no preparation or submission rights.
     */
    private static void requireDiscoveryAwaitingSeal(Connection connection, StageImportManifest manifest)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_jobs j
                WHERE j.import_id=? AND j.tenant_id=? AND j.principal=? AND j.execution_id=?
                    AND j.manifest_sha256=? AND j.submission_json->>'publicationMode'='EXACT_VERSIONED'
                    AND NOT j.child_submission_started AND j.terminal IS NULL
                    AND NOT EXISTS (SELECT 1 FROM stage_import_manifests m WHERE m.import_id=j.import_id)
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, manifest.tenantId());
            query.setString(3, manifest.principal());
            query.setString(4, manifest.executionId());
            query.setString(5, manifest.sha256());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
            }
        }
    }

    @Override
    public Optional<SnapshotPublication> observeCommittedFrozenWrite(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            if (state.published().isPresent()) {
                JdbcStageExactIntent.requireObservedNativeWrite(connection, state.writeBinding().orElseThrow(),
                        state.published().orElseThrow());
                return state.published();
            }
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            if (!JdbcStageExactIntent.childStarted(connection, state.manifest())) return Optional.empty();
            if (JdbcStageExactIntent.readClaim(connection, state.manifest()).isEmpty()) throw denied();
            if (!(observeFrozenRead(connection, state.manifest(), frozen.write(), joined)
                    instanceof FrozenReadObservation.Joined)) {
                throw denied();
            }
            var publication = authority.observeCommittedFrozenWrite(connection, state.manifest(), frozen,
                    joined, identity);
            if (publication.isPresent()) {
                JdbcStageExactIntent.requireObservedNativeWrite(connection, frozen.write(), publication.orElseThrow());
            }
            return publication;
        });
    }

    @Override
    public FrozenStageFile requireFrozenExactFile(UUID id, String digest, String sourceSha256,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            state.manifest().requireSource(sourceSha256);
            var joined = joinedExactFiles(connection, state, true);
            JdbcStageExactIntent.requireUncancelledJob(connection, state);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            return JdbcStageExactIntent.selectFrozenFile(state.manifest(), frozen, joined, sourceSha256);
        });
    }

    @Override
    public boolean frozenReadMayRelease(UUID id, String digest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            if (JdbcStageExactIntent.readClaim(connection, state.manifest()).isPresent()) return false;
            return !(observeFrozenRead(connection, state.manifest(), frozen.write(), joined)
                    instanceof FrozenReadObservation.Pending);
        });
    }

    @Override
    public FrozenReadObservation observeFrozenRead(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            return observeFrozenRead(connection, state.manifest(), frozen.write(), joined);
        });
    }

    private static FrozenReadObservation observeFrozenRead(Connection connection, StageImportManifest manifest,
            StageWriteIntent binding, List<StageImportManifest.JoinedExactCopy> joined) throws SQLException {
        var issued = StageImportAccess.FrozenReadIdentity.issue(manifest.importId(), manifest.sha256(),
                binding.rowManifestSha256());
        String task = StageImportAccess.FrozenReadIdentity.task(issued);
        long expectedBytes = joined.stream().mapToLong(copy -> copy.revision().object().size())
                .reduce(0L, Math::addExact);
        try (var query = connection.prepareStatement("""
                SELECT original.query_id,original.task_id,original.state,original.worker_id,
                    EXISTS (
                        SELECT 1 FROM task_state_journal terminal
                        WHERE terminal.event_id=? AND terminal.query_id=original.query_id
                            AND terminal.task_id=original.task_id AND terminal.worker_id=original.worker_id
                            AND terminal.coordinator_id=original.coordinator_id
                            AND terminal.owner_incarnation=original.owner_incarnation
                            AND terminal.owner_fencing_token=original.owner_fencing_token
                            AND terminal.state='FINISHED' AND terminal.frozen_stage_read_bytes=?
                    ) AS joined, (
                        SELECT terminal.event_id FROM task_state_journal terminal
                        WHERE terminal.event_id IN (?,?) AND terminal.query_id=original.query_id
                            AND terminal.task_id=original.task_id AND terminal.worker_id=original.worker_id
                            AND terminal.coordinator_id=original.coordinator_id
                            AND terminal.owner_incarnation=original.owner_incarnation
                            AND terminal.owner_fencing_token=original.owner_fencing_token
                            AND terminal.state='CANCELLED' AND terminal.report_sequence=2
                            AND terminal.frozen_stage_read_bytes IS NULL
                    ) AS stopped
                FROM task_state_journal original WHERE original.event_id=?
                """)) {
            query.setObject(1, StageImportAccess.FrozenReadIdentity.result(issued));
            query.setLong(2, expectedBytes);
            UUID beforeStorage = StageImportAccess.FrozenReadIdentity.stoppedBeforeStorage(issued);
            UUID afterStorage = StageImportAccess.FrozenReadIdentity.stoppedAfterStorageJoined(issued);
            query.setObject(3, beforeStorage);
            query.setObject(4, afterStorage);
            query.setObject(5, issued);
            try (var found = query.executeQuery()) {
                if (!found.next()) return new FrozenReadObservation.Absent();
                if (!manifest.executionId().equals(found.getString("query_id"))
                        || !task.equals(found.getString("task_id"))
                        || !"SCHEDULED".equals(found.getString("state"))) {
                    throw denied();
                }
                String workerId = found.getString("worker_id");
                if (workerId == null || workerId.isBlank()) throw denied();
                var stopped = found.getObject("stopped", UUID.class);
                if (stopped != null) {
                    if (found.getBoolean("joined")) throw denied();
                    return beforeStorage.equals(stopped)
                            ? new FrozenReadObservation.StoppedBeforeStorage(issued, workerId)
                            : new FrozenReadObservation.StoppedAfterStorageJoined(issued, workerId);
                }
                return found.getBoolean("joined")
                        ? new FrozenReadObservation.Joined(issued, workerId, expectedBytes,
                                binding.rowManifestSha256())
                        : new FrozenReadObservation.Pending(issued, workerId);
            }
        }
    }

    @Override
    public List<FrozenStageFile> requireFrozenExactRoster(UUID id, String digest, UserIdentity identity,
            ExecutionAnchor anchor) {
        return requireRoster(id, digest, null, false, identity, anchor);
    }

    @Override
    public List<FrozenStageFile> requireIssuedFrozenExactRoster(UUID id, String digest,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor) {
        return requireRoster(id, digest, Objects.requireNonNull(issue), false, identity, anchor);
    }

    @Override
    public List<FrozenStageFile> claimIssuedFrozenExactRoster(UUID id, String digest,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor) {
        return requireRoster(id, digest, Objects.requireNonNull(issue), true, identity, anchor);
    }

    private List<FrozenStageFile> requireRoster(UUID id, String digest, StageImportAccess.FrozenReadIssue issue,
            boolean claim, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            JdbcStageExactIntent.requireUncancelledJob(connection, state);
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            if (claim) {
                authority.claimFrozenReadIssuance(connection, state.manifest(), frozen, issue, anchor);
            } else if (issue != null) {
                authority.requireFrozenReadIssuance(connection, state.manifest(), frozen, issue, anchor);
            }
            return JdbcStageExactIntent.selectFrozenRoster(state.manifest(), frozen, joined);
        });
    }

    @Override
    public void requireLiveFrozenRead(UUID id, String digest, StageImportAccess.FrozenReadIssue issue,
            UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(issue);
        transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            StageImportManifest manifest;
            StageWriteIntent binding;
            try (var select = connection.prepareStatement("""
                    SELECT m.manifest_json::text,b.binding_json::text
                    FROM stage_import_manifests m JOIN stage_import_write_bindings b ON b.import_id=m.import_id
                    WHERE m.import_id=? AND m.manifest_sha256=? AND NOT m.aborted AND m.snapshot_version IS NULL
                        AND b.publication_mode='EXACT_VERSIONED' AND b.exact_key_generation IS NOT NULL
                    FOR UPDATE OF m
                    """)) {
                select.setObject(1, id);
                select.setString(2, digest);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) throw denied();
                    manifest = decode(rows.getString(1), StageImportManifest.class);
                    binding = decode(rows.getString(2), StageWriteIntent.class);
                }
            }
            if (!Sha256Digests.equalSha256(digest, manifest.sha256())
                    || manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                    || binding.expectedRows() != manifest.sources().size()) throw denied();
            requireIdentity(connection, manifest, identity, anchor);
            JdbcStageExactIntent.requireUncancelledJob(connection, manifest);
            authority.requireClaimedFrozenRead(connection, manifest, binding, issue, anchor);
            return null;
        });
    }

    @Override
    public void recordFrozenReadback(UUID id, String digest, StageImportAccess.FrozenReadIssue issue,
            long verifiedBytes, UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(issue);
        transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            JdbcStageExactIntent.requireUncancelledJob(connection, state);
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            long expected = 0;
            for (var copy : joined) {
                expected = Math.addExact(expected, copy.revision().object().size());
            }
            if (verifiedBytes != expected || verifiedBytes > issue.maxReadBytes()) throw denied();
            authority.recordFrozenReadback(connection, state.manifest(), frozen, issue, verifiedBytes, anchor);
            return null;
        });
    }

    @Override
    public void recordFrozenReadStoppedBeforeStorage(UUID id, String digest, StageImportAccess.FrozenReadIssue issue,
            UserIdentity identity, ExecutionAnchor anchor) {
        recordFrozenReadStop(id, digest, issue, identity, anchor, false);
    }

    @Override
    public void recordFrozenReadStoppedAfterStorageJoined(UUID id, String digest,
            StageImportAccess.FrozenReadIssue issue, UserIdentity identity, ExecutionAnchor anchor) {
        recordFrozenReadStop(id, digest, issue, identity, anchor, true);
    }

    private void recordFrozenReadStop(UUID id, String digest, StageImportAccess.FrozenReadIssue issue,
            UserIdentity identity, ExecutionAnchor anchor, boolean storageJoined) {
        Objects.requireNonNull(issue);
        transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            requireOpen(state);
            requireManifestMode(state, StagePublicationMode.EXACT_VERSIONED);
            var binding = state.writeBinding().orElseThrow(JdbcStageImportStore::denied);
            if (storageJoined) {
                authority.recordFrozenReadStoppedAfterStorageJoined(connection, state.manifest(),
                        binding, issue, anchor);
            } else {
                authority.recordFrozenReadStoppedBeforeStorage(connection, state.manifest(), binding, issue, anchor);
            }
            return null;
        });
    }

    private void joinExact(Connection connection, StageImportAccess.Request request, Admission admission,
            StageImportAccess.JoinedExactPublication joined, String resultSha256) throws SQLException {
        var candidate = currentExactSelection(connection, request, admission).orElseThrow(JdbcStageImportStore::denied);
        if (!candidate.selected().equals(joined.selected())
                || JdbcStageCopyEvidence.prepared(admission.state(), request.sourceSha256())
                        .filter(joined.content()::equals).isEmpty()) {
            throw denied();
        }
        // Private exact success only closes this original admission, not the governed URI or child dispatch.
        JdbcStageExactPublicationRows.join(connection, admission.nonceHash(), candidate, resultSha256);
    }

    private Optional<JdbcStageExactPublicationRows.JoinedCandidate> currentExactSelection(Connection connection,
            StageImportAccess.Request request, Admission admission) throws SQLException {
        requirePublicationMode(request, StagePublicationMode.EXACT_VERSIONED);
        requireRedeemed(admission, request.sourceSha256(), request);
        var state = admission.state();
        var prepared = JdbcStageCopyEvidence.prepared(state, request.sourceSha256());
        if (prepared.isEmpty()) return Optional.empty();
        if (!JdbcStageExactPublicationRows.exactCohort(connection, request.importId(), request.sourceSha256())) {
            throw denied();
        }
        var issued = authority.originalIssuance(connection, state.manifest(), request.attempt())
                .orElseThrow(JdbcStageImportStore::denied);
        return JdbcStageExactPublicationRows.selectedForAttempt(connection, state.manifest(), admission.nonceHash(),
                prepared.orElseThrow(), issued);
    }

    @Override
    public java.util.List<StageImportAccess.Attempt> openAttempts(UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            var result = new ArrayList<StageImportAccess.Attempt>();
            try (var query = connection.prepareStatement("""
                    SELECT attempt_json::text FROM stage_import_copy_admissions
                    WHERE import_id=? AND closed_result_sha256 IS NULL ORDER BY task_id
                    """)) {
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        var attempt = decode(rows.getString(1), StageImportAccess.Attempt.class);
                        requireManifestMode(state, attempt.publicationMode());
                        result.add(attempt);
                    }
                }
            }
            return java.util.List.copyOf(result);
        });
    }

    @Override
    public StageImportAccess.PredecessorIssuance predecessorIssuance(UUID id, String digest,
            StageImportAccess.Attempt predecessor, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            requireManifestMode(state, predecessor.publicationMode());
            requireOpen(state);
            requirePredecessorOwner(anchor, predecessor);
            try (var query = connection.prepareStatement("""
                    SELECT attempt_json::text FROM stage_import_copy_admissions
                    WHERE import_id=? AND task_id=? AND closed_result_sha256 IS NULL FOR SHARE
                    """)) {
                query.setObject(1, id);
                query.setString(2, predecessor.taskId());
                try (var rows = query.executeQuery()) {
                    if (!rows.next() || !decode(rows.getString(1), StageImportAccess.Attempt.class)
                            .equals(predecessor) || rows.next()) {
                        throw denied();
                    }
                }
            }
            var issuance = authority.predecessorIssuance(connection, state.manifest(), predecessor);
            if (!predecessor.equals(issuance.attempt())) throw denied();
            return issuance;
        });
    }

    private static void requirePredecessorOwner(ExecutionAnchor anchor, StageImportAccess.Attempt predecessor) {
        if (!anchor.executionId().equals(predecessor.executionId())
                || anchor.fencingToken() < predecessor.fencingToken()
                || anchor.fencingToken() == predecessor.fencingToken()
                && (!anchor.ownerId().equals(predecessor.ownerId())
                    || !anchor.ownerIncarnation().equals(predecessor.ownerIncarnation()))) {
            throw denied();
        }
    }

    @Override
    public void closePredecessor(UUID id, String digest, StageImportAccess.Attempt predecessor,
            byte[] canonicalDrain, UserIdentity identity, ExecutionAnchor anchor) {
        byte[] drain = JdbcStageCopyEvidence.boundedResult(canonicalDrain);
        transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            requireManifestMode(state, predecessor.publicationMode());
            requireOpen(state);
            requirePredecessorOwner(anchor, predecessor);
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

    @Override
    public State bindWrite(UUID id, String digest, StageWriteIntent binding, UserIdentity identity,
            ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            var state = lockedState(connection, id, digest, identity, anchor);
            requireManifestMode(state, StagePublicationMode.GOVERNED_CONTENT);
            requireOpen(state);
            if (state.writeBinding().isPresent()) {
                if (!state.writeBinding().orElseThrow().equals(binding)) throw denied();
                return state;
            }
            if (state.joinedSources().size() != state.manifest().sources().size()
                    || binding.expectedRows() != state.manifest().sources().size()
                    || !binding.destinationTableId().equals(state.manifest().destinationTableId())) throw denied();
            if (!JdbcStageMultipartEvidence.pending(connection, id).isEmpty()) throw denied();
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
            requireManifestMode(state, StagePublicationMode.GOVERNED_CONTENT);
            if (state.published().isPresent()) {
                if (!state.published().orElseThrow().equals(publication)) throw denied();
                return state;
            }
            requireOpen(state);
            var binding = state.writeBinding().orElseThrow(JdbcStageImportStore::denied);
            if (!publication.tableId().equals(binding.destinationTableId())
                    || !Sha256Digests.equalSha256(publication.manifestSha256(), digest)
                    || publication.snapshotVersion() != Math.addExact(binding.baseVersion(), 1)) throw denied();
            JdbcStageCopyEvidence.lockPublicationTable(connection, state.manifest().tenantId(), publication.tableId());
            authority.requireCommitted(connection, state, publication, identity);
            JdbcStageCopyEvidence.retainSnapshotRoots(connection, state, publication, binding);
            recordPublication(connection, id, publication);
            releaseEvidence(connection, id, binding);
            return lockedState(connection, id, digest, identity, anchor);
        });
    }

    @Override
    public State publishFrozenWrite(UUID id, String digest, SnapshotPublication publication,
            UserIdentity identity, ExecutionAnchor anchor) {
        Objects.requireNonNull(publication);
        return transaction(anchor, connection -> {
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, true);
            requireManifestMode(state, StagePublicationMode.EXACT_VERSIONED);
            var binding = state.writeBinding().orElseThrow(JdbcStageImportStore::denied);
            var claim = JdbcStageExactIntent.readClaim(connection, state.manifest()).orElseThrow(
                    JdbcStageImportStore::denied);
            if (!claim.childExecutionId().equals(binding.childExecutionId())
                    || !binding.destinationTableId().equals(publication.tableId())
                    || !Sha256Digests.equalSha256(digest, publication.manifestSha256())
                    || publication.snapshotVersion() != Math.addExact(binding.baseVersion(), 1)
                    || !Sha256Digests.equalSha256(claim.rowManifestSha256(), binding.rowManifestSha256())) {
                throw denied();
            }
            JdbcStageExactIntent.requireObservedNativeWrite(connection, binding, publication);
            if (state.published().isPresent()) {
                if (!state.published().orElseThrow().equals(publication)) throw denied();
                return state;
            }
            var joined = joinedExactFiles(connection, state, true);
            var frozen = JdbcStageExactIntent.requireFrozen(connection, state, joined, identity, authority);
            if (!(observeFrozenRead(connection, state.manifest(), frozen.write(), joined)
                    instanceof FrozenReadObservation.Joined read)
                    || !read.issued().equals(claim.readIssuanceId())) {
                throw denied();
            }
            JdbcStageCopyEvidence.lockPublicationTable(connection, state.manifest().tenantId(), publication.tableId());
            if (!authority.observeCommittedFrozenWrite(connection, state.manifest(), frozen, joined, identity)
                    .filter(publication::equals).isPresent()) {
                throw denied();
            }
            recordPublication(connection, id, publication);
            JdbcStageExactIntent.requirePublishedExactRoots(connection, state.manifest(), binding, publication);
            releaseEvidence(connection, id, binding);
            return lockedState(connection, id, digest, identity, anchor, null, true);
        });
    }

    private static void recordPublication(Connection connection, UUID id, SnapshotPublication publication)
            throws SQLException {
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
    }

    @Override
    public State abort(UUID id, String digest, UserIdentity identity, ExecutionAnchor anchor) {
        return transaction(anchor, connection -> {
            // Public cancellation and terminal reconciliation lock the job before its manifest.
            // Use the same order before the exact unbound-copy retirement witness is recorded.
            lockPublicJob(connection, id);
            var state = lockedState(connection, id, digest, identity, anchor, null, exactDestination.isPresent());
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
            if (!JdbcStageMultipartEvidence.pending(connection, id).isEmpty()) {
                throw new IllegalStateException("Stage managed multipart transfer remains unresolved");
            }
            // Copy attempts and the SQL child do not own the private frozen FILE reader.
            // Keep its journal eligible for recovery until the original Worker joins.
            if (state.manifest().publicationMode() == StagePublicationMode.EXACT_VERSIONED
                    && state.writeBinding().isPresent()
                    && frozenReadHasUnjoinedClaim(connection, state)) {
                throw new IllegalStateException("Original frozen FILE read drain is not proved");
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
            if (state.writeBinding().isPresent()) {
                // A private exact freeze creates the binding, not the Native child's evidence hold.
                // Only the atomic original writer claim creates that hold. Never waive its release
                // for a started child or for the governed binding that owns a hold at bind time.
                boolean beforeNativeClaim = state.manifest().publicationMode() == StagePublicationMode.EXACT_VERSIONED
                        && JdbcStageExactIntent.readClaim(connection, state.manifest()).isEmpty()
                        && !JdbcStageExactIntent.childStarted(connection, state.manifest());
                if (!beforeNativeClaim) releaseEvidence(connection, id, state.writeBinding().orElseThrow());
            }
            return lockedState(connection, id, digest, identity, anchor, null, exactDestination.isPresent());
        });
    }

    private boolean frozenReadHasUnjoinedClaim(Connection connection, State state) throws SQLException {
        var observed = observeFrozenRead(connection, state.manifest(), state.writeBinding().orElseThrow(),
                joinedExactFiles(connection, state, true));
        if (!(observed instanceof FrozenReadObservation.Pending pending)) return false;
        // Claim and abort hold the same job/manifest locks. A scheduled but unclaimed
        // read cannot enter provider I/O after the abort commits.
        try (var query = connection.prepareStatement("""
                SELECT EXISTS (
                    SELECT 1 FROM task_state_journal original
                    JOIN task_state_journal claimed ON claimed.event_id=?
                        AND claimed.query_id=original.query_id AND claimed.task_id=original.task_id
                        AND claimed.worker_id=original.worker_id
                        AND claimed.coordinator_id=original.coordinator_id
                        AND claimed.owner_incarnation=original.owner_incarnation
                        AND claimed.owner_fencing_token=original.owner_fencing_token
                        AND claimed.state='RUNNING'
                    WHERE original.event_id=?)
                """)) {
            query.setObject(1, StageImportAccess.FrozenReadIdentity.claim(pending.issued()));
            query.setObject(2, pending.issued());
            try (var result = query.executeQuery()) {
                if (!result.next()) throw denied();
                return result.getBoolean(1);
            }
        }
    }

    private static void lockPublicJob(Connection connection, UUID id) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM stage_import_jobs WHERE import_id=? FOR UPDATE")) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                // Internal/legacy preparations may not have a public job and cannot earn the retirement witness.
                rows.next();
            }
        }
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
        return lockedState(connection, id, digest, identity, anchor, null, false);
    }

    /** Only the private exact read/freeze cohort can observe an unqualified exact child intent. */
    private State lockedState(Connection connection, UUID id, String digest,
            UserIdentity identity, ExecutionAnchor anchor, String sourceSha256, boolean allowPrivateExact)
            throws SQLException {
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
        var copies = sourceSha256 == null ? JdbcStageCopyEvidence.read(connection, manifest, digest)
                : JdbcStageCopyEvidence.readPage(connection, manifest, digest, java.util.List.of(sourceSha256));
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
        if (binding.isPresent()) {
            // Do not materialize the locator sequence for ordinary state reads or each single-source range.
            try (var query = connection.prepareStatement("""
                    SELECT publication_mode FROM stage_import_write_bindings WHERE import_id=?
                    """)) {
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw denied();
                    String mode = rows.getString(1);
                    if (!manifest.publicationMode().name().equals(mode)
                            || (manifest.publicationMode() == StagePublicationMode.EXACT_VERSIONED
                                && !allowPrivateExact)) {
                        throw denied();
                    }
                }
            }
        }
        return new State(manifest, copies.prepared(), copies.verified(), copies.joined(),
                binding, publication, aborted);
    }

    private record Admission(String nonceHash, State state, boolean redeemed, String closedDigest,
                             Boolean closedSuccess) {}

    private Admission admission(Connection connection, StageImportAccess.Request request,
            UserIdentity identity, ExecutionAnchor anchor, boolean requireLive) throws SQLException {
        var state = lockedState(connection, request.importId(), request.manifestSha256(), identity, anchor);
        return admission(connection, request, state, anchor, requireLive);
    }

    private Admission admission(Connection connection, StageImportAccess.Request request, State state,
            ExecutionAnchor anchor, boolean requireLive) throws SQLException {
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
        if (manifest.publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
            var destination = exactDestination.orElseThrow(JdbcStageImportStore::denied);
            if (!Sha256Digests.equalSha256(manifest.backendSha256(), destination.revisionScopeSha256())) {
                throw denied();
            }
        } else if (exactDestination.isPresent()) {
            throw denied();
        }
        authority.requireCurrent(connection, manifest, identity);
    }

    private void requireAttempt(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
            ExecutionAnchor anchor, boolean requireLive) throws SQLException {
        if (attempt.publicationMode() != manifest.publicationMode()
                || !attempt.executionId().equals(manifest.executionId())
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

    private static void requireOpen(State state) {
        if (state.aborted() || state.published().isPresent()) throw denied();
    }

    private static void requireManifestMode(State state, StagePublicationMode mode) {
        if (state.manifest().publicationMode() != mode) throw denied();
    }

    private static void requirePublicationMode(StageImportAccess.Request request, StagePublicationMode mode) {
        if (request.attempt().publicationMode() != mode) throw denied();
    }

    static AccessDeniedException denied() {
        return new AccessDeniedException("Stage import exact source, ownership or authority is not established");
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
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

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
