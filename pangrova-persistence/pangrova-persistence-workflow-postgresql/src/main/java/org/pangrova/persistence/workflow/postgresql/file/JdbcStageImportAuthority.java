package org.pangrova.persistence.workflow.postgresql.file;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.file.api.importing.StageImportCurrentSelection;
import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Verifies original issuance, receipt, join, child publication and abort evidence on the caller's connection. */
public final class JdbcStageImportAuthority implements StageImportTransactionAuthority {
    private final StageImportCurrentSelection current;
    private final StagePublicationMode publicationMode;
    private final ManagedFileCapabilityKeyring exactKeys;

    public JdbcStageImportAuthority(StageImportCurrentSelection current) {
        this(current, null);
    }

    /** Only an explicitly assembled private exact owner receives the retained key registry. */
    public static JdbcStageImportAuthority privateExact(StageImportCurrentSelection current,
            ManagedFileCapabilityKeyring keys) {
        if (current.publicationMode() != StagePublicationMode.EXACT_VERSIONED) {
            throw new IllegalArgumentException("Stage publication mode does not match its current selection");
        }
        return new JdbcStageImportAuthority(current, Objects.requireNonNull(keys));
    }

    private JdbcStageImportAuthority(StageImportCurrentSelection current, ManagedFileCapabilityKeyring exactKeys) {
        this.current = Objects.requireNonNull(current);
        this.publicationMode = Objects.requireNonNull(current.publicationMode());
        this.exactKeys = exactKeys;
    }

    @Override
    public void requireCurrent(Connection connection, StageImportManifest manifest, UserIdentity identity) {
        current.resolveCurrent(manifest, identity);
    }

    @Override
    public void requireAttempt(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt)
            throws SQLException {
        if (attempt.publicationMode() != publicationMode || manifest.publicationMode() != publicationMode) {
            throw denied();
        }
        issued(connection, manifest, attempt);
        // The same durable job row prevents admission after cancellation intent, including a race before nonce issue.
        try (var query = connection.prepareStatement("""
                SELECT cancel_requested FROM stage_import_jobs WHERE import_id=? AND tenant_id=? AND principal=?
                    AND manifest_sha256=? FOR SHARE
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, manifest.tenantId());
            query.setString(3, manifest.principal());
            query.setString(4, manifest.sha256());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1) && !attempt.cleanupOnly()) throw denied();
            }
        }
    }

    @Override
    public void requireVerified(Connection connection, StageImportManifest manifest, StageImportAccess.Attempt attempt,
            StageImportManifest.VerifiedCopy receipt) throws SQLException {
        issued(connection, manifest, attempt);
        manifest.requireReceipt(receipt.receipt());
        // The private exact nonce-bound Worker owns actual managed readback and capability signing.
        // The Coordinator never opens media or holds the shared FILE signing key.
        if (!StageImportManifest.mimeType(manifest.requireSource(receipt.receipt().sourceSha256()).relativePath())
                .equals(receipt.receipt().mimeType())) {
            throw denied();
        }
    }

    @Override
    public Optional<StageImportAccess.JoinedExactPublication> requireJoined(Connection connection,
            StageImportManifest manifest, StageImportAccess.Attempt attempt, String sourceSha256,
            byte[] canonicalResult, boolean succeeded) throws SQLException {
        var seal = issued(connection, manifest, attempt);
        SourcePreparationResult result;
        try {
            result = SourcePreparationResult.parseFrom(canonicalResult);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Stage preparation result", malformed);
        }
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getAttempt().equals(seal.getAttempt())
                || !result.getRequestSha256().equals(seal.getCanonicalRequestChecksum()) || !result.getIoJoined()
                || succeeded != result.hasSource() || succeeded == result.hasError()) {
            throw denied();
        }
        if (!succeeded) return Optional.empty();
        var source = result.getSource();
        if (attempt.publicationMode() == StagePublicationMode.EXACT_VERSIONED) {
            return Optional.of(joinedExact(manifest, sourceSha256, source));
        }
        requireGovernedJoined(connection, manifest, attempt, sourceSha256, source);
        return Optional.empty();
    }

    private static void requireGovernedJoined(Connection connection, StageImportManifest manifest,
            StageImportAccess.Attempt attempt, String sourceSha256,
            org.pangrova.protocol.v2.PreparedFileSource source) throws SQLException {
        if (source.hasExactManagedPublication()) throw denied();
        try (var query = connection.prepareStatement("""
                SELECT a.source_sha256,r.blob_tenant_scope,r.content_sha256,r.content_bytes,r.mime_type,
                       r.governed_file_uri
                FROM stage_import_copy_admissions a JOIN stage_import_copy_receipts r
                    USING(import_id,source_sha256)
                WHERE a.import_id=? AND a.task_id=? AND a.source_sha256=?
                  AND r.verified_nonce_sha256=a.nonce_sha256
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, attempt.taskId());
            query.setString(3, sourceSha256);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !source.getSourceVersionId().equals(
                        manifest.requireSource(rows.getString(1)).immutableVersion())
                        || !source.getTenantScope().equals(rows.getString(2))
                        || !source.getContentSha256().equals(rows.getString(3))
                        || source.getContentSize() != rows.getLong(4)
                        || !source.getMimeType().equals(rows.getString(5))
                        || !source.getGovernedFileUri().equals(rows.getString(6))) {
                    throw denied();
                }
            }
        }
    }

    private static StageImportAccess.JoinedExactPublication joinedExact(StageImportManifest manifest,
            String sourceSha256, org.pangrova.protocol.v2.PreparedFileSource source) {
        var exact = ExactManagedPublicationCodec.decode(source);
        var entry = manifest.requireSource(sourceSha256);
        if (!source.getSourceVersionId().equals(entry.immutableVersion())
                || !source.getMimeType().equals(StageImportManifest.mimeType(entry.relativePath()))) {
            throw denied();
        }
        var content = new StageImportManifest.CopyReceipt(sourceSha256,
                new BlobObjectId(source.getTenantScope(), source.getContentSha256(), source.getContentSize()),
                exact.revision().scopeSha256(), source.getMimeType());
        manifest.requireReceipt(content);
        var selected = new StageExactPublication.Selection(exact.publicationId(), content.object(),
                content.backendSha256(), exact.revision());
        return new StageImportAccess.JoinedExactPublication(content, selected);
    }

    @Override
    public void requirePredecessorDrained(Connection connection, StageImportManifest manifest,
            StageImportAccess.Attempt predecessor, byte[] canonicalDrain) throws SQLException {
        var seal = issued(connection, manifest, predecessor);
        var receipt = CanonicalExecutionDrainReports.decode(canonicalDrain, seal.getAttempt());
        if (receipt.getExecutionDrainState()
                != ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER
                && receipt.getExecutionDrainState()
                != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_INCARNATION_RETIRED) {
            throw denied();
        }
    }

    @Override
    public Optional<StageImportAccess.OriginalIssuance> originalIssuance(Connection connection,
            StageImportManifest manifest, StageImportAccess.Attempt attempt) throws SQLException {
        return Optional.of(issuedTask(connection, manifest, attempt).evidence());
    }

    private record IssuedTask(TaskAdmissionSealRequest seal, StageImportAccess.OriginalIssuance evidence) {}

    private static TaskAdmissionSealRequest issued(Connection connection, StageImportManifest manifest,
            StageImportAccess.Attempt expected) throws SQLException {
        return issuedTask(connection, manifest, expected).seal();
    }

    private static IssuedTask issuedTask(Connection connection, StageImportManifest manifest,
            StageImportAccess.Attempt expected) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT event_id,admission_seal FROM task_state_journal WHERE query_id=? AND task_id=? AND worker_id=?
                    AND coordinator_id=? AND owner_incarnation=? AND owner_fencing_token=?
                    AND state='SCHEDULED' AND admission_seal IS NOT NULL
                """)) {
            query.setString(1, manifest.executionId());
            query.setString(2, expected.taskId());
            query.setString(3, expected.workerId());
            query.setString(4, expected.ownerId());
            query.setString(5, expected.ownerIncarnation());
            query.setLong(6, expected.fencingToken());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
                UUID eventId = rows.getObject(1, UUID.class);
                byte[] originalSeal = rows.getBytes(2);
                TaskAdmissionSealRequest seal;
                try {
                    seal = TaskAdmissionSealRequest.parseFrom(originalSeal);
                } catch (InvalidProtocolBufferException malformed) {
                    throw new IllegalStateException("Stored source preparation admission is malformed", malformed);
                }
                org.pangrova.protocol.task.CanonicalTaskAdmissionSeals.validate(seal, expected.taskId());
                var attempt = seal.getAttempt();
                var worker = attempt.getWorkerExecutionIdentity();
                var owner = attempt.getExecutionOwner();
                if (rows.next() || !attempt.getQueryOrJobId().equals(expected.executionId())
                        || !attempt.getTaskId().equals(expected.taskId())
                        || !owner.getOwnerId().equals(expected.ownerId())
                        || !owner.getOwnerIncarnation().equals(expected.ownerIncarnation())
                        || owner.getFencingToken() != expected.fencingToken()
                        || !worker.getAdmissionDomainId().equals(expected.workerAdmissionDomain())
                        || !worker.getIncarnationId().equals(expected.workerIncarnation())
                        || attempt.getControlEpoch() != expected.controlEpoch()
                        || seal.getDeadlineEpochMs() != expected.deadlineEpochMs()
                        || !expected.admissionSha256().equals(HexFormat.of().formatHex(
                                seal.getCanonicalRequestChecksum().getDigest().toByteArray()))) {
                    throw denied();
                }
                return new IssuedTask(seal, new StageImportAccess.OriginalIssuance(
                        eventId, expected.admissionSha256(), originalSeal));
            }
        }
    }

    @Override
    public void requireExactIntent(Connection connection, StageImportStore.State state,
            StageImportStore.FrozenExactIntent intent, java.util.List<StageImportManifest.JoinedExactCopy> joined,
            UserIdentity identity, boolean initial) throws SQLException {
        if (publicationMode != StagePublicationMode.EXACT_VERSIONED || exactKeys == null
                || initial && !exactKeys.activeGeneration().equals(intent.rows().keyGeneration())) throw denied();
        var selected = current.resolveCurrent(state.manifest(), identity);
        var target = selected.table();
        var write = intent.write();
        requireTarget(target, write);
        var resolved = current.describe(selected, write.baseVersion());
        if (!resolved.target().fileColumn().equals(write.fileColumn())) throw denied();
        if (initial && JdbcAcceptedSourceWriteProof.captureCurrentBase(connection, deployment(target),
                key(target, state.manifest().tenantId()), target.formatTableUuid()).version() != write.baseVersion()) {
            throw denied();
        }
        var plan = StageImportRows.replayExactPlan(state.manifest(), joined, intent.rows(), exactKeys,
                resolved.target());
        requirePlan(write, plan);
    }

    @Override
    public void requireBinding(Connection connection, StageImportStore.State state,
            StageImportStore.StageWriteIntent binding, UserIdentity identity) throws SQLException {
        if (state.manifest().publicationMode() != StagePublicationMode.GOVERNED_CONTENT) throw denied();
        var target = current.resolveCurrent(state.manifest(), identity).table();
        requireTarget(target, binding);
        var base = JdbcAcceptedSourceWriteProof.captureCurrentBase(connection, deployment(target),
                key(target, state.manifest().tenantId()), target.formatTableUuid());
        if (base.version() != binding.baseVersion()) throw denied();
        requireRows(state, binding);
    }

    @Override
    public void requireCommitted(Connection connection, StageImportStore.State state,
            StageImportStore.SnapshotPublication publication, UserIdentity identity) throws SQLException {
        if (state.manifest().publicationMode() != StagePublicationMode.GOVERNED_CONTENT) throw denied();
        var binding = state.writeBinding().orElseThrow();
        var target = current.resolveCurrent(state.manifest(), identity).table();
        requireTarget(target, binding);
        requireAcceptedSql(connection, state, binding);
        var accepted = JdbcAcceptedSourceWriteProof.requireCommitted(connection,
                new JdbcAcceptedSourceWriteProof.Expectation(deployment(target),
                        key(target, state.manifest().tenantId()),
                        binding.physicalTableId(), binding.childExecutionId(), publication.commitFingerprint(),
                        binding.baseVersion()));
        if (accepted.rowsWritten() != binding.expectedRows()
                || accepted.publication().version() != publication.snapshotVersion()
                || !HexFormat.of().formatHex(accepted.publication().manifestSha256())
                        .equals(publication.snapshotManifestSha256())) {
            throw denied();
        }
    }

    @Override
    public void requireAborted(Connection connection, StageImportStore.State state, UserIdentity identity)
            throws SQLException {
        if (state.writeBinding().isEmpty()) return;
        var binding = state.writeBinding().orElseThrow();
        // Cancellation and child-dispatch reservation share the durable V165 job row lock.
        // Only a cancelled job whose submission barrier has never been crossed can prove absence.
        try (var query = connection.prepareStatement("""
                SELECT cancel_requested AND NOT child_submission_started
                FROM stage_import_jobs WHERE import_id=? AND tenant_id=? AND principal=?
                    AND manifest_sha256=? FOR UPDATE
                """)) {
            query.setObject(1, state.manifest().importId());
            query.setString(2, state.manifest().tenantId());
            query.setString(3, state.manifest().principal());
            query.setString(4, state.manifest().sha256());
            try (var rows = query.executeQuery()) {
                if (rows.next() && rows.getBoolean(1)) {
                    requireNoChildEvidence(connection, binding.childExecutionId());
                    return;
                }
            }
        }
        try (var query = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM execution_anchor WHERE execution_id=?),
                    COALESCE((SELECT state IN ('FAILED','CANCELLED') FROM query_state_journal
                        WHERE query_id=? ORDER BY id DESC LIMIT 1),FALSE)
                """)) {
            query.setString(1, binding.childExecutionId());
            query.setString(2, binding.childExecutionId());
            try (var rows = query.executeQuery()) {
                rows.next();
                if (rows.getBoolean(1) || !rows.getBoolean(2)) throw denied();
            }
        }
        requireAcceptedSql(connection, state, binding);
        requireNoUnresolvedSourcePublication(connection, binding.childExecutionId());
        if (!requireAbortReceipt(connection, state, binding)) return;
        var redo = JdbcWriteCommitJournal.lockIntent(connection, binding.childExecutionId());
        if (redo.state() != WriteCommitState.ABORTED || redo.publication() != null
                || !redo.tenantId().equals(state.manifest().tenantId())
                || !redo.catalogName().equals(binding.catalogName())
                || !redo.tableName().equals(new SchemaTableName(binding.schemaName(), binding.tableName()).toString())
                || redo.baseSnapshotId() != binding.baseVersion() || !"INSERT".equals(redo.writeMode())) {
            throw denied();
        }
    }

    private static void requireNoUnresolvedSourcePublication(Connection connection, String child) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM managed_source_publications WHERE execution_id=? AND state<>'ABORTED' FOR SHARE
                """)) {
            query.setString(1, child);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw denied();
            }
        }
    }

    /** A retired child can fail before write intent exists. V143 reserves the compact receipt with redo admission. */
    private static boolean requireAbortReceipt(Connection connection, StageImportStore.State state,
            StageImportStore.StageWriteIntent binding) throws SQLException {
        boolean receiptExists;
        try (var query = connection.prepareStatement("""
                SELECT state,tenant_id,catalog_name,table_name,base_snapshot_id,write_mode
                FROM write_commit_receipts WHERE query_id=? FOR SHARE
                """)) {
            query.setString(1, binding.childExecutionId());
            try (var rows = query.executeQuery()) {
                receiptExists = rows.next();
                if (receiptExists && (!"ABORTED".equals(rows.getString(1))
                        || !state.manifest().tenantId().equals(rows.getString(2))
                        || !binding.catalogName().equals(rows.getString(3))
                        || !(binding.schemaName() + "." + binding.tableName()).equals(rows.getString(4))
                        || binding.baseVersion() != rows.getLong(5) || !"INSERT".equals(rows.getString(6)))) {
                    throw denied();
                }
            }
        }
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM write_commit_journal WHERE query_id=? FOR SHARE
                """)) {
            query.setString(1, binding.childExecutionId());
            try (var rows = query.executeQuery()) {
                boolean redoExists = rows.next();
                if (redoExists && !receiptExists) throw denied();
                return redoExists;
            }
        }
    }

    private static void requireNoChildEvidence(Connection connection, String child) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM execution_anchor WHERE execution_id=?)
                    OR EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=?)
                    OR EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=?)
                    OR EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=?)
                    OR EXISTS(SELECT 1 FROM managed_source_publications WHERE execution_id=?)
                """)) {
            for (int i = 1; i <= 5; i++) query.setString(i, child);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1)) throw denied();
            }
        }
    }

    private static void requireAcceptedSql(Connection connection, StageImportStore.State state,
            StageImportStore.StageWriteIntent binding) throws SQLException {
        var plan = requireRows(state, binding);
        try (var query = connection.prepareStatement("""
                SELECT sql_text,principal,idempotency_key_digest,request_fingerprint
                FROM query_state_journal WHERE query_id=? AND state='QUEUED' FOR SHARE
                """)) {
            query.setString(1, binding.childExecutionId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getString(1) == null
                        || !binding.sqlSha256().equals(Sha256Digests.sha256Hex(rows.getString(1)))
                        || !state.manifest().principal().equals(rows.getString(2))
                        || !StageImportRows.idempotencyKeyDigest(state.manifest().importId()).equals(rows.getString(3))
                        || !StageImportRows.requestFingerprint(state.manifest(), plan).equals(rows.getString(4))
                        || rows.next()) {
                    throw denied();
                }
            }
        }
    }

    private static StageImportRows.Plan requireRows(StageImportStore.State state,
            StageImportStore.StageWriteIntent binding) {
        var plan = StageImportRows.plan(state.manifest(), state.verified(), state.joinedSources(),
                new StageImportRows.Target(binding.catalogName(), binding.schemaName(), binding.tableName(),
                        binding.fileColumn()));
        requirePlan(binding, plan);
        return plan;
    }

    private static void requirePlan(StageImportStore.StageWriteIntent binding, StageImportRows.Plan plan) {
        if (!binding.childExecutionId().equals(plan.childExecutionId())
                || !Sha256Digests.equalSha256(binding.rowManifestSha256(), plan.rowManifestSha256())
                || !Sha256Digests.equalSha256(binding.sqlSha256(), plan.sqlSha256())
                || binding.expectedRows() != plan.expectedRows()) throw denied();
    }

    private static void requireTarget(TableControlRecord target, StageImportStore.StageWriteIntent binding) {
        if (!target.tableId().toString().equals(binding.destinationTableId())
                || !target.catalog().equals(binding.catalogName()) || !target.schema().equals(binding.schemaName())
                || !target.table().equals(binding.tableName())
                || !Objects.equals(target.formatTableUuid(), binding.physicalTableId())
                || !Objects.equals(target.catalogIncarnationId(), binding.catalogIncarnation())
                || !Objects.equals(target.catalogRevision(), binding.catalogRevision())) {
            throw denied();
        }
    }

    private static SourceCatalogDeployment deployment(TableControlRecord target) {
        return new SourceCatalogDeployment(target.catalog(), target.catalogIncarnationId(), target.catalogRevision());
    }

    private static SourceTableKey key(TableControlRecord target, String tenant) {
        return new SourceTableKey(tenant, new SchemaTableName(target.schema(), target.table()));
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage source or accepted write authority is not established");
    }
}
