package org.pangrova.server.coordinator.http.endpoint.file;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.StagePublicationMode;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.copy.CopySourceEndpointPolicy;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.authorization.TableAccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;

/** Current durable subject, Stage/profile, exact Worker issuance and accepted connector publication authority. */
public final class StageImportCurrentAuthority
        implements JdbcStageImportStore.CurrentAuthority, StageImportJobService.Authority {
    public record Dependencies(FileSpaceLookup spaces, StorageProfileRegistry profiles, FileSpaceAuthority subjects,
            FileSpaceAccessControl fileAccess, StorageProfileAccessControl profileAccess,
            Function<UUID, Optional<TableControlRecord>> tables, TableAccessControl tableAccess) {}

    public record Source(FileSpace stage, StorageProfileRevision profile, UserIdentity identity) {}

    private final Dependencies deps;
    private final JdbcConnectionSource connections;
    private final CatalogReadAccess catalogs;
    private final String managedBackendSha256;
    private final StagePublicationMode publicationMode;
    private final ManagedFileCapabilityKeyring exactKeys;

    /** Uses current file, table, catalog and backend authorities; no caller-supplied provider credentials. */
    public StageImportCurrentAuthority(Dependencies deps, DataSource dataSource, CatalogReadAccess catalogs,
            String managedBackendSha256, StagePublicationMode publicationMode) {
        this(deps, dataSource, catalogs, managedBackendSha256, publicationMode, null);
    }

    /** Explicit private qualification owner; the scope is derived from the actual installed storage location. */
    public static StageImportCurrentAuthority privateExact(Dependencies deps, DataSource dataSource,
            CatalogReadAccess catalogs, ObjectLocation destination, ManagedFileCapabilityKeyring keys) {
        return new StageImportCurrentAuthority(deps, dataSource, catalogs, destination.revisionScopeSha256(),
                StagePublicationMode.EXACT_VERSIONED, Objects.requireNonNull(keys));
    }

    private StageImportCurrentAuthority(Dependencies deps, DataSource dataSource, CatalogReadAccess catalogs,
            String managedBackendSha256, StagePublicationMode publicationMode, ManagedFileCapabilityKeyring exactKeys) {
        this.deps = Objects.requireNonNull(deps);
        this.connections = Objects.requireNonNull(dataSource)::getConnection;
        this.catalogs = Objects.requireNonNull(catalogs);
        if (!Sha256Digests.isSha256Hex(managedBackendSha256)) throw denied();
        this.managedBackendSha256 = managedBackendSha256;
        this.publicationMode = Objects.requireNonNull(publicationMode);
        this.exactKeys = exactKeys;
    }

    @Override
    public StageImportJobStore.Submission resolve(String tenantId, UserIdentity authenticated,
            StageImportRequest request) {
        if (publicationMode == StagePublicationMode.EXACT_VERSIONED && exactKeys == null) throw denied();
        return deps.subjects().read(() -> {
            var source = resolveSource(request.stageId(), tenantId, authenticated);
            var target = resolveDestination(request.destinationTableId().toString(), source.identity());
            var destination = destination(target, source.identity(), true, -1);
            request.selection().relativePaths().forEach(StageImportCurrentAuthority::mimeType);
            return new StageImportJobStore.Submission(request.importId(), tenantId,
                    source.identity().principal(), source.stage().id(), source.stage().updatedAt(),
                    source.profile().profile().name(), UUID.fromString(source.profile().incarnationId()),
                    source.profile().revision(), destination, managedBackendSha256, publicationMode,
                    request.selection());
        });
    }

    @Override
    public UserIdentity current(StageImportJobStore.Submission submission) {
        return deps.subjects().read(() -> {
            var source = resolveSource(submission.stageId(), submission.tenantId(),
                    new UserIdentity(submission.principal(), java.util.Set.of(),
                            java.util.Map.of("tenant_id", submission.tenantId()), java.time.Instant.EPOCH));
            if (!source.stage().updatedAt().equals(submission.stageRevision())
                    || !source.profile().profile().name().equals(submission.profileName())
                    || !source.profile().incarnationId().equals(submission.profileIncarnation().toString())
                    || source.profile().revision() != submission.profileRevision()
                    || !managedBackendSha256.equals(submission.backendSha256())
                    || publicationMode != submission.publicationMode()) {
                throw denied();
            }
            var target = resolveDestination(submission.destination().tableId(), source.identity());
            if (!destination(target, source.identity(), false, submission.destination().baseVersion())
                    .equals(submission.destination())) {
                throw denied();
            }
            return source.identity();
        });
    }

    @Override
    public long currentBaseVersion(StageImportJobStore.Submission submission) {
        var actor = current(submission);
        var target = resolveDestination(submission.destination().tableId(), actor);
        return destination(target, actor, true, -1).baseVersion();
    }

    private StageImportJobStore.Destination destination(TableControlRecord target, UserIdentity actor,
            boolean captureBase, long baseVersion) {
        String tenantId = actor.attributes().get("tenant_id");
        var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext(actor.principal(),
                target.catalog(), target.schema(), null, null, java.util.Map.of(), tenantId, null, null));
        var metadata = catalogs.getCatalog(target.catalog()).getMetadata(session);
        var key = new SchemaTableName(target.schema(), target.table());
        var handle = metadata.getTableHandle(session, key);
        if (handle == null) throw denied();
        var actual = metadata.getTableMetadata(session, handle);
        var fileColumns = managedFileColumns(actual);
        // The public operation addresses one unambiguous managed FILE column.
        if (fileColumns.size() != 1) throw denied();
        long version = baseVersion;
        if (captureBase) {
            try (var connection = connections.open()) {
                connection.setAutoCommit(false);
                version = JdbcAcceptedSourceWriteProof.captureCurrentBase(connection, deployment(target),
                        key(target, tenantId), target.formatTableUuid()).version();
                connection.commit();
            } catch (SQLException failure) {
                throw new IllegalStateException("Cannot capture exact Stage destination base", failure);
            }
        }
        return new StageImportJobStore.Destination(target.tableId().toString(),
                new StageImportRows.Target(target.catalog(), target.schema(), target.table(), fileColumns.get(0)),
                target.formatTableUuid(), target.catalogIncarnationId(), target.catalogRevision(), version);
    }

    private static java.util.List<String> managedFileColumns(ConnectorTableMetadata metadata) {
        try {
            return metadata.fileColumns().stream()
                    .filter(column -> column.storage() == FileColumnDeclaration.StorageMode.MANAGED)
                    .map(FileColumnDeclaration::columnName).toList();
        } catch (IllegalArgumentException malformedDeclaration) {
            throw denied();
        }
    }

    /** Rechecks the exact Stage incarnation and current profile under the caller's authority transaction. */
    public Source resolveStage(StageImportManifest manifest, UserIdentity identity) {
        if (identity == null || !manifest.principal().equals(identity.principal())) throw denied();
        var source = resolveSource(manifest.stageId(), manifest.tenantId(), identity);
        if (!source.stage().updatedAt().equals(manifest.stageRevision())
                || !source.profile().profile().name().equals(manifest.profileName())
                || !source.profile().incarnationId().equals(manifest.profileIncarnation().toString())
                || source.profile().revision() != manifest.profileRevision()
                || !managedBackendSha256.equals(manifest.backendSha256())
                || publicationMode != manifest.publicationMode()) {
            throw denied();
        }
        return source;
    }

    private Source resolveSource(UUID stageId, String tenantId, UserIdentity identity) {
        var stage = deps.spaces().find(stageId).filter(value -> value.type() == FileSpaceType.STAGE
                && value.external()).orElseThrow(StageImportCurrentAuthority::denied);
        if (identity == null) throw denied();
        var durable = new UserIdentity(identity.principal(), java.util.Set.of(),
                java.util.Map.of("tenant_id", tenantId), identity.authenticatedAt());
        var subject = deps.subjects().resolve(durable, stage);
        if (!tenantId.equals(subject.attributes().get("tenant_id"))
                || !identity.principal().equals(subject.principal())) {
            throw denied();
        }
        deps.fileAccess().checkCanUseStage(subject, stage.catalog(), stage.schema(), stage.name());
        deps.fileAccess().checkCanReadStage(subject, stage.catalog(), stage.schema(), stage.name());
        var revision = deps.profiles().getCurrentRevision(stage.storageProfile())
                .orElseThrow(StageImportCurrentAuthority::denied);
        if (revision.profile().type() != org.pangrova.common.enums.StorageType.S3
                || !revision.profile().credentials().isEmpty()) {
            throw denied();
        }
        deps.profileAccess().checkCanReadStorageProfile(subject, revision.profile().name());
        CopySourceEndpointPolicy.require(revision.profile().endpoint(), false);
        return new Source(stage, revision, subject);
    }

    /** External sources remain read-only; the managed destination is the admitted stable table identity. */
    public TableControlRecord resolveDestination(StageImportManifest manifest, UserIdentity subject) {
        return resolveDestination(manifest.destinationTableId(), subject);
    }

    private TableControlRecord resolveDestination(String destinationTableId, UserIdentity subject) {
        UUID id;
        try {
            id = UUID.fromString(destinationTableId);
        } catch (IllegalArgumentException malformed) {
            throw denied();
        }
        var target = deps.tables().apply(id).filter(table -> table.isUsable()
                && "lance".equalsIgnoreCase(table.format()) && table.formatTableUuid() != null
                && table.catalogIncarnationId() != null && table.catalogRevision() != null)
                .orElseThrow(StageImportCurrentAuthority::denied);
        deps.tableAccess().checkCanInsertIntoTable(subject, target.catalog(), target.schema(), target.table());
        return target;
    }

    @Override
    public void requireCurrent(Connection connection, StageImportManifest manifest, UserIdentity identity) {
        var source = resolveStage(manifest, identity);
        resolveDestination(manifest, source.identity());
    }

    /** Resolve the current authorized Stage root once through the shared FILE layout and object-location SPI. */
    public ObjectLocation sourceLocation(Source source, StageImportManifest.Source entry) {
        var profile = source.profile().profile();
        try {
            var location = new ObjectLocation(profile, FileSpaceLayout.externalBaseKey(source.stage(), profile));
            location.key(entry.relativePath());
            return location;
        } catch (PangrovaException invalidLocation) {
            throw denied();
        }
    }

    /** Deterministic media declaration; Worker independently checks its configured FILE MIME policy. */
    public static String mimeType(String relativePath) {
        int index = relativePath.lastIndexOf('.');
        if (index < 0) return "application/octet-stream";
        return switch (relativePath.substring(index + 1).toLowerCase(Locale.ROOT)) {
            case "jpg", "jpeg" -> "image/jpeg";
            case "png" -> "image/png";
            case "webp" -> "image/webp";
            case "pdf" -> "application/pdf";
            case "txt", "md" -> "text/plain";
            case "csv" -> "text/csv";
            case "json" -> "application/json";
            case "mp3" -> "audio/mpeg";
            case "wav" -> "audio/wav";
            case "mp4" -> "video/mp4";
            default -> "application/octet-stream";
        };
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
        if (!mimeType(manifest.requireSource(receipt.receipt().sourceSha256()).relativePath())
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
                || !source.getMimeType().equals(mimeType(entry.relativePath()))) {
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
        var source = resolveStage(state.manifest(), identity);
        var target = resolveDestination(state.manifest(), source.identity());
        var write = intent.write();
        requireTarget(target, write);
        var resolved = destination(target, source.identity(), false, write.baseVersion());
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
        var source = resolveStage(state.manifest(), identity);
        var target = resolveDestination(state.manifest(), source.identity());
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
        var source = resolveStage(state.manifest(), identity);
        var target = resolveDestination(state.manifest(), source.identity());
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
