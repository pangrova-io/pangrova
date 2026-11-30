package org.pangrova.persistence.ai.postgresql.feature;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.exception.AiControlException;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** PostgreSQL owns immutable training definitions, publish intents and version/read fences. */
public final class JdbcTrainingDatasetLifecycleStore implements TrainingDatasetLifecycleStore {
    private static final String WHERE_KEY =
            " WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?";
    private final ConnectionSource connections;
    private final GenerationJobSubmissionTransactions jobs;
    private final GenerationTransactionAuthority authority;
    private final JdbcTrainingReadLeases reads;

    /** Uses the current artifact and query transaction fences supplied by process assembly. */
    public JdbcTrainingDatasetLifecycleStore(DataSource dataSource, GenerationJobSubmissionTransactions jobs,
            GenerationTransactionAuthority authority,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence executionFence) {
        connections = Objects.requireNonNull(dataSource)::getConnection;
        this.jobs = Objects.requireNonNull(jobs);
        this.authority = Objects.requireNonNull(authority);
        reads = new JdbcTrainingReadLeases(dataSource, authority, Objects.requireNonNull(executionFence));
    }

    @Override
    public Version create(TrainingDatasetVersion catalogVersion, Definition definition,
            boolean ifNotExists, Instant now) {
        if (!definition.key().equals(new Key(catalogVersion.id(), catalogVersion.version()))
                || !catalogVersion.sourceSnapshots().equals(
                        java.util.Map.of(definition.source().id(), definition.source().snapshot()))
                || !definition.retentionUntil().isAfter(now)) {
            throw new IllegalArgumentException("Training Dataset definition and source identity differ or expired");
        }
        try {
            return transaction(connection -> {
                var existing = find(connection, definition.key(), true);
                if (existing.isPresent()) {
                    return acceptExisting(connection, existing.orElseThrow(), catalogVersion, definition, ifNotExists);
                }
                JdbcFeatureCatalogStore.insertTrainingDataset(connection, catalogVersion);
                insertDefinition(connection, definition, now);
                return require(connection, definition.key(), false);
            });
        } catch (AiControlException possibleRace) {
            if (ifNotExists && possibleRace.getCause() instanceof SQLException sql
                    && "23505".equals(sql.getSQLState())) {
                return transaction(connection -> acceptExisting(connection,
                        require(connection, definition.key(), true), catalogVersion, definition, true));
            }
            throw possibleRace;
        }
    }

    private static Version acceptExisting(Connection connection, Version existing,
            TrainingDatasetVersion catalogVersion, Definition definition, boolean ifNotExists) throws SQLException {
        if (!ifNotExists || !existing.definition().equals(definition)) {
            throw new IllegalStateException("Training Dataset version already exists with different content");
        }
        try (var statement = connection.prepareStatement(
                "SELECT * FROM training_dataset_versions" + WHERE_KEY)) {
            bindKey(statement, definition.key(), 1);
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Training Dataset version definition disappeared");
                }
                var stored = JdbcFeatureCatalogStore.mapDataset(result);
                if (!stored.ownerPrincipal().equals(catalogVersion.ownerPrincipal())
                        || !stored.definitionSha256().equals(catalogVersion.definitionSha256())
                        || !stored.normalizedPlanSha256().equals(catalogVersion.normalizedPlanSha256())) {
                    throw new IllegalStateException("Training Dataset version already exists with different content");
                }
                return existing;
            }
        }
    }

    private static void insertDefinition(Connection connection, Definition definition, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle (
                    tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    read_strategy,columns_json,
                    output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = bindKey(statement, definition.key(), 1);
            var source = definition.source();
            statement.setString(i++, source.id());
            statement.setString(i++, source.snapshot());
            statement.setString(i++, source.format());
            statement.setString(i++, source.uuid());
            statement.setString(i++, source.location());
            statement.setString(i++, source.schemaFingerprint());
            statement.setString(i++, definition.sourceCatalogSha256());
            statement.setString(i++, definition.strategy().name());
            setColumns(statement, i++, definition.columns());
            statement.setBytes(i++, java.util.Base64.getDecoder().decode(definition.outputSchemaBase64()));
            statement.setString(i++, definition.outputSchemaSha256());
            setInstant(statement, i++, definition.retentionUntil());
            statement.setString(i++, definition.pinOwner());
            setInstant(statement, i, now);
            one(statement, "create Training Dataset lifecycle");
        }
    }

    @Override
    public Optional<Version> find(Key key) {
        return transaction(connection -> find(connection, key, false));
    }

    @Override
    public Optional<Version> findExport(String tenantId, String jobId) {
        return transaction(connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT * FROM training_dataset_lifecycle WHERE tenant_id=? AND job_id=?")) {
                statement.setString(1, tenantId);
                statement.setString(2, jobId);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? Optional.of(mapVersion(rows, mapKey(rows))) : Optional.empty();
                }
            }
        });
    }

    @Override
    public List<Key> publicationCandidates(int limit, Instant now) {
        if (limit <= 0 || limit > 1000) {
            throw new IllegalArgumentException("Training Dataset publication batch must be bounded");
        }
        return transaction(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version
                    FROM training_dataset_lifecycle d
                    JOIN artifact_build_jobs j ON j.tenant_id=d.tenant_id AND j.job_id=d.job_id
                    WHERE d.state='PUBLISHING' AND d.retention_until>?
                    AND (d.publication_retry_at IS NULL OR d.publication_retry_at<=?)
                    AND j.state IN ('PUBLISHED','FAILED','CANCELLED')
                    ORDER BY d.updated_at,d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version LIMIT ?
                    """)) {
                setInstant(statement, 1, now);
                setInstant(statement, 2, now);
                statement.setInt(3, limit);
                var keys = new java.util.ArrayList<Key>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        keys.add(mapKey(rows));
                    }
                }
                return List.copyOf(keys);
            }
        });
    }

    @Override
    public void deferPublication(Key key, Instant nextAttempt) {
        transaction(connection -> {
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET publication_retry_at=?"
                            + WHERE_KEY + " AND state='PUBLISHING'")) {
                setInstant(statement, 1, nextAttempt);
                bindKey(statement, key, 2);
                statement.executeUpdate();
            }
            return null;
        });
    }

    @Override
    public List<Key> retentionCandidates(int limit, Instant now) {
        if (limit <= 0 || limit > 1000) {
            throw new IllegalArgumentException("Training Dataset retention batch must be bounded");
        }
        return transaction(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT tenant_id,catalog_name,schema_name,dataset_name,version
                    FROM training_dataset_lifecycle d WHERE retention_until<=?
                    AND state<>'RETIRED'
                    AND (cleanup_retry_at IS NULL OR cleanup_retry_at<=?)
                    AND (pin_state<>'INTENDED' OR state<>'RETIRING')
                    ORDER BY retention_until,tenant_id,catalog_name,schema_name,dataset_name,version LIMIT ?
                    """)) {
                setInstant(statement, 1, now);
                setInstant(statement, 2, now);
                statement.setInt(3, limit);
                var keys = new java.util.ArrayList<Key>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        keys.add(mapKey(rows));
                    }
                }
                return List.copyOf(keys);
            }
        });
    }

    @Override
    public Optional<Version> claimSourceRelease(Key key, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (version.state() != State.RETIRING || version.definition().retentionUntil().isAfter(now)) {
                return Optional.empty();
            }
            if (version.pinState() == PinState.RELEASING) {
                return Optional.of(version);
            }
            // INTENDED is an uncertain external commit; never race an unknown in-flight connector mutation.
            if (version.pinState() != PinState.PINNED) {
                return Optional.empty();
            }
            JdbcTrainingReadLeases.reconcileSnapshotVersion(connection, key, now);
            try (var statement = connection.prepareStatement("""
                    UPDATE training_dataset_lifecycle d SET pin_state='RELEASING',updated_at=?
                    """ + WHERE_KEY + """
                     AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r
                         WHERE r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                         AND r.schema_name=d.schema_name AND r.dataset_name=d.dataset_name
                         AND r.version=d.version AND r.state<>'DRAINED')
                     AND (job_id IS NULL OR EXISTS (SELECT 1 FROM artifact_build_jobs j
                        JOIN artifact_execution_routes route ON route.tenant_id=j.tenant_id AND route.job_id=j.job_id
                        WHERE j.tenant_id=d.tenant_id AND j.job_id=d.job_id
                        AND j.state IN ('PUBLISHED','FAILED','CANCELLED')
                        AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=route.execution_id)))
                    """)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                if (statement.executeUpdate() != 1) {
                    return Optional.empty();
                }
            }
            JdbcTrainingArtifactRetirement.retireExactExportManifest(connection, version);
            return Optional.of(require(connection, key, false));
        });
    }

    @Override
    public Version markSourceReleased(Key key, String pinOwner, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!version.definition().pinOwner().equals(pinOwner)
                    || (version.pinState() != PinState.RELEASING && version.pinState() != PinState.RELEASED)) {
                throw new IllegalStateException("Training Dataset source release differs from exact authorized claim");
            }
            if (version.pinState() == PinState.RELEASING) {
                try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET "
                        + "pin_state='RELEASED',state=CASE WHEN job_id IS NULL THEN 'RETIRED' "
                        + "ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
                    setInstant(statement, 1, now);
                    bindKey(statement, key, 2);
                    one(statement, "record source release");
                }
            }
            return require(connection, key, false);
        });
    }

    @Override
    public List<ArtifactReclaim> artifactReclaimCandidates(Key key, int limit, Instant now) {
        if (limit <= 0 || limit > 256) {
            throw new IllegalArgumentException("Training Dataset artifact reclaim batch must be bounded");
        }
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!canReclaim(version, now)) {
                return List.of();
            }
            try (var statement = connection.prepareStatement("""
                    SELECT job_id,page_id,object_id,opaque_uri,size_bytes,checksum_sha256,s3_version_id
                    FROM artifact_build_outputs
                    WHERE tenant_id=? AND job_id=? AND training_reclaimed_at IS NULL
                    AND s3_version_id IS NOT NULL AND object_role='TABULAR_DATA' AND object_scope='WORK_UNIT'
                    ORDER BY page_id,object_id LIMIT ?
                    """)) {
                statement.setString(1, key.id().tenantId());
                statement.setString(2, version.export().orElseThrow().jobId());
                statement.setInt(3, limit);
                var objects = new java.util.ArrayList<ArtifactReclaim>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        objects.add(new ArtifactReclaim(rows.getString("job_id"), rows.getString("page_id"),
                                rows.getString("object_id"), rows.getString("opaque_uri"), rows.getLong("size_bytes"),
                                rows.getString("checksum_sha256"), rows.getString("s3_version_id")));
                    }
                }
                return List.copyOf(objects);
            }
        });
    }

    @Override
    public boolean recordArtifactReclaimed(Key key, ArtifactReclaim receipt, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!canReclaim(version, now) || !version.export().orElseThrow().jobId().equals(receipt.jobId())) {
                return false;
            }
            try (var statement = connection.prepareStatement("""
                    UPDATE artifact_build_outputs SET training_reclaimed_at=COALESCE(training_reclaimed_at,?)
                    WHERE tenant_id=? AND job_id=? AND page_id=? AND object_id=? AND opaque_uri=?
                    AND size_bytes=? AND checksum_sha256=? AND s3_version_id=?
                    AND object_role='TABULAR_DATA' AND object_scope='WORK_UNIT'
                    """)) {
                setInstant(statement, 1, now);
                statement.setString(2, key.id().tenantId());
                statement.setString(3, receipt.jobId());
                statement.setString(4, receipt.pageId());
                statement.setString(5, receipt.objectId());
                statement.setString(6, receipt.uri());
                statement.setLong(7, receipt.sizeBytes());
                statement.setString(8, receipt.checksumSha256());
                statement.setString(9, receipt.s3VersionId());
                return statement.executeUpdate() == 1;
            }
        });
    }

    @Override
    public Version finishRetirement(Key key, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!canReclaim(version, now)) {
                return version;
            }
            // A failed/previous attempt may have written an unacknowledged object. Its lack of
            // receipt is an explicit operational hold, not authority to enumerate/delete a prefix.
            try (var statement = connection.prepareStatement("""
                    UPDATE training_dataset_lifecycle d SET state='RETIRED',updated_at=?
                    """ + WHERE_KEY + """
                     AND NOT EXISTS (SELECT 1 FROM artifact_build_outputs o
                        WHERE o.tenant_id=d.tenant_id AND o.job_id=d.job_id AND o.training_reclaimed_at IS NULL)
                     AND NOT EXISTS (SELECT 1 FROM artifact_build_pages p
                        WHERE p.tenant_id=d.tenant_id AND p.job_id=d.job_id
                        AND p.attempt_id>=0 AND (p.state<>'SUCCEEDED' OR p.attempt_id>0))
                    """)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                statement.executeUpdate();
            }
            return require(connection, key, false);
        });
    }

    @Override
    public void deferRetention(Key key, Instant nextAttempt) {
        transaction(connection -> {
            require(connection, key, true);
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET cleanup_retry_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, nextAttempt);
                bindKey(statement, key, 2);
                one(statement, "schedule retention retry");
            }
            return null;
        });
    }

    private static boolean canReclaim(Version version, Instant now) {
        return version.state() == State.RETIRING && version.pinState() == PinState.RELEASED
                && version.export().isPresent() && !version.definition().retentionUntil().isAfter(now);
    }

    @Override
    public Version reservePublication(Key key, Intent intent, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            Version version = require(connection, key, true);
            requireUnexpired(version, now);
            if (version.state() == State.PUBLISHING || version.state() == State.PUBLISHED) {
                requireIntent(version, intent);
                return version;
            }
            if (version.state() != State.DEFINED) {
                throw new IllegalStateException("Training Dataset version cannot begin publication");
            }
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED',"
                            + "publication_principal=?,authorization_scope_bytes=?,updated_at=?" + WHERE_KEY)) {
                statement.setString(1, intent.principal());
                statement.setBytes(2, DeferredAuthorizationScopeCodec.encode(intent.authorizationScope()));
                setInstant(statement, 3, now);
                bindKey(statement, key, 4);
                one(statement, "reserve Training Dataset pin");
            }
            return require(connection, key, false);
        });
    }

    @Override
    public Version markPinned(Key key, Intent intent, java.util.function.Consumer<Definition> pinEffect, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            Version version = require(connection, key, true);
            requireIntent(version, intent);
            requireUnexpired(version, now);
            if (version.state() != State.PUBLISHING) {
                throw new IllegalStateException("Training Dataset publication is no longer open");
            }
            if (version.pinState() == PinState.PINNED) {
                return version;
            }
            if (version.pinState() != PinState.INTENDED) {
                throw new IllegalStateException("Training Dataset has no live pin intent");
            }
            // Intent was committed before this operation. Keep lifecycle serialization across the
            // connector CAS; an uncertain transaction leaves INTENDED for explicit reconciliation.
            pinEffect.accept(version.definition());
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET pin_state='PINNED',updated_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                one(statement, "confirm Training Dataset pin");
            }
            return require(connection, key, false);
        });
    }

    @Override
    public Version bindExport(Key key, CatalogExportRequest request, GenerationJob job,
            GenerationDispatchSpec dispatch, List<GenerationPage> pages, String storageAuthorityBase64, Instant now) {
        return transaction(connection -> {
            authority.requireCurrent(connection, dispatch);
            Version version = require(connection, key, true);
            if (version.definition().strategy() != ReadStrategy.MATERIALIZED) {
                throw new IllegalStateException("Snapshot Dataset cannot bind an export realization");
            }
            requireIntent(version, new Intent(dispatch.principal(), dispatch.authorizationScope()));
            requireUnexpired(version, now);
            var export = new Export(job.artifactId(), job.stagingGeneration(), job.jobId(), storageAuthorityBase64);
            requireExportIdentity(key, version, request, job, dispatch, export);
            if (version.export().isPresent()) {
                if (!version.export().orElseThrow().equals(export)) {
                    throw new IllegalStateException("Training Dataset version already owns a different export");
                }
                return version;
            }
            if (version.state() != State.PUBLISHING || version.pinState() != PinState.PINNED) {
                throw new IllegalStateException("Training Dataset export requires its confirmed source pin");
            }
            jobs.createJob(connection, job, dispatch, pages);
            JdbcCatalogExportJobInsertion.insert(connection, request);
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle "
                    + "SET artifact_id=?,generation=?,job_id=?,storage_authority_bytes=?,updated_at=?" + WHERE_KEY)) {
                statement.setString(1, export.artifactId());
                statement.setString(2, export.generation());
                statement.setString(3, export.jobId());
                statement.setBytes(4, java.util.Base64.getDecoder().decode(export.storageAuthorityBase64()));
                setInstant(statement, 5, now);
                bindKey(statement, key, 6);
                one(statement, "bind Training Dataset export");
            }
            return require(connection, key, false);
        });
    }

    private static void requireExportIdentity(Key key, Version version, CatalogExportRequest request,
            GenerationJob job, GenerationDispatchSpec dispatch, Export export) {
        if (!matchesCatalogTarget(key, request)
                || !matchesExportJob(key, request, job, dispatch, export)
                || !matchesPinnedSource(version, job)) {
            throw new IllegalArgumentException("Training Dataset export identity differs from its pinned definition");
        }
    }

    private static boolean matchesCatalogTarget(Key key, CatalogExportRequest request) {
        var id = key.id();
        return request.objectKind() == CatalogExportKind.TRAINING_DATASET
                && id.tenantId().equals(request.tenantId())
                && id.catalogName().equals(request.catalogName())
                && id.schemaName().equals(request.schemaName())
                && id.datasetName().equals(request.objectName())
                && key.version() == request.objectVersion();
    }

    private static boolean matchesExportJob(Key key, CatalogExportRequest request, GenerationJob job,
            GenerationDispatchSpec dispatch, Export export) {
        return key.id().tenantId().equals(job.tenantId())
                && key.id().tenantId().equals(dispatch.tenantId())
                && export.jobId().equals(request.jobId())
                && export.jobId().equals(dispatch.jobId())
                && export.artifactId().equals(request.artifactId())
                && export.generation().equals(request.generation())
                && dispatch.principal().equals(request.requestedBy())
                && request.dependencySha256().equals(job.dependencySet().sha256())
                && org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT
                        .equals(job.artifactType())
                && job.executionKind() == org.pangrova.generation.api.enums.GenerationExecutionKind.EXPORT;
    }

    private static boolean matchesPinnedSource(Version version, GenerationJob job) {
        return version.definition().source().id().equals(job.sourceId())
                && version.definition().source().snapshot().equals(job.sourceSnapshot())
                && job.dependencySet().hasOutputSchema(job.sourceId(), job.sourceSnapshot(),
                        version.definition().outputSchemaSha256());
    }

    @Override
    public Version markSnapshotPublished(Key key, SnapshotPublication publication, Intent intent, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            var version = require(connection, key, true);
            requireIntent(version, intent);
            requireUnexpired(version, now);
            if (version.definition().strategy() != ReadStrategy.SNAPSHOT || version.export().isPresent()
                    || version.pinState() != PinState.PINNED) {
                throw new IllegalStateException("Snapshot publication requires its exact retained logical source");
            }
            requireSnapshotManifest(connection, version, publication, intent);
            if (version.state() == State.PUBLISHED) {
                if (!version.snapshot().orElseThrow().manifestSha256().equals(publication.manifestSha256())
                        || !version.snapshot().orElseThrow().sourceReadIdentity()
                                .equals(publication.sourceReadIdentity())) {
                    throw new IllegalStateException("Published snapshot Dataset identity changed");
                }
                return version;
            }
            if (version.state() != State.PUBLISHING) {
                throw new IllegalStateException("Snapshot publication is no longer open");
            }
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET state='PUBLISHED',"
                    + "snapshot_manifest_sha256=?,snapshot_source_identity=?,snapshot_published_at=?,updated_at=?"
                    + WHERE_KEY)) {
                statement.setString(1, publication.manifestSha256());
                statement.setString(2, publication.sourceReadIdentity());
                setInstant(statement, 3, publication.publishedAt());
                setInstant(statement, 4, now);
                bindKey(statement, key, 5);
                one(statement, "publish retained snapshot Dataset");
            }
            return require(connection, key, false);
        });
    }

    private static void requireSnapshotManifest(Connection connection, Version version,
            SnapshotPublication publication, Intent intent) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM training_dataset_versions" + WHERE_KEY)) {
            bindKey(statement, version.definition().key(), 1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Logical Dataset definition disappeared");
                var logical = JdbcFeatureCatalogStore.mapDataset(rows);
                String expected = TrainingDatasetLifecycleStore.snapshotManifestSha256(version.definition(), logical,
                        intent.principal(), DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                        publication.sourceReadIdentity());
                if (!expected.equals(publication.manifestSha256())) {
                    throw new IllegalStateException("Logical Dataset manifest differs from exact persisted definition");
                }
            }
        }
    }

    @Override
    public Version markPublished(Key key, GenerationManifest manifest, Intent intent, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            Version version = require(connection, key, true);
            requireIntent(version, intent);
            requireUnexpired(version, now);
            var export = version.export().orElseThrow();
            JdbcTrainingReadIndex.requirePublishedIdentity(connection, key, version, export, manifest);
            var publication = new Published(manifest.manifestSha256(), version.definition().outputSchemaSha256(),
                    manifest.rowCount(), manifest.objectCount(), manifest.totalBytes(), manifest.publishedAt());
            if (version.state() == State.PUBLISHED) {
                if (!version.published().orElseThrow().equals(publication)) {
                    throw new IllegalStateException("Published Training Dataset manifest changed");
                }
                if (JdbcTrainingReadIndex.header(connection, version, JdbcTrainingReadIndex.Lock.NONE) == null) {
                    JdbcTrainingReadIndex.recordHeader(connection, version,
                            JdbcTrainingReadIndex.build(connection, version, manifest));
                }
                return version;
            }
            if (version.state() != State.PUBLISHING || version.pinState() != PinState.PINNED) {
                throw new IllegalStateException("Training Dataset cannot publish without its live confirmed pin");
            }
            var index = JdbcTrainingReadIndex.build(connection, version, manifest);
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET state='PUBLISHED',"
                    + "manifest_sha256=?,manifest_schema_sha256=?,manifest_row_count=?,manifest_object_count=?,"
                    + "manifest_total_bytes=?,published_at=?,updated_at=?" + WHERE_KEY)) {
                statement.setString(1, publication.manifestSha256());
                statement.setString(2, publication.schemaSha256());
                statement.setLong(3, publication.rowCount());
                statement.setLong(4, publication.objectCount());
                statement.setLong(5, publication.totalBytes());
                setInstant(statement, 6, publication.publishedAt());
                setInstant(statement, 7, now);
                bindKey(statement, key, 8);
                one(statement, "publish Training Dataset");
            }
            JdbcTrainingReadIndex.recordHeader(connection, version, index);
            return require(connection, key, false);
        });
    }

    @Override
    public IndexedPage indexedPage(Key key, GenerationManifest manifest, Intent intent, long start, long stop,
            long maxBytes, int maxObjects, Instant now) {
        return JdbcTrainingReadIndex.load(connections, authority, key, manifest, intent,
                start, stop, maxBytes, maxObjects, now);
    }

    @Override
    public Version markFailed(Key key, String jobId, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (version.state() == State.PUBLISHING
                    && version.export().map(Export::jobId).filter(jobId::equals).isPresent()) {
                try (var statement = connection.prepareStatement("""
                        UPDATE training_dataset_lifecycle d SET state='FAILED',updated_at=?
                        """ + WHERE_KEY + """
                         AND EXISTS (SELECT 1 FROM artifact_build_jobs j WHERE j.tenant_id=d.tenant_id
                         AND j.job_id=d.job_id AND j.state IN ('FAILED','CANCELLED'))
                        """)) {
                    setInstant(statement, 1, now);
                    bindKey(statement, key, 2);
                    statement.executeUpdate();
                }
            }
            return require(connection, key, false);
        });
    }

    @Override
    public Version retire(Key key, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (version.state() == State.RETIRING || version.state() == State.RETIRED) {
                return version;
            }
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET state=CASE WHEN pin_state='ABSENT' "
                            + "THEN 'RETIRED' ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                one(statement, "retire Training Dataset");
            }
            return require(connection, key, false);
        });
    }

    @Override
    public ReadLease prepareRead(ReadRequest request, Intent intent, Instant now) {
        return reads.prepare(request, intent, now);
    }

    @Override
    public boolean reconcileSnapshotRead(ReadRequest request, Instant now) {
        return reads.reconcileSnapshot(request, now);
    }

    @Override
    public Optional<ReadLease> findRead(String tenantId, String readId) {
        return reads.find(tenantId, readId);
    }

    @Override
    public Optional<ReadLease> findReadByExecution(String readId) {
        return reads.findByExecution(readId);
    }

    @Override
    public boolean activateRead(ReadRequest request, Instant now) {
        return reads.activate(request, now);
    }

    @Override
    public Optional<ReadLease> requestClose(String tenantId, String readId, String principal, Instant now) {
        return reads.close(tenantId, readId, principal, now);
    }

    @Override
    public boolean recordDrained(ReadRequest request, Instant now) {
        return reads.drained(request, now);
    }

    private void authorize(Connection connection, Key key, Intent intent) throws SQLException {
        authority.requireCurrent(connection, key.id().tenantId(), intent.principal(), intent.authorizationScope());
    }

    static void requireIntent(Version version, Intent intent) {
        var expected = version.intent().orElseThrow(
                () -> new IllegalStateException("Training Dataset has no authenticated publication intent"));
        if (!expected.principal().equals(intent.principal())
                || !Arrays.equals(DeferredAuthorizationScopeCodec.encode(expected.authorizationScope()),
                        DeferredAuthorizationScopeCodec.encode(intent.authorizationScope()))) {
            throw new IllegalStateException("Training Dataset publication authority differs from immutable intent");
        }
    }

    static void requireUnexpired(Version version, Instant now) {
        if (!version.definition().retentionUntil().isAfter(now)) {
            throw new IllegalStateException("Training Dataset retention promise has expired");
        }
    }

    static Version require(Connection connection, Key key, boolean lock) throws SQLException {
        return find(connection, key, lock).orElseThrow(
                () -> new IllegalStateException("Training Dataset lifecycle does not exist"));
    }

    private static Optional<Version> find(Connection connection, Key key, boolean lock) throws SQLException {
        try (var statement = lock
                ? connection.prepareStatement("SELECT * FROM training_dataset_lifecycle" + WHERE_KEY + " FOR UPDATE")
                : connection.prepareStatement("SELECT * FROM training_dataset_lifecycle" + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapVersion(rows, key));
            }
        }
    }

    private static Key mapKey(ResultSet row) throws SQLException {
        return new Key(new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                row.getString("tenant_id"), row.getString("catalog_name"), row.getString("schema_name"),
                row.getString("dataset_name")), row.getLong("version"));
    }

    private static Version mapVersion(ResultSet row, Key key) throws SQLException {
        var definition = new Definition(key, new Source(row.getString("source_id"),
                row.getString("source_snapshot"), row.getString("source_format"), row.getString("source_uuid"),
                row.getString("source_location"), row.getString("source_schema_fingerprint")),
                columns(row, "columns_json"),
                java.util.Base64.getEncoder().encodeToString(row.getBytes("output_schema_bytes")),
                row.getString("output_schema_sha256"), getInstant(row, "retention_until"), row.getString("pin_owner"),
                ReadStrategy.valueOf(row.getString("read_strategy")), row.getString("source_catalog_sha256"));
        var bytes = row.getBytes("authorization_scope_bytes");
        Optional<Intent> intent = bytes == null ? Optional.empty() : Optional.of(new Intent(
                row.getString("publication_principal"), DeferredAuthorizationScopeCodec.decode(bytes)));
        Optional<Export> export = row.getString("job_id") == null ? Optional.empty() : Optional.of(new Export(
                row.getString("artifact_id"), row.getString("generation"), row.getString("job_id"),
                java.util.Base64.getEncoder().encodeToString(row.getBytes("storage_authority_bytes"))));
        Optional<Published> published = row.getString("manifest_sha256") == null ? Optional.empty()
                : Optional.of(new Published(row.getString("manifest_sha256"), row.getString("manifest_schema_sha256"),
                        row.getLong("manifest_row_count"), row.getLong("manifest_object_count"),
                        row.getLong("manifest_total_bytes"), getInstant(row, "published_at")));
        Optional<SnapshotPublication> snapshot = row.getString("snapshot_manifest_sha256") == null
                ? Optional.empty() : Optional.of(new SnapshotPublication(row.getString("snapshot_manifest_sha256"),
                        row.getString("snapshot_source_identity"), getInstant(row, "snapshot_published_at")));
        return new Version(definition, State.valueOf(row.getString("state")),
                PinState.valueOf(row.getString("pin_state")),
                intent, export, published, snapshot);
    }

    static int bindKey(PreparedStatement statement, Key key, int i) throws SQLException {
        statement.setString(i++, key.id().tenantId());
        statement.setString(i++, key.id().catalogName());
        statement.setString(i++, key.id().schemaName());
        statement.setString(i++, key.id().datasetName());
        statement.setLong(i++, key.version());
        return i;
    }

    static List<String> columns(ResultSet row, String name) throws SQLException {
        try {
            var node = CanonicalJsonMapper.readTree(row.getString(name));
            if (!node.isArray()) {
                throw new IllegalStateException("Invalid Training Dataset columns");
            }
            var values = new java.util.ArrayList<String>();
            for (var value : node) {
                if (!value.isTextual()) {
                    throw new IllegalStateException("Invalid Training Dataset column");
                }
                values.add(value.textValue());
            }
            return List.copyOf(values);
        } catch (JsonProcessingException invalid) {
            throw new SQLException("Invalid Training Dataset columns", invalid);
        }
    }

    static void setColumns(PreparedStatement statement, int index, List<String> columns) throws SQLException {
        try {
            statement.setObject(index, CanonicalJsonMapper.writeValueAsString(columns), Types.OTHER);
        } catch (JsonProcessingException invalid) {
            throw new SQLException("Invalid Training Dataset columns", invalid);
        }
    }

    static void one(PreparedStatement statement, String operation) throws SQLException {
        if (statement.executeUpdate() != 1) {
            throw new IllegalStateException("Training Dataset transaction failed to " + operation);
        }
    }

    private <T> T transaction(Transaction<T> work) {
        return transaction(connections, work);
    }

    static <T> T transaction(DataSource source, Transaction<T> work) {
        return transaction(source::getConnection, work);
    }

    static <T> T transaction(ConnectionSource source, Transaction<T> work) {
        try (Connection connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new AiControlException("Training Dataset transaction failed", failure);
        }
    }

    @FunctionalInterface
    interface ConnectionSource {
        Connection getConnection() throws SQLException;
    }

    @FunctionalInterface
    interface Transaction<T> {
        T run(Connection connection) throws SQLException;
    }
}
