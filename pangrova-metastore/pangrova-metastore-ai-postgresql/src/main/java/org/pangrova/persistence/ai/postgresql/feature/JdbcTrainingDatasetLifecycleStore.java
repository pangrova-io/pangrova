package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.common.file.ExactObjectRevision;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.exception.AiControlException;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetDerivedMediaOutput;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.ai.control.feature.DatasetPhysicalSourceVector;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.ai.postgresql.enums.TrainingReadLock;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.security.api.authorization.AuthorizationPublication;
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
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** PostgreSQL owns immutable training definitions, publish intents and version/read fences. */
public final class JdbcTrainingDatasetLifecycleStore
        implements TrainingDatasetLifecycleStore, DatasetPhysicalManifest.Store {
    static final String WHERE_KEY =
            " WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?";
    // The primary source is a durable enrolled member, never reconstructed from a scalar prototype row.
    static final String HAS_PRIMARY_HOLD = """
            EXISTS (SELECT 1 FROM dataset_source_retention_members m
                WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
                    (d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version)
                AND m.ordinal=0 AND m.source_id=d.source_id AND m.source_snapshot=d.source_snapshot
                AND m.source_format=d.source_format AND m.source_uuid=d.source_uuid
                AND m.source_location=d.source_location AND m.source_schema_fingerprint=d.source_schema_fingerprint
                AND m.source_catalog_sha256=d.source_catalog_sha256 AND m.pin_owner=d.pin_owner)
            """;
    private static final String SELECT_VERSION = "SELECT d.*," + HAS_PRIMARY_HOLD
            + " AS has_primary_hold FROM training_dataset_lifecycle d";
    private final AtomicInteger metadataReclaimTurn = new AtomicInteger();
    private final ConnectionSource connections;
    private final AuthorizationPublication publicationOrder;
    private final GenerationJobSubmissionTransactions jobs;
    private final GenerationTransactionAuthority authority;
    private final JdbcTrainingReadLeases reads;

    /** Uses the current artifact and query transaction fences supplied by process assembly. */
    public JdbcTrainingDatasetLifecycleStore(DataSource dataSource, GenerationJobSubmissionTransactions jobs,
            GenerationTransactionAuthority authority,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence executionFence) {
        connections = Objects.requireNonNull(dataSource)::getConnection;
        publicationOrder = AuthorizationTransactionGate.order(dataSource);
        this.jobs = Objects.requireNonNull(jobs);
        this.authority = Objects.requireNonNull(authority);
        reads = new JdbcTrainingReadLeases(dataSource, authority, Objects.requireNonNull(executionFence));
    }

    @Override
    public AuthorizationPublication authorizationPublication() {
        return publicationOrder;
    }

    @Override
    public Version createWithSources(TrainingDatasetVersion catalogVersion, Definition definition,
            List<DatasetSourceHold> input, boolean ifNotExists, Instant now) {
        var holds = DatasetSourceHold.validate(input, definition, catalogVersion.sourceSnapshots());
        var multiMedia = org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.multi(
                CanonicalJsonMapper.readValueUnchecked(catalogVersion.definitionJson(),
                        com.fasterxml.jackson.databind.JsonNode.class));
        if (multiMedia && !definition.publicSnapshotVector()) {
            throw new IllegalArgumentException("Multi-source external media requires its original public vector");
        }
        if (!definition.key().equals(new Key(catalogVersion.id(), catalogVersion.version()))
                || !definition.retentionUntil().isAfter(now)) {
            throw new IllegalArgumentException("Training Dataset definition and source identity differ or expired");
        }
        try {
            return transaction(connection -> {
                var existing = find(connection, definition.key(), true);
                if (existing.isPresent()) {
                    return JdbcDatasetDefinitions.acceptExisting(connection, existing.orElseThrow(),
                            catalogVersion, definition, holds, ifNotExists);
                }
                JdbcFeatureCatalogStore.insertTrainingDataset(connection, catalogVersion);
                JdbcDatasetDefinitions.insertDefinition(connection, definition, now);
                JdbcDatasetSourceHolds.insert(connection, definition.key(), holds);
                JdbcDatasetExternalMediaRoots.stageInlineDeclaration(
                        connection, definition.key(), catalogVersion.definitionJson());
                return require(connection, definition.key(), false);
            });
        } catch (AiControlException possibleRace) {
            if (ifNotExists && possibleRace.getCause() instanceof SQLException sql
                    && "23505".equals(sql.getSQLState())) {
                return transaction(connection -> JdbcDatasetDefinitions.acceptExisting(connection,
                        require(connection, definition.key(), true), catalogVersion, definition, holds, true));
            }
            throw possibleRace;
        }
    }

    @Override
    public DatasetMediaPageDeclaration.Progress mediaDeclarationProgress(Key key, String principal, Instant now) {
        return transaction(connection -> {
            var version = require(connection, key, false);
            requireUnexpired(version, now);
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            if (!principal.equals(logical.ownerPrincipal())) {
                throw new IllegalStateException("Paged media progress requires its original Dataset owner");
            }
            var header = pagedHeader(connection, key);
            boolean qualityRequired = DatasetPagedMediaQualityDeclaration.isPaged(
                    CanonicalJsonMapper.readValueUnchecked(
                            logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class)
                            .get("external_media_quality"));
            try (var query = connection.prepareStatement(
                    "SELECT state,media_declared_pages,media_proved_pages,media_authority_generation,"
                            + "media_authority_checked_pages,media_quality_proved_pages,media_quality_scanned_members "
                            + "FROM training_dataset_lifecycle"
                            + WHERE_KEY)) {
                bindKey(query, key, 1);
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("Original media declaration is unavailable");
                    return new DatasetMediaPageDeclaration.Progress(
                            header, rows.getInt(2), rows.getInt(3), rows.getString(1), rows.getLong(4), rows.getInt(5),
                            rows.getInt(6), qualityRequired, rows.getInt(7),
                            JdbcDatasetDerivedMediaAuthority.progress(connection, key));
                }
            }
        });
    }

    private static DatasetMediaPageDeclaration.Header pagedHeader(Connection connection, Key key)
            throws SQLException {
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var definition = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                com.fasterxml.jackson.databind.JsonNode.class);
        return DatasetMediaPageDeclaration.readHeader(definition.get("external_media"));
    }

    private Version requirePagedProofOwner(Connection connection, Key key, Intent intent, Instant now)
            throws SQLException {
        authorize(connection, key, intent);
        var version = require(connection, key, true);
        requireIntent(version, intent);
        requireUnexpired(version, now);
        if (version.state() != TrainingDatasetState.PUBLISHING || version.pinState() != TrainingDatasetPinState.PINNED
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalStateException("Paged media proof requires the original publishing retained source");
        }
        return version;
    }

    private static void requireDerivedOutputPage(Connection connection, Key key,
            DatasetMediaPageDeclaration.Header header, DatasetExternalMediaManifest.Declaration declaration,
            DatasetExternalMediaManifest proof) throws SQLException {
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var document = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                com.fasterxml.jackson.databind.JsonNode.class);
        var recipe = document.get("external_media_derivation");
        if (recipe != null) {
            DatasetDerivedMediaOutput.requireHeader(recipe, header);
            DatasetDerivedMediaOutput.requireCompletePage(declaration);
            if (proof != null) DatasetDerivedMediaOutput.requireProofPage(proof);
        }
    }

    @Override
    public DatasetMediaPageDeclaration.AuthorityCheck beginPagedMediaAuthority(
            Key key, Intent intent, String subjectSha256, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            requirePagedProofOwner(connection, key, intent, now);
            return JdbcDatasetPagedMediaAuthorization.begin(connection, key, subjectSha256);
        });
    }

    @Override
    public DatasetMediaPageDeclaration.Page pagedMediaAuthorityPage(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            requirePagedProofOwner(connection, key, intent, now);
            var current = JdbcDatasetPagedMediaAuthorization.require(connection, key, expected);
            if (current.checkedPages() >= current.provedPages()) {
                throw new IllegalStateException("No original proved page needs a current Stage check");
            }
            return JdbcDatasetExternalMediaRoots.pagedDeclaration(connection, key, pagedHeader(connection, key),
                    current.checkedPages()).orElseThrow();
        });
    }

    @Override
    public DatasetMediaPageDeclaration.AuthorityCheck recordPagedMediaAuthority(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, int ordinal, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requirePagedProofOwner(connection, key, intent, now);
            var page = JdbcDatasetExternalMediaRoots.pagedDeclaration(
                    connection, key, pagedHeader(connection, key), ordinal).orElseThrow();
            requireOriginalPagedSourceAssociation(connection, key, page.declaration());
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), page.declaration());
            return JdbcDatasetPagedMediaAuthorization.record(connection, key, expected, ordinal);
        });
    }

    @Override
    public Optional<DatasetPagedMediaQualityDeclaration.ProofPage> nextPagedQualityProof(
            Key key, Intent intent, DatasetMediaPageDeclaration.AuthorityCheck currentAuthority, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requirePagedProofOwner(connection, key, intent, now);
            var checkedAuthority = JdbcDatasetPagedMediaAuthorization.require(connection, key, currentAuthority);
            int ordinal = JdbcDatasetPagedMediaQualityProof.provedPages(connection, key);
            if (ordinal >= checkedAuthority.provedPages()) return Optional.empty();
            if (ordinal >= checkedAuthority.checkedPages()) {
                throw new IllegalStateException("Original Stage authority must cover the exact quality proof page");
            }
            return Optional.of(qualityProofPage(connection, key, version, ordinal));
        });
    }

    @Override
    public int recordPagedQualityProof(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck currentAuthority, int ordinal,
            java.util.Map<String, String> verifiedSlices, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requirePagedProofOwner(connection, key, intent, now);
            var checkedAuthority = JdbcDatasetPagedMediaAuthorization.require(connection, key, currentAuthority);
            if (ordinal < 0 || ordinal >= checkedAuthority.checkedPages()) {
                throw new IllegalStateException("Original Stage authority must cover the exact quality proof page");
            }
            var page = qualityProofPage(connection, key, version, ordinal);
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), page.declaration().declaration());
            return JdbcDatasetPagedMediaQualityProof.record(connection, key, checkedAuthority, page, verifiedSlices);
        });
    }

    @Override
    public DatasetMediaPageDeclaration.AuthorityCheck beginPublishedQualityAuthority(
            Key key, String root, String principal, String subject, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            requirePublishedQualityOwner(connection, key, root, principal, now);
            return JdbcDatasetPagedMediaAuthorization.begin(connection, key, subject);
        });
    }

    @Override
    public DatasetMediaPageDeclaration.AuthorityCheck recordPublishedQualityAuthority(Key key, String root,
            String principal, DatasetMediaPageDeclaration.AuthorityCheck expected, int ordinal, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requirePublishedQualityOwner(connection, key, root, principal, now);
            var page = qualityProofPage(connection, key, version, ordinal);
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), page.declaration().declaration());
            return JdbcDatasetPagedMediaAuthorization.record(connection, key, expected, ordinal);
        });
    }

    private Version requirePublishedQualityOwner(Connection connection, Key key, String root,
            String principal, Instant now) throws SQLException {
        var version = require(connection, key, true);
        requireUnexpired(version, now);
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        if (!principal.equals(logical.ownerPrincipal()) || version.state() != TrainingDatasetState.PUBLISHED
                || version.pinState() != TrainingDatasetPinState.PINNED
                || JdbcDatasetExternalMediaRoots.quality(connection, key).filter(
                        receipt -> receipt.algorithm().equals(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V2)
                            && receipt.proofRootSha256().equals(root)).isEmpty()) {
            throw new IllegalStateException("Published paged quality requires its original retained owner");
        }
        return version;
    }

    @Override
    public boolean advancePagedQualityScan(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck currentAuthority, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            requirePagedProofOwner(connection, key, intent, now);
            JdbcDatasetPagedMediaAuthorization.requireSeal(connection, key, currentAuthority);
            return JdbcDatasetPagedMediaQualityProof.advanceScan(connection, key);
        });
    }

    private static DatasetPagedMediaQualityDeclaration.ProofPage qualityProofPage(
            Connection connection, Key key, Version version, int ordinal) throws SQLException {
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var definition = CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        var header = DatasetMediaPageDeclaration.readHeader(definition.get("external_media"));
        var quality = DatasetPagedMediaQualityDeclaration.readHeader(definition.get("external_media_quality"), header);
        return JdbcDatasetExternalMediaRoots.pagedQualityProofPage(connection, key, header, quality, ordinal,
                logical.definitionSha256(), version.definition().retentionUntil());
    }

    @Override
    public Optional<DatasetMediaPageDeclaration.Page> nextPagedMediaProof(Key key, Intent intent, Instant now) {
        return transaction(connection -> {
            requirePagedProofOwner(connection, key, intent, now);
            var header = pagedHeader(connection, key);
            int ordinal = JdbcDatasetExternalMediaRoots.provedPages(connection, key);
            if (ordinal == header.pageCount()) return Optional.empty();
            return Optional.of(JdbcDatasetExternalMediaRoots.pagedDeclaration(connection, key, header, ordinal)
                    .orElseThrow());
        });
    }

    @Override
    public void requirePagedMediaPublicationCustody(Key key, Intent intent, int ordinal, Instant now) {
        transaction(connection -> {
            var version = requirePagedProofOwner(connection, key, intent, now);
            var page = JdbcDatasetExternalMediaRoots.pagedDeclaration(
                    connection, key, pagedHeader(connection, key), ordinal).orElseThrow();
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), page.declaration());
            return null;
        });
    }

    @Override
    public void recordPagedMediaProof(Key key, Intent intent, int ordinal,
            DatasetExternalMediaManifest proof, Instant now) {
        transaction(connection -> {
            var version = requirePagedProofOwner(connection, key, intent, now);
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            var header = pagedHeader(connection, key);
            var page = JdbcDatasetExternalMediaRoots.pagedDeclaration(connection, key, header, ordinal).orElseThrow();
            if (!Sha256Digests.equalSha256(logical.definitionSha256(), proof.definitionSha256())
                    || !version.definition().retentionUntil().equals(proof.retainThrough())) {
                throw new IllegalStateException("Media proof differs from its immutable original Dataset");
            }
            requireOriginalPagedSourceAssociation(connection, key, page.declaration());
            page.declaration().require(proof);
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), page.declaration());
            requireDerivedOutputPage(connection, key, header, page.declaration(), proof);
            JdbcDatasetExternalMediaRoots.commitPagedProof(connection, key, ordinal, proof);
            return null;
        });
    }

    private static void requireOriginalPagedSourceAssociation(Connection connection, Key key,
            DatasetExternalMediaManifest.Declaration declaration) throws SQLException {
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var document = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                com.fasterxml.jackson.databind.JsonNode.class);
        org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.requirePage(document, declaration);
    }

    @Override
    public Optional<DatasetMediaPageDeclaration.Page> externalMediaDeclarationPage(Key key, int ordinal) {
        return transaction(connection -> JdbcDatasetExternalMediaRoots.pagedDeclaration(
                connection, key, pagedHeader(connection, key), ordinal));
    }

    @Override
    public Optional<Integer> externalMediaDeclarationOrdinal(Key key, String memberId) {
        return transaction(connection -> JdbcDatasetExternalMediaRoots.declarationOrdinal(connection, key, memberId));
    }

    @Override
    public void appendMediaDeclarationPage(Key key, String definitionSha256, String principal,
            DatasetMediaPageDeclaration.Page page, Instant now) {
        transaction(connection -> {
            var version = require(connection, key, true);
            requireUnexpired(version, now);
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            if (version.state() != TrainingDatasetState.DEFINED || !principal.equals(logical.ownerPrincipal())
                    || !Sha256Digests.equalSha256(definitionSha256, logical.definitionSha256())) {
                throw new IllegalStateException("Dataset declaration intake requires its original unsealed owner");
            }
            var definition = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                    com.fasterxml.jackson.databind.JsonNode.class);
            var header = DatasetMediaPageDeclaration.readHeader(definition.get("external_media"));
            org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.requirePage(
                    definition, page.declaration());
            var qualityNode = definition.get("external_media_quality");
            var quality = qualityNode == null ? null
                    : DatasetPagedMediaQualityDeclaration.readHeader(qualityNode, header);
            if ((page.quality() == null) != (quality == null)) {
                throw new IllegalStateException("Quality declaration requires its original exact media page");
            }
            requireDerivedOutputPage(connection, key, header, page.declaration(), null);
            JdbcDatasetExternalMediaRoots.appendPagedDeclaration(connection, key, header, page, quality);
            return null;
        });
    }

    @Override
    public Optional<Version> find(Key key) {
        return transaction(connection -> find(connection, key, false));
    }

    @Override
    public Optional<Version> findExport(String tenantId, String jobId) {
        return transaction(connection -> {
            try (var statement = connection.prepareStatement(
                    SELECT_VERSION + " WHERE tenant_id=? AND job_id=?")) {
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
                    AND j.state IN ('PUBLISHED','FAILED','CANCELLED') AND
                    """ + HAS_PRIMARY_HOLD + """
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
            require(connection, key, true);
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
                    FROM training_dataset_lifecycle d WHERE GREATEST(retention_until,cleanup_retry_at)<=?
                    AND state<>'RETIRED' AND
                    """ + HAS_PRIMARY_HOLD + """
                    ORDER BY GREATEST(retention_until,cleanup_retry_at),tenant_id,catalog_name,
                        schema_name,dataset_name,version
                    LIMIT ?
                    """)) {
                setInstant(statement, 1, now);
                statement.setInt(2, limit);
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
    public List<SourceReleaseClaim> claimSourceReleases(Key key, Instant now) {
        return transaction(connection -> JdbcDatasetSourceRetirement.claim(connection, key, now));
    }

    @Override
    public Version acknowledgeSourceRelease(SourceReleaseClaim claim, Instant now) {
        return transaction(connection -> JdbcDatasetSourceRetirement.acknowledge(connection, claim, now));
    }

    @Override
    public List<ArtifactReclaim> artifactReclaimCandidates(Key key, int limit, Instant now,
            Optional<GenerationManifest> publishedManifest) {
        if (limit <= 0 || limit > 256) {
            throw new IllegalArgumentException("Training Dataset artifact reclaim batch must be bounded");
        }
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!canReclaim(connection, version, now)) {
                return List.of();
            }
            boolean published = JdbcTrainingReclaimIndex.prepare(connection, version, publishedManifest);
            try (var statement = connection.prepareStatement("""
                    SELECT o.*,(SELECT m.receipt_sha256 FROM training_dataset_reclaim_members m
                        WHERE (m.tenant_id,m.job_id,m.page_id,m.object_id)=(o.tenant_id,o.job_id,o.page_id,o.object_id))
                        =dataset_reclaim_receipt(o) AS original FROM artifact_build_outputs o
                    WHERE tenant_id=? AND job_id=? AND training_reclaimed_at IS NULL
                    AND (s3_version_id IS NOT NULL OR exact_revision_provider='OSS')
                    AND object_role='TABULAR_DATA' AND object_scope='WORK_UNIT'
                    ORDER BY page_id,object_id LIMIT ?
                    """)) {
                statement.setString(1, key.id().tenantId());
                statement.setString(2, version.export().orElseThrow().jobId());
                statement.setInt(3, limit);
                var unpublished = new JdbcDatasetUnpublishedReclaim(connection, version);
                var objects = new java.util.ArrayList<ArtifactReclaim>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        if (published && !rows.getBoolean("original")) {
                            throw new IllegalStateException("Dataset reclaim receipt differs from its publication");
                        }
                        if (!published) {
                            unpublished.requireOriginal(rows.getString("page_id"),
                                    JdbcTrainingReadIndex.originalOutput(rows));
                        }
                        objects.add(new ArtifactReclaim(rows.getString("job_id"), rows.getString("page_id"),
                                rows.getString("object_id"), rows.getString("opaque_uri"), rows.getLong("size_bytes"),
                                rows.getString("checksum_sha256"),
                                java.util.Objects.toString(rows.getString("s3_version_id"), ""),
                                ExactObjectRevision.restore(rows.getString("exact_revision_provider"),
                                        rows.getString("exact_revision_scope_sha256"),
                                        rows.getString("exact_revision_key"), rows.getString("exact_revision_version"),
                                        rows.getLong("size_bytes"))));
                    }
                }
                return List.copyOf(objects);
            }
        });
    }

    @Override
    public boolean reserveArtifactReclaim(Key key, ArtifactReclaim receipt, ExactObjectRevision revision, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            return canReclaim(connection, version, now)
                    && version.export().orElseThrow().jobId().equals(receipt.jobId())
                    && JdbcDatasetArtifactReclaimReceipts.reserve(connection, version, receipt, revision, now);
        });
    }

    @Override
    public boolean artifactReclaimCurrent(Key key, ArtifactReclaim receipt, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            return canReclaim(connection, version, now)
                    && version.export().orElseThrow().jobId().equals(receipt.jobId())
                    && JdbcDatasetArtifactReclaimReceipts.current(connection, version, receipt);
        });
    }

    @Override
    public boolean recordArtifactReclaimed(Key key, ArtifactReclaimCompletion completion, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            return canReclaim(connection, version, now)
                    && version.export().orElseThrow().jobId().equals(completion.receipt().jobId())
                    && JdbcDatasetArtifactReclaimReceipts.record(connection, version, completion, now);
        });
    }

    @Override
    public Version finishRetirement(Key key, Instant now) {
        return transaction(connection -> {
            Version version = require(connection, key, true);
            if (!canReclaim(connection, version, now)) {
                return version;
            }
            // A failed/previous attempt may have written an unacknowledged object. Its lack of
            // receipt is an explicit operational hold, not authority to enumerate/delete a prefix.
            try (var statement = connection.prepareStatement("""
                    UPDATE training_dataset_lifecycle d SET state='RETIRED',updated_at=?
                    """ + WHERE_KEY + """
                     AND NOT EXISTS (SELECT 1 FROM artifact_build_jobs j
                        WHERE j.tenant_id=d.tenant_id AND j.job_id=d.job_id AND j.state='PUBLISHED'
                        AND NOT EXISTS (SELECT 1 FROM training_dataset_reclaim_headers h
                            WHERE h.tenant_id=j.tenant_id AND h.job_id=j.job_id
                            AND h.manifest_sha256=j.manifest_sha256))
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

    private static boolean canReclaim(Connection connection, Version version, Instant now) throws SQLException {
        return version.state() == TrainingDatasetState.RETIRING
                && version.pinState() == TrainingDatasetPinState.RELEASED
                && version.export().isPresent() && !version.definition().retentionUntil().isAfter(now)
                && JdbcDatasetSourceRetirement.allAcknowledged(connection, version.definition().key())
                && JdbcDatasetSourceRetirement.drained(connection, version.definition().key());
    }

    @Override
    public Version reservePublication(Key key, Intent intent, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            Version version = require(connection, key, true);
            requireUnexpired(version, now);
            if (version.state() == TrainingDatasetState.PUBLISHING
                || version.state() == TrainingDatasetState.PUBLISHED) {
                requireIntent(version, intent);
                return version;
            }
            if (version.state() != TrainingDatasetState.DEFINED) {
                throw new IllegalStateException("Training Dataset version cannot begin publication");
            }
            JdbcDatasetSourceHolds.reserve(connection, version, intent);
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

    @Override public List<SourceHoldStatus> sourceHolds(Key key) {
        return transaction(connection -> {
            require(connection, key, false);
            return JdbcDatasetSourceHolds.find(connection, key);
        });
    }

    @Override
    public <T> T inspectSnapshotPlanning(Key key, Intent intent, Instant now,
            java.util.function.Function<SnapshotPlanningReceipt, T> inspect) {
        Objects.requireNonNull(inspect, "metadata planning callback");
        return transaction(connection -> {
            authorize(connection, key, intent);
            var result = JdbcDatasetSnapshotPlanning.inspect(connection, key, intent, now, inspect);
            // External metadata reads ran under the lifecycle lock. Reauthorize before returning proof,
            // without publishing or creating a read lease.
            authorize(connection, key, intent);
            return result;
        });
    }

    @Override
    public DatasetPhysicalManifest.Store physicalManifests() { return this; }

    @Override
    public DatasetPhysicalManifest.Store forSourceVector(DatasetPhysicalSourceVector vector) {
        return new PhysicalVectorStore(Objects.requireNonNull(vector));
    }

    private final class PhysicalVectorStore implements DatasetPhysicalManifest.Store {
        private final DatasetPhysicalSourceVector vector;

        private PhysicalVectorStore(DatasetPhysicalSourceVector vector) {
            this.vector = vector;
        }
        @Override
        public DatasetPhysicalManifest.Header seal(Key key, Intent intent, DatasetPhysicalManifest.Header header,
                DatasetPhysicalManifest.Pages pages, Instant now) {
            throw new UnsupportedOperationException("Vector manifests require original streamed source members");
        }

        @Override
        public DatasetPhysicalManifest.Header sealMembers(Key key, Intent intent, String scope,
                DatasetPhysicalManifest.Members members, java.time.Clock clock) {
            return JdbcTrainingDatasetLifecycleStore.this.sealMembers(
                    key, intent, scope, members, clock, Optional.of(vector));
        }

        @Override
        public Optional<DatasetPhysicalManifest.Header> resumePrepared(Key key, Intent intent, String scope,
                java.time.Clock clock) {
            return JdbcTrainingDatasetLifecycleStore.this.resumePrepared(
                    key, intent, scope, clock, Optional.of(vector));
        }

        @Override
        public Optional<DatasetPhysicalManifest.Header> find(Key key, Intent intent, Instant now) {
            return JdbcTrainingDatasetLifecycleStore.this.findPhysical(key, intent, now, Optional.of(vector));
        }

        @Override
        public Optional<DatasetPhysicalManifest.LocatedPage> page(Key key, Intent intent, String plan,
                String previous, Instant now) {
            return JdbcTrainingDatasetLifecycleStore.this.physicalPage(
                    key, intent, plan, previous, now, Optional.of(vector));
        }

        @Override
        public Optional<DatasetPhysicalManifest.LocatedPage> pageContaining(Key key, Intent intent, String plan,
                String member, Instant now) {
            return JdbcTrainingDatasetLifecycleStore.this.physicalPageContaining(
                    key, intent, plan, member, now, Optional.of(vector));
        }
    }

    @Override
    public DatasetPhysicalManifest.Header seal(Key key, Intent intent, DatasetPhysicalManifest.Header header,
            DatasetPhysicalManifest.Pages pages, Instant now) {
        return transaction(connection -> {
            var version = requirePhysicalManifestOwner(connection, key, intent, now, TrainingReadLock.UPDATE);
            if (historyOwner(connection, version).isPresent()) {
                throw new IllegalStateException("Retained event history requires its original streamed manifest");
            }
            var result = JdbcDatasetPhysicalManifests.seal(connection, version, header, pages, now);
            authorize(connection, key, intent);
            return result;
        });
    }

    @Override
    public DatasetPhysicalManifest.Header sealMembers(Key key, Intent intent, String storageScopeSha256,
            DatasetPhysicalManifest.Members members, java.time.Clock clock) {
        return sealMembers(key, intent, storageScopeSha256, members, clock, Optional.empty());
    }

    @Override
    public Optional<DatasetPhysicalManifest.Header> resumePrepared(Key key, Intent intent, String scope,
            java.time.Clock clock) {
        return resumePrepared(key, intent, scope, clock, Optional.empty());
    }

    private Optional<DatasetPhysicalManifest.Header> resumePrepared(Key key, Intent intent, String scope,
            java.time.Clock clock, Optional<DatasetPhysicalSourceVector> vector) {
        var reservation = transaction(connection -> {
            var version = requirePhysicalManifestOwner(
                    connection, key, intent, clock.instant(), TrainingReadLock.UPDATE, vector);
            requirePhysicalScope(connection, version, scope, vector);
            // A competing writer may have published since discovery. Its private cleanup can still be pending.
            var sealed = sealedPhysicalHeader(connection, version, scope, vector);
            if (sealed.isPresent()) {
                return new PhysicalRecovery(version, sealed, Optional.empty());
            }
            return new PhysicalRecovery(version, Optional.empty(),
                    JdbcDatasetPhysicalManifestIntakes.resume(connection, version, scope, clock.instant()));
        });
        return reservation.sealed().or(() -> reservation.frozen().map(frozen ->
                finishPhysicalManifest(key, intent, clock, reservation.version(), frozen, vector)));
    }

    private record PhysicalRecovery(Version version, Optional<DatasetPhysicalManifest.Header> sealed,
            Optional<JdbcDatasetPhysicalManifestIntakes.Frozen> frozen) {}

    private static Optional<DatasetPhysicalManifest.Header> sealedPhysicalHeader(Connection connection,
            Version version, String scope, Optional<DatasetPhysicalSourceVector> vector) throws SQLException {
        var sealed = JdbcDatasetPhysicalManifests.find(connection, version.definition().key())
                .map(header -> requirePhysicalHeader(version, header, vector));
        if (sealed.isPresent() && !Sha256Digests.equalSha256(sealed.orElseThrow().storageScopeSha256(), scope)) {
            throw new IllegalStateException("Physical Dataset manifest differs from its existing immutable seal");
        }
        return sealed;
    }

    private static Optional<HistoryOwner> requirePhysicalScope(Connection connection, Version version, String scope,
            Optional<DatasetPhysicalSourceVector> vector) throws SQLException {
        if (vector.isPresent() && !vector.orElseThrow().sha256().equals(scope)) {
            throw new IllegalArgumentException("Vector manifest scope differs from its source commitment");
        }
        var history = historyOwner(connection, version);
        if (history.isPresent() && (vector.isPresent()
                || !Sha256Digests.equalSha256(history.orElseThrow().selector().exactScopeSha256(), scope))) {
            throw new IllegalStateException("Retained event manifest differs from its original scope");
        }
        return history;
    }

    private DatasetPhysicalManifest.Header sealMembers(Key key, Intent intent, String storageScopeSha256,
            DatasetPhysicalManifest.Members members, java.time.Clock clock,
            Optional<DatasetPhysicalSourceVector> vector) {
        // The original connector can itself borrow metadata connections. Never enter its
        // source iterator while holding a pool connection or the publication lifecycle lock.
        var selection = transaction(connection -> {
            var version = requirePhysicalManifestOwner(
                    connection, key, intent, clock.instant(), TrainingReadLock.UPDATE, vector);
            var history = requirePhysicalScope(connection, version, storageScopeSha256, vector);
            var existing = sealedPhysicalHeader(connection, version, storageScopeSha256, vector);
            // A fresh enumeration cannot take over an unpublished intake. Check
            // before visiting the original connector or allocating a spool;
            // retrying an active/draining build must not repeat a full root scan.
            // Recheck in the actual reservation after enumeration as before.
            if (existing.isEmpty()) {
                JdbcDatasetPhysicalManifestIntakes.requireAvailable(connection, key);
            }
            return new PhysicalManifestSelection(version, existing, history);
        });
        if (selection.header().isPresent()) return selection.header().orElseThrow();
        var verifier = selection.history().map(history -> new DatasetPhysicalManifest.MemberVerifier(
                selection.version(), storageScopeSha256, history.selector(), history.hold()))
                .orElseGet(() -> vector.map(value ->
                        new DatasetPhysicalManifest.MemberVerifier(selection.version(), value))
                        .orElseGet(() -> new DatasetPhysicalManifest.MemberVerifier(selection.version(),
                                storageScopeSha256)));
        try (var spool = DatasetPhysicalMemberSpool.open()) {
            spool.capture(members, verifier);
            // The spool is not an authority. The claim, each independent durable segment and the
            // final seal all revalidate the same immutable retained logical publication.
            return stagePhysicalManifest(key, intent, storageScopeSha256, clock, selection.version(),
                    spool, verifier, vector);
        }
    }

    private DatasetPhysicalManifest.Header stagePhysicalManifest(Key key, Intent intent, String scope,
            java.time.Clock clock, Version selected, DatasetPhysicalMemberSpool spool,
            DatasetPhysicalManifest.MemberVerifier verifier, Optional<DatasetPhysicalSourceVector> vector) {
        var reservation = transaction(connection -> {
            var version = requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
            // Another admitted reader may have published while this connector was enumerating.
            // Its still-reclaiming private intake does not block reuse of the visible immutable root.
            var published = sealedPhysicalHeader(connection, version, scope, vector);
            if (published.isPresent()) {
                return new PhysicalIntakeReservation(published, Optional.empty());
            }
            return new PhysicalIntakeReservation(Optional.empty(),
                    Optional.of(JdbcDatasetPhysicalManifestIntakes.open(connection, version, scope, clock.instant())));
        });
        if (reservation.published().isPresent()) return reservation.published().orElseThrow();
        var claim = reservation.claim().orElseThrow();
        JdbcDatasetPhysicalManifestIntakes.Progress progress;
        try {
            var writer = new JdbcDatasetPhysicalManifestIntakes.Writer(verifier, segment -> transaction(connection -> {
                requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
                JdbcDatasetPhysicalManifestIntakes.append(connection, claim, segment, clock.instant());
                return null;
            }));
            spool.visit(writer::accept);
            progress = writer.finish();
            transaction(connection -> {
                requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
                JdbcDatasetPhysicalManifestIntakes.freeze(connection, claim, progress, clock.instant());
                return null;
            });
        } catch (RuntimeException | Error failure) {
            try {
                discardPhysicalIntake(claim);
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        // Frozen membership is durable. Keep it recoverable if any subsequent page transaction fails.
        return finishPhysicalManifest(key, intent, clock, selected,
                new JdbcDatasetPhysicalManifestIntakes.Frozen(claim, progress), vector);
    }

    private DatasetPhysicalManifest.Header finishPhysicalManifest(Key key, Intent intent, java.time.Clock clock,
            Version selected, JdbcDatasetPhysicalManifestIntakes.Frozen frozen,
            Optional<DatasetPhysicalSourceVector> vector) {
        var claim = frozen.claim();
        var progress = frozen.progress();
        var preparation = transaction(connection -> {
            var version = requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
            return JdbcDatasetPhysicalManifestSeal.prepare(
                    connection, version, claim, progress, clock, vector.isPresent());
        });
        var header = preparation.header();
        if (!preparation.alreadyPublished()) {
            while (transaction(connection -> {
                requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
                return JdbcDatasetPhysicalManifestSeal.writeNextPage(connection, claim, progress, header, clock);
            })) {
                // Each iteration committed one independently bounded descriptor page.
            }
            transaction(connection -> {
                var version = requireSamePhysicalOwner(connection, key, intent, selected, clock.instant(), vector);
                JdbcDatasetPhysicalManifestSeal.publish(connection, claim, progress, header, clock);
                requireUnexpired(version, clock.instant());
                authorize(connection, key, intent);
                return null;
            });
        }
        // A visible root no longer references this intake. Deleting the staged member inventory
        // is intentionally outside its visibility transaction; bounded maintenance drains any remainder.
        try {
            discardPhysicalIntake(claim);
        } catch (RuntimeException cleanup) {
            org.slf4j.LoggerFactory.getLogger(JdbcTrainingDatasetLifecycleStore.class).warn(
                    "event=dataset_physical_intake_cleanup_deferred buildId={}", claim.buildId(), cleanup);
        }
        return header;
    }

    private record PhysicalIntakeReservation(Optional<DatasetPhysicalManifest.Header> published,
            Optional<JdbcDatasetPhysicalManifestIntakes.Claim> claim) {}

    private void discardPhysicalIntake(JdbcDatasetPhysicalManifestIntakes.Claim claim) {
        transaction(connection -> {
            JdbcDatasetPhysicalManifestIntakes.discard(connection, claim);
            return null;
        });
    }

    private Version requireSamePhysicalOwner(Connection connection, Key key, Intent intent, Version selected,
            Instant now, Optional<DatasetPhysicalSourceVector> vector) throws SQLException {
        var version = requirePhysicalManifestOwner(connection, key, intent, now, TrainingReadLock.UPDATE, vector);
        if (!version.definition().equals(selected.definition()) || !version.snapshot().equals(selected.snapshot())) {
            throw new IllegalStateException("Physical Dataset publication changed during member enumeration");
        }
        return version;
    }

    @Override
    public int reclaimExpiredPhysicalManifestIntakes(int limit, Instant now) {
        if (limit <= 0 || limit > 32) throw new IllegalArgumentException("Invalid physical manifest reclaim limit");
        return transaction(connection -> JdbcDatasetPhysicalManifestIntakes.reclaimExpired(connection, limit, now));
    }

    @Override
    public int reclaimRetiredPhysicalManifests(int limit) {
        if (limit <= 0 || limit > 32) throw new IllegalArgumentException("Invalid retired physical reclaim limit");
        return transaction(connection -> {
            boolean mediaFirst = (metadataReclaimTurn.getAndIncrement() & 1) == 0;
            int reclaimed = mediaFirst ? JdbcRetiredDatasetManifestReclamation.reclaimUnprovedMedia(connection, limit)
                    : JdbcRetiredDatasetManifestReclamation.reclaim(connection, limit);
            if (reclaimed != 0) return reclaimed;
            return mediaFirst ? JdbcRetiredDatasetManifestReclamation.reclaim(connection, limit)
                    : JdbcRetiredDatasetManifestReclamation.reclaimUnprovedMedia(connection, limit);
        });
    }

    private record HistoryOwner(DatasetRealtimeHistorySelector selector, DatasetSourceHold hold) {}

    private static Optional<HistoryOwner> historyOwner(Connection connection, Version version) throws SQLException {
        if (!"LANCE".equals(version.definition().source().format())
                || version.definition().publicSourceVector()) return Optional.empty();
        var key = version.definition().key();
        var selector = DatasetRealtimeHistorySelector.fromDefinition(JdbcDatasetDefinitions.requireLogical(
                connection, key));
        if (selector.isEmpty()) return Optional.empty();
        var status = JdbcDatasetSourceHolds.requireSingle(connection, version);
        if (status.state() != TrainingDatasetPinState.PINNED) {
            throw new IllegalStateException("Retained event manifest requires its original pinned source");
        }
        selector.orElseThrow().requireHold(status.hold());
        return Optional.of(new HistoryOwner(selector.orElseThrow(), status.hold()));
    }

    private record PhysicalManifestSelection(Version version, Optional<DatasetPhysicalManifest.Header> header,
            Optional<HistoryOwner> history) {}

    @Override
    public Optional<DatasetPhysicalManifest.Header> find(Key key, Intent intent, Instant now) {
        return findPhysical(key, intent, now, Optional.empty());
    }

    private Optional<DatasetPhysicalManifest.Header> findPhysical(Key key, Intent intent, Instant now,
            Optional<DatasetPhysicalSourceVector> vector) {
        return transaction(connection -> {
            var version = requirePhysicalManifestOwner(connection, key, intent, now, TrainingReadLock.SHARE, vector);
            var header = JdbcDatasetPhysicalManifests.find(connection, key);
            if (header.isEmpty()) return Optional.empty();
            return Optional.of(requireHistoryHeader(connection, version,
                    requirePhysicalHeader(version, header.orElseThrow(), vector)));
        });
    }

    @Override
    public Optional<DatasetPhysicalManifest.LocatedPage> page(Key key, Intent intent, String planSha256,
            String previousMemberId, Instant now) {
        return physicalPage(key, intent, planSha256, previousMemberId, now, Optional.empty());
    }

    private Optional<DatasetPhysicalManifest.LocatedPage> physicalPage(Key key, Intent intent, String planSha256,
            String previousMemberId, Instant now, Optional<DatasetPhysicalSourceVector> vector) {
        return transaction(connection -> {
            var version = requirePhysicalManifestOwner(connection, key, intent, now, TrainingReadLock.SHARE, vector);
            var header = requireHistoryHeader(connection, version, requirePhysicalHeader(version,
                    JdbcDatasetPhysicalManifests.find(connection, key).orElseThrow(), vector));
            if (!Sha256Digests.equalSha256(planSha256, header.planSha256())) {
                throw new IllegalStateException("Physical Dataset plan differs from the exact sealed owner");
            }
            try {
                return JdbcDatasetPhysicalManifests.page(connection, key, planSha256, previousMemberId);
            } catch (java.io.IOException failure) {
                throw new IllegalStateException("Cannot decode exact physical Dataset page", failure);
            }
        });
    }

    @Override
    public Optional<DatasetPhysicalManifest.LocatedPage> pageContaining(Key key, Intent intent, String planSha256,
            String memberId, Instant now) {
        return physicalPageContaining(key, intent, planSha256, memberId, now, Optional.empty());
    }

    private Optional<DatasetPhysicalManifest.LocatedPage> physicalPageContaining(Key key, Intent intent,
            String planSha256, String memberId, Instant now, Optional<DatasetPhysicalSourceVector> vector) {
        if (!Sha256Digests.isSha256Hex(memberId)) {
            throw new IllegalArgumentException("Invalid physical Dataset member identity");
        }
        return transaction(connection -> {
            var version = requirePhysicalManifestOwner(connection, key, intent, now, TrainingReadLock.SHARE, vector);
            var header = requireHistoryHeader(connection, version, requirePhysicalHeader(version,
                    JdbcDatasetPhysicalManifests.find(connection, key).orElseThrow(), vector));
            if (!Sha256Digests.equalSha256(planSha256, header.planSha256())) {
                throw new IllegalStateException("Physical Dataset plan differs from the exact sealed owner");
            }
            try {
                return JdbcDatasetPhysicalManifests.pageContaining(connection, key, planSha256, memberId);
            } catch (java.io.IOException failure) {
                throw new IllegalStateException("Cannot decode exact physical Dataset member page", failure);
            }
        });
    }

    private static DatasetPhysicalManifest.Header requireHistoryHeader(Connection connection,
            Version version, DatasetPhysicalManifest.Header header) throws SQLException {
        var history = historyOwner(connection, version);
        if (history.isPresent() && !Sha256Digests.equalSha256(
                history.orElseThrow().selector().exactScopeSha256(), header.storageScopeSha256())) {
            throw new IllegalStateException("Retained event manifest differs from its original immutable scope");
        }
        return header;
    }

    private static DatasetPhysicalManifest.Header requirePhysicalHeader(
            Version version, DatasetPhysicalManifest.Header header,
            Optional<DatasetPhysicalSourceVector> vector) {
        if (!version.snapshot().orElseThrow().manifestSha256().equals(header.logicalManifestSha256())
                || vector.filter(value -> !value.sha256().equals(header.storageScopeSha256())).isPresent()) {
            throw new IllegalStateException("Physical Dataset header differs from its current retained publication");
        }
        return header;
    }

    private Version requirePhysicalManifestOwner(Connection connection, Key key, Intent intent, Instant now,
            TrainingReadLock lock) throws SQLException {
        return requirePhysicalManifestOwner(connection, key, intent, now, lock, Optional.empty());
    }

    private Version requirePhysicalManifestOwner(Connection connection, Key key, Intent intent, Instant now,
            TrainingReadLock lock, Optional<DatasetPhysicalSourceVector> vector) throws SQLException {
        // Shared readers retain the exact parent barrier against source-hold changes, retirement
        // and reclamation without serializing independent immutable page requests.
        var version = find(connection, key, lock).orElseThrow(
                () -> new IllegalStateException("Training Dataset lifecycle does not exist"));
        requireIntent(version, intent);
        requireUnexpired(version, now);
        authorize(connection, key, intent);
        if (version.state() != TrainingDatasetState.PUBLISHED || version.pinState() != TrainingDatasetPinState.PINNED
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalStateException("Physical Dataset manifest requires its retained owner");
        }
        if (vector.isEmpty()) {
            if (JdbcDatasetSourceHolds.requireSingle(connection, version).state() != TrainingDatasetPinState.PINNED) {
                throw new IllegalStateException(
                        "Physical Dataset manifest requires its existing retained scalar owner");
            }
        } else {
            var selected = vector.orElseThrow();
            var actual = DatasetPhysicalSourceVector.from(version,
                    JdbcDatasetDefinitions.requireLogical(connection, key),
                    JdbcDatasetSourceHolds.find(connection, key), selected.scopes(),
                    DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()));
            if (!actual.equals(selected)) {
                throw new IllegalStateException("Physical Dataset vector differs from its immutable source owner");
            }
        }
        return version;
    }

    @Override public SnapshotQualifications snapshotQualifications() {
        return reads;
    }

    @Override public Version confirmSourceHold(Key key, Intent intent, DatasetSourceHold hold,
            java.util.function.Consumer<DatasetSourceHold> effect, Instant now) {
        return transaction(connection -> {
            authorize(connection, key, intent);
            return JdbcDatasetSourceHolds.confirm(connection, key, intent, hold, effect, now);
        });
    }

    @Override
    public Version bindExport(Key key, CatalogExportRequest request, GenerationJob job,
            GenerationDispatchSpec dispatch, List<GenerationPage> pages, String storageAuthorityBase64, Instant now) {
        return transaction(connection -> {
            authority.requireCurrent(connection, dispatch);
            Version version = require(connection, key, true);
            if (version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED) {
                throw new IllegalStateException("Snapshot Dataset cannot bind an export realization");
            }
            requireIntent(version, new Intent(dispatch.principal(), dispatch.authorizationScope()));
            requireUnexpired(version, now);
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            var typed = org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(version.definition(),
                    logical.schemaJson(), logical.sourceSnapshots(), job.dependencySet());
            if (!typed.isEmpty()) {
                var terminals = dispatch.stageGraph().stages().stream()
                        .filter(stage -> stage.publicationOutput()).toList();
                if (terminals.size() != 1) {
                    throw new IllegalArgumentException("Typed Dataset requires its exact ordered terminal stage");
                }
                org.pangrova.generation.codec.format.TabularOutputCohortContract.fromFrozenStage(terminals.get(0),
                        job.artifactId(), job.stagingGeneration(), job.sourceId(), job.sourceSnapshot())
                        .orElseThrow().requireJob(job);
            }
            JdbcDatasetSourceHolds.requireExportInputs(connection, version, job.dependencySet(), true);
            var export = new Export(job.artifactId(), job.stagingGeneration(), job.jobId(), storageAuthorityBase64);
            requireExportIdentity(key, version, request, job, dispatch, export);
            if (version.export().isPresent()) {
                if (!version.export().orElseThrow().equals(export)) {
                    throw new IllegalStateException("Training Dataset version already owns a different export");
                }
                return version;
            }
            if (version.state() != TrainingDatasetState.PUBLISHING
                || version.pinState() != TrainingDatasetPinState.PINNED) {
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
                || !version.definition().source().id().equals(job.sourceId())
                || !version.definition().source().snapshot().equals(job.sourceSnapshot())) {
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

    @Override
    public Version markSnapshotPublished(Key key, SnapshotPublication publication, Intent intent, Instant now) {
        return markSnapshotPublished(key, publication, intent, Optional.empty(), null, null, now);
    }

    private record InlineMedia(long revision, DatasetExternalMediaManifest manifest,
            Optional<DatasetExternalMediaQualityDecision> quality) {
        InlineMedia {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(quality);
        }
    }

    @Override
    public InlineMediaPublication beginInlineMediaPublication(Key key, SnapshotPublication publication, Intent intent) {
        long revision = transaction(connection -> {
            AuthorizationTransactionGate.lockPublication(connection);
            return AuthorizationTransactionGate.requireRevision(connection);
        });
        return (manifest, quality, derived, now) -> markSnapshotPublished(key, publication, intent,
                Optional.of(new InlineMedia(revision, manifest, quality)), null, derived.orElse(null), now);
    }

    private Version requireDerivedAuthorityOwner(Connection connection, Key key, Intent intent, Instant now)
            throws SQLException {
        authorize(connection, key, intent);
        var version = require(connection, key, true);
        requireIntent(version, intent);
        requireUnexpired(version, now);
        if ((version.state() != TrainingDatasetState.PUBLISHING && version.state() != TrainingDatasetState.PUBLISHED)
                || version.pinState() != TrainingDatasetPinState.PINNED
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalStateException("Derived Stage checks require their original retained publication owner");
        }
        return version;
    }

    @Override
    public DatasetDerivedMediaAuthority beginDerivedMediaAuthority(
            Key key, Intent intent, String subjectSha256, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requireDerivedAuthorityOwner(connection, key, intent, now);
            JdbcDatasetMediaApprovalChain.lockRows(connection, key);
            return JdbcDatasetDerivedMediaAuthority.begin(connection, key, version, subjectSha256, now);
        });
    }

    @Override
    public DatasetDerivedMediaAuthority recordDerivedMediaAuthority(Key key, Intent intent,
            DatasetDerivedMediaAuthority expected, DatasetDerivedMediaAuthority.Cursor cursor, Instant now) {
        return transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requireDerivedAuthorityOwner(connection, key, intent, now);
            JdbcDatasetMediaApprovalChain.lockRows(connection, key);
            return JdbcDatasetDerivedMediaAuthority.record(connection, key, version, expected, cursor, now);
        });
    }

    @Override
    public void requirePublishedDerivedMediaAuthority(Key key, String subjectSha256, Instant now) {
        transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requireShared(connection, key);
            requireUnexpired(version, now);
            JdbcDatasetMediaApprovalChain.lockRows(connection, key);
            JdbcDatasetDerivedMediaAuthority.requirePublished(connection, key, version, subjectSha256, now);
            return null;
        });
    }

    @Override
    public void requireCurrentPublishedDerivedMediaAuthority(Key key,
            org.pangrova.security.api.identity.UserIdentity subject, DatasetDerivedMediaAuthority expected,
            Instant now) {
        transaction(connection -> {
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = requireShared(connection, key);
            requireUnexpired(version, now);
            var intent = version.intent().orElseThrow();
            if (!intent.principal().equals(subject.principal())) {
                throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                        "Derived Dataset reader differs from its original owner");
            }
            authorize(connection, key, intent);
            JdbcDatasetMediaApprovalChain.lockRows(connection, key);
            try {
                JdbcDatasetDerivedMediaAuthority.requireReadAncestry(connection, key, version,
                        DatasetDerivedMediaAuthority.subjectSha256(subject), expected, now);
            } catch (JdbcDatasetDerivedMediaAuthority.AuthorityUnavailable denied) {
                throw new org.pangrova.security.api.exception.AuthorizationDeniedException(denied.getMessage());
            }
            return null;
        });
    }

    @Override
    public DatasetExternalMediaAnnotation.Event appendExternalMediaAnnotation(Key key,
            DatasetExternalMediaAnnotation.Command command, String actor, Instant now) {
        return transaction(connection ->
                JdbcDatasetExternalMediaAnnotationEvents.append(connection, key, command, actor, now));
    }

    @Override
    public boolean externalMediaApprovalChainAvailable(Key key, String manifestSha256, Instant now) {
        return transaction(connection -> JdbcDatasetMediaApprovalChain.available(connection, key, manifestSha256, now));
    }

    @Override
    public void requireManagedExternalMediaPublication(Key key, Intent intent, String definitionSha256, Instant now) {
        transaction(connection -> {
            authorize(connection, key, intent);
            var version = require(connection, key, false);
            requireIntent(version, intent);
            requireUnexpired(version, now);
            if (version.state() != TrainingDatasetState.PUBLISHING
                    || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                    || version.pinState() != TrainingDatasetPinState.PINNED) {
                throw new IllegalStateException(
                        "Managed media proof requires its original pending snapshot publication");
            }
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            if (!Sha256Digests.equalSha256(logical.definitionSha256(), definitionSha256)) {
                throw new IllegalStateException("Managed media proof differs from the frozen definition");
            }
            var definition = CanonicalJsonMapper.readValueUnchecked(
                    logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            var declaration = DatasetExternalMediaManifest.Declaration.readExact(
                    definition.required("external_media").toString());
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                    connection, key, version.definition().source(), version.definition().pinOwner(), declaration);
            return null;
        });
    }

    @Override
    public void requireExternalMediaCustody(Key key, String manifestSha256, String mediaRootSha256,
            Set<String> selectedMembers, Instant now) {
        if (selectedMembers.isEmpty() || selectedMembers.size() > DatasetExternalMediaManifest.MAX_DECLARED_MEMBERS) {
            throw new IllegalArgumentException("The managed media read must identify bounded original members");
        }
        transaction(connection -> {
            var version = require(connection, key, false);
            requireUnexpired(version, now);
            if (version.state() != TrainingDatasetState.PUBLISHED
                    || version.pinState() != TrainingDatasetPinState.PINNED
                    || version.readManifestSha256()
                            .filter(digest -> Sha256Digests.equalSha256(digest, manifestSha256)).isEmpty()) {
                throw new IllegalStateException("Managed media read lost its exact retained Dataset version");
            }
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            var definition = CanonicalJsonMapper.readValueUnchecked(
                    logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            if (DatasetMediaPageDeclaration.isPaged(definition.required("external_media"))) {
                var header = DatasetMediaPageDeclaration.readHeader(definition.required("external_media"));
                var pages = new java.util.HashMap<Integer, Set<String>>();
                for (String member : selectedMembers) {
                    int ordinal = JdbcDatasetExternalMediaRoots.declarationOrdinal(
                            connection, key, member).orElseThrow();
                    pages.computeIfAbsent(ordinal, ignored -> new java.util.HashSet<>()).add(member);
                }
                for (var selected : pages.entrySet()) {
                    var root = JdbcDatasetExternalMediaRoots.findPage(connection, key, selected.getKey()).orElseThrow();
                    if (!Sha256Digests.equalSha256(root.rootSha256(), mediaRootSha256)
                            || !Sha256Digests.equalSha256(root.definitionSha256(), logical.definitionSha256())) {
                        throw new IllegalStateException("Managed paged media differs from its original committed root");
                    }
                    var declarationPage = JdbcDatasetExternalMediaRoots.pagedDeclaration(
                            connection, key, header, selected.getKey()).orElseThrow().declaration();
                    if (!declarationPage.managedPublications().keySet().containsAll(selected.getValue())) {
                        throw new IllegalStateException("Managed media lookup differs from its declared page");
                    }
                    JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key,
                            version.definition().source(), version.definition().pinOwner(), declarationPage,
                            selected.getValue());
                }
                return null;
            }
            var declaration = DatasetExternalMediaManifest.Declaration.readExact(
                    definition.required("external_media").toString());
            var indexes = declaration.managedPublications().keySet();
            if (!indexes.containsAll(selectedMembers)) {
                throw new IllegalStateException(
                        "Managed media selection differs from the original Dataset declaration");
            }
            var root = JdbcDatasetExternalMediaRoots.findPage(connection, key, 0).orElseThrow();
            if (!Sha256Digests.equalSha256(root.rootSha256(), mediaRootSha256)
                    || !Sha256Digests.equalSha256(root.definitionSha256(), logical.definitionSha256())) {
                throw new IllegalStateException("Managed media proof differs from the original committed root");
            }
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, version.definition().source(),
                    version.definition().pinOwner(), declaration, selectedMembers);
            return null;
        });
    }

    @Override
    public Optional<DatasetExternalMediaQualityDecision> externalMediaQuality(Key key) {
        return transaction(connection -> JdbcDatasetExternalMediaRoots.quality(connection, key));
    }

    @Override
    public Optional<DatasetExternalMediaManifest> externalMedia(Key key) {
        return transaction(connection -> JdbcDatasetExternalMediaRoots.find(connection, key));
    }

    @Override
    public Optional<DatasetExternalMediaManifest.Page> externalMediaPage(Key key, int ordinal) {
        return transaction(connection -> JdbcDatasetExternalMediaRoots.findPage(connection, key, ordinal));
    }

    @Override
    public Version markPagedSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, Instant now) {
        return markSnapshotPublished(key, publication, intent, Optional.empty(),
                Objects.requireNonNull(expected), null, now);
    }

    @Override
    public Version markPagedDerivedSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck outputAuthority, DatasetDerivedMediaAuthority sourceAuthority,
            Instant now) {
        return markSnapshotPublished(key, publication, intent, Optional.empty(),
                Objects.requireNonNull(outputAuthority), sourceAuthority, now);
    }

    private Version markSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            Optional<InlineMedia> inline, DatasetMediaPageDeclaration.AuthorityCheck mediaAuthority,
            DatasetDerivedMediaAuthority derivedAuthority, Instant now) {
        boolean paged = mediaAuthority != null;
        var media = inline.map(InlineMedia::manifest);
        var quality = inline.flatMap(InlineMedia::quality);
        return transaction(connection -> {
            if (paged || inline.isPresent()) {
                AuthorizationTransactionGate.lockPublication(connection);
            }
            if (inline.isPresent()
                    && inline.orElseThrow().revision() != AuthorizationTransactionGate.requireRevision(connection)) {
                throw new IllegalStateException("Stage authorization changed during inline media publication");
            }
            authorize(connection, key, intent);
            var version = require(connection, key, true);
            requireIntent(version, intent);
            requireUnexpired(version, now);
            if (version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT || version.export().isPresent()
                    || version.pinState() != TrainingDatasetPinState.PINNED) {
                throw new IllegalStateException("Snapshot publication requires its exact retained logical source");
            }
            var members = version.definition().publicSnapshotVector() ? JdbcDatasetSourceHolds.find(connection, key)
                    : List.of(JdbcDatasetSourceHolds.requireSingle(connection, version));
            if (members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)
                    || !members.get(0).hold().readIdentity().equals(publication.sourceReadIdentity())) {
                throw new IllegalStateException("Dataset snapshot publication differs from its retained source");
            }
            JdbcDatasetSnapshotPlanning.requirePublishedManifest(connection, version, publication, intent, members);
            var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
            var definition = CanonicalJsonMapper.readValueUnchecked(
                    logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            var declared = definition.get("external_media");
            var association = org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.require(definition);
            if (org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.multi(definition)) {
                if (!version.definition().publicSnapshotVector()) {
                    throw new IllegalStateException("Multi-source external media requires its original public vector");
                }
                var owners = members.stream().map(member -> member.hold().source().id())
                        .collect(java.util.stream.Collectors.toUnmodifiableSet());
                if (!owners.equals(logical.sourceSnapshots().keySet()) || !owners.containsAll(association.values())) {
                    throw new IllegalStateException("External media differs from its complete frozen source owners");
                }
            }
            var expectedQuality = definition.get("external_media_quality");
            var derivation = JdbcDatasetExternalMediaRoots.DerivationReceipt.from(definition);
            if (derivation.isPresent()) {
                if (media.isEmpty() && !paged) {
                    throw new IllegalStateException("Derived Dataset requires its original immutable proof root");
                }
                if (paged) {
                    var recipe = definition.required("external_media_derivation");
                    DatasetDerivedMediaOutput.requireHeader(recipe, DatasetMediaPageDeclaration.readHeader(declared));
                    DatasetDerivedMediaOutput.requireSchema(recipe, version.definition().outputSchemaSha256());
                }
                // Protect the entire immutable data ancestry, including approvals on a
                // remote ancestor. The target's existing exclusive lock is already held.
                JdbcDatasetMediaApprovalChain.lockRows(connection, key);
                requireOriginalDerivedMediaCustody(connection, key, version, definition, paged, derivedAuthority, now);
            }
            if (!paged && ((expectedQuality != null) != quality.isPresent()
                    || (quality.isPresent() && media.isEmpty()))) {
                throw new IllegalStateException(
                        "Declared Dataset media quality requires its passing publication decision");
            }
            if (paged != DatasetMediaPageDeclaration.isPaged(declared) || (paged && media.isPresent())) {
                throw new IllegalStateException("Dataset publication changed its immutable media declaration format");
            }
            if (!paged && (declared != null) != media.isPresent()) {
                throw new IllegalStateException("Dataset snapshot requires its declared external-media proof root");
            }
            if (paged) {
                if (version.state() != TrainingDatasetState.PUBLISHED) {
                    JdbcDatasetPagedMediaAuthorization.requireSeal(connection, key, mediaAuthority);
                }
                JdbcDatasetExternalMediaRoots.sealPaged(
                        connection, key, DatasetMediaPageDeclaration.readHeader(declared),
                        logical.definitionSha256(), version.definition().retentionUntil(), derivation, now);
            } else if (media.isPresent()) {
                var root = media.orElseThrow();
                var declaration = DatasetExternalMediaManifest.Declaration.readExact(declared.toString());
                declaration.require(root);
                JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                        connection, key, version.definition().source(), version.definition().pinOwner(), declaration);
                if (!root.definitionSha256().equals(logical.definitionSha256())
                        || !root.retainThrough().equals(version.definition().retentionUntil())) {
                    throw new IllegalStateException(
                            "External media proof differs from its original Dataset definition");
                }
                quality.ifPresent(decision -> {
                    decision.require(logical.definitionSha256(), root.sha256(),
                            DatasetDefinitionJson.fragmentSha256(expectedQuality), root.members().size());
                    decision.requirePolicy(expectedQuality);
                });
                if (version.state() == TrainingDatasetState.PUBLISHED) {
                    var stored = JdbcDatasetExternalMediaRoots.find(connection, key).orElseThrow();
                    if (!stored.equals(root)) throw new IllegalStateException("Published media proof identity changed");
                    if (!JdbcDatasetExternalMediaRoots.quality(connection, key).equals(quality)) {
                        throw new IllegalStateException("Published Dataset media quality decision changed");
                    }
                    if (!JdbcDatasetExternalMediaRoots.derivation(connection, key).equals(derivation)) {
                        throw new IllegalStateException("Published Dataset media derivation receipt changed");
                    }
                } else {
                    JdbcDatasetExternalMediaRoots.insert(connection, key, root, quality, derivation, now);
                }
            }
            if (version.state() == TrainingDatasetState.PUBLISHED) {
                if (!version.snapshot().orElseThrow().manifestSha256().equals(publication.manifestSha256())
                        || !version.snapshot().orElseThrow().sourceReadIdentity()
                                .equals(publication.sourceReadIdentity())) {
                    throw new IllegalStateException("Published snapshot Dataset identity changed");
                }
                requireOriginalMediaApprovalChain(connection, key, publication, derivation, now);
                return version;
            }
            if (version.state() != TrainingDatasetState.PUBLISHING) {
                throw new IllegalStateException("Snapshot publication is no longer open");
            }
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET state='PUBLISHED',"
                    + "snapshot_manifest_sha256=?,snapshot_source_identity=?,snapshot_published_at=?,updated_at=?,"
                    + "snapshot_member_vector=CASE WHEN public_source_vector "
                    + "THEN dataset_snapshot_member_vector(training_dataset_lifecycle) END"
                    + WHERE_KEY)) {
                statement.setString(1, publication.manifestSha256());
                statement.setString(2, publication.sourceReadIdentity());
                setInstant(statement, 3, publication.publishedAt());
                setInstant(statement, 4, now);
                bindKey(statement, key, 5);
                one(statement, "publish retained snapshot Dataset");
            }
            requireOriginalMediaApprovalChain(connection, key, publication, derivation, now);
            return require(connection, key, false);
        });
    }

    private static void requireOriginalDerivedMediaCustody(Connection connection, Key target, Version targetVersion,
            com.fasterxml.jackson.databind.JsonNode definition, boolean pagedOutput,
            DatasetDerivedMediaAuthority derivedAuthority, Instant now) throws SQLException {
        var original = definition.required("external_media_derivation").required("original");
        var version = original.required("version");
        if (!version.isIntegralNumber() || !version.canConvertToLong()) {
            throw new IllegalStateException("Derived Dataset requires its exact original input version");
        }
        var input = new Key(new TrainingDatasetId(target.id().tenantId(), original.required("catalog").asText(),
                original.required("schema").asText(), original.required("dataset").asText()), version.longValue());
        if (input.equals(target)) {
            throw new IllegalStateException("Derived Dataset cannot read its own unpublished media");
        }
        var source = requireShared(connection, input);
        requireUnexpired(source, now);
        if (source.state() != TrainingDatasetState.PUBLISHED || source.pinState() != TrainingDatasetPinState.PINNED
                || source.readManifestSha256().filter(original.required("manifestSha256").asText()::equals).isEmpty()) {
            throw new IllegalStateException("Derived Dataset lost its exact published retained input");
        }
        var logical = JdbcDatasetDefinitions.requireLogical(connection, input);
        var sourceDefinition = CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        var mediaDefinition = sourceDefinition.required("external_media");
        if (org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.multi(sourceDefinition)) {
            // The bounded ordinary paged original can only be used by the paged
            // single-source output. The exact current original vector and every
            // committed leaf are proved by the existing derived owner below.
            // Inline, managed multi-source and Native generated paths are not admitted.
            if (!pagedOutput || targetVersion.definition().publicSnapshotVector()
                    || !DatasetMediaPageDeclaration.isPaged(mediaDefinition)
                    || derivedAuthority == null || derivedAuthority.inputPages() == 0) {
                throw new IllegalStateException("Derived media cannot borrow the multi-source association cohort");
            }
        }
        var root = JdbcDatasetExternalMediaRoots.findPage(connection, input, 0).orElseThrow();
        if (!root.rootSha256().equals(original.required("mediaRootSha256").asText())
                || !root.definitionSha256().equals(logical.definitionSha256())) {
            throw new IllegalStateException("Derived Dataset lost its exact published retained input");
        }
        if (!DatasetMediaPageDeclaration.isPaged(mediaDefinition)) {
            var declaration = DatasetExternalMediaManifest.Declaration.readExact(mediaDefinition.toString());
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                    connection, input, source.definition().source(), source.definition().pinOwner(), declaration);
        }
        if (derivedAuthority != null || JdbcDatasetDerivedMediaAuthority.requires(connection, target)) {
            // This is the same original seal, not an independent admission. It
            // revalidates all retained owners and current per-page progress in
            // the original locked transaction before the output root can exist.
            JdbcDatasetDerivedMediaAuthority.requireSeal(connection, target, targetVersion, derivedAuthority, now);
        }
    }

    private static void requireOriginalMediaApprovalChain(Connection connection, Key key,
            SnapshotPublication publication, Optional<JdbcDatasetExternalMediaRoots.DerivationReceipt> derivation,
            Instant now) throws SQLException {
        if (derivation.isPresent()
                && !JdbcDatasetMediaApprovalChain.available(connection, key, publication.manifestSha256(), now)) {
            throw new IllegalStateException(
                    "Derived Dataset publication cannot satisfy its retained media lineage and approval contract");
        }
    }

    @Override
    public Version markPublished(Key key, GenerationManifest manifest, Intent intent,
            java.util.function.Consumer<GenerationOutput> requireOutput, Instant now) {
        Objects.requireNonNull(requireOutput, "publication output validator");
        return transaction(connection -> {
            authorize(connection, key, intent);
            return JdbcTrainingReadIndex.publish(connection, key, manifest, intent, requireOutput, now);
        });
    }

    @Override
    public PublishedArrowSchema emptyResultSchema(Key key, GenerationManifest manifest, Intent intent, Instant now) {
        return transaction(connection -> {
            authority.requireCurrent(connection, key.id().tenantId(), intent.principal(), intent.authorizationScope());
            var version = find(connection, key, TrainingReadLock.SHARE).orElseThrow(
                    () -> new IllegalStateException("Training Dataset lifecycle does not exist"));
            requireIntent(version, intent);
            requireUnexpired(version, now);
            return JdbcTrainingPublishedSchema.read(connection, key, version, manifest);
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
            if (version.state() == TrainingDatasetState.PUBLISHING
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
        return transaction(connection -> JdbcDatasetSourceRetirement.begin(connection, key, now));
    }

    @Override
    public void requireDerivedSnapshotAncestryQualification(ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity authenticatedSubject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        reads.requireDerivedSnapshotAncestryQualification(request, intent, authenticatedSubject, expected, now);
    }

    @Override
    public ReadLease prepareDerivedSnapshotRead(ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity authenticatedSubject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        return reads.prepareDerivedSnapshotRead(request, intent, authenticatedSubject, expected, now);
    }

    @Override
    public ReadLease prepareRead(ReadRequest request, Intent intent, Instant now) {
        return reads.prepare(request, intent, now);
    }

    @Override
    public ReadLease prepareMaterializedQualificationRead(ReadRequest request, Intent intent, Instant now) {
        return reads.prepareMaterializedQualification(request, intent, now);
    }

    @Override
    public boolean reconcileSnapshotRead(ReadRequest request, Instant now) {
        return reads.reconcileSnapshot(request, now);
    }

    @Override
    public int reconcileRetiredSnapshotReads(int limit, Instant now) {
        return reads.reconcileRetiredSnapshots(limit, now);
    }

    @Override
    public List<ReadIdentity> requestExpiredDataReads(int limit, Instant now) {
        return reads.requestExpired(limit, now);
    }

    @Override
    public ClosingReadPage closingDataReads(Optional<ClosingReadCursor> after, int limit) {
        return reads.closingDataReads(after, limit);
    }

    @Override
    public Optional<ReadLease> findRead(String tenantId, String readId) {
        return reads.find(tenantId, readId);
    }

    @Override
    public java.util.Map<ReadIdentity, ReadLease> findReads(java.util.List<ReadIdentity> identities) {
        return reads.findAll(identities);
    }

    @Override
    public Optional<ReadLease> findReadByExecution(String readId) {
        return reads.findByExecution(readId);
    }

    @Override
    public ReadLease requireCurrentSnapshotRead(ReadRequest request, Instant now) {
        return reads.requireCurrentSnapshot(request, now);
    }

    @Override
    public Optional<ReadLease> requestCloseIfAuthorizationRevoked(ReadRequest request, Instant now) {
        return reads.closeIfAuthorizationRevoked(request, now);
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

    static Version requireShared(Connection connection, Key key) throws SQLException {
        return find(connection, key, TrainingReadLock.SHARE).orElseThrow(
                () -> new IllegalStateException("Training Dataset lifecycle does not exist"));
    }

    static Version require(Connection connection, Key key, boolean lock) throws SQLException {
        return find(connection, key, lock).orElseThrow(
                () -> new IllegalStateException("Training Dataset lifecycle does not exist"));
    }

    private static Optional<Version> find(Connection connection, Key key, boolean lock) throws SQLException {
        return find(connection, key, lock ? TrainingReadLock.UPDATE : TrainingReadLock.NONE);
    }

    private static Optional<Version> find(Connection connection, Key key, TrainingReadLock lock) throws SQLException {
        var query = switch (lock) {
            case NONE -> SELECT_VERSION + WHERE_KEY;
            case UPDATE -> SELECT_VERSION + WHERE_KEY + " FOR UPDATE";
            case SHARE -> SELECT_VERSION + WHERE_KEY + " FOR SHARE";
        };
        try (var statement = connection.prepareStatement(query)) {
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
        if (!row.getBoolean("has_primary_hold")) {
            throw new IllegalStateException("Dataset has no exact enrolled primary source hold");
        }
        var definition = new Definition(key, new Source(row.getString("source_id"),
                row.getString("source_snapshot"), row.getString("source_format"), row.getString("source_uuid"),
                row.getString("source_location"), row.getString("source_schema_fingerprint")),
                columns(row, "columns_json"),
                java.util.Base64.getEncoder().encodeToString(row.getBytes("output_schema_bytes")),
                row.getString("output_schema_sha256"), getInstant(row, "retention_until"), row.getString("pin_owner"),
                TrainingDatasetReadStrategy.valueOf(row.getString("read_strategy")),
                    row.getString("source_catalog_sha256"),
                row.getBoolean("private_singleton_qualification"), row.getBoolean("public_source_vector"));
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
        return new Version(definition, TrainingDatasetState.valueOf(row.getString("state")),
                TrainingDatasetPinState.valueOf(row.getString("pin_state")),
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
