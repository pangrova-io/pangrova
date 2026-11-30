package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.coordinator.generation.ProtectedSourceSchemaVerifier;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;

import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Authorized immutable Training Dataset SQL operations, backed by the shared Native export engine. */
public final class TrainingDatasetStatementService {
    private static final long RETRY_BACKOFF_SECONDS = 900;
    private static final long ACTIVE_RECLAIM_RETRY_SECONDS = 60;
    private static final Logger LOG = LoggerFactory.getLogger(TrainingDatasetStatementService.class);
    private final FeatureCatalogStore catalog;
    private final TrainingDatasetLifecycleStore lifecycle;
    private final GenerationJobStore jobs;
    private final AccessControl access;
    private final FeatureSourceCompiler compiler;
    private final DurableTabularExportPlanner planner;
    private final TrainingDatasetSourceRetention retention;
    private final StorageAuthorityResolver storageAuthority;
    private final TrainingDatasetArtifactReclaimer reclaimer;
    private final TrainingDatasetDefinitionValidator validator = new TrainingDatasetDefinitionValidator();
    private final Clock clock;

    @FunctionalInterface
    private interface StorageAuthorityResolver {
        org.pangrova.protocol.v2.ArtifactStorageAuthority requireCurrent(Version version);
    }

    /** Wires the exact catalog, durable job, policy, connector and storage owners. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, String artifactUri, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets) {
        this.catalog = Objects.requireNonNull(catalog);
        this.lifecycle = Objects.requireNonNull(lifecycle);
        this.jobs = Objects.requireNonNull(jobs);
        this.access = Objects.requireNonNull(access);
        this.compiler = Objects.requireNonNull(compiler);
        planner = new DurableTabularExportPlanner(splitPlanner, artifactUri, catalogs);
        retention = new TrainingDatasetSourceRetention(catalogs);
        storageAuthority = version -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version);
        reclaimer = new TrainingDatasetArtifactReclaimer(catalogs, secrets);
        clock = Clock.systemUTC();
    }

    /** Shared lifecycle authority used by exact fenced read dispatch. */
    public TrainingDatasetLifecycleStore lifecycle() {
        return lifecycle;
    }

    /** Creates one immutable SQL-defined version without publishing rows. */
    public Version create(CreateTrainingDatasetStatement statement, QuerySession session) {
        Key key = key(statement.datasetName(), statement.version(), session);
        var id = key.id();
        access.checkCanCreateTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
        var definition = validator.validateNew(statement.definitionJson());
        if (!definition.retentionUntil().isAfter(clock.instant())) {
            throw invalid("Training Dataset retention must be in the future");
        }
        QuerySession sourceSession = sourceSession(session, definition);
        var connector = SessionContextConverter.toConnectorSession(sourceSession, definition.source().catalog(),
                definition.source().schema());
        var deployment = retention.deployment(definition.source(), connector, null);
        String sourceDeployment = deployment.fingerprint();
        var compiled = compiler.compile(definition.query(), sourceSession);
        var output = validator.verifyCompiled(definition, compiled);
        var selected = exactSelection(compiled, definition.snapshot());
        ProtectedSourceSchemaVerifier.verifySelected(definition.source(), selected, compiled);
        Source source = retention.observe(definition.source(), definition.snapshot(), connector,
                definition.strategy(), selected, sourceDeployment);
        var candidate = new TrainingDatasetVersion(id, key.version(), principal(session),
                Map.of(source.id(), source.snapshot()), Map.of(), definition.label(), compiled.planBytes(),
                Sha256Digests.sha256Hex(compiled.planBytes()), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                definition.schemaJson(), definition.lineageJson(), definition.canonicalJson(), definition.sha256(),
                clock.instant());
        deployment.verifyCurrent();
        var durable = new Definition(key, source, compiled.outputNames(), output.base64(), output.sha256(),
                definition.retentionUntil(), SnapshotPinOwner.forTrainingDataset(keyDigest(key)).id(),
                definition.strategy(), sourceDeployment);
        var member = new DatasetSourceHold(source, sourceDeployment, selected.sourceIdentity(), durable.pinOwner());
        return lifecycle.createWithSources(candidate, durable, List.of(member), statement.ifNotExists(),
                clock.instant());
    }

    /** Reserves retention, pins the source, and submits the exact asynchronous Native export. */
    public Version publish(PublishTrainingDatasetStatement statement, QuerySession session) {
        Key key = key(statement.datasetName(), statement.version(), session);
        var candidate = requireOwner(key, session);
        Version version = requireVersion(key);
        authorizeSingleSource(version, candidate, session);
        requireSourceDeployment(version);
        if (version.definition().strategy() == ReadStrategy.SNAPSHOT && version.state() == State.PUBLISHED) {
            // A logical publication has no physical export to refresh.
            validateRetainedSource(version);
            return version;
        }
        if (version.export().isPresent()
                && (version.state() == State.PUBLISHING || version.state() == State.PUBLISHED)) {
            jobs.loadAuthorizedDispatchSpec(key.id().tenantId(), version.export().orElseThrow().jobId());
            return refresh(version);
        }
        if (version.state() != State.DEFINED && version.state() != State.PUBLISHING) {
            throw invalid("Training Dataset version cannot enter publication from " + version.state());
        }
        var definition = validator.validate(candidate.definitionJson());
        requirePersistedDefinition(candidate, version, definition);
        QuerySession sourceSession = sourceSession(session, definition);
        var connector = SessionContextConverter.toConnectorSession(sourceSession, definition.source().catalog(),
                definition.source().schema());
        if (definition.strategy() == ReadStrategy.MATERIALIZED) {
            planner.validateTrainingStorage(definition.source(), connector);
        }
        TrainingDatasetSourceRetention.requireSupported(definition.strategy(), version.definition().source().format());
        var compiled = compiler.compile(definition.query(), sourceSession);
        var outputSchema = validator.verifyCompiled(definition, compiled);
        if (!outputSchema.sha256().equals(version.definition().outputSchemaSha256())
                || !compiled.outputNames().equals(version.definition().columns())
                || !Sha256Digests.sha256Hex(compiled.planBytes()).equals(candidate.normalizedPlanSha256())) {
            throw invalid("Training Dataset compilation differs from immutable version");
        }
        var exportDefinition = new DurableTabularExportPlanner.ExportDefinition(key.id().tenantId(),
                CatalogExportKind.TRAINING_DATASET, key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName(), key.version(), version.definition().source().id(),
                definition.sha256(), "training-dataset/" + keyDigest(key));
        var intent = new Intent(principal(session),
                DurableTabularExportPlanner.authorizationScope(exportDefinition, compiled));
        var selectedAtPublication = exactSelection(compiled, definition.snapshot());
        version = confirmPublicationHold(version, intent, selectedAtPublication.sourceIdentity(), connector);
        if (version.export().isPresent()) {
            return refresh(version);
        }
        if (!version.definition().source().equals(retention.observe(definition.source(), definition.snapshot(),
                connector, definition.strategy(), selectedAtPublication, version.definition().sourceCatalogSha256()))) {
            throw invalid("Dataset selected physical source differs from definition");
        }
        ProtectedSourceSchemaVerifier.verifySelected(definition.source(), selectedAtPublication, compiled);
        requireSourceDeployment(version);
        retention.validate(version.definition().source(), version.definition().pinOwner(), connector,
                version.definition().sourceCatalogSha256());
        if (definition.strategy() == ReadStrategy.SNAPSHOT) {
            String sourceReadIdentity = selectedAtPublication.sourceIdentity();
            return lifecycle.markSnapshotPublished(key,
                    new SnapshotPublication(snapshotFingerprint(version.definition(), candidate, intent,
                            sourceReadIdentity), sourceReadIdentity, clock.instant()), intent, clock.instant());
        }
        var prepared = planner.prepare(exportDefinition, definition.snapshot(), connector,
                principal(session), compiled);
        retention.validate(version.definition().source(), version.definition().pinOwner(), connector,
                version.definition().sourceCatalogSha256());
        return lifecycle.bindExport(key, prepared.request(), prepared.job(), prepared.dispatch(), prepared.pages(),
                java.util.Base64.getEncoder().encodeToString(prepared.storageAuthority().toByteArray()),
                clock.instant());
    }

    /** Inspects a version under its immutable owner and current source/target authority. */
    public Version describe(Key key, QuerySession session) {
        var candidate = requireOwner(key, session);
        Version version = requireVersion(key);
        authorizeSource(version, candidate, session);
        authorizeTarget(key, session);
        if (version.export().isPresent()
                && (version.state() == State.PUBLISHING || version.state() == State.PUBLISHED)) {
            jobs.loadAuthorizedDispatchSpec(key.id().tenantId(), version.export().orElseThrow().jobId());
        }
        return refresh(version);
    }

    /** Revokes new reads while preserving acknowledged retention and physical drain. */
    public Version retire(Key key, QuerySession session) {
        requireOwner(key, session);
        authorizeTarget(key, session);
        Version version = lifecycle.retire(key, clock.instant());
        version.export().ifPresent(export -> jobs.cancelJob(key.id().tenantId(), export.jobId(),
                "Training Dataset retired", clock.instant()));
        return version;
    }

    /** Invoked at each existing generic dispatcher admission, before claiming any source work. */
    public void validateExportSnapshot(GenerationJob job) {
        var version = lifecycle.findExport(job.tenantId(), job.jobId()).orElseThrow(
                () -> new IllegalStateException("Training Dataset export has no durable lifecycle"));
        if (version.state() != State.PUBLISHING || !version.definition().retentionUntil().isAfter(clock.instant())) {
            throw new SnapshotExpiredException(job.sourceSnapshot(), "Training Dataset publication is no longer open");
        }
        var source = version.definition().source();
        var export = version.export().orElseThrow();
        if (version.pinState() != TrainingDatasetLifecycleStore.PinState.PINNED
                || !source.id().equals(job.sourceId()) || !source.snapshot().equals(job.sourceSnapshot())
                || !export.artifactId().equals(job.artifactId())
                || !export.generation().equals(job.stagingGeneration())) {
            throw new IllegalStateException("Training Dataset export source identity mismatch");
        }
        jobs.loadAuthorizedDispatchSpec(job.tenantId(), job.jobId());
        storageAuthority.requireCurrent(version);
        retention.validate(source, version.definition().pinOwner(),
                TrainingDatasetSourceRetention.retainedSession(version), version.definition().sourceCatalogSha256());
    }

    /** Completes actual generic publications independently of client polling. */
    public void reconcilePublications() {
        var now = clock.instant();
        for (Key key : lifecycle.publicationCandidates(32, now)) {
            try {
                refresh(requireVersion(key));
            } catch (RuntimeException failure) {
                // Current subject/policy/connector authority may have changed. Do not
                // fabricate a successful publication; preserve the immutable job for retirement.
                lifecycle.deferPublication(key, clock.instant().plusSeconds(RETRY_BACKOFF_SECONDS));
                LOG.warn("event=training_dataset_publication_retry dataset={} version={} reason={}",
                        key.id().datasetName(), key.version(), failure.getMessage());
            }
        }
    }

    /** Bounded maintenance; no path-based artifact deletion or TTL-based physical-drain inference. */
    public void reconcileRetention() {
        var now = clock.instant();
        for (Key key : lifecycle.retentionCandidates(32, now)) {
            try {
                Version version = lifecycle.retire(key, now);
                version.export().ifPresent(export -> jobs.cancelJob(key.id().tenantId(), export.jobId(),
                        "Training Dataset retention elapsed", now));
                var members = lifecycle.sourceHolds(key);
                if (members.size() > 1) {
                    retireMembers(key, members, now);
                    continue;
                }
                if (version.pinState() == TrainingDatasetLifecycleStore.PinState.INTENDED) {
                    lifecycle.revokeUnconfirmedSource(key, now, claim -> {
                        requireSourceDeployment(claim);
                        return retention.revokeUnconfirmed(claim);
                    });
                }
                lifecycle.claimSourceRelease(key, now).ifPresent(claim -> {
                    requireSourceDeployment(claim);
                    retention.unpin(claim.definition().source(), claim.definition().pinOwner(),
                            TrainingDatasetSourceRetention.retainedSession(claim),
                            claim.definition().sourceCatalogSha256());
                    lifecycle.markSourceReleased(key, claim.definition().pinOwner(), clock.instant());
                });
                var current = requireVersion(key);
                var receipts = lifecycle.artifactReclaimCandidates(key, 4, clock.instant());
                if (!receipts.isEmpty() && current.export().isPresent()) {
                    var job = jobs.findJob(key.id().tenantId(), current.export().orElseThrow().jobId()).orElseThrow();
                    if (job.state() == GenerationJobState.PUBLISHED) {
                        var manifest = manifest(current);
                        TabularExportManifestCodec.verifyAndOrder(manifest,
                                jobs.loadCompleteOutputs(key.id().tenantId(), manifest.jobId()));
                    }
                }
                reclaimer.reclaim(current, receipts, receipt -> {
                    if (!lifecycle.recordArtifactReclaimed(key, receipt, clock.instant())) {
                        throw new IllegalStateException("Training Dataset reclaim lost its exact durable receipt");
                    }
                });
                var completed = lifecycle.finishRetirement(key, clock.instant());
                if (completed.state() != State.RETIRED) {
                    lifecycle.deferRetention(key, clock.instant().plusSeconds(
                            receipts.isEmpty() ? RETRY_BACKOFF_SECONDS : ACTIVE_RECLAIM_RETRY_SECONDS));
                }
            } catch (RuntimeException failure) {
                LOG.warn("event=training_dataset_retention_retry dataset={} version={} reason={}",
                        key.id().datasetName(), key.version(), failure.getMessage());
                lifecycle.deferRetention(key, clock.instant().plusSeconds(RETRY_BACKOFF_SECONDS));
            }
        }
    }

    private void retireMembers(Key key, List<TrainingDatasetLifecycleStore.SourceHoldStatus> members,
            java.time.Instant now) {
        for (var member : members) {
            if (member.state() == TrainingDatasetLifecycleStore.PinState.RELEASED) continue;
            try {
                lifecycle.releaseSourceHold(key, member.hold(), this::releaseMember, now);
            } catch (RuntimeException unknown) {
                // One unavailable catalog must not starve the other independently provable releases.
                LOG.warn("event=dataset_member_retention_retry dataset={} version={}",
                        key.id().datasetName(), key.version(), unknown);
            }
        }
        if (requireVersion(key).state() != State.RETIRED) {
            lifecycle.deferRetention(key, now.plusSeconds(RETRY_BACKOFF_SECONDS));
        }
    }

    private boolean releaseMember(Version version, TrainingDatasetLifecycleStore.SourceHoldStatus member) {
        var claim = member.hold();
        DatasetRetainedSourceAuthority.requireOwner(version.definition(), claim);
        var session = TrainingDatasetSourceRetention.retainedSession(version, claim.source());
        if (member.state() == TrainingDatasetLifecycleStore.PinState.INTENDED) {
            return retention.revokeUnconfirmed(claim.source(), claim.owner(), session, claim.catalogSha256());
        }
        retention.unpin(claim.source(), claim.owner(), session, claim.catalogSha256());
        return true;
    }

    private static void requirePersistedDefinition(TrainingDatasetVersion candidate, Version version,
            TrainingDatasetDefinitionValidator.Definition definition) {
        if (!definition.sha256().equals(candidate.definitionSha256())
                || !Map.of(version.definition().source().id(), version.definition().source().snapshot())
                        .equals(candidate.sourceSnapshots())
                || !version.definition().source().id().equals(definition.source().toString())
                || !version.definition().source().snapshot().equals(definition.snapshot())
                || version.definition().strategy() != definition.strategy()) {
            throw invalid("Persisted Training Dataset definition identity differs");
        }
    }

    private Version confirmPublicationHold(Version current, Intent intent, String readIdentity,
            org.pangrova.connector.api.session.ConnectorSession connector) {
        var definition = current.definition();
        var key = definition.key();
        var members = lifecycle.sourceHolds(key);
        if (!members.isEmpty()) {
            if (members.size() != 1) throw invalid("Multi-source Dataset reads are not yet qualified");
            var expected = new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                    readIdentity, definition.pinOwner());
            if (!members.get(0).hold().equals(expected)) throw invalid("Dataset selected source membership changed");
        }
        var reserved = lifecycle.reservePublication(key, intent, clock.instant());
        if (reserved.export().isPresent()) return reserved;
        if (members.isEmpty()) {
            return lifecycle.markPinned(key, intent,
                    exact -> retention.pin(exact.source(), exact.pinOwner(), connector, exact.sourceCatalogSha256()),
                    clock.instant());
        }
        return lifecycle.confirmSourceHold(key, intent, members.get(0).hold(),
                member -> retention.pin(member.source(), member.owner(), connector, member.catalogSha256()),
                clock.instant());
    }

    /** Reads only the bounded verified range; current owner, storage and source authority are not cached. */
    public PublishedPage publishedPage(Key key, QuerySession session, String manifestSha256,
            long start, long stop, long maxBytes, int maxObjects) {
        Version version = describe(key, session);
        if (version.definition().strategy() != ReadStrategy.MATERIALIZED
                || version.state() != State.PUBLISHED || !version.definition().retentionUntil().isAfter(clock.instant())
                || !Sha256Digests.equalSha256(version.published().orElseThrow().manifestSha256(), manifestSha256)) {
            throw invalid("Training Dataset requested manifest is not readable");
        }
        validateRetainedSource(version);
        var storage = storageAuthority.requireCurrent(version);
        var manifest = manifest(version);
        if (!Sha256Digests.equalSha256(manifest.manifestSha256(), manifestSha256)) {
            throw invalid("Training Dataset publication identity changed");
        }
        var page = lifecycle.indexedPage(key, manifest, version.intent().orElseThrow(),
                start, stop, maxBytes, maxObjects, clock.instant());
        if (page.ranges().stream().anyMatch(range ->
                !TrainingDatasetStorageAuthority.ownsObject(storage, range.output().opaqueUri())
                || (storage.getRequireS3Version() && range.output().s3VersionId().isEmpty()))) {
            throw invalid("Training Dataset export lacks exact scoped immutable object receipts");
        }
        if (!version.definition().retentionUntil().isAfter(clock.instant())) {
            throw invalid("Training Dataset retention promise expired while planning its page");
        }
        return new PublishedPage(version, manifest, page);
    }

    public record PublishedPage(Version version, GenerationManifest manifest,
                                TrainingDatasetLifecycleStore.IndexedPage page) {}

    private Version refresh(Version version) {
        if (version.state() != State.PUBLISHING || version.export().isEmpty()) {
            return version;
        }
        var key = version.definition().key();
        var export = version.export().orElseThrow();
        var job = jobs.findJob(key.id().tenantId(), export.jobId()).orElseThrow();
        if (job.state() == GenerationJobState.PUBLISHED) {
            validateRetainedSource(version);
            var manifest = manifest(version);
            verifiedObjects(version, manifest);
            return lifecycle.markPublished(key, manifest, version.intent().orElseThrow(), clock.instant());
        }
        if (job.state() == GenerationJobState.FAILED || job.state() == GenerationJobState.CANCELLED) {
            return lifecycle.markFailed(key, job.jobId(), clock.instant());
        }
        return version;
    }

    private void validateRetainedSource(Version version) {
        requireSourceDeployment(version);
        retention.validate(version.definition().source(), version.definition().pinOwner(),
                TrainingDatasetSourceRetention.retainedSession(version), version.definition().sourceCatalogSha256());
    }

    private void requireSourceDeployment(Version version) {
        var source = TrainingDatasetSourceRetention.name(version.definition().source());
        // DEFINED versions have no deferred principal yet; only tenant admission is needed for this preflight.
        retention.requireDeployment(source, version.definition().key().id().tenantId(),
                version.definition().sourceCatalogSha256());
    }

    /** Server-authored ordinary snapshot read, not an ordered split/range cursor. */
    record SnapshotRead(Version version, QuerySession session, String sql, Intent intent) {}

    SnapshotRead snapshotRead(Key key, QuerySession caller, String manifestSha256) {
        var candidate = requireOwner(key, caller);
        var version = requireVersion(key);
        var members = authorizeSingleSource(version, candidate, caller);
        if (version.definition().strategy() != ReadStrategy.SNAPSHOT || version.state() != State.PUBLISHED
                || !version.definition().retentionUntil().isAfter(clock.instant())
                || version.readManifestSha256()
                        .filter(value -> Sha256Digests.equalSha256(value, manifestSha256)).isEmpty()) {
            throw invalid("Dataset snapshot publication is not readable");
        }
        validateRetainedSource(version);
        var definition = validator.validate(candidate.definitionJson());
        if (definition.strategy() != ReadStrategy.SNAPSHOT
                || !definition.sha256().equals(candidate.definitionSha256())
                || !definition.source().toString().equals(version.definition().source().id())
                || !definition.snapshot().equals(version.definition().source().snapshot())) {
            throw invalid("Dataset persisted logical definition differs");
        }
        var pinnedSession = sourceSession(caller, definition);
        var compiled = compiler.compile(definition.query(), pinnedSession);
        var output = validator.verifyCompiled(definition, compiled);
        if (!output.sha256().equals(version.definition().outputSchemaSha256())
                || !compiled.outputNames().equals(version.definition().columns())
                || !Sha256Digests.sha256Hex(compiled.planBytes()).equals(candidate.normalizedPlanSha256())) {
            throw invalid("Dataset snapshot definition or current policy changed");
        }
        var target = new DurableTabularExportPlanner.ExportDefinition(key.id().tenantId(),
                CatalogExportKind.TRAINING_DATASET, key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName(), key.version(), version.definition().source().id(),
                definition.sha256(), "training-dataset/" + keyDigest(key));
        var intent = new Intent(principal(caller), DurableTabularExportPlanner.authorizationScope(target, compiled));
        String sourceIdentity = snapshotReadIdentity(compiled, definition.snapshot());
        if (!version.snapshot().orElseThrow().sourceReadIdentity().equals(sourceIdentity)
                || !Sha256Digests.equalSha256(manifestSha256,
                        snapshotFingerprint(version.definition(), candidate, intent, sourceIdentity))) {
            throw invalid("Dataset snapshot manifest or policy identity changed");
        }
        var fence = DatasetRetainedSourceAuthority.pinnedFence(version, candidate, members, compiled);
        return new SnapshotRead(version, pinnedSession.withSnapshotReadFence(fence), definition.query(), intent);
    }

    /** Length-framed logical manifest: source/catalog/selection/policy/retention, never object counts. */
    private static String snapshotReadIdentity(org.pangrova.planner.analysis.AuthorizedRelation relation,
            String snapshot) {
        return exactSelection(relation, snapshot).sourceIdentity();
    }

    private static org.pangrova.connector.api.metadata.table.ConnectorReadSelection exactSelection(
            org.pangrova.planner.analysis.AuthorizedRelation relation, String snapshot) {
        var binding = relation.sources().get(0).readBinding().orElseThrow(
                () -> invalid("Dataset snapshot has no exact connector read binding"));
        if (binding.snapshotId().isEmpty() || binding.snapshotId().orElseThrow() != Long.parseLong(snapshot)) {
            throw invalid("Dataset selected connector snapshot differs from its definition");
        }
        return binding;
    }

    private static String snapshotFingerprint(Definition definition, TrainingDatasetVersion catalogVersion,
            Intent intent, String sourceReadIdentity) {
        return TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, catalogVersion, intent.principal(),
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), sourceReadIdentity);
    }

    private List<GenerationOutput> verifiedObjects(Version version, GenerationManifest manifest) {
        var storage = storageAuthority.requireCurrent(version);
        var objects = TabularExportManifestCodec.verifyAndOrder(manifest,
                jobs.loadCompleteOutputs(version.definition().key().id().tenantId(), manifest.jobId()));
        if (objects.isEmpty() || objects.stream().anyMatch(output ->
                !TrainingDatasetStorageAuthority.ownsObject(storage, output.opaqueUri())
                || (storage.getRequireS3Version() && output.s3VersionId().isEmpty()))) {
            throw invalid("Training Dataset export lacks exact scoped immutable object receipts");
        }
        return objects;
    }

    private GenerationManifest manifest(Version version) {
        var export = version.export().orElseThrow();
        var manifest = jobs.findPublishedGeneration(version.definition().key().id().tenantId(), export.artifactId(),
                export.generation(), version.definition().source().snapshot()).orElseThrow(
                        () -> invalid("Training Dataset durable export manifest is unavailable"));
        if (!manifest.jobId().equals(export.jobId())
                || !manifest.sourceId().equals(version.definition().source().id())) {
            throw invalid("Training Dataset durable export manifest identity differs");
        }
        return manifest;
    }

    private Version requireVersion(Key key) {
        return lifecycle.find(key).orElseThrow(() -> invalid("Training Dataset version does not exist"));
    }

    private TrainingDatasetVersion requireOwner(Key key, QuerySession session) {
        String principal = principal(session);
        if (!key.id().tenantId().equals(session.tenantId())) {
            throw denied();
        }
        var version = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow(
                () -> invalid("Training Dataset version does not exist"));
        if (!principal.equals(version.ownerPrincipal())) {
            throw denied();
        }
        return version;
    }

    private void authorizeTarget(Key key, QuerySession session) {
        var id = key.id();
        access.checkCanAlterTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
    }

    private List<TrainingDatasetLifecycleStore.SourceHoldStatus> authorizeSingleSource(Version version,
            TrainingDatasetVersion logical, QuerySession session) {
        var members = authorizeSource(version, logical, session);
        authorizeTarget(version.definition().key(), session);
        if (members.size() > 1) throw invalid("Multi-source Dataset reads are not yet qualified");
        return members;
    }

    private List<TrainingDatasetLifecycleStore.SourceHoldStatus> authorizeSource(Version version,
            TrainingDatasetVersion logical, QuerySession session) {
        return DatasetRetainedSourceAuthority.requireSelect(version, logical, lifecycle.sourceHolds(
                version.definition().key()), source -> access.checkCanSelectFromTable(session.userIdentity(),
                        source.catalog(), source.schema(), source.table()));
    }

    private QuerySession sourceSession(QuerySession session, TrainingDatasetDefinitionValidator.Definition definition) {
        var source = definition.source();
        access.checkCanSelectFromTable(session.userIdentity(), source.catalog(), source.schema(), source.table());
        long snapshot;
        try {
            snapshot = Long.parseLong(definition.snapshot());
        } catch (NumberFormatException invalid) {
            throw invalid("Training Dataset Iceberg snapshot token must be a canonical positive decimal");
        }
        if (snapshot <= 0 || !Long.toString(snapshot).equals(definition.snapshot())) {
            throw invalid("Training Dataset Iceberg snapshot token must be a canonical positive decimal");
        }
        var properties = new HashMap<>(session.sessionProperties());
        properties.put("catalog", source.catalog());
        properties.put("schema", source.schema());
        return session.withSessionProperties(properties).withSourceSnapshots(Map.of(
                org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.tableKey(
                        source.catalog(), source.schema(), source.table()), snapshot));
    }

    /** Resolves a SQL dataset name in the authenticated tenant and session namespace. */
    public static Key key(Identifier name, long version, QuerySession session) {
        principal(session);
        var parts = name.parts();
        var catalog = session.sessionProperties().getOrDefault("catalog", "default");
        var schema = session.sessionProperties().getOrDefault("schema", "default");
        var id = switch (parts.size()) {
            case 3 -> new TrainingDatasetId(session.tenantId(), parts.get(0), parts.get(1), parts.get(2));
            case 2 -> new TrainingDatasetId(session.tenantId(), catalog, parts.get(0), parts.get(1));
            case 1 -> new TrainingDatasetId(session.tenantId(), catalog, schema, parts.get(0));
            default -> throw invalid("Training Dataset name must have one to three parts");
        };
        return new Key(id, version);
    }

    private static String keyDigest(Key key) {
        var id = key.id();
        return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(
                List.of(id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), key.version())));
    }

    private static String principal(QuerySession session) {
        if (session == null || session.userIdentity() == null || session.userIdentity().principal() == null
                || session.userIdentity().principal().isBlank() || session.tenantId() == null
                || session.tenantId().isBlank()) {
            throw denied();
        }
        return session.userIdentity().principal();
    }

    private static PangrovaException denied() {
        return new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                "Training Dataset requires its authenticated owner");
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
