package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.file.importing.enums.StageImportChildObservation;
import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportRetirement;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.http.endpoint.file.StageExactPublicationResource;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.file.importing.FrozenStageNativeInput;
import org.pangrova.coordinator.file.importing.StageDisplacedObjectRetirement;
import org.pangrova.coordinator.file.importing.StageImportChildWriter;
import org.pangrova.coordinator.file.importing.StageImportJobService;
import org.pangrova.coordinator.file.importing.StageImportWriteAdmission;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;

import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.persistence.file.api.importing.StageImportPublication.exactOwner;
import static org.pangrova.persistence.file.api.importing.ExactStagePreparation.preparationOwner;

/** Optional first-cohort Stage composition; only explicit trusted backend identity enables the surface. */
final class StageImportRuntime implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(StageImportRuntime.class);
    private static final String BACKEND_PROPERTY = "pangrova.stage-import.managed-backend-sha256";
    private static final String EXACT_CLIENT_PROPERTY = "pangrova.stage-import.exact-client-enabled";
    private static final int POLL_BATCH = 8;
    private static final Duration DISPLACED_RETIREMENT_LEASE = Duration.ofSeconds(30);
    private final boolean exactClientEnabled;
    private final Dependencies deps;
    private final StageImportJobStore jobs;
    private final StageImportPublication imports;
    private final MetaStagePreparations tickets;
    private final StageImportCurrentAuthority authority;
    private final FileSpaceAccessService fileAccess;
    private final WorkerFileClient fileClient;
    private final StagePublicationMode publicationMode;
    private final Optional<ObjectLocation> exactRetirementDestination;
    private final ManagedFileCapabilityKeyring exactKeys;
    private final Optional<ExactStagePreparationQualification> exactQualification;
    private final Optional<FrozenReadHost> frozenRead;
    private final Optional<TrustedFrozenStageNativeChildRelease> frozenNativeChild;
    private StageImportJobService service;
    private StageImportChildWriter frozenWriter;
    private boolean closed;

    private record FrozenReadHost(TrustedExactStageRelease.FrozenRead deployment, FrozenStageReadRuns runs) {}

    /** Binds the current destination and exact storage authority to the same Stage job owner. */
    @FunctionalInterface
    interface ImportFactory {
        MetaStageImportJobs.Delivery open(StageImportCurrentAuthority authority,
                Optional<ObjectLocation> destination,
                Optional<ManagedFileCapabilityKeyring> keys);
    }

    record Stores(ImportFactory imports) {
        Stores {
            Objects.requireNonNull(imports, "Stage imports");
        }

        static Stores preparation(QueryFileServices files) {
            return new Stores((authority, destination, keys) -> {
                if (authority.publicationMode() != StagePublicationMode.EXACT_VERSIONED) {
                    throw new IllegalStateException("Private Stage requires a verified exact destination");
                }
                return new MetaExactStagePreparation(files.stageImports(), destination.orElseThrow(),
                        keys.orElseThrow());
            });
        }

        static Stores governed(QueryFileServices files) {
            return new Stores((authority, destination, keys) -> {
                if (destination.isPresent() || keys.isPresent()
                        || authority.publicationMode() != StagePublicationMode.GOVERNED_CONTENT) {
                    throw new IllegalStateException("Private exact storage requires an independently installed owner");
                }
                return new MetaStagePublication(files.stageImports());
            });
        }
    }

    record Dependencies(Optional<Stores> stores, AccessControl accessControl,
                        CoordinatorBootstrapConfig config, WorkerManager workers, AuditEventEmitter audit,
                        HighAvailabilityCoordinationService coordination,
                        QueryFileServices files) {
        /** Only an independently verified deployment can replace governed preparation with an exact-only host. */
        StageImportRuntime open(Optional<TrustedExactStageRelease> release,
                SecretResolver secrets) {
            if (Boolean.getBoolean(EXACT_CLIENT_PROPERTY)
                    && release.flatMap(TrustedExactStageRelease::frozenNativeChild).isEmpty()) {
                throw new IllegalStateException("Exact Stage clients require an independently qualified Native writer");
            }
            if (release.isEmpty()) return governed();
            if (!System.getProperty(BACKEND_PROPERTY, "").isBlank()) {
                throw new IllegalStateException("A Stage host must have one publication mode");
            }
            var exact = release.orElseThrow();
            exact.requireDeployment(config);
            var child = exact.frozenNativeChild()
                    .map(installed -> new TrustedFrozenStageNativeChildRelease(exact));
            return createPrivateExact(this, exact.file(), exact.keys(), secrets, Optional.of(exact.qualification()),
                    exact.frozenRead(), child);
        }

        /** Requires explicit operator-selected physical managed backend; absent configuration advertises nothing. */
        private StageImportRuntime governed() {
            String backend = System.getProperty(BACKEND_PROPERTY, "");
            if (backend.isBlank()) return null;
            if (!Sha256Digests.isSha256Hex(backend)) {
                throw new IllegalArgumentException("Invalid managed Stage backend");
            }
            return new StageImportRuntime(this, backend, StagePublicationMode.GOVERNED_CONTENT, null, null,
                    Optional.empty(), Optional.empty(), Optional.empty());
        }
    }

    /** Explicit private host assembly; never selected by public deployment configuration or automatic startup. */
    static StageImportRuntime createPrivateExact(Dependencies deps, FileStorageConfig file, FileCapabilityKeys refs,
            SecretResolver secrets) {
        return createPrivateExact(deps, file, refs, secrets, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static StageImportRuntime createPrivateExact(Dependencies deps, FileStorageConfig file,
            FileCapabilityKeys refs, SecretResolver secrets, Optional<ExactStagePreparationQualification> role,
            Optional<TrustedExactStageRelease.FrozenRead> frozenRead,
            Optional<TrustedFrozenStageNativeChildRelease> frozenNativeChild) {
        var destination = exactDestination(file, role);
        var keys = refs.open(secrets);
        try {
            return new StageImportRuntime(deps, destination.revisionScopeSha256(),
                    StagePublicationMode.EXACT_VERSIONED, destination, keys, role, frozenRead, frozenNativeChild);
        } catch (RuntimeException | Error failure) {
            keys.close();
            throw failure;
        }
    }

    static ObjectLocation exactDestination(FileStorageConfig file, Optional<ExactStagePreparationQualification> role) {
        var destination = BlobStorageFactory.requireExactManagedLocation(file.providerProperties(),
                java.util.ServiceLoader.load(BlobStorageFactory.class, StageImportRuntime.class.getClassLoader()));
        role.ifPresent(accepted -> {
            if (!Sha256Digests.equalSha256(accepted.backendSha256(), destination.revisionScopeSha256())) {
                throw new IllegalStateException("Exact FILE destination differs from the signed preparation scope");
            }
        });
        return destination;
    }

    private StageImportRuntime(Dependencies deps, String backend, StagePublicationMode publicationMode,
            ObjectLocation exactDestination, ManagedFileCapabilityKeyring exactKeys,
            Optional<ExactStagePreparationQualification> exactQualification,
            Optional<TrustedExactStageRelease.FrozenRead> frozenRead,
            Optional<TrustedFrozenStageNativeChildRelease> frozenNativeChild) {
        this.frozenNativeChild = Objects.requireNonNull(frozenNativeChild);
        this.exactClientEnabled = frozenNativeChild.isPresent() && Boolean.getBoolean(EXACT_CLIENT_PROPERTY);
        this.exactQualification = Objects.requireNonNull(exactQualification);
        this.frozenRead = Objects.requireNonNull(frozenRead)
                .map(read -> new FrozenReadHost(read, new FrozenStageReadRuns(read.maxConcurrent())));
        this.deps = deps;
        this.exactKeys = exactKeys;
        this.publicationMode = Objects.requireNonNull(publicationMode);
        this.exactRetirementDestination = Optional.ofNullable(exactDestination);
        if (publicationMode == StagePublicationMode.GOVERNED_CONTENT ? exactDestination != null || exactKeys != null
                : exactDestination == null || exactKeys == null) {
            throw new IllegalArgumentException("Storage host does not match its installed Stage publication mode");
        }
        var stores = deps.stores().orElseThrow(
                () -> new IllegalStateException("Stage import requires an installed Meta publication authority"));
        var access = Objects.requireNonNull(deps.accessControl(), "Stage import requires authorization");
        var files = Objects.requireNonNull(deps.files(), "Stage import requires FILE services");
        Objects.requireNonNull(deps.coordination(), "Stage import requires durable execution ownership");
        String secret = deps.config().internalAuthSecret();
        if (secret == null || secret.isBlank()) throw new IllegalArgumentException("Stage import requires file grants");
        var current = new StageImportCurrentAuthority.Dependencies(
                files.spaces(), files.profiles(), files.subjects(), access, access,
                        files.stageAuthority()::stageTable, access,
                StageSubjectGuard.FILE_AUTHORITY);
        StageImportCurrentAuthority.Declaration declaration = (table, actor) ->
                files.stageAuthority().stageDeclaration(table, actor, deps.config().core().pluginDirectory());
        authority = exactDestination == null
                ? StageImportCurrentAuthority.governed(current, files.stageBases(), declaration,
                        backend)
                : StageImportCurrentAuthority.exact(current, files.stageBases(), declaration,
                        exactDestination, exactKeys);
        var publication = Objects.requireNonNull(stores.imports().open(authority, exactRetirementDestination,
                Optional.ofNullable(exactKeys)), "Stage imports");
        imports = publication;
        tickets = new MetaStagePreparations(files.stageImports(), imports);
        jobs = new MetaStageImportJobs(files.stageImports(), publication);
        var context = FileSpaceAccessService.FileSpaceAccessContext.of(
                System.getProperty("pangrova.files.managed-storage-profile", ""),
                () -> deps.workers().getActiveWorkers().stream()
                        .map(worker -> "http://" + worker.host() + ":" + worker.httpPort()).toList(),
                new FileGrantAudit(Objects.requireNonNull(deps.audit())::emit), secret, files.subjects());
        fileAccess = new FileSpaceAccessService(files.spaces(), files.profiles(), access, context);
        fileClient = WorkerFileClient.create(secret);
    }

    /** Reentry after a sent delete or lost response resolves the same private candidate and original Stage job. */
    synchronized Optional<ExactObjectReclaimEvidence> retireDisplaced(TrustedExactStageRelease release,
            UUID importId, UUID candidate, String tenant, UserIdentity actor) throws IOException {
        return retireDisplaced(release, importId, tenant, actor, (manifest, owner) -> candidate);
    }

    private Optional<ExactObjectReclaimEvidence> retireDisplaced(TrustedExactStageRelease release, UUID importId,
            String tenant, UserIdentity actor,
            java.util.function.BiFunction<StageImportManifest, ExecutionAnchor, UUID> selection) throws IOException {
        if (closed || service == null || publicationMode != StagePublicationMode.EXACT_VERSIONED) {
            throw new IllegalStateException("Displaced FILE retirement requires a live private Stage owner");
        }
        var role = release.displacedRetirement()
                .orElseThrow(() -> new IllegalStateException("Independent displaced FILE retirement is not installed"));
        var job = jobs.find(importId, tenant, actor.principal())
                .orElseThrow(() -> new org.pangrova.security.api.exception.AccessDeniedException("Unknown Stage job"));
        if (job.terminal().isEmpty() || job.manifest().isEmpty()) {
            throw new IllegalStateException("Displaced FILE retirement requires the original terminal Stage job");
        }
        var manifest = job.manifest().orElseThrow();
        // Only a fresh grant from the same selected process authority: never adopt any cached/live owner.
        var lease = deps.coordination().acquireFreshExecution(manifest.executionId(), deps.config().coordinatorId(),
                DISPLACED_RETIREMENT_LEASE)
                .orElseThrow(() -> new IllegalStateException("Original Stage job already has a live owner"));
        try {
            var owner = lease.anchor();
            UUID candidate = selection.apply(manifest, owner);
            return reclaimDisplaced(role, manifest, candidate, actor, owner);
        } finally {
            lease.close();
        }
    }

    private synchronized StageImportRetirement retireClientSource(UUID importId, String manifestSha256,
            String sourceSha256, String tenant, UserIdentity actor) throws IOException {
        var release = frozenNativeChild.orElseThrow().preparation();
        ExactObjectReclaimObservation observation = null;
        try {
            // Reuse the public owner, signed target and current durable permissions, including after restart.
            var status = requireLiveService().describe(importId, tenant, actor);
            if (!StageImportTerminal.PUBLISHED.name().equals(status.state())
                    || !Sha256Digests.equalSha256(manifestSha256, status.manifestSha256())) {
                throw new AuthorizationDeniedException("Stage retirement requires the original published manifest");
            }
            var receipt = retireDisplaced(release, importId, tenant, actor, (manifest, owner) -> {
                if (!Sha256Digests.equalSha256(manifestSha256, manifest.sha256())) {
                    throw new AuthorizationDeniedException("Stage retirement manifest changed");
                }
                return preparationOwner(imports).requireDisplacedCandidate(manifest, sourceSha256, actor, owner);
            }).orElseThrow(() -> new AuthorizationDeniedException("No eligible displaced FILE"));
            observation = receipt.observation();
            return new StageImportRetirement(importId, manifestSha256, sourceSha256, observation);
        } finally {
            var event = observation == ExactObjectReclaimObservation.ALREADY_ABSENT
                    ? AuditEventType.FILE_METADATA_READ : AuditEventType.FILE_DELETED;
            var properties = java.util.Map.of("operation", "STAGE_RETIRE_DISPLACED", "tenant_id", tenant,
                    "import_id", importId.toString(), "manifest_sha256", manifestSha256,
                    "source_sha256", sourceSha256, "observation",
                    observation == null ? "UNCONFIRMED" : observation.name());
            deps.audit().emit(new AuditEvent(UUID.randomUUID().toString(), event, java.time.Instant.now(),
                    actor.principal(), null, null, null, null, null, null, null, java.util.List.of(),
                    observation != null, observation == null ? "No confirmed retirement" : null, 0, 0, 0, properties));
        }
    }

    /** Private stage owner operation. An exact preparation or read role alone never enables reclamation. */
    private Optional<ExactObjectReclaimEvidence> reclaimDisplaced(VerifiedRole role, StageImportManifest manifest,
            UUID candidate, UserIdentity actor, ExecutionAnchor owner) throws IOException {
        String signedScope = role.displacedStageRetirementBackendSha256();
        var destination = exactRetirementDestination
                .orElseThrow(() -> new IllegalStateException("No private exact Stage storage installed"));
        long started = System.nanoTime();
        var current = new StageDisplacedObjectRetirement(preparationOwner(imports), route -> {
            if (System.nanoTime() - started >= DISPLACED_RETIREMENT_LEASE.toNanos()) {
                throw new IllegalStateException("Stage retirement deadline elapsed");
            }
            if (publicationMode != StagePublicationMode.EXACT_VERSIONED || exactQualification.isEmpty()
                    || !Sha256Digests.equalSha256(route.revisionScopeSha256(), signedScope)) {
                throw new IllegalStateException("Stage retirement destination differs from the signed exact scope");
            }
        });
        // Revalidate authority before opening the actual provider; only the same storage SPI is used.
        if (exactQualification.isEmpty()
                || !Sha256Digests.equalSha256(destination.revisionScopeSha256(), signedScope)) {
            throw new IllegalStateException("Stage retirement has no matching exact storage and release");
        }
        try (var storage = ObjectStoreProviders.open(destination.profile().type(), getClass().getClassLoader())) {
            return current.reclaim(manifest, candidate, actor, owner, destination,
                    storage.accessor(destination.profile()));
        }
    }

    StageImportWriteAdmission writeAdmission() {
        if (publicationMode == StagePublicationMode.GOVERNED_CONTENT) {
            return new StageImportWriteAdmission(jobs, imports, authority);
        }
        return frozenNativeChild.map(qualification -> new StageImportWriteAdmission(jobs, imports, authority,
                Optional.of(new StageImportWriteAdmission.FrozenAdmission(exactKeys,
                        input -> qualifyNativeWriter(qualification, input))))).orElse(null);
    }

    record ChildJournals(StageImportChildWriter.ChildHistory history,
                         Optional<org.pangrova.persistence.query.api.commit.WriteCommitJournal> frozenCommits) {}

    synchronized void start(QueryManager queries, QueryStateJournal journal,
            java.util.function.Supplier<ChildJournals> journals, RemoteTaskDispatcher dispatcher) {
        if (closed || service != null) throw new IllegalStateException("Stage runtime already started or closed");
        var prep = new org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher(
                imports, deps.workers(), dispatcher, deps.coordination()::getCurrentEpoch,
                exactQualification, tickets);
        StageImportChildWriter child = null;
        if (publicationMode == StagePublicationMode.GOVERNED_CONTENT || frozenNativeChild.isPresent()) {
            var selected = journals.get();
            var traces = new OtelExecutionTraceContextFactory();
            if (publicationMode == StagePublicationMode.GOVERNED_CONTENT) {
                child = new StageImportChildWriter(queries, selected.history(),
                        new MetaStageChildCommits(deps.files().stageImports(),
                                deps.coordination()::requireExecutionAnchor), traces);
            } else {
                var commits = selected.frozenCommits().orElseThrow(() ->
                        new IllegalStateException("Private frozen FILE requires its original commit authority"));
                frozenWriter = new StageImportChildWriter(queries, selected.history(), commits, traces);
            }
        }
        service = new StageImportJobService(new StageImportJobService.Dependencies(jobs, imports,
                StageImportJobService.ownership(deps.coordination(), deps.config().coordinatorId()),
                authority, (submission, path, actor) -> fileClient.head(fileAccess.stageImportHead(actor,
                        new FileSpaceAccessService.StageHeadScope(submission.stageId(), submission.stageRevision(),
                                submission.profileName(), submission.profileIncarnation().toString(),
                                submission.profileRevision()), path)), prep, child), POLL_BATCH, publicationMode,
                exactKeys, frozenNativeChild.map(installed -> new StageImportJobService.ExactWriteHandoff() {
                    @Override
                    public boolean clientImportsEnabled() {
                        return exactClientEnabled;
                    }

                    @Override
                    public void requireDestination(StageImportJobStore.Submission submission) {
                        installed.requireDestination(submission);
                    }

                    @Override
                    public Optional<StageImportTerminal> advance(
                            org.pangrova.file.api.importing.StageImportManifest manifest,
                            UserIdentity identity, ExecutionAnchor parent) {
                        var terminal = settleFrozenWrite(manifest, identity, parent, false);
                        if (terminal.isPresent()) return terminal;
                        handoffFrozenNativeWrite(dispatcher, journal, identity, manifest, parent);
                        return settleFrozenWrite(manifest, identity, parent, false);
                    }

                    @Override
                    public Optional<StageImportTerminal> cancel(
                            org.pangrova.file.api.importing.StageImportManifest manifest,
                            UserIdentity identity, ExecutionAnchor parent) {
                        return settleFrozenWrite(manifest, identity, parent, true);
                    }
                }));
    }

    Optional<FrozenStageReadRuns> frozenReadRuns() { return frozenRead.map(FrozenReadHost::runs); }

    StageImportStore.FrozenReadObservation.Joined readFrozen(
            TrustedExactStageRelease preparation, RemoteTaskDispatcher dispatcher, QueryStateJournal journal,
            UserIdentity actor, org.pangrova.file.api.importing.StageImportManifest manifest,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        if (publicationMode != StagePublicationMode.EXACT_VERSIONED
                || !exactQualification.equals(Optional.of(preparation.qualification()))) {
            throw new IllegalStateException("Frozen FILE read requires the original exact preparation deployment");
        }
        var host = frozenRead.filter(value -> preparation.frozenRead().orElse(null) == value.deployment())
                .orElseThrow(() -> new IllegalStateException("Frozen FILE read has no independently installed role"));
        var deployment = host.deployment();
        var runs = host.runs();
        var role = deployment.verified();
        String backend = preparation.requireSameFrozenRead(role);
        var accepted = new org.pangrova.protocol.stage.FrozenStageReadQualification(backend,
                role.acceptance().acceptanceSha256(), role.observedArtifacts().inventorySha256());
        var existing = exactOwner(imports).observeFrozenRead(manifest.importId(), manifest.sha256(), actor, anchor);
        if (existing instanceof StageImportStore.FrozenReadObservation.Joined joined) return joined;
        if (existing instanceof StageImportStore.FrozenReadObservation.StoppedBeforeStorage
                || existing instanceof StageImportStore.FrozenReadObservation.StoppedAfterStorageJoined) {
            throw new IllegalStateException("Original frozen FILE read stopped and cannot be reissued");
        }
        if (existing instanceof StageImportStore.FrozenReadObservation.Pending) {
            throw new IllegalStateException("Original frozen FILE read remains pending; it cannot be reissued");
        }
        var issuer = new org.pangrova.coordinator.file.importing.FrozenStageReadIssuer(
                exactOwner(imports), event -> journal.appendTaskIssuancesSync(java.util.List.of(event)),
                java.time.Clock.systemUTC());
        var issued = issuer.issue(manifest, actor, anchor, accepted, deployment.worker(),
                deps.workers().getActiveWorkers(), deps.coordination().getCurrentEpoch(), deployment.maxReadBytes());
        var reader = new org.pangrova.coordinator.file.importing.FrozenStageReadCoordinator(exactOwner(imports),
                (event, read) -> runs.dispatch(exactOwner(imports), event, read, actor, dispatcher::readFrozenStage));
        var observed = reader.executeRecorded(issued.event(), issued.assignment(), actor);
        var terminal = exactOwner(imports).observeFrozenRead(manifest.importId(), manifest.sha256(), actor, anchor);
        if (!(terminal instanceof StageImportStore.FrozenReadObservation.Joined joined)
                || !joined.issued().equals(observed.issuanceEventId()) || joined.bytes() != observed.verifiedBytes()) {
            throw new IllegalStateException("Original frozen FILE receipt is not durable");
        }
        return joined;
    }

    FrozenStageNativeInput.Prepared prepareFrozenNativeInput(TrustedExactStageRelease preparation,
            RemoteTaskDispatcher dispatcher, QueryStateJournal journal, UserIdentity actor,
            org.pangrova.file.api.importing.StageImportManifest manifest,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        var receipt = readFrozen(preparation, dispatcher, journal, actor, manifest, anchor);
        var input = FrozenStageNativeInput.prepare(exactOwner(imports), manifest, actor, anchor, exactKeys);
        if (!receipt.equals(input.read())) {
            throw new IllegalStateException("Native Stage input requires the same original frozen FILE receipt");
        }
        return input;
    }

    record QualifiedFrozenNativeInput(FrozenStageNativeInput.Prepared input, StageImportStore.FrozenNativeClaim claim,
                                      StageImportWritePermit permit) {}

    QualifiedFrozenNativeInput qualifyFrozenNativeInput(RemoteTaskDispatcher dispatcher,
            QueryStateJournal journal, UserIdentity actor,
            org.pangrova.file.api.importing.StageImportManifest manifest,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        var qualification = frozenNativeChild.orElseThrow(
                () -> new IllegalStateException("Frozen FILE write has no independently installed role"));
        var prior = exactOwner(imports).requireCurrentFrozenWrite(manifest.importId(), manifest.sha256(),
                actor, anchor);
        var worker = qualification.requireWorker(deps.workers().getActiveWorkers());
        qualification.requireTarget(manifest.backendSha256(), prior.write(), worker.capabilityInventory());
        var input = prepareFrozenNativeInput(qualification.preparation(), dispatcher, journal, actor, manifest, anchor);
        // Preparation can outlive a Worker process. Revalidate its exact registration before handing off.
        var claim = qualifyNativeWriter(qualification, input);
        return new QualifiedFrozenNativeInput(input, claim, input.nativePermit(claim));
    }

    private StageImportStore.FrozenNativeClaim qualifyNativeWriter(
            TrustedFrozenStageNativeChildRelease qualification, FrozenStageNativeInput.Prepared input) {
        var current = qualification.requireWorker(deps.workers().getActiveWorkers());
        qualification.require(input, input.backendSha256(), current.capabilityInventory());
        var execution = current.workerExecutionIdentity();

        return new StageImportStore.FrozenNativeClaim(input.binding().childExecutionId(), input.read().issued(),

                input.binding().rowManifestSha256(), input.outputInventory().expectedProjectionSha256(),
                qualification.acceptanceSha256(), current.workerId(),
                java.util.UUID.fromString(execution.admissionDomainId()),
                java.util.UUID.fromString(execution.incarnationId()),
                Sha256Digests.sha256Hex(current.capabilityInventory().toByteArray()));
    }

    /** Completes the internal exact handoff only after the current authenticated owner confirms the original claim. */
    StageImportChildObservation handoffFrozenNativeWrite(RemoteTaskDispatcher dispatcher,
            QueryStateJournal journal, UserIdentity actor, org.pangrova.file.api.importing.StageImportManifest manifest,
            ExecutionAnchor anchor) {
        var writer = requireFrozenWriter();
        var existing = exactOwner(imports).observeFrozenNativeClaim(manifest.importId(), manifest.sha256(),
                actor, anchor);
        if (existing.isEmpty()) {
            var qualified = qualifyFrozenNativeInput(dispatcher, journal, actor, manifest, anchor);
            var claim = exactOwner(imports).claimFrozenNativeWrite(manifest.importId(), manifest.sha256(),
                    qualified.claim(),
                    actor, anchor);
            return writer.startFrozen(exactOwner(imports), manifest, qualified.input(), claim, actor,
                    qualified.permit(), true);
        }
        if (exactOwner(imports).observeCommittedFrozenWrite(manifest.importId(), manifest.sha256(), actor,
                anchor).isPresent()) {
            return StageImportChildObservation.ACCEPTED;
        }
        var prepared = FrozenStageNativeInput.requireStarted(exactOwner(imports), manifest, actor, anchor, exactKeys);
        var restored = qualifyNativeWriter(frozenNativeChild.orElseThrow(), prepared);
        var claim = existing.orElseThrow();
        if (!claim.equals(restored)) throw new IllegalStateException("Original frozen FILE Native writer changed");
        // After a crash between claim and submission, only the same query ID, SQL and durable
        // idempotency key may be submitted. Original journal or live evidence still prevents a second start.
        return writer.startFrozen(exactOwner(imports), manifest, prepared, claim, actor,
                prepared.nativePermit(claim), true);
    }

    private Optional<StageImportTerminal> settleFrozenWrite(
            org.pangrova.file.api.importing.StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor parent, boolean cancel) {
        var id = manifest.importId();
        var sha = manifest.sha256();
        var accepted = exactOwner(imports).observeCommittedFrozenWrite(id, sha, actor, parent);
        if (accepted.isPresent()) {
            var publication = accepted.orElseThrow();
            if (exactOwner(imports).publishFrozenWrite(id, sha, publication, actor, parent).published()
                    .filter(publication::equals).isEmpty()) {
                throw new IllegalStateException("Original frozen Stage publication was not adopted");
            }
            return Optional.of(StageImportTerminal.PUBLISHED);
        }
        var claim = exactOwner(imports).observeFrozenNativeClaim(id, sha, actor, parent);
        if (claim.isEmpty() && (!cancel || !exactOwner(imports).frozenReadMayRelease(id, sha, actor, parent))) {
            // A cancelled parent without a writer is still waiting for the original FILE reader.
            // Reconcile its exit as pending; abort independently rechecks the durable evidence.
            return Optional.empty();
        }
        var binding = exactOwner(imports).requireFrozenExactIntent(id, sha, actor, parent).write();
        var writer = requireFrozenWriter();
        if (claim.isEmpty() || writer.terminalFailure(manifest, binding)) {
            // The Stage store, not the in-memory observation, proves all receipts and retirement.
            if (!imports.abort(id, sha, actor, parent).aborted()) {
                throw new IllegalStateException("Original frozen Stage abort was not recorded");
            }
            return Optional.of(StageImportTerminal.ABORTED);
        }
        if (cancel) {
            try {
                if (imports.abort(id, sha, actor, parent).aborted()) return Optional.of(StageImportTerminal.ABORTED);
            } catch (org.pangrova.security.api.exception.AccessDeniedException childUnresolved) {
                // A durable or in-flight original child is not absence. Reconcile its real exit next pass.
            }
            writer.requestCancellation(binding);
        }
        return Optional.empty();
    }

    private synchronized StageImportChildWriter requireFrozenWriter() {
        requireLiveService();
        if (frozenWriter == null) throw new IllegalStateException("Frozen FILE Native writer was not installed");
        return frozenWriter;
    }

    synchronized StageImportsResource publicResource() {
        if (publicationMode == StagePublicationMode.EXACT_VERSIONED && !exactClientEnabled) return null;
        Optional<StageImportsResource.Retirement> retirement = exactClientEnabled
                && frozenNativeChild.orElseThrow().preparation().displacedRetirement().isPresent()
                ? Optional.of(this::retireClientSource) : Optional.empty();
        var files = deps.files();
        return new StageImportsResource(requireLiveService(), files::activeTenant, files.subjects(), retirement);
    }

    StageImportSourceResource privateResource() {
        return new StageImportSourceResource(imports, authority, deps.coordination()::requireExecutionAnchor, tickets);
    }

    StageExactPublicationResource privateExactResource() {
        return privateResource().exactPublication().orElse(null);
    }

    synchronized void submitPrivateExact(String tenantId, UserIdentity identity, StageImportRequest request) {
        requireLiveService().submitPrivateExact(tenantId, identity, request);
    }

    synchronized void cancelPrivateExact(java.util.UUID id, String tenantId, UserIdentity identity) {
        requireLiveService().cancelPrivateExact(id, tenantId, identity);
    }

    private StageImportJobService requireLiveService() {
        if (closed || service == null) throw new IllegalStateException("Stage runtime is not running");
        return service;
    }

    void poll() {
        StageImportJobService current = serviceForPoll();
        if (current != null) {
            current.pollOnce();
            if (current.publicImportEnabled()) {
                try {
                    jobs.expireUnsealedIntakes(16);
                } catch (RuntimeException retry) {
                    LOG.warn("event=stage_intake_expiration_deferred cause={}", retry.getClass().getSimpleName());
                }
            }
        }
    }

    // Let the service own the bounded poll/drain lock without holding the runtime monitor.
    private synchronized StageImportJobService serviceForPoll() {
        return closed ? null : service;
    }

    // The recovery observer can use retained key generations even when no poll is active.
    synchronized void recover(ExecutionAnchor anchor) { requireLiveService().recoverClaim(anchor); }

    @Override
    public synchronized void close() {
        if (closed) return;
        if (service != null) service.close();
        if (exactKeys != null) exactKeys.close();
        closed = true;
    }
}
