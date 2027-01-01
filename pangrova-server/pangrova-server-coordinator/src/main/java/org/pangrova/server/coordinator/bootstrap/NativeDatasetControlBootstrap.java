package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.catalog.LanceGeneratedSourceQualification;

import java.util.Optional;
import java.util.function.Supplier;

/** Owns the shared authenticated metadata client and late-bound process control services. */
final class NativeDatasetControlBootstrap implements AutoCloseable {

    private final NativeDatasetControlClient client;
    private final java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> readyForPrivateControl;
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final MetaNativeDatasetAuthorities meta;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private volatile boolean closed;
    private TrustedScalarIndexCoordinatorRelease scalarIndexRelease;
    private TrustedScalarIndexCoordinatorRelease.SelectedRead scalarIndexReadRelease;
    private EnrolledWorker scalarReadEnrollment;
    private org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher realtimeEvents;
    private org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer realtimeInitializer;
    private WorkerNativeDatasetControl.OriginalOssBlobReader originalOssBlobReader;
    private CoordinatorBlobExtentDeployment blobExtent;
    private EnrolledWorker retainedBlobEnrollment;
    private ScalarEnrollment scalarEnrollment;
    private org.pangrova.protocol.catalog.LanceOssSelectedReadQualification originalOssSelectedRead;
    private LanceGeneratedSourceQualification generatedSourceQualification;
    private java.util.List<WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment> officialIndexRoles =
            java.util.List.of();

    NativeDatasetControlBootstrap(String secret, Supplier<QueryBootstrap> queries,
            Supplier<HighAvailabilityCoordinationService> coordination, MetaNativeDatasetAuthorities owners,
            org.pangrova.security.api.secret.SecretResolver secrets) {
        this.meta = java.util.Objects.requireNonNull(owners, "owners");
        this.secrets = java.util.Objects.requireNonNull(secrets, "secrets");
        client = new NativeDatasetControlClient(secret);
        readyForPrivateControl = worker ->
                requireStarted(requireStarted(queries.get()).workerManager()).readyForPrivateControl(worker);
        dependencies = new WorkerNativeDatasetControl.Dependencies(
                () -> requireStarted(requireStarted(queries.get()).workerManager()).getActiveWorkers(),
                () -> requireStarted(requireStarted(queries.get()).writeCommitJournal()),
                () -> WriteCommitComponentFactory.createFencer(requireStarted(coordination.get())),
                owners::executionAuthorityEpoch, this::currentGeneratedSourceQualification,
                this::currentScalarIndexQualification, this::currentBlobExtentQualification, readyForPrivateControl);
    }

    /** This capability does not expose the legacy private source or its repositories. */
    synchronized MetaBlobGenesis metaBlobGenesis(java.util.function.Supplier<MetaSourceObjects> sourceFrames) {
        if (closed) throw new IllegalStateException("Missing current Meta dataset authority");
        return new MetaBlobGenesis(dependencies, client,this::currentOriginalOssBlobReadRelease, sourceFrames);
    }

    synchronized MetaNativeDatasetAuthorities meta() {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return meta;
    }

    synchronized Optional<NativeDatasetControlPlane> forCatalog(CatalogDescriptor catalog) {
        if (closed) {
            throw new IllegalStateException("Native metadata control bootstrap is closed");
        }
        return Optional.of(meta.controlPlane(catalog, dependencies, client, Optional.ofNullable(realtimeEvents),
                () -> ordinaryReader(catalog)));
    }

    /** A receipt planner belongs to a single leased export, never the general catalog resolver. */
    org.pangrova.coordinator.feature.TrainingDatasetStatementService.OrdinaryExportPlanner exportPlanner(
            java.util.function.Function<org.pangrova.protocol.v2.DataSplit, java.util.List<
                    org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>> originals) {
        return (descriptor, session, candidate, limits) -> {
            limits.requireCurrent();
            if (!"lance".equals(descriptor.provider()) || candidate.page().isEmpty()) {
                throw new SecurityException("Expected the original managed Lance export page");
            }
            var input = originals.apply(candidate.split());
            limits.requireCurrent();
            var planner = ordinaryReader(descriptor);
            return planner.planHeldExport(session, candidate.split(), candidate.projection(), limits, input);
        };
    }

    private synchronized WorkerNativeDatasetControl ordinaryReader(CatalogDescriptor descriptor) {
        var selected = sourceForCatalog(descriptor).orElseThrow(
                () -> new SecurityException("No current managed Lance deployment for planning"));
        return new WorkerNativeDatasetControl(descriptor, dependencies, client, selected, secrets,
                Optional.ofNullable(realtimeEvents));
    }

    /** Resolve the live deployment on every use. History grants never become generic connector capabilities. */
    synchronized Optional<org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.ReadPlanner>
            realtimeHistory(CatalogDescriptor catalog) {
        return sourceForCatalog(catalog)
                .filter(org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.class::isInstance)
                .map(selected -> new WorkerNativeDatasetControl(catalog, dependencies, client, selected, secrets,
                        Optional.ofNullable(realtimeEvents)));
    }

    void confirmHistory(String id, org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            com.google.protobuf.ByteString digest) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        dependencies.confirmHistory(id, peer, digest);
    }

    synchronized void installBlobExtent(CoordinatorBlobExtentDeployment installed) {
        if (closed || blobExtent != null) {
            throw new IllegalStateException("Original Blob extent release already installed");
        }
        blobExtent = java.util.Objects.requireNonNull(installed);
    }

    private synchronized Optional<org.pangrova.coordinator.metadata.LanceBlobExtentQualification>
            currentBlobExtentQualification() {
        return Optional.ofNullable(blobExtent).map(CoordinatorBlobExtentDeployment::current);
    }

    /** Separate trusted generated-source role. No ordinary startup proof or other role installs it. */
    synchronized void installGeneratedSource(String runningArtifact, LanceGeneratedSourceQualification proof) {
        if (closed || generatedSourceQualification != null) {
            throw new IllegalStateException("Original generated-source release cannot be replaced");
        }
        java.util.Objects.requireNonNull(proof).requireCoordinator(runningArtifact);
        generatedSourceQualification = proof;
    }

    private synchronized Optional<LanceGeneratedSourceQualification> currentGeneratedSourceQualification() {
        return closed ? Optional.empty() : Optional.ofNullable(generatedSourceQualification);
    }

    /** Only the independent trusted release owner may install the qualified metadata registration role. */
    private org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification paimonOssLogicalRead;
    private org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification paimonSnapshotHistory;
    private java.util.Map<String, org.pangrova.coordination.api.membership.WorkerRegistrationIdentity> historyWorkers =
            java.util.Map.of();

    synchronized void enrollPaimonHistoryWorkers(OrdinaryFileDeployment.Roster roster) {
        if (closed || !historyWorkers.isEmpty()) {
            throw new IllegalStateException("Paimon snapshot history roster cannot be replaced");
        }
        historyWorkers = roster.peers().values().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.pangrova.coordination.api.membership.WorkerRegistrationIdentity::workerId,
                java.util.function.Function.identity()));
    }

    synchronized void installPaimonSnapshotHistory(
            org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification qualification,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || paimonSnapshotHistory != null) {
            throw new IllegalStateException("Paimon snapshot history release cannot be replaced");
        }
        var checked = java.util.Objects.requireNonNull(qualification);
        receiptPorts.bindPrivatePaimonSnapshotHistory(this::supportsPaimonHistoryWorker);
        paimonSnapshotHistory = checked;
    }

    private synchronized boolean supportsPaimonHistoryWorker(
            org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource source,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        var enrolled = historyWorkers.get(worker.workerId());
        return !closed && paimonSnapshotHistory != null && enrolled != null && matchesRegisteredPeer(enrolled, worker)
                && worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && paimonSnapshotHistory.supports(source, worker.workerId(), worker.workerExecutionIdentity(),
                        worker.capabilityInventory());
    }

    private synchronized boolean supportsPaimonHistorySource(
            org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource source) {
        return !closed && paimonSnapshotHistory != null && dependencies.workers().get().stream()
                .anyMatch(worker -> supportsPaimonHistoryWorker(source, worker));
    }

    private org.pangrova.protocol.catalog.IcebergEqualityReadQualification icebergEqualityRead;
    private org.pangrova.protocol.catalog.IcebergMixedReadQualification icebergMixedRead;

    /** Enrolls original retained read placement independently of every other Native capability. */
    synchronized void installIcebergEqualityRead(
            org.pangrova.protocol.catalog.IcebergEqualityReadQualification qualification,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || icebergEqualityRead != null) {
            throw new IllegalStateException("Original Iceberg equality release cannot be replaced");
        }
        var verified = java.util.Objects.requireNonNull(qualification);
        if (icebergMixedRead == null) receiptPorts.bindPrivateIcebergEqualityRead(this::supportsIcebergEqualityWorker);
        icebergEqualityRead = verified;
    }

    synchronized void installIcebergMixedRead(org.pangrova.protocol.catalog.IcebergMixedReadQualification qualification,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || icebergMixedRead != null) {
            throw new IllegalStateException("Original Iceberg mixed release cannot be replaced");
        }
        var verified = java.util.Objects.requireNonNull(qualification);
        if (icebergEqualityRead == null) {
            receiptPorts.bindPrivateIcebergEqualityRead(this::supportsIcebergEqualityWorker);
        }
        icebergMixedRead = verified;
    }

    private synchronized boolean supportsIcebergEqualityWorker(org.pangrova.protocol.v2.DataSplit source,
            String tenant, org.pangrova.coordinator.worker.WorkerInfo worker) {
        if (org.pangrova.protocol.source.IcebergMixedReadContract.hasPositions(source)) {
            var mixed = icebergMixedRead;
            return !closed && mixed != null
                    && worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                    && mixed.inventoryMatches(worker.capabilityInventory())
                    && (source.hasExternalIcebergRead()
                        ? mixed.supportsExternal(source, tenant, worker.workerExecutionIdentity())
                        : mixed.supports(source, tenant, worker.workerExecutionIdentity()));
        }
        var installed = icebergEqualityRead;
        return !closed && installed != null
                && worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && installed.inventoryMatches(worker.capabilityInventory())
                && installed.supports(source, tenant, worker.workerExecutionIdentity());
    }

    private synchronized boolean supportsIcebergEqualityRoot(
            org.pangrova.connector.api.metadata.RetainedIcebergSnapshot source) {
        var installed = icebergEqualityRead;
        return !closed && installed != null && dependencies.workers().get().stream().anyMatch(worker ->
                worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                        && installed.inventoryMatches(worker.capabilityInventory())
                        && installed.supports(source, worker.workerExecutionIdentity()));
    }

    private synchronized boolean supportsIcebergMixedRoot(
            org.pangrova.connector.api.metadata.RetainedIcebergSnapshot source) {
        var installed = icebergMixedRead;
        return !closed && installed != null && dependencies.workers().get().stream().anyMatch(worker ->
                worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                        && installed.inventoryMatches(worker.capabilityInventory())
                        && installed.supports(source, worker.workerExecutionIdentity()));
    }

    /** Independently verified original catalog read role; neither Lance nor a write role is consulted. */
    synchronized void installPaimonOssLogicalRead(
            org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification qualification,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || paimonOssLogicalRead != null) {
            throw new IllegalStateException("Original Paimon OSS logical release cannot be replaced");
        }
        var qualified = java.util.Objects.requireNonNull(qualification);
        receiptPorts.bindPrivatePaimonOssLogicalRead(this::supportsPaimonOssLogicalWorker);
        paimonOssLogicalRead = qualified;
    }

    private synchronized boolean supportsPaimonOssLogicalWorker(
            org.pangrova.protocol.catalog.PaimonOssLogicalReadSource source,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        var installed = paimonOssLogicalRead;
        return !closed && installed != null && installed.supports(source, worker.workerExecutionIdentity())
                && installed.inventoryMatches(worker.capabilityInventory());
    }

    synchronized boolean supportsPaimonOssLogicalRoot(
            org.pangrova.protocol.catalog.PaimonOssLogicalReadSource source) {
        return !closed && paimonOssLogicalRead != null
                && dependencies.workers().get().stream()
                        .anyMatch(worker -> supportsPaimonOssLogicalWorker(source, worker));
    }

    static boolean matchesRegisteredPeer(org.pangrova.coordination.api.membership.WorkerRegistrationIdentity peer,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        var execution = worker.workerExecutionIdentity();
        return execution != null && peer.workerId().equals(worker.workerId())
                && peer.admissionDomainId().equals(execution.admissionDomainId())
                && peer.incarnationId().equals(execution.incarnationId());
    }

    record EnrolledWorker(org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole verified,
            org.pangrova.coordination.api.membership.WorkerRegistrationIdentity peer) {
        boolean matches(org.pangrova.coordinator.worker.WorkerInfo worker) {
            return matchesRegisteredPeer(peer, worker);
        }
    }

    synchronized void enrollRetainedOssBlob(
            org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole verified,
            org.pangrova.coordination.api.membership.WorkerRegistrationIdentity peer) {
        requireUnassignedBlobReader();
        retainedBlobEnrollment = new EnrolledWorker(verified, peer);
    }

    private void requireUnassignedBlobReader() {
        if (closed || originalOssBlobReader != null || retainedBlobEnrollment != null) {
            throw new IllegalStateException("Original retained OSS read release cannot be replaced");
        }
    }

    /** Existing trusted release owner only: enroll the exact registered read process once. */
    synchronized void installOriginalOssBlobRead(WorkerNativeDatasetControl.OriginalOssBlobReader release) {
        requireUnassignedBlobReader();
        var original = java.util.Objects.requireNonNull(release).worker();
        var actual = dependencies.workers().get().stream().filter(worker ->
                worker.workerId().equals(original.workerId())
                        && original.workerExecutionIdentity().equals(worker.workerExecutionIdentity())
                        && worker.host().equals(original.host()) && worker.httpPort() == original.httpPort()
                        && worker.admittedInventory().equals(original.admittedInventory())).findFirst().orElseThrow();
        release.qualification().requireInventory(actual.capabilityInventory());
        originalOssBlobReader = release;
    }

    private synchronized Optional<WorkerNativeDatasetControl.OriginalOssBlobReader>
            currentOriginalOssBlobReadRelease() {
        if (closed) return Optional.empty();
        if (originalOssBlobReader == null && retainedBlobEnrollment != null) {
            // Registration may follow HTTP bind. Only the process pinned before bind may supply its endpoint.
            var current = dependencies.workers().get().stream().filter(retainedBlobEnrollment::matches)
                    .findFirst().orElseThrow(() -> new IllegalStateException("Enrolled OSS Blob Worker is absent"));
            originalOssBlobReader = CoordinatorBootstrap.verifiedOriginalOssBlobReader(
                    retainedBlobEnrollment.verified(), current);
        }
        return Optional.ofNullable(originalOssBlobReader);
    }

    /** Same original trusted external release boundary, with no ordinary startup activation. */
    synchronized void installOriginalOssSelectedRead(
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification release) {
        if (closed || originalOssSelectedRead != null) {
            throw new IllegalStateException("Original OSS Dataset role cannot be replaced");
        }
        originalOssSelectedRead = java.util.Objects.requireNonNull(release);
    }

    private synchronized Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>
            currentOriginalOssSelectedRead() {
        return closed ? Optional.empty() : Optional.ofNullable(originalOssSelectedRead);
    }

    private org.pangrova.protocol.catalog.LanceOssStableMutationQualification originalOssStableMutation;

    synchronized void installOriginalOssStableMutation(
            org.pangrova.protocol.catalog.LanceOssStableMutationQualification release) {
        if (closed || originalOssStableMutation != null) {
            throw new IllegalStateException("Original OSS stable mutation role cannot be replaced");
        }
        originalOssStableMutation = java.util.Objects.requireNonNull(release);
    }

    private synchronized Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification>
            currentOriginalOssStableMutation() {
        return closed ? Optional.empty() : Optional.ofNullable(originalOssStableMutation);
    }

    private org.pangrova.protocol.catalog.LanceOssOverwriteQualification originalOssOverwrite;

    synchronized void installOriginalOssOverwrite(
            org.pangrova.protocol.catalog.LanceOssOverwriteQualification release) {
        if (closed || originalOssOverwrite != null) {
            throw new IllegalStateException("Original OSS overwrite role cannot be replaced");
        }
        originalOssOverwrite = java.util.Objects.requireNonNull(release);
    }

    private synchronized Optional<org.pangrova.protocol.catalog.LanceOssOverwriteQualification>
            currentOriginalOssOverwrite() {
        return closed ? Optional.empty() : Optional.ofNullable(originalOssOverwrite);
    }

    /** Existing trusted owner installs independently accepted roles for exact live registered processes. */
    synchronized void installOfficialIndex(TrustedOfficialIndexCoordinatorRelease release,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || !officialIndexRoles.isEmpty() || searchEnrollment.isPresent()) {
            throw new IllegalStateException("Original official index release cannot be replaced");
        }
        var enrolled = release.enrollments();
        var current = dependencies.workers().get();
        for (var role : enrolled) {
            var spec = role.qualification().profiles().iterator().next();
            if (current.stream().noneMatch(worker ->
                    role.qualifies(worker, spec, role.qualification().role()))) {
                throw new IllegalStateException("Official index role requires its current registered Worker");
            }
        }
        release.originalReadOwner().ifPresent(owner -> receiptPorts.bindPrivateOfficialQualification(owner,
                (spec, target) -> WorkerNativeDatasetControl.qualifiedOfficialReadTarget(
                        enrolled, currentOfficialWorkers(), spec, target)));
        officialIndexRoles = enrolled;
    }

    private record SearchEnrollment(
            org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication publication,
            java.util.List<EnrolledWorker> workers) {}

    private Optional<SearchEnrollment> searchEnrollment = Optional.empty();

    synchronized void enrollSearch(org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication pair,
            OrdinaryFileDeployment.Roster roster) {
        if (closed || !officialIndexRoles.isEmpty() || searchEnrollment.isPresent()) {
            throw new IllegalStateException("Official index deployment cannot be replaced");
        }
        var workers = java.util.stream.Stream.of(pair.producer(), pair.observer())
                .map(proof -> new EnrolledWorker(proof, roster.requirePeer(
                        org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchWorkerId(proof))))
                .toList();
        searchEnrollment = Optional.of(new SearchEnrollment(pair, workers));
    }

    private void resolveSearchWorkers() {
        if (!officialIndexRoles.isEmpty() || searchEnrollment.isEmpty()) return;
        var live = dependencies.workers().get();
        var enrollment = searchEnrollment.orElseThrow();
        var roles = enrollment.workers().stream().map(role -> {
            var worker = live.stream().filter(role::matches).findFirst()
                    .orElseThrow(() -> new IllegalStateException("Enrolled official index Worker is absent"));
            return new TrustedOfficialIndexCoordinatorRelease.WorkerRole(worker, role.verified());
        }).toList();
        officialIndexRoles = new TrustedOfficialIndexCoordinatorRelease(roles, Optional.empty()).enrollments();
    }

    /** At receipt time use one live roster snapshot, not the startup cache or request-supplied identities. */
    synchronized void requireJointOfficialIndexReceipt(
            org.pangrova.protocol.catalog.LanceOfficialIndexCommandProof proof) {
        var enrollment = searchEnrollment.orElseThrow(() ->
                new IllegalStateException("No independently enrolled joint official index release"));
        var live = dependencies.workers().get();
        var build = requireLiveSearchPeer(enrollment.workers().get(0), live);
        var observe = requireLiveSearchPeer(enrollment.workers().get(1), live);
        var publication = enrollment.publication();
        var buildRole = org.pangrova.server.bootstrap.enums.TrustedReleaseRole.OFFICIAL_INDEX_BUILD;
        var observerRole = org.pangrova.server.bootstrap.enums.TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE;
        var actor = proof.operation() == org.pangrova.protocol.catalog.enums.LanceIndexCommandOperation.OBSERVE
                ? observe : build;
        if (!publication.matchesJointProcess(buildRole, jointProcess(build))
                || !publication.matchesJointProcess(observerRole, jointProcess(observe))
                || !matchesReceiptWorker(build, proof.producer()) || !matchesReceiptWorker(actor, proof.worker())) {
            throw new IllegalStateException("Official index receipt differs from its jointly enrolled live pair");
        }
    }

    private static org.pangrova.coordinator.worker.WorkerInfo requireLiveSearchPeer(EnrolledWorker role,
            java.util.List<org.pangrova.coordinator.worker.WorkerInfo> live) {
        return live.stream().filter(role::matches)
                .filter(worker -> worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE)
                .findFirst().orElseThrow(() -> new IllegalStateException("Enrolled official index Worker is absent"));
    }

    private static boolean matchesReceiptWorker(org.pangrova.coordinator.worker.WorkerInfo actual,
            org.pangrova.protocol.catalog.LanceOfficialIndexEvidence.Worker expected) {
        var registered = actual.workerExecutionIdentity();
        return actual.workerId().equals(expected.id())
                && registered.admissionDomainId().equals(expected.admissionDomainId())
                && registered.incarnationId().equals(expected.incarnationId());
    }

    private static org.pangrova.server.bootstrap.OfficialIndexJointRelease.Process jointProcess(
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        var identity = worker.workerExecutionIdentity();
        return new org.pangrova.server.bootstrap.OfficialIndexJointRelease.Process(worker.workerId(),
                java.util.UUID.fromString(identity.admissionDomainId()),
                java.util.UUID.fromString(identity.incarnationId()));
    }

    private final MetaBtreeWorkerCommands btreeCommands = new MetaBtreeWorkerCommands();

    void requireScalarProof(org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Worker worker,
            org.pangrova.protocol.v2.RuntimeCommand command) {
        btreeCommands.require(worker, command);
    }

    synchronized MetaBtreeWorkerCommands.Pair scalarWorkers(CoordinatorMetaRuntime runtime) {
        if (!scalarIndexPublicationInstalled() || scalarIndexRelease.provider() != StorageType.OSS
                || scalarIndexRelease.segmentCount() != 1) {
            throw new IllegalStateException("Original OSS B-tree Worker roles are not qualified");
        }
        var selected = scalarIndexRelease;
        long epoch = runtime.executionAuthorityEpoch();
        return new MetaBtreeWorkerCommands.Pair(btreeCommands, client, selected, epoch, () -> {
            var live = dependencies.workers().get();
            if (!scalarIndexPublicationInstalled() || runtime.executionAuthorityEpoch() != epoch
                    || live.stream().filter(selected.producer()::matches).noneMatch(readyForPrivateControl)
                    || live.stream().filter(selected.observer()::matches).noneMatch(readyForPrivateControl)) {
                throw new SecurityException("Original OSS B-tree epoch or Worker process changed");
            }
        });
    }

    private record ScalarEnrollment(EnrolledWorker build, EnrolledWorker observe) {
        TrustedScalarIndexCoordinatorRelease resolve(java.util.List<org.pangrova.coordinator.worker.WorkerInfo> live) {
            return new TrustedScalarIndexCoordinatorRelease(resolve(build, live), resolve(observe, live));
        }

        private static TrustedScalarIndexCoordinatorRelease.WorkerRole resolve(EnrolledWorker role,
                java.util.List<org.pangrova.coordinator.worker.WorkerInfo> live) {
            var worker = live.stream().filter(role::matches).findFirst()
                    .orElseThrow(() -> new IllegalStateException("Enrolled scalar index Worker is absent"));
            return new TrustedScalarIndexCoordinatorRelease.WorkerRole(worker, role.verified());
        }
    }

    synchronized void enrollScalarIndex(
            org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication pair,
            OrdinaryFileDeployment.Roster roster) {
        requireUnassignedScalarIndex();
        scalarEnrollment = new ScalarEnrollment(
                scalarPeer(pair.producer(), roster), scalarPeer(pair.observer(), roster));
    }

    private static EnrolledWorker scalarPeer(org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole proof,
            OrdinaryFileDeployment.Roster roster) {
        var id = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarWorkerId(proof);
        return new EnrolledWorker(proof, roster.requirePeer(id));
    }

    private void requireUnassignedScalarIndex() {
        if (closed || scalarIndexRelease != null || scalarEnrollment != null) {
            throw new IllegalStateException("Original scalar index release cannot be replaced");
        }
    }

    /** Registers the independent B-tree pair supplied by a trusted embedded host. */
    synchronized void installScalarIndex(TrustedScalarIndexCoordinatorRelease release) {
        requireUnassignedScalarIndex();
        var workers = dependencies.workers().get();
        if (workers.stream().noneMatch(release.producer()::matches)
                || workers.stream().noneMatch(release.observer()::matches)) {
            throw new IllegalStateException("Scalar index qualification requires both currently registered Workers");
        }
        scalarIndexRelease = release;
    }

    /** Resolve the registered process lazily, after the authenticated roster and Worker registry are live. */
    synchronized void enrollSearchRead(org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole proof,
            OrdinaryFileDeployment.Roster roster,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts ports) {
        if (closed || !officialIndexRoles.isEmpty() || proof.acceptance().role()
                != org.pangrova.server.bootstrap.enums.TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ) {
            throw new IllegalStateException("Search reads require an independent reader role");
        }
        var id = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchWorkerId(proof);
        var enrolled = new EnrolledWorker(proof, roster.requirePeer(id));
        var profiles = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchProfiles(proof, id);
        var qualification = org.pangrova.protocol.catalog.LanceOfficialIndexQualification.fromCanonicalCohorts(
                LanceIndexQualificationRole.SELECTED_READ, profiles, proof.acceptance().acceptanceSha256(),
                proof.observedArtifacts().inventorySha256());
        ports.bindPrivateOfficialQualification((query, key, source, intent) -> {
            if (!qualification.supports(intent.getSpec()) || !query.tenantId().equals(source.tenant())) {
                return Optional.empty();
            }
            var current = currentOfficialWorkers().stream().filter(enrolled::matches).findFirst();
            if (current.isEmpty()) return Optional.empty();
            var worker = current.orElseThrow();
            var role = new WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment(worker, qualification);
            var target = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.OfficialReadTarget(
                    id, worker.workerExecutionIdentity().toProto(), worker.capabilityInventory());
            if (!WorkerNativeDatasetControl.qualifiedOfficialReadTarget(java.util.List.of(role),
                    currentOfficialWorkers(), intent.getSpec(), target)) {
                return Optional.empty();
            }
            var owner = query.queryAuthority().orElseThrow();
            var catalog = requireAuthority(source.deployment(), org.pangrova.protocol.catalog.NativeObservedIndexPins.class);
            return dependencies.indexReads().acquire(owner, key, source, catalog,
                    pin -> catalog.pinObservedSearchIndex(key, source, intent.getFieldName(), owner.queryId(), pin))
                    .filter(held -> held.fieldId() == intent.getFieldId())
                    .map(held -> new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts
                            .OfficialQualification(owner, held.publication(), held.pin(), target));
        });
    }

    synchronized void enrollScalarRead(org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole proof,
            OrdinaryFileDeployment.Roster roster,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts ports,
            java.util.function.Function<String, org.pangrova.query.lifecycle.QueryStateMachine> states) {
        if (closed || scalarIndexReadRelease != null || scalarReadEnrollment != null) {
            throw new IllegalStateException("Original scalar index selected-read release cannot be replaced");
        }
        var cohort = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarReadCohort(proof);
        var profile = TrustedScalarIndexCoordinatorRelease.readProfile(cohort.kind());
        int segments = profile.contributors();
        var id = cohort.workerId();
        var enrolled = new EnrolledWorker(proof, roster.requirePeer(id));
        ports.bindPrivateScalarQualification((query, key, source, predicate) -> {
            if (!profile.accepts(source.datasetUri()) || !query.tenantId().equals(source.tenant())) {
                return Optional.empty();
            }
            var worker = currentScalarReader(enrolled);
            if (worker.isEmpty()) return Optional.empty();
            var reader = worker.orElseThrow();
            var owner = query.queryAuthority().orElseThrow();
            var target = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget(
                    id, reader.workerExecutionIdentity().toProto(), reader.capabilityInventory(), profile);
            if (profile == org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE) {
                var state = states.apply(owner.queryId());
                if (state == null || state.connectorAuthority() != owner || owner.isClosed()
                        || !state.isOwnedBy(query.userIdentity().principal())
                        || !query.tenantId().equals(state.getTenantId())) throw new SecurityException("Retired SQL reader");
                if (!(state.requireSelectedReadPlan() instanceof MetaOrdinaryLanceEvidence evidence)) {
                    return Optional.empty();
                }
                return MetaBtreeSelection.qualify(evidence, owner, key, source, predicate, target, eligibleReads(),
                        dependencies, client, btreeCommands, () -> {
                            if (states.apply(owner.queryId()) != state || state.requireSelectedReadPlan() != evidence
                                    || currentScalarReader(enrolled).filter(readyForPrivateControl)
                                            .filter(peer -> peer.workerExecutionIdentity().toProto().equals(target.identity())
                                                    && peer.capabilityInventory().equals(target.inventory())).isEmpty()) {
                                throw new SecurityException("Changed original OSS B-tree reader");
                            }
                        });
            }
            var catalog = requireAuthority(source.deployment(), org.pangrova.protocol.catalog.NativeObservedIndexPins.class);
            if (profile == org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL) {
                return dependencies.indexReads().acquireQualified(owner, key, source, catalog,
                        pin -> catalog.pinObservedResidualScalarIndex(
                                key, source, predicate.fieldName(), owner.queryId(), pin))
                        .map(held -> new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts
                                .ScalarQualification(owner, held.publication(), held.pin(),
                                        held.proof().fieldId(), target,
                                        held.proof().residualSha256()));
            }
            return dependencies.indexReads().acquire(owner, key, source, catalog,
                    pin -> catalog.pinObservedScalarIndex(key, source, predicate.fieldName(), owner.queryId(),
                            pin, segments))
                    .map(held -> new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts
                            .ScalarQualification(owner, held.publication(), held.pin(), held.fieldId(), target));
        });
        scalarReadEnrollment = enrolled;
    }

    private synchronized Optional<org.pangrova.coordinator.worker.WorkerInfo> currentScalarReader(
            EnrolledWorker enrolled) {
        if (closed || enrolled != scalarReadEnrollment) return Optional.empty();
        var workers = dependencies.workers().get().stream().filter(enrolled::matches).limit(2).toList();
        if (workers.size() != 1) return Optional.empty();
        var current = workers.get(0);
        var role = new TrustedScalarIndexCoordinatorRelease.WorkerRole(current, enrolled.verified());
        return role.matches(current) ? Optional.of(current) : Optional.empty();
    }

    synchronized Optional<org.pangrova.coordinator.worker.WorkerInfo> currentOssScalarManifestReader() {
        if (closed) return Optional.empty();
        if (scalarReadEnrollment != null) {
            var cohort = org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                    .scalarReadCohort(scalarReadEnrollment.verified());
            if (cohort.kind() != org.pangrova.server.bootstrap.enums.ScalarReadKind.OSS_SINGLE) return Optional.empty();
            return currentScalarReader(scalarReadEnrollment).filter(readyForPrivateControl);
        }
        if (scalarIndexReadRelease == null) return Optional.empty();
        var reader = scalarIndexReadRelease.reader();
        var cohort = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarReadCohort(reader.proof());
        if (cohort.kind() != org.pangrova.server.bootstrap.enums.ScalarReadKind.OSS_SINGLE) return Optional.empty();
        var workers = dependencies.workers().get().stream().filter(reader::matches).limit(2).toList();
        return workers.size() == 1 ? Optional.of(workers.get(0)).filter(readyForPrivateControl) : Optional.empty();
    }

    /** Preserves the original retained read resolver; only its enrolled process can supply the placement. */
    synchronized void installScalarIndexSelectedRead(TrustedScalarIndexCoordinatorRelease.SelectedRead release,
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts receiptPorts) {
        if (closed || scalarIndexReadRelease != null || scalarReadEnrollment != null) {
            throw new IllegalStateException("Original scalar index selected-read release cannot be replaced");
        }
        if (dependencies.workers().get().stream().noneMatch(release.reader()::matches)) {
            throw new IllegalStateException("Scalar index read requires its currently registered Worker");
        }
        var profile = TrustedScalarIndexCoordinatorRelease.readProfile(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarReadCohort(
                        release.reader().proof()).kind());
        receiptPorts.bindPrivateScalarQualification((query, key, snapshot, predicate) ->
                profile.accepts(snapshot.datasetUri()) && query.tenantId().equals(snapshot.tenant())
                        ? release.original().resolve(query, key, snapshot, predicate).filter(proof ->
                                currentScalarIndexReadTargetMatches(release, proof.worker()))
                        : Optional.empty());
        scalarIndexReadRelease = release;
    }

    private synchronized boolean currentScalarIndexReadTargetMatches(
            TrustedScalarIndexCoordinatorRelease.SelectedRead release,
            org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget target) {
        return !closed && scalarIndexReadRelease == release && dependencies.workers().get().stream()
                .anyMatch(worker -> release.matchesTarget(target, worker));
    }

    synchronized boolean scalarIndexPublicationInstalled() {
        if (!closed && scalarIndexRelease == null && scalarEnrollment != null) {
            scalarIndexRelease = scalarEnrollment.resolve(dependencies.workers().get());
        }
        return !closed && scalarIndexRelease != null;
    }

    private synchronized Optional<WorkerNativeDatasetControl.ScalarIndexWorkerQualification>
            currentScalarIndexQualification() {
        if (!scalarIndexPublicationInstalled()) return Optional.empty();
        StorageType provider = scalarIndexRelease.provider();
        int segments = scalarIndexRelease.segmentCount();
        var mode = scalarIndexRelease.mode();
        return Optional.of(new WorkerNativeDatasetControl.ScalarIndexWorkerQualification() {
            @Override
            public boolean qualifies(org.pangrova.coordinator.worker.WorkerInfo worker, boolean observer) {
                return currentScalarIndexWorkerMatches(worker, observer);
            }

            @Override
            public StorageType provider() { return provider; }

            @Override
            public int segmentCount() { return segments; }

            @Override
            public org.pangrova.protocol.catalog.enums.LanceScalarIndexIdentityMode mode() { return mode; }
        });
    }

    private synchronized boolean currentScalarIndexWorkerMatches(
            org.pangrova.coordinator.worker.WorkerInfo worker, boolean observer) {
        if (!scalarIndexPublicationInstalled()) return false;
        return (observer ? scalarIndexRelease.observer() : scalarIndexRelease.producer()).matches(worker);
    }

    boolean officialIndexPublicationInstalled() {
        return currentOfficialIndexQualification().isPresent();
    }

    synchronized boolean officialIndexSelectedReadInstalled() {
        return !closed && officialIndexRoles.stream().anyMatch(role ->
                role.qualification().role() == LanceIndexQualificationRole.SELECTED_READ);
    }

    private synchronized Optional<WorkerNativeDatasetControl.OfficialIndexWorkerQualification>
            currentOfficialIndexQualification() {
        if (closed) return Optional.empty();
        resolveSearchWorkers();
        if (officialIndexRoles.stream().noneMatch(role -> role.qualification().role()
                == LanceIndexQualificationRole.BUILD)) {
            return Optional.empty();
        }
        return Optional.of(WorkerNativeDatasetControl.officialIndexQualification(officialIndexRoles));
    }

    private synchronized java.util.List<org.pangrova.coordinator.worker.WorkerInfo> currentOfficialWorkers() {
        if (closed) return java.util.List.of();
        return dependencies.workers().get();
    }

    /** The private release owner may enroll only an independently proved running artifact and Native cohort. */
    synchronized void installRealtimeEventPublication(String runningArtifact,
            org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher.Qualification proof) {
        if (closed || realtimeEvents != null) {
            throw new IllegalStateException("Original realtime event release cannot be replaced");
        }
        var authority = meta().eventPublication();
        realtimeEvents = new org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher(
                runningArtifact, proof, dependencies, client, authority, readyForPrivateControl);
    }

    /** Only the separately verified same-version initializer release can install this private role. */
    synchronized void installRealtimeEventInitialization(String runningArtifact,
            org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer.Qualification proof,
            Optional<Supplier<org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider>> conditionalCreator) {
        if (closed || realtimeInitializer != null) {
            throw new IllegalStateException("Original realtime initialization cannot be replaced");
        }
        var initializer = new org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer(
                runningArtifact, proof, dependencies, client);
        meta.installRealtimeCreation(initializer, client, secrets, conditionalCreator);
        realtimeInitializer = initializer;
    }

    /** No trusted release is enrolled by ordinary Native metadata startup. */
    org.pangrova.protocol.v2.RuntimeCommand requireRealtimeEventProof(String workerId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.v2.RuntimeCommand command) throws com.google.protobuf.InvalidProtocolBufferException {
        if (command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                .RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT) {
            meta().requireGenesis(workerId, peer, command);
            return command;
        }
        if (command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                .RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION
                || command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                    .RUNTIME_COMMAND_TYPE_OBSERVE_REALTIME_EVENT_INITIALIZATION) {
            org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer initializer;
            synchronized (this) {
                if (closed || realtimeInitializer == null) {
                    throw new IllegalStateException("Original realtime initialization release has not been enrolled");
                }
                initializer = realtimeInitializer;
            }
            var proof = initializer.requirePeer(workerId, peer, command);
            meta().requireInitialization(proof);
            return command;
        }
        org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher role;
        synchronized (this) {
            if (closed || realtimeEvents == null) {
                throw new IllegalStateException("Original realtime event release has not been enrolled");
            }
            role = realtimeEvents;
        }
        if (command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                .RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE) {
            var request = role.mergeControl().requirePeer(workerId, peer, command);
            var source = org.pangrova.protocol.catalog.NativeRealtimeMergeCodec.requireRequest(request).source();
            requireAuthority(source.deployment(), RealtimeMergeAuthority.Provider.class)
                    .realtimeMergeAuthority().requireMergeProof(request);
            return command;
        }
        return role.requireProof(workerId, peer, command);
    }

    synchronized Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog> sourceForCatalog(
            CatalogDescriptor catalog) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return meta.sourceCatalog(catalog, eligibleReads());
    }

    private MetaNativeDatasetAuthorities.EligibleReads eligibleReads() {
        return new MetaNativeDatasetAuthorities.EligibleReads(
                this::supportsPaimonOssLogicalRoot, this::supportsPaimonHistorySource,
                this::supportsIcebergEqualityRoot, this::supportsIcebergMixedRoot);
    }

    synchronized ManagedSourceCatalog catalogAuthority(SourceCatalogDeployment deployment) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        var selected = meta.catalog(deployment, eligibleReads());
        if (!deployment.equals(selected.deployment())) {
            throw new SecurityException("Native catalog deployment changed");
        }
        return selected;
    }

    StageFileSnapshotAuthority stageFiles(SourceCatalogDeployment deployment) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return meta.stageFiles(deployment);
    }


    private <T> T requireAuthority(SourceCatalogDeployment deployment, Class<T> capability) {
        var selected = catalogAuthority(deployment);
        if (!capability.isInstance(selected)) {
            throw new IllegalStateException("Catalog does not own " + capability.getSimpleName());
        }
        return capability.cast(selected);
    }

    private static <T> T requireStarted(T service) {
        if (service == null) {
            throw new IllegalStateException("Native metadata control dependencies are not started");
        }
        return service;
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
        }
        client.close();
    }
}
