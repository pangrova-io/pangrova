package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.server.coordinator.bootstrap.catalog.CoordinatorCatalogSynchronizer;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigProviderPolicy;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogInvalidation;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.metastore.client.CatalogCellVerifier;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication.Reservation;
import org.pangrova.file.api.importing.StageExactPublication.ReservationCandidate;
import org.pangrova.file.api.importing.StageExactPublication.OriginalAcknowledgement;
import org.pangrova.file.api.importing.StageExactMultipartPublication.OriginalUpload;
import org.pangrova.file.api.importing.StageExactMultipartPublication.OriginalPart;
import org.pangrova.file.api.importing.StageExactMultipartPublication.OriginalCompletion;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.security.api.tenant.ActiveTenantResolver;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.metastore.client.CopySourceAuthorityClient;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.testing.testkit.MetaFixtureProcess;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Actual Coordinator membership, SQL ownership and signed Meta file registry for the Worker boundary. */
public final class MetaFileFixture implements AutoCloseable {
    private static final String MAIN = "org.pangrova.metastore.client.LiveFileAuthority";
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String QUERY = "copy-http-execution";
    private final Path workerLeaf;
    private final javax.net.ssl.SSLContext workerTls;
    private final javax.net.ssl.SSLContext coordinatorTls;
    private final Process child;
    private final DataInputStream replies;
    private final DataOutputStream commands;
    private final CoordinatorMetaRuntime runtime;
    private final QueryFileServices services;
    private final CopySourceReadAdmissions admissions;
    private final String tenant;
    private boolean acquired;

    public MetaFileFixture(Path directory) throws IOException, InterruptedException {
        this(directory, "copy");
    }

    public static MetaFileFixture exactStage(Path directory, String worker, String domain, String incarnation,
            String backend, int httpPort, int tlsPort, long maxBytes) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, String.join(":", "exact-stage", worker, domain, incarnation,
                backend, Integer.toString(httpPort), Integer.toString(tlsPort), Long.toString(maxBytes)));
    }

    /** One actual enrolled Worker reports capacity before issuing private Stage preparation. */
    public org.pangrova.coordinator.worker.WorkerManager stageWorkers() throws IOException, InterruptedException {
        var workers = new org.pangrova.coordinator.worker.WorkerManager(runtime.workerRegistry());
        runtime.attachWorkerManager(workers);
        commands.write(5);
        commands.flush();
        await(LIMIT);
        if (!replies.readBoolean()) throw new IOException("Worker telemetry refused");
        long start = System.nanoTime();
        while (workers.getActiveWorkers().stream().noneMatch(worker -> worker.availableMemoryBytes() > 0)) {
            if (System.nanoTime() - start >= LIMIT.toNanos()) {
                throw new IOException("Enrolled Worker did not reach the placement view");
            }
            Thread.sleep(20);
        }
        return workers;
    }

    public long stageRevision(java.util.UUID id, ExecutionAnchor owner) {
        return services.stageImports().owned(id, owner).stored().revision();
    }

    public static MetaFileFixture stage(Path directory) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, "stage");
    }

    public static MetaFileFixture sql(Path directory) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, "file-sql");
    }

    public static MetaFileFixture spaces(Path directory) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, "spaces");
    }

    static MetaFileFixture datasetExport(Path directory, Path source) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, "dataset-export", source);
    }

    static MetaFileFixture datasetExport(Path directory, Path source, Path tags) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, "dataset-export", source, tags);
    }

    public static MetaFileFixture datasetStage(Path work, String scope) throws IOException, InterruptedException {
        return new MetaFileFixture(work, "dataset-stage:" + scope);
    }

    static MetaFileFixture metadata(Path directory, boolean generatedAnn) throws IOException, InterruptedException {
        return new MetaFileFixture(directory, generatedAnn ? "ann" : "metadata");
    }

    private MetaFileFixture(Path directory, String scenario) throws IOException, InterruptedException {
        this(directory, scenario, null);
    }

    private MetaFileFixture(Path directory, String scenario, Path source) throws IOException, InterruptedException {
        this(directory, scenario, source, null);
    }

    private MetaFileFixture(Path directory, String scenario, Path source, Path tags) throws IOException, InterruptedException {
        tenant = "file-sql".equals(scenario) ? "e2e-tenant" :
                "stage".equals(scenario) || scenario.startsWith("exact-stage:") ? "tenant" : "tenant-a";
        Path work = Files.createTempDirectory(directory, "file-meta-").toRealPath();
        var log = work.resolve("authority.log");
        if (source != null) Files.copy(source, work.resolve("dataset.source"));
        if (tags != null) Files.copy(tags, work.resolve("dataset.tags"));
        child = MetaFixtureProcess.start(work, MAIN, scenario);
        replies = new DataInputStream(child.getInputStream());
        commands = new DataOutputStream(child.getOutputStream());
        try {
            await(Duration.ofMinutes(3));
            if (source == null) {
                workerLeaf = null;
                workerTls = null;
                coordinatorTls = null;
            } else {
                var trust = fixturePath(work);
                workerLeaf = fixturePath(work);
                workerTls = org.pangrova.transport.http.tls.PemMutualTls.context(workerLeaf, fixturePath(work), trust);
                coordinatorTls = org.pangrova.transport.http.tls.PemMutualTls.context(
                        fixturePath(work), fixturePath(work), trust);
            }
            runtime = MetaElectionFixture.open(replies, work, "coordinator-one", "incarnation-one");
            services = QueryFileServices.fromMeta(runtime);
            admissions = new MetaCopySourceReadAdmissions(runtime, services.profiles(), true);
        } catch (IOException | InterruptedException | RuntimeException failed) {
            child.destroyForcibly();
            if (failed instanceof InterruptedException interrupted) throw interrupted;
            throw new IOException("COPY authority failed. See " + log, failed);
        }
    }

    private void await(Duration timeout) throws IOException, InterruptedException {
        long start = System.nanoTime();
        while (replies.available() == 0) {
            if (System.nanoTime() - start >= timeout.toNanos()) throw new IOException("COPY Meta response timed out");
            if (child.waitFor(20, TimeUnit.MILLISECONDS)) throw new IOException("COPY Meta exited " + child.exitValue());
        }
    }

    public org.pangrova.query.lifecycle.TenantAdmissionPort tenantAdmission() {
        return new MetaTenantAdmission(new MetaTenantMembership(
                runtime.sourceCatalogAuthority(), runtime::requireTenantReady), LIMIT);
    }

    public long authorizationRevision() {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var result = runtime.sourceCatalogAuthority().readTenantMembership("lake-owner", OptionalLong.empty(), deadline,
                MetaCallDeadline.start(deadline, LIMIT));
        if (!(result instanceof ActiveTenantMembership active) || !active.tenant().equals(tenant)) {
            throw new AssertionError("FILE administrator lost its tenant");
        }
        active.requireLive();
        return active.authorizationRevision();
    }

    public void change(String name, boolean grant) throws IOException, InterruptedException {
        change(grant, "STORAGE_PROFILE", name, "reader", "READ_STORAGE_PROFILE");
    }

    public void change(boolean grant, String kind, String name, String role, String... privileges)
            throws IOException, InterruptedException {
        long revision = authorizationRevision();
        commands.write(grant ? 1 : 2);
        commands.writeLong(revision);
        commands.writeUTF(kind);
        commands.writeUTF(name);
        commands.writeUTF(role);
        commands.writeUTF(String.join(",", privileges));
        commands.flush();
        await(Duration.ofSeconds(30));
        if (replies.readLong() != revision + 1 || authorizationRevision() != revision + 1) {
            throw new IOException("COPY privilege revision mismatch");
        }
    }

    public void startControlPlane(int port) {
        runtime.start(port);
    }

    public ExecutionAnchor start(int port) {
        startControlPlane(port);
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(QUERY)
                .setOperationId(ByteString.copyFromUtf8("copy-http-acquire"))
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setTenantPermit(ExecutionTenantPermit.newBuilder()
                        .setTenantId("tenant-a").setMaxConcurrentQueries(8)).setLeaseMillis(60_000)).build();
        var outcome = runtime.executionOwner(8).begin(request, MetaCallDeadline.absoluteAfter(LIMIT)).submit();
        if (!outcome.hasReceipt()) throw new AssertionError(outcome);
        acquired = true;
        return current(QUERY);
    }

    public ExecutionAnchor current(String id) {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        return runtime.currentReadOwner(id, end, MetaCallDeadline.start(end, LIMIT));
    }

    public static final String OWNER = "coordinator-one";
    public static final String INCARNATION = "incarnation-one";

    public ExecutionAnchorStore anchors() {
        var identity = new ProcessIncarnationStore.Identity(OWNER, INCARNATION);
        return new MetaExecutionAnchorStore(call -> runtime.executionAnchorAuthority(8, call), 8, identity);
    }

    public org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority executionAuthority() {
        return new org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority(
                anchors(), OWNER, INCARNATION, java.time.Duration.ofSeconds(30));
    }

    public org.pangrova.persistence.coordination.api.lease.DistributedLease controlLease() {
        return MetaLeadershipLease.control(call -> runtime.executionAnchorAuthority(8, call));
    }

    public org.pangrova.persistence.coordination.api.lease.DistributedLease tableLease() {
        return MetaLeadershipLease.tables(call -> runtime.executionAnchorAuthority(8, call));
    }

    public org.pangrova.table.api.maintenance.TableControlMaintenanceStore tableMaintenance() {
        return new MetaTableMaintenanceStore(runtime);
    }

    private MetaFeatureCatalog featureCatalog() {
        return new MetaFeatureCatalog(this::runtime, new MetaTrainingDatasets(this::runtime));
    }

    public org.pangrova.ai.control.feature.FeatureCatalogStore features() {
        return featureCatalog();
    }

    public org.pangrova.ai.control.feature.CatalogExportBuildStore exports() {
        return featureCatalog();
    }

    public record Publication(org.pangrova.generation.api.publication.GenerationManifest manifest,
            java.util.List<org.pangrova.generation.api.output.GenerationOutput> outputs,
            java.util.List<org.pangrova.generation.api.page.GenerationPageCompletion> reports) {}

    /** Exact Meta materialization directory observation for the original authenticated SQL host. */
    public org.pangrova.metastore.client.MaterializationObservationFixture.Snapshot materializationSnapshot(
            String catalog, String schema, String table, int limit) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        return org.pangrova.metastore.client.MaterializationObservationFixture.snapshot(
                runtime.materializationAuthority(), materializationScope(), catalog, schema, table, limit,
                deadline, workflow);
    }

    public org.pangrova.metastore.client.MaterializationAuthorityClient.Scope materializationScope() {
        return new org.pangrova.metastore.client.MaterializationAuthorityClient.Scope(
                tenant, "lake-owner", authorizationRevision(), 0);
    }

    public org.pangrova.metastore.client.MaterializationAuthorityClient.Physical materializationPhysical(
            String catalog, String schema, String table, java.util.UUID generation) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        return runtime.materializationAuthority().physical(materializationScope(),
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(catalog, schema, table),
                generation, deadline, workflow);
    }

    public org.pangrova.metastore.client.MaterializationAuthorityClient.Retained materializationRetained(
            String catalog, String schema, String table, java.util.UUID generation) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        return runtime.materializationAuthority().retained(materializationScope(),
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(catalog, schema, table),
                generation, deadline, workflow);
    }

    public org.pangrova.metastore.client.MaterializationAuthorityClient.PinState materializationPinState(
            String catalog, String schema, String table, String execution, java.util.UUID generation,
            java.util.Optional<org.pangrova.metastore.client.MaterializationAuthorityClient.PinState> prior) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        return runtime.materializationAuthority().pinState(materializationScope(),
                new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(catalog, schema, table),
                execution, generation, prior, deadline, workflow);
    }

    /** Original Meta generated work observation on this signed deployment. */
    public org.pangrova.metastore.client.GeneratedWorkReader generatedWorkReader() {
        return runtime.generatedPublication().work();
    }

    public org.pangrova.metastore.client.GenerationClient generationJobs() {
        return runtime.generationJobs();
    }

    public org.pangrova.protocol.meta.v1.CoordinatorProcessFence generatedMaintenanceHolder() {
        return runtime.currentProcessFence();
    }

    public long executionAuthorityEpoch() {
        return runtime.executionAuthorityEpoch();
    }

    public java.util.Optional<Publication> published(String job) {
        return new MetaGenerationJobs(this::runtime).published(tenant, job)
                .map(row -> new Publication(row.manifest(), row.outputs(), row.reports()));
    }

    public void registerPrivileges(org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory) {
        var security = new CoordinatorMetaCatalogAuthority(runtime);
        new org.pangrova.server.coordinator.sql.security.PrivilegeStatementTasks(
                java.util.Optional.of(security::privilegeAdministration)).register(factory);
    }

    public void registerTenants(org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory) {
        var security = new CoordinatorMetaCatalogAuthority(runtime);
        new org.pangrova.server.coordinator.sql.tenant.TenantStatementTasks(
                java.util.Optional.of(security.tenantAdministration())).register(factory);
    }

    public ActiveTenantResolver tenants() { return services::activeTenant; }

    public StageImportPublication publication() { return new MetaStagePublication(services.stageImports()); }

    public StageImportJobStore stageJobs() {
        return new MetaStageImportJobs(services.stageImports(), new MetaStagePublication(services.stageImports()));
    }

    public org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher.PreparationJournal preparations() {
        return new MetaStagePreparations(services.stageImports(), publication());
    }

    public record StageRole(org.pangrova.persistence.file.api.importing.ExactStagePreparation publication,
            StageImportJobStore jobs,
            org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher.PreparationJournal journal,
            org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource.Tickets tickets) {}

    public StageRole exactRole(ObjectLocation destination,
            org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring keys) {
        var requests = services.stageImports();
        var exact = new MetaExactStagePreparation(requests, destination, keys);
        var admissions = new MetaStagePreparations(requests, exact);
        return new StageRole(exact, new MetaStageImportJobs(requests, exact), admissions, admissions);
    }

    /** Local producers hold opaque SDK acknowledgements. Only explicit retention uses a replacement fence. */
    public static final class Producer implements StageExactPublication.Authority, StageExactMultipartPublication.Authority {
        private final MetaStageExactTransfer live;
        private final java.util.function.Supplier<MetaStageExactTransfer> retained;

        private Producer(MetaStageExactTransfer live, java.util.function.Supplier<MetaStageExactTransfer> retained) {
            this.live = live;
            this.retained = retained;
        }

        @Override public StageExactPublication.SingleState reserve(ReservationCandidate candidate) {
            return live.reserveActive(candidate);
        }

        private static ReservationCandidate candidate(Reservation r) {
            return new ReservationCandidate(r.publicationId(), r.content(), r.target());
        }

        @Override public void acknowledge(OriginalAcknowledgement ack) {
            live.acknowledgeActive(candidate(ack.reservation()), ack.revision());
        }

        @Override public StageExactMultipartPublication.OpenProposal proposeOpen(
                org.pangrova.file.api.importing.StageImportManifest.CopyReceipt content, java.util.UUID id) {
            return live.proposeOpen(content, id);
        }

        @Override public StageExactMultipartPublication.State admitOpen(StageExactMultipartPublication.OpenProposal p) {
            return live.admitOpen(p);
        }

        @Override public void acknowledgeUpload(OriginalUpload ack) {
            live.acknowledgeUploadActive(ack.reservation(), ack.upload());
        }

        @Override public void issuePart(Reservation r, StageExactMultipartPublication.Part part) {
            live.issuePart(r, part);
        }

        @Override public void acknowledgePart(OriginalPart ack) {
            live.acknowledgePartActive(ack.reservation(), ack.upload(), ack.part(), ack.receipt());
        }

        @Override public void freezeCompletion(Reservation r) { live.freezeCompletion(r); }

        @Override public StageExactMultipartPublication.PartPage completionParts(Reservation r, int after, int max) {
            return live.completionParts(r, after, max);
        }

        @Override public void acknowledgeCompletion(OriginalCompletion ack) {
            live.acknowledgeCompletionActive(ack.acknowledgement().reservation(), ack.upload(),
                    ack.acknowledgement().revision());
        }

        @Override public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback proof) {
            var ack = proof.acknowledged();
            return ack.reservation().transferKind() == org.pangrova.file.api.importing.enums.StageTransferKind.SINGLE
                    ? live.selectActive(candidate(ack.reservation()), ack.revision(), proof.sha256())
                    : live.selectActive(ack.reservation(), ack.revision(), proof.sha256());
        }

        @Override public void retainLate(OriginalAcknowledgement ack) { retained.get().retain(ack); }
        @Override public void retainLateUpload(OriginalUpload ack) { retained.get().retain(ack); }
        @Override public void retainLatePart(OriginalPart ack) { retained.get().retain(ack); }
        @Override public void retainLateCompletion(OriginalCompletion ack) { retained.get().retain(ack); }
    }

    public static Producer producer(StageRole role, StageImportAccess.Request request,
            org.pangrova.security.api.identity.UserIdentity actor, ExecutionAnchor owner,
            java.util.function.Supplier<ExecutionAnchor> retention) {
        var exact = (MetaExactStagePreparation) role.publication();
        return new Producer(exact.activeExactSingle(request, actor, owner),
                () -> exact.activeExactSingle(request, actor, retention.get()));
    }

    public record ReservationStatus(Reservation original, String task, String nonce, String uploadId,
            java.util.List<String> predecessors, boolean pending, int parts,
            boolean frozen, boolean completed, boolean selected, int lateKind, int latePart, String lateValue) {}

    public java.util.Optional<ReservationStatus> exactStatus(
            ObjectLocation destination,
            java.util.UUID id, int ordinal, ExecutionAnchor owner) {
        var requests = services.stageImports();
        var row = requests.owned(id, owner);
        return MetaStageReservation.read(requests.exact(row, owner, ordinal, null),
                row.job().manifest().orElseThrow(), ordinal, destination)
                .map(v -> new ReservationStatus(v.original(), v.task(), v.nonce(),
                        v.upload().map(upload -> upload.uploadId()).orElse(null), v.predecessors(), v.pending(), v.count(),
                        v.frozen(), v.completed().isPresent(), v.selected().isPresent(),
                        v.lateKind(), v.latePart(), v.lateValue()));
    }

    public java.time.Instant stageTime(java.util.UUID id, ExecutionAnchor owner) {
        return services.stageImports().owned(id, owner).stored().publication().observed();
    }

    public record ExactEvidence(org.pangrova.common.file.ExactObjectRevision candidate,
            StageExactPublication.Selection winner, byte[] result) {}

    public ExactEvidence exactEvidence(ObjectLocation destination, StageImportAccess.Request request,
            ExecutionAnchor owner) {
        var requests = services.stageImports();
        var row = requests.owned(request.importId(), owner);
        var manifest = row.job().manifest().orElseThrow();
        int ordinal = manifest.sources().indexOf(manifest.requireSource(request.sourceSha256()));
        var slot = MetaStageReservation.read(requests.exact(row, owner, ordinal, null), manifest,
                ordinal, destination).orElseThrow();
        if (!slot.task().equals(request.attempt().taskId())) throw new IllegalStateException("Changed Stage task");
        return new ExactEvidence(slot.completed().orElseThrow(), slot.selected().orElseThrow(),
                requests.joined(row, owner, slot.task()).result().toByteArray());
    }

    public long exactReads() { return services.stageImports().exactReads(); }

    public long rosterReads() { return services.stageImports().ownedRosterReads(); }

    /** The committed V2 import seed predates CREATE declarations. Supply its explicit FILE schema
     * separately while using Meta for every current head, profile, identity and permission check. */
    public static TableControlRecord stageTarget() {
        return TableControlRecord.builder().tableId(UUID.fromString("13638a38-3481-8b4e-90e1-3e29621dd7c0"))
                .name("lake", "raw", "events").format("lance").formatTableUuid("source-one")
                .formatLocation("s3://bucket/events").ownershipMode(OwnershipMode.MANAGED)
                .state(TableControlState.ACTIVE).provenance(TableControlProvenance.CREATED)
                .catalogIncarnationId("catalog-inc").catalogRevision(2L).observationTenant("tenant")
                .createdAt(java.time.Instant.EPOCH).updatedAt(java.time.Instant.EPOCH).build();
    }

    public StageImportCurrentAuthority stageAuthority(String backend, StageImportCurrentAuthority.Declaration schema) {
        var access = authorization();
        var target = stageTarget();
        var deps = new StageImportCurrentAuthority.Dependencies(spaces(), profiles(), subjects(), access, access,
                id -> java.util.Optional.of(target).filter(table -> table.tableId().equals(id)),
                access, StageSubjectGuard.FILE_AUTHORITY);
        return StageImportCurrentAuthority.governed(deps, services.stageBases(), schema, backend);
    }

    CoordinatorMetaRuntime runtime() { return runtime; }
    public long epoch() { return runtime.executionAuthorityEpoch(); }
    public StorageProfileRegistry profiles() { return services.profiles(); }
    public FileDirectoryIndex directory(org.pangrova.security.api.identity.UserIdentity user) {
        return services.directory(user);
    }

    public FileSpaceRegistry spaces() { return services.spaces(); }
    public FileSpaceAuthority subjects() { return services.subjects(); }
    public QueryableAuditEventWriter audit() { return new MetaSecurityAudit(runtime); }

    public AccessControl authorization(AccessControl delegate) {
        return services.accessControl(delegate);
    }

    public AccessControl authorization() {
        return services.accessControl(new CoordinatorMetaAccessControl(new CoordinatorMetaCatalogAuthority(runtime)));
    }
    public CopySourceReadAdmissions admissions() { return admissions; }

    /** Freeze a real, currently permitted request, then submit only after the other actor commits REVOKE. */
    public Runnable prepareRedemption(CopySourceReadAdmissions.Scope scope, CopySourceReadAdmissions.Ticket ticket) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var actor = runtime.sourceActor(deadline);
        var copies = runtime.fileRegistryAuthority().copySources();
        var attempt = new CopySourceAuthorityClient.Attempt(current(scope.executionId()), scope.tenantId(),
                scope.principal(), scope.stagingAttemptId(), scope.controlEpoch(), scope.deadlineEpochMs(),
                Sha256Digests.sha256Hex(Base64.getUrlDecoder().decode(ticket.nonce())));
        var target = new CopySourceAuthorityClient.Target(scope.profileName(), UUID.fromString(scope.profileIncarnationId()),
                scope.profileRevision(), scope.canonicalSourceUrl(), scope.managedStorageRootUri(),
                scope.managedBackendIdentitySha256());
        return () -> {
            var response = copies.apply(actor, attempt, new CopySourceAuthorityClient.Redeem(target), deadline, workflow);
            if (!(response instanceof FileRegistryAuthorityClient.Rejected<?> refused)
                    || refused.reason() != SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw new AssertionError("A stale COPY authority was not denied");
            }
        };
    }

    public void closeAuthority() {
        if (acquired) release(true);
        acquired = false;
        runtime.close();
    }

    public CopySourceReadAdmissions reopened() {
        return new MetaCopySourceReadAdmissions(runtime, QueryFileServices.fromMeta(runtime).profiles(), true);
    }

    public void loseReceipts() throws IOException, InterruptedException {
        commands.write(3);
        commands.flush();
        await(Duration.ofSeconds(45));
        if (replies.readLong() <= 0) throw new IOException("COPY fault scenario lost its owner");
    }

    public long takeOver() throws IOException, InterruptedException {
        release(false);
        acquired = false;
        commands.write(4);
        commands.flush();
        await(Duration.ofSeconds(30));
        return replies.readLong();
    }

    private void release(boolean retire) {
        var owners = runtime.executionOwner(8);
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var live = owners.read(QUERY, deadline).getObservation().getOwner();
        var anchor = live.getAnchor();
        var expected = ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(live.getVersion());
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(QUERY)
                .setOperationId(ByteString.copyFromUtf8(retire ? "copy-http-retire" : "copy-http-yield"));
        if (retire) {
            request.setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(expected));
        } else {
            request.setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(expected));
        }
        var response = owners.begin(request.build(), deadline).submit();
        if (!response.hasReceipt() || response.getReceipt().getAnchor().getRetired() != retire) {
            throw new AssertionError(response);
        }
    }

    @Override
    public void close() throws IOException, InterruptedException {
        try (replies; commands; runtime) {
            if (acquired) release(true);
        } finally {
            try {
                if (!child.waitFor(30, TimeUnit.SECONDS)) throw new IOException("COPY authority failed to stop");
                if (child.exitValue() != 0) throw new IOException("COPY authority exited " + child.exitValue());
            } finally {
                if (child.isAlive()) child.destroyForcibly();
            }
        }
    }

    private Path fixturePath(Path work) throws IOException {
        var file = work.resolve(replies.readUTF()).toRealPath();
        if (!file.startsWith(work) || !Files.isRegularFile(file)) throw new IOException("Invalid fixture identity");
        return file;
    }

    javax.net.ssl.SSLContext workerTls() { return java.util.Objects.requireNonNull(workerTls); }
    javax.net.ssl.SSLContext coordinatorTls() { return java.util.Objects.requireNonNull(coordinatorTls); }

    java.security.cert.X509Certificate workerCertificate() throws IOException, java.security.cert.CertificateException {
        try (var input = Files.newInputStream(workerLeaf)) {
            return (java.security.cert.X509Certificate) java.security.cert.CertificateFactory
                    .getInstance("X.509").generateCertificate(input);
        }
    }

    private volatile String signedLakeFingerprint;
    String lakeFingerprint() { return java.util.Objects.requireNonNull(signedLakeFingerprint, "Signed lake not installed"); }
    void installManagedLake() {
        runtime.configureCatalogBaselineInstaller(new OriginalCatalog());
    }

    private final class OriginalCatalog implements CoordinatorCatalogSynchronizer.Installer {
        @Override public CatalogPublication install(VerifiedCoordinatorCatalogBaseline baseline,
                CatalogConfigProviderPolicy policy, int maximumCatalogs) {
            assertThat(baseline.records()).hasSize(1);
            var current = CatalogCellVerifier.verify(baseline.records().get(0));
            assertThat(current.name()).isEqualTo("lake");
            assertThat(current.provider()).isEqualTo("iceberg");
            assertThat(current.state()).isEqualTo(CatalogCellVerifier.CatalogState.ACTIVE);
            assertThat(current.tenants()).containsExactly("tenant-a");
            assertThat(current.nativeFormatOwner().orElseThrow().internalMetaManaged()).isTrue();
            signedLakeFingerprint=current.configurationFingerprintSha256();
            return CatalogPublication.UNCHANGED;
        }

        @Override public CatalogPublication installChanges(VerifiedCoordinatorCatalogInvalidation interval,
                CatalogConfigProviderPolicy policy, int maximumCatalogs) {
            throw new AssertionError("The catalog must stay fixed during reader grant changes");
        }
    }
}
