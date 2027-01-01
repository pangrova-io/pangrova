package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.query.task.ManagedWriteJournal;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.WorkerHardMembership;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerShuffleDeployment;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigPublication;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase;
import org.pangrova.testing.testkit.MinioContainer;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;

/** A shared signed directory, independent Coordinator identities and original versioned query objects. */
public final class MetaOrdinaryFixture implements AutoCloseable {
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration CALL = Duration.ofSeconds(5);
    private static final ByteString REGISTRY = ByteString.copyFromUtf8("system/worker-registry/v1");
    private final Fleet fleet;
    private final CoordinatorBootstrap coordinator;
    private final boolean owner;
    private final CoordinatorBootstrapConfig.TransportConfig transport;
    private final Map<String, MetaQueryJournalPublisher.InitialQueryEvent> accepted = new java.util.concurrent.ConcurrentHashMap<>();

    public static MetaOrdinaryFixture open(Path directory) throws Exception {
        return open(directory, CoordinatorBootstrapConfig.TransportConfig.defaults());
    }

    /** A Native cohort configures its real private callback listener and signed roster before host startup. */
    static MetaOrdinaryFixture open(Path directory, CoordinatorBootstrapConfig.TransportConfig transport) throws Exception {
        var fleet = new Fleet();
        try {
            fleet.start(directory);
            return new MetaOrdinaryFixture(fleet, true, transport);
        } catch (Exception | Error failure) {
            try {
                fleet.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private MetaOrdinaryFixture(Fleet fleet, boolean owner) throws Exception {
        this(fleet, owner, CoordinatorBootstrapConfig.TransportConfig.defaults());
    }

    private MetaOrdinaryFixture(Fleet fleet, boolean owner,
            CoordinatorBootstrapConfig.TransportConfig transport) throws Exception {
        this(fleet, owner, transport, 0);
    }

    private MetaOrdinaryFixture(Fleet fleet, boolean owner,
            CoordinatorBootstrapConfig.TransportConfig transport, int httpPort) throws Exception {
        this(fleet, owner, transport, httpPort, ignored -> {});
    }

    private MetaOrdinaryFixture(Fleet fleet, boolean owner,
            CoordinatorBootstrapConfig.TransportConfig transport, int httpPort,
            java.util.function.Consumer<CoordinatorBootstrap> preStart) throws Exception {
        this.fleet = fleet;
        this.owner = owner;
        this.transport = Objects.requireNonNull(transport, "transport");
        var id = "ordinary-" + UUID.randomUUID();
        var config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(id, httpPort, 30_000, CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, true, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(), transport,
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                SignedOidcCoordinatorTestBase.oauth(fleet.issuer.uri(), "pangrova", fleet.peerKey), null);
        coordinator = fleet.authority.start(config, ignored -> {}, preStart);
    }

    CoordinatorBootstrap host() { return coordinator; }
    Optional<OrdinaryFileDeployment.Roster> configuredRoster() {
        return transport.fileCustodyPeerRoster().map(OrdinaryFileDeployment::readRoster);
    }
    int httpPort() { return coordinator.getHttpPort(); }
    CoordinatorMetaRuntime runtime() { return coordinator.metaRuntime(); }
    MetaWriteJournal managedJournal() { return coordinator.runningQuery().managedJournal(); }

    public ManagedWriteJournal journal() { return managedJournal(); }
    public ExecutionAnchorStore anchors() { return coordinator.originalAnchors(); }
    public String ownerId() { return runtime().currentProcessFence().getIdentity().getCoordinatorId(); }
    public String incarnation() { return runtime().currentProcessFence().getIdentity().getIncarnation(); }
    public long controlEpoch() { return runtime().executionAuthorityEpoch(); }
    public WorkerRegistry registry() { return runtime().workerRegistry(); }

    public ExecutionAnchor acquireQuery(String execution, Duration lease) {
        return anchors().tryAcquireLimitedQuery(execution, ownerId(), incarnation(), lease, "tenant", 8)
                .orElseThrow(() -> new IllegalStateException("Original tenant execution not acquired")).anchor();
    }

    public CatalogDescriptor deploy(CatalogDescriptor request) {
        if (!"lake".equals(request.name()) || !"lance".equals(request.provider()) || request.revision() != 1
                || request.type() != CatalogType.CONNECTOR || request.state() != CatalogState.ACTIVE
                || request.deploymentUse() != CatalogDeploymentUse.SERVING
                || !request.allowedTenants().equals(Set.of("tenant")) || !request.comment().isEmpty()) {
            throw new IllegalArgumentException("Expected the original tenant-local serving Lance catalog");
        }
        var installed = new LanceConnectorFactory();
        installed.validateConfiguration(request.providerProperties());
        var descriptor = request.withStorageContract(installed.storageContract());
        var proof = authenticate();
        var id = UUID.randomUUID().toString();
        var principal = coordinator.originalAuthentication().reserveCatalogQuery(proof, id, "tenant");
        var selected = new MetaTenantMembership(runtime().sourceCatalogAuthority(), runtime()::requireTenantReady)
                .resolve(principal, Duration.ofSeconds(10));
        if (!"tenant".equals(selected.active().tenant())) {
            throw new SecurityException("Catalog subject has changed tenants");
        }
        var access = new CoordinatorMetaCatalogAuthority(runtime()).requireCreate(principal, descriptor.name());
        if (!access.tenant().equals(selected.active().tenant()) || !access.principal().equals(principal.principal())) {
            throw new SecurityException("Catalog authority changed during enrollment");
        }
        var sessions = new MetaSqlSessionStore(runtime().sourceIssuerAuthority(), ignored -> Optional.empty());
        var session = sessions.open(new SqlSessionState.Owner(access.tenant(), access.principal()), Map.of(),
                Duration.ofMinutes(2));
        try {
            return publish(new Creation(id, descriptor, session, proof, access, selected), sessions);
        } finally {
            sessions.close(session.owner(), session.selection().sessionId());
        }
    }

    private record Creation(String id, CatalogDescriptor descriptor, SqlSessionState session,
            ForegroundAuthenticationProof proof, CoordinatorMetaCatalogAuthority.Access access,
            MetaTenantMembership.Selection selected) {}

    private ForegroundAuthenticationProof authenticate() {
        String token;
        try {
            token = fleet.issuer.token("pangrova", true, "alice");
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot authenticate catalog owner", failure);
        }
        try (var bearer = new AuthenticationRequest(null, null, token, null, Map.of(), "127.0.0.1")) {
            var proof = coordinator.originalAuthentication().authenticateForeground(bearer).proof().orElseThrow();
            if (!"alice".equals(proof.identity().principal())) throw new SecurityException("Wrong catalog owner");
            return proof;
        }
    }

    private CatalogDescriptor publish(Creation create, MetaSqlSessionStore sessions) {
        var selected = create.session().selection();
        if (selected.revision() != 0 || !create.session().properties().isEmpty()) {
            throw new SecurityException("Catalog creation requires a fresh SQL session");
        }
        String id = create.id();
        var proof = create.proof();
        var access = create.access();
        var descriptor = create.descriptor();
        var identity = proof.identity();
        var query = new QuerySession(id, Map.of(), identity, access.tenant(), Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(), new QuerySession.SourceSelection(Map.of(),
                Map.of(), Map.of()), Map.of(), false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        // Bind the complete typed input without copying catalog configuration into SQL, audit or diagnostics.
        var digest = CatalogDeploymentFingerprint.checksum(descriptor.sourceDeclaration()).getDigest();
        String command = "catalog.create/v1/" + HexFormat.of().formatHex(digest.toByteArray());
        String raw = Sha256Digests.sha256Hex(command);
        var revision = new ForegroundAuthenticationProof.ForegroundSessionRevision(selected.sessionId(), 0);
        coordinator.originalAuthentication().bindCatalogSession(proof, id, revision);
        proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                id, identity.principal(), Optional.of(revision), raw));
        var request = new SqlSessionAdmission.Request(query, selected, Optional.of(proof), raw);
        Runnable current = () -> {
            access.requireLive();
            create.selected().requireCurrent().run();
            if (!identity.equals(coordinator.originalAuthentication().requireIssuedForegroundProof(
                    proof, request.foregroundBinding()))) {
                throw new SecurityException("Catalog query lost original authentication");
            }
        };
        var admission = request.freeze(sessions);
        var ticket = new QueryAcceptanceRequest(identity.principal(), Sha256Digests.sha256Hex(id),
                admission.scopedRequestFingerprint(), null, false);
        var anchor = acquireQuery(id, Duration.ofSeconds(60));
        var publisher = coordinator.runningQuery().originalPublisher();
        long started = System.nanoTime();
        publisher.accept(id, command, query.withSqlSessionAdmission(admission), ticket,
                QueryAcceptance.DEFAULT_RETENTION_MS, anchor, current);
        var initial = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var grants = coordinator.originalAnchors();
        if (!grants.reserveCoordinatorStatement(anchor, initial.admissionExpiry())) {
            throw new IllegalStateException("Catalog publication lacks an original statement reservation");
        }
        var end = access.deadline().isBefore(initial.admissionExpiry()) ? access.deadline() : initial.admissionExpiry();
        var workflow = access.workflow();
        workflow.limit(end);
        var publication = new CatalogConfigPublication.Request(access.tenant(), access.principal(), initial.owner(),
                end, workflow, draft -> {
                    current.run();
                    if (!initial.owner().equals(draft.owner()) || !initial.subject().tenant().equals(draft.tenant())
                            || !initial.subject().principal().equals(draft.principal())) {
                        throw new SecurityException("Catalog draft is bound to another admission");
                    }
                    return CoordinatorMetaSqlSessionAdmission.attestCatalog(admission,
                            runtime().sourceIssuerAuthority(), draft, end, workflow);
                });
        try {
            runtime().catalogWriter().create(descriptor, publication, runtime().sourceCatalogAuthority(),
                    runtime().catalogConfigProviderAuthority());
            runtime().refreshPublishedCatalog(false);
        } catch (IOException failure) {
            throw new UncheckedIOException("Original catalog publication is unconfirmed", failure);
        }
        requireCurrent(descriptor);
        var finished = Instant.now();
        var audit = new MetaQueryAudit(command, 0, null, null, null, null,
                Duration.ofNanos(System.nanoTime() - started).toMillis(), finished, null);
        publisher.terminal(initial, anchor, TerminalState.FINISHED, UUID.randomUUID(), finished.toEpochMilli(),
                new QueryTerminalOutcome(ResultDisposition.NONE, null, null), audit,
                new QueryJournalAuthorityClient.ReservationAttempt());
        grants.recordCoordinatorExit(anchor);
        if (!grants.releaseLocallyDrainedQuery(anchor)) {
            throw new IllegalStateException("Original catalog command still owns execution resources");
        }
        return coordinator.originalCatalogs().requireLancePublication(descriptor.sourceDeclaration().deployment(),
                "tenant");
    }

    public void requireCurrent(CatalogDescriptor descriptor) {
        access(descriptor).requireLive();
    }

    CoordinatorMetaCatalogAuthority.Access access(CatalogDescriptor descriptor) {
        var user = authenticate().identity();
        var access = new CoordinatorMetaCatalogAuthority(runtime()).insertAccess(user, "tenant", "lake", "db");
        var snapshot = access.catalog("lake").filter(entry -> entry.matches(descriptor)).orElseThrow();
        var catalogs = coordinator.originalCatalogs();
        catalogs.requireCurrent("tenant", List.of(snapshot));
        if (!descriptor.equals(catalogs.requireLancePublication(descriptor.sourceDeclaration().deployment(), "tenant"))) {
            throw new SecurityException("Catalog deployment was replaced");
        }
        access.requireLive();
        return access;
    }

    /** The original Meta catalog/ordinary authority bound to this live Coordinator identity. */
    public org.pangrova.connector.api.metadata.ManagedSourceCatalog catalog(ExecutionAnchor owner) {
        if (owner == null || !ownerId().equals(owner.ownerId()) || !incarnation().equals(owner.ownerIncarnation())
                || !anchors().current(owner.executionId()).filter(owner::equals).isPresent()) {
            throw new IllegalStateException("Original Meta catalog owner is not current");
        }
        var descriptor = host().originalCatalogs().getCatalogDescriptor("lake")
                .orElseThrow(() -> new IllegalStateException("The original Lance catalog is not deployed"));
        var owners = new MetaNativeDatasetAuthorities(runtime(), host().originalCatalogs(),
                () -> java.util.OptionalLong.empty());
        var eligible = new MetaNativeDatasetAuthorities.EligibleReads(
                ignored -> false, ignored -> false, ignored -> false, ignored -> false);
        var managed = owners.sourceCatalog(descriptor, eligible)
                .orElseThrow(() -> new IllegalStateException("The original managed source catalog is unavailable"));
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                descriptor.name(), descriptor.incarnationId(), descriptor.revision());
        var slots = owners.files();
        var interfaces = new Class<?>[] {
                org.pangrova.connector.api.metadata.ManagedSourceCatalog.class,
                org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.class,
                org.pangrova.protocol.catalog.SourceExactClosureAuthority.class,
                org.pangrova.protocol.catalog.LanceScalarIndexAuthority.class};
        return (org.pangrova.connector.api.metadata.ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                MetaOrdinaryFixture.class.getClassLoader(), interfaces, (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == arguments[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            case "toString" -> "MetaQualifiedCatalog[" + deployment.catalog() + "]";
                            default -> throw new UnsupportedOperationException(method.getName());
                        };
                    }
                    try {
                        if (method.getDeclaringClass().isInstance(managed)) {
                            return method.invoke(managed, arguments);
                        }
                        if (method.getDeclaringClass() == org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.class) {
                            if (method.getName().equals("openOrdinaryFile")) {
                                var original = (org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original) arguments[0];
                                var issued = org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued.require(original);
                                if (!deployment.equals(issued.deployment())) throw new SecurityException("Changed ordinary deployment");
                                return slots.open(original);
                            }
                            if (method.getName().equals("reopenOrdinaryPreparation")) {
                                if (method.isDefault()) {
                                    return java.lang.reflect.InvocationHandler.invokeDefault(proxy, method, arguments);
                                }
                                var original = (org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest.Authenticated)
                                        arguments[0];
                                return runtime().lancePublication().reopen(original);
                            }
                        }
                    } catch (java.lang.reflect.InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                    throw new UnsupportedOperationException("Meta index qualification does not expose "
                            + method.getDeclaringClass().getSimpleName() + "." + method.getName());
                });
    }

    /**
     * Declares one managed Lance table under an original authenticated SQL DDL admission. The format-owned
     * empty declaration is rebound to the physical identity selected by the real Meta admission and committed
     * only through the typed source publication owner. No catalog cell or store is written directly.
     */
    public org.pangrova.connector.api.metadata.SourceTableState define(ExecutionAnchor owner,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            org.pangrova.connector.api.metadata.SourceTableState empty) {
        if (owner == null || !ownerId().equals(owner.ownerId())
                || !incarnation().equals(owner.ownerIncarnation())
                || !anchors().current(owner.executionId()).filter(owner::equals).isPresent()) {
            throw new IllegalStateException("Original Meta catalog owner is not current");
        }
        if (deployment == null || empty == null || !"tenant".equals(empty.key().tenant())
                || !"lake".equals(deployment.catalog()) || empty.version() != 0 || empty.rows() != 0
                || empty.revision() != 1 || empty.generation() != 1) {
            throw new IllegalArgumentException("Fixture only installs an unpublished original definition");
        }
        var descriptor = coordinator.originalCatalogs().requireLancePublication(deployment, "tenant");
        var format = new org.pangrova.connector.lance.LanceManagedDeclarationFormat();
        var definition = format.restore(descriptor.name(), empty);
        if (!definition.table().equals(empty.key().table())) {
            throw new IllegalArgumentException("Fixture definition differs from its authoritative table name");
        }
        var warehouse = descriptor.properties().get("warehouse");
        if (warehouse == null || warehouse.isBlank()) throw new IllegalArgumentException("Missing Lance warehouse");
        var proof = authenticate();
        var identity = proof.identity();
        String id = UUID.randomUUID().toString();
        var principal = coordinator.originalAuthentication().reserveCatalogQuery(proof, id, "tenant");
        var selected = new MetaTenantMembership(runtime().sourceCatalogAuthority(), runtime()::requireTenantReady)
                .resolve(principal, Duration.ofSeconds(10));
        if (!"tenant".equals(selected.active().tenant())) {
            throw new SecurityException("Catalog subject has changed tenants");
        }
        var access = new CoordinatorMetaCatalogAuthority(runtime()).read(identity);
        if (!access.tenant().equals("tenant") || !access.principal().equals(identity.principal())
                || !access.canManage(
                        org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl.CREATE_TABLE,
                        descriptor.name(), empty.key().table().schema())) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Managed Lance CREATE_TABLE requires the current schema grant");
        }
        var snapshot = access.catalog(descriptor.name()).filter(entry -> entry.matches(descriptor))
                .orElseThrow(() -> new SecurityException("Lance catalog deployment changed"));
        var catalogs = coordinator.originalCatalogs();
        catalogs.requireCurrent("tenant", List.of(snapshot));
        var sessions = new MetaSqlSessionStore(runtime().sourceIssuerAuthority(), ignored -> Optional.empty());
        var session = sessions.open(new SqlSessionState.Owner(access.tenant(), access.principal()), Map.of(),
                Duration.ofMinutes(2));
        try {
            var selection = session.selection();
            if (selection.revision() != 0 || !session.properties().isEmpty()) {
                throw new SecurityException("Lance CREATE requires a fresh SQL session");
            }
            var query = new QuerySession(id, Map.of(), identity, access.tenant(), Optional.empty(),
                    new OtelExecutionTraceContextFactory().capture(), new QuerySession.SourceSelection(Map.of(),
                    Map.of(), Map.of()), Map.of(), false, OptionalLong.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty());
            String command = "lance.create/v1/" + Sha256Digests.sha256Hex(descriptor.name() + "/"
                    + descriptor.incarnationId() + "/" + descriptor.revision() + "/"
                    + empty.key().table().schema() + "/" + empty.key().table().table() + "/"
                    + HexFormat.of().formatHex(empty.schemaSha256()));
            String raw = Sha256Digests.sha256Hex(command);
            var revision = new ForegroundAuthenticationProof.ForegroundSessionRevision(selection.sessionId(), 0);
            coordinator.originalAuthentication().bindCatalogSession(proof, id, revision);
            proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                    id, identity.principal(), Optional.of(revision), raw));
            var request = new SqlSessionAdmission.Request(query, selection, Optional.of(proof), raw);
            Runnable current = () -> {
                access.requireLive();
                selected.requireCurrent().run();
                if (!identity.equals(coordinator.originalAuthentication().requireIssuedForegroundProof(
                        proof, request.foregroundBinding()))) {
                    throw new SecurityException("Lance declaration lost original authentication");
                }
            };
            var admission = request.freeze(sessions);
            var ticket = new QueryAcceptanceRequest(identity.principal(), Sha256Digests.sha256Hex(id),
                    admission.scopedRequestFingerprint(), null, false);
            var anchor = acquireQuery(id, Duration.ofSeconds(60));
            var publisher = coordinator.runningQuery().originalPublisher();
            long started = System.nanoTime();
            publisher.accept(id, command, query.withSqlSessionAdmission(admission), ticket,
                    QueryAcceptance.DEFAULT_RETENTION_MS, anchor, current);
            var initial = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            var grants = coordinator.originalAnchors();
            try {
                if (!grants.reserveCoordinatorStatement(anchor, initial.admissionExpiry())) {
                    throw new IllegalStateException("Lance declaration lacks an original statement reservation");
                }
                var end = access.deadline().isBefore(initial.admissionExpiry())
                        ? access.deadline() : initial.admissionExpiry();
                if (anchor.expiresAt().isBefore(end)) end = anchor.expiresAt();
                var workflow = access.workflow();
                workflow.limit(end);
                var tableId = org.pangrova.metastore.client.LanceDeclarationClient.physicalId(
                        id, initial.acceptanceSha256());
                var uri = warehouse.replaceAll("/+$", "") + "/" + tableId + ".lance";
                var declared = format.declare(descriptor.name(), access.tenant(), tableId, uri, definition,
                        profile -> empty.schemaSha256());
                var parentName = new org.pangrova.metastore.client.LanceDeclarationClient.Name(
                        access.tenant(), initial.subject().principal(), access.revision(), descriptor.name(),
                        descriptor.incarnationId(), descriptor.revision(),
                        empty.key().table().schema(), "");
                var parent = runtime().sourcePublicationAuthority().lanceNamespaces().inspect(
                        runtime().sourceActor(end), parentName,
                        org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose.CREATE_TABLE,
                        end, workflow);
                if (!parent.live() && parent.generation() != 0) {
                    throw new IllegalStateException("Dropped Lance schema requires explicit creation");
                }
                var source = new org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity(
                        access.tenant(), descriptor.name(), empty.key().table().schema(),
                        empty.key().table().table(), declared.tableId(), declared.datasetUri(),
                        descriptor.incarnationId(), 1, descriptor.revision(),
                        org.pangrova.coordinator.metadata.OrdinaryPublicationStorage.declarationScope(
                                descriptor, declared.datasetUri()));
                var intent = new org.pangrova.metastore.client.LanceDeclarationClient.Intent(
                        initial.owner(), initial.acceptanceSha256(), access.principal(), access.revision(),
                        parent.generation(), source, ByteString.copyFrom(declared.schemaSha256()),
                        ByteString.copyFrom(declared.payload()));
                current.run();
                catalogs.requireCurrent("tenant", List.of(snapshot));
                CoordinatorMetaSqlSessionAdmission.attestLance(admission, runtime().sourceIssuerAuthority(),
                        intent, end, workflow);
                current.run();
                catalogs.requireCurrent("tenant", List.of(snapshot));
                runtime().sourcePublicationAuthority().lanceDeclarations().create(intent, end, workflow);
                var finished = Instant.now();
                var audit = new MetaQueryAudit(command, 0, null, null, null, null,
                        Duration.ofNanos(System.nanoTime() - started).toMillis(), finished, null);
                publisher.terminal(initial, anchor, TerminalState.FINISHED, UUID.randomUUID(),
                        finished.toEpochMilli(), new QueryTerminalOutcome(ResultDisposition.NONE, null, null),
                        audit, new QueryJournalAuthorityClient.ReservationAttempt());
                grants.recordCoordinatorExit(anchor);
                if (!grants.releaseLocallyDrainedQuery(anchor)) {
                    throw new IllegalStateException("Original Lance declaration still owns execution resources");
                }
                return declared;
            } catch (Throwable failure) {
                try {
                    var finished = Instant.now();
                    var audit = new MetaQueryAudit(command, 0, null, null, null, null,
                            Duration.ofNanos(System.nanoTime() - started).toMillis(), finished, null);
                    publisher.terminal(initial, anchor, TerminalState.FAILED, UUID.randomUUID(),
                            finished.toEpochMilli(), new QueryTerminalOutcome(ResultDisposition.NONE,
                                    new org.pangrova.query.api.error.QueryFailure(
                                            "LANCE_CREATE_FAILED", failure.getClass().getSimpleName(),
                                            String.valueOf(failure.getMessage())), null), audit,
                            new QueryJournalAuthorityClient.ReservationAttempt());
                    grants.recordCoordinatorExit(anchor);
                    if (!grants.releaseLocallyDrainedQuery(anchor)) {
                        throw new IllegalStateException("Failed Lance declaration still owns execution resources");
                    }
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
                if (failure instanceof RuntimeException runtime) throw runtime;
                if (failure instanceof Error error) throw error;
                throw new IllegalStateException("Lance declaration failed", failure);
            }
        } finally {
            sessions.close(session.owner(), session.selection().sessionId());
        }
    }

    /** Accept the original Native ordinary command through the real Meta issuer/journal owner. */
    public void issue(ExecutionAnchor owner, TaskRequest task,
            org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original original) {
        org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued.require(original);
        accepted.put(task.getAttempt().getTaskId(), accept(owner, task));
    }

    /** Confirm the task remains joined to its original accepted Meta query and live execution owner. */
    public void joined(TaskRequest task) {
        var initial = accepted.get(task.getAttempt().getTaskId());
        if (initial == null || !initial.owner().anchor().executionId().equals(task.getAttempt().getQueryOrJobId())
                || !anchors().current(task.getAttempt().getQueryOrJobId()).isPresent()) {
            throw new IllegalStateException("Task lacks its original accepted Meta execution");
        }
    }

    /** Record the original ordinary write redo in the durable Meta query journal. */
    public org.pangrova.persistence.query.api.enums.WriteCommitState recordOrdinaryIntent(
            org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
        var initial = acceptedEvent(entry.queryId());
        var event = new org.pangrova.metastore.client.QueryJournalIntentCodec.WriteFields(
                initial.owner(), UUID.randomUUID(), initial.acceptanceSha256(), entry.commitFingerprint(),
                Optional.empty());
        coordinator.runningQuery().originalPublisher().publishWrite(event, MetaWriteFrame.redo(event, entry));
        return org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING;
    }

    /** Whether the original Meta write journal already holds a confirmed publication for this intent. */
    public boolean ordinaryPublicationStarted(org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
        var initial = acceptedEvent(entry.queryId());
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        try {
            return coordinator.runningQuery().originalPublisher().resolveWrite(
                    new SourceIssuerIntentCodec.Owner(initial.subject().tenant(), initial.subject().principal()),
                    initial.owner(), initial.acceptanceSha256(), deadline, workflow).isPresent();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot observe original Meta write publication", failure);
        }
    }

    private MetaQueryJournalPublisher.InitialQueryEvent acceptedEvent(String execution) {
        return accepted.values().stream()
                .filter(value -> value.owner().anchor().executionId().equals(execution))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Task has no original accepted Meta execution"));
    }

    /** Retain the exact original provider acknowledgement through Meta's ordinary slot authority. */
    public org.pangrova.common.file.ExactObjectRevision retain(
            org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement proof) {
        return new MetaLanceOrdinarySlots(runtime(), host().originalCatalogs()).retain(proof);
    }

    /** Freeze the real native request on the authenticated sessionless route before any task is issued. */
    MetaQueryJournalPublisher.InitialQueryEvent accept(ExecutionAnchor owner, TaskRequest task) {
        var attempt = task.getAttempt();
        var actor = attempt.getExecutionOwner();
        var security = task.getSecurity();
        var write = task.getExecutionOptions().getWrite();
        if (!owner.executionId().equals(attempt.getQueryOrJobId()) || !owner.ownerId().equals(actor.getOwnerId())
                || !owner.ownerIncarnation().equals(actor.getOwnerIncarnation())
                || owner.fencingToken() != actor.getFencingToken() || owner.fencingToken() != attempt.getFencingToken()
                || !"tenant".equals(security.getTenantId()) || !"alice".equals(security.getPrincipal())
                || task.getTaskKind() != TaskKind.TASK_KIND_WRITE || !"INSERT".equals(write.getWriteMode())
                || !"lake.db.docs".equals(write.getTargetTable()) || write.getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || !write.getOutputBinding().getLance().hasOrdinaryFile() || task.getSubstraitPlan().isEmpty()
                || !ProtocolChecksums.sha256(task.getSubstraitPlan()).equals(task.getSubstraitPlanChecksum())) {
            throw new SecurityException("Native command differs from its original ordinary Lance execution");
        }
        var inventory = LanceOrdinaryFilePlan.inventory(task);
        var deployment = new SourceCatalogDeployment(inventory.catalogName(), inventory.catalogIncarnation(),
                inventory.catalogRevision());
        var descriptor = coordinator.originalCatalogs().requireLancePublication(deployment, security.getTenantId());
        var expected = CatalogDeploymentFingerprint.checksum(descriptor.sourceDeclaration());
        if (attempt.getControlEpoch() != controlEpoch()
                || !expected.equals(write.getOutputBinding().getLance().getCatalog().getConfigurationFingerprint())) {
            throw new SecurityException("Native command references a different control epoch or catalog");
        }
        var allowed = access(descriptor);
        var subject = new SourceIssuerIntentCodec.Owner(allowed.tenant(), allowed.principal());
        var worker = attempt.getWorkerExecutionIdentity();
        Runnable current = () -> {
            allowed.requireLive();
            requireCurrent(owner, worker.getAdmissionDomainId(), worker.getIncarnationId());
        };
        current.run();
        String raw = Sha256Digests.sha256Hex(task.toByteArray());
        var request = new QueryAcceptanceRequest(subject.principal(),
                Sha256Digests.sha256Hex("ordinary-lance/insert/v1/" + owner.executionId()),
                SourceIssuerIntentCodec.scopedRequestCommitment(subject, new SourceIssuerIntentCodec.Ordinary(), raw));
        var publisher = coordinator.runningQuery().originalPublisher();
        if (publisher.retainedOrdinary(subject, request).isPresent()) {
            throw new IllegalStateException("This native command already owns an acceptance");
        }
        var initial = publisher.publishOrdinary(subject, raw, request, owner, QueryAcceptance.DEFAULT_RETENTION_MS,
                current);
        if (!coordinator.originalAnchors().reserveCoordinatorStatement(owner, initial.admissionExpiry())) {
            throw new IllegalStateException("Native command lost its original execution");
        }
        return initial;
    }

    public Optional<QueryState> history(String execution) {
        return coordinator.runningQuery().originalPublisher().history(execution, "alice", "tenant");
    }

    private void requireCurrent(ExecutionAnchor owner, String domain, String process) {
        var live = anchors().current(owner.executionId()).orElseThrow();
        if (!ownerId().equals(live.ownerId()) || !incarnation().equals(live.ownerIncarnation())
                || live.fencingToken() != owner.fencingToken()) {
            throw new SecurityException("Native query owner is no longer current");
        }
        var workers = fleet.workers.values().stream().filter(entry ->
                domain.equals(entry.identity().admissionDomainId()) && process.equals(entry.identity().incarnationId()))
                .toList();
        if (workers.size() != 1 || workers.get(0).fenced().get()) {
            throw new SecurityException("Original command lacks a unique enrolled Worker");
        }
        var worker = workers.get(0);
        worker.membership().requireLive();
        var id = worker.identity();
        if (!id.equals(registry().getWorker(id.workerId()).orElseThrow().registrationIdentity())) {
            throw new SecurityException("Execution references a displaced Worker");
        }
    }

    public MetaOrdinaryFixture successor(ExecutionAnchor previous) throws Exception {
        var reply = runtime().executionOwner(8).read(previous.executionId(), MetaCallDeadline.absoluteAfter(CALL));
        var cut = reply.getObservation();
        if (!cut.hasOwner() || cut.getOwner().getRetired() || !ownerId().equals(previous.ownerId())
                || !incarnation().equals(previous.ownerIncarnation())
                || cut.getOwner().getAnchor().getFencingToken() != previous.fencingToken()
                || anchors().current(previous.executionId()).isPresent()) {
            throw new IllegalStateException("Expected the original yielded, unretired execution");
        }
        return new MetaOrdinaryFixture(fleet, false);
    }

    public void enroll(WorkerRegistrationIdentity identity) {
        register(identity, Optional.empty(), Optional.empty());
    }

    public void replaceWorker(WorkerRegistrationIdentity previous) {
        var prior = fleet.workers.get(previous.workerId());
        if (prior == null || !prior.identity().equals(previous)) {
            throw new IllegalArgumentException("Replacement must identify the original enrolled process");
        }
        var fence = prior.membership().currentReadyLease().getFence();
        prior.close();
        fleet.workers.remove(previous.workerId());
        register(new WorkerRegistrationIdentity(previous.workerId(), previous.admissionDomainId(),
                UUID.randomUUID().toString()), Optional.of(fence), Optional.empty());
    }

    MetaCoordinatorFixture.PreparedWorker prepareWorker(String workerId) throws IOException, InterruptedException {
        if (fleet.workers.containsKey(workerId) || registry().getWorker(workerId).isPresent()) {
            throw new SecurityException("Worker already owns a registration");
        }
        return fleet.authority.prepareWorker(workerId);
    }

    org.pangrova.config.MetaDeploymentSettings.WorkerIdentity confirmWorker(MetaCoordinatorFixture.PreparedWorker prepared,
            Path publishedWorkerLedger) throws IOException, InterruptedException {
        return fleet.authority.finishWorker(prepared, publishedWorkerLedger);
    }

    /** Same fleet, same real Worker identity, new Coordinator with the preconfigured private listener. */
    MetaOrdinaryFixture replaceForNativeTransport(CoordinatorBootstrapConfig.TransportConfig selected) throws Exception {
        return replaceForNativeTransport(selected, ignored -> {});
    }

    MetaOrdinaryFixture replaceForNativeTransport(CoordinatorBootstrapConfig.TransportConfig selected,
            java.util.function.Consumer<CoordinatorBootstrap> preStart) throws Exception {
        if (selected.fileCustodyPeerRoster().isEmpty()) throw new IllegalArgumentException("Missing real custody roster");
        int originalPort = httpPort();
        if (originalPort <= 0) throw new IllegalStateException("Original Coordinator has no live HTTP port");
        if (coordinator.isStarted()) coordinator.shutdown();
        var replacement = new MetaOrdinaryFixture(fleet, false, selected, originalPort, preStart);
        if (replacement.httpPort() != originalPort) {
            replacement.close();
            throw new IllegalStateException("Replacement did not bind the original Worker callback URL");
        }
        return replacement;
    }

    /** The actual Worker process owns registration and renewal; this fixture only issues its signed identity. */
    org.pangrova.config.MetaDeploymentSettings.WorkerIdentity enrollUnregisteredWorker(WorkerProcessIdentity process)
            throws IOException, InterruptedException {
        if (fleet.workers.containsKey(process.getWorkerId()) || registry().getWorker(process.getWorkerId()).isPresent()) {
            throw new IllegalStateException("Worker identity must not already own a registration");
        }
        return fleet.authority.enroll(process);
    }

    /** Enroll an already running SDK endpoint under its exact advertised process identity. */
    void enrollEndpoint(org.pangrova.coordinator.worker.WorkerInfo endpoint) {
        var process = Objects.requireNonNull(endpoint.workerExecutionIdentity(), "Worker process");
        if (endpoint.host().endsWith(".invalid") || endpoint.httpPort() <= 0 || endpoint.transportPort() <= 0) {
            throw new IllegalArgumentException("Native endpoint must be a real running Worker");
        }
        register(new WorkerRegistrationIdentity(endpoint.workerId(), process.admissionDomainId(),
                process.incarnationId()), Optional.empty(), Optional.of(endpoint));
    }

    /** Short-lived existing fixture issuer credential for the real Alice SQL login. Never log it. */
    String aliceBearer() throws Exception {
        coordinator.runningQuery();
        return fleet.issuer.token("pangrova", true, "alice");
    }

    String nativeControlSecret() {
        return SignedOidcCoordinatorTestBase.oauth(fleet.issuer.uri(), "pangrova", fleet.peerKey).internalAuthSecret();
    }

    private void register(WorkerRegistrationIdentity identity, Optional<WorkerProcessFence> predecessor,
            Optional<org.pangrova.coordinator.worker.WorkerInfo> endpoint) {
        if (fleet.workers.containsKey(identity.workerId())) {
            throw new IllegalArgumentException("A new registration needs its exact predecessor");
        }
        var process = WorkerProcessIdentity.newBuilder().setWorkerId(identity.workerId())
                .setAdmissionDomainId(identity.admissionDomainId()).setIncarnationId(identity.incarnationId()).build();
        try {
            var selected = fleet.authority.enroll(process);
            var deployment = new MetaClientDeployment(selected.deployment());
            try {
                var client = deployment.client();
                client.requireLocalLeafSha256(selected.leafSha256());
                var route = deployment.rootScope().resolve(REGISTRY, MetaCallDeadline.absoluteAfter(CALL));
                // Only the mTLS membership and custody identity are under test here. The caller owns
                // the physical execution transport. Never route fixture work to an unrelated local service.
                var registration = WorkerRegistration.newBuilder().setIdentity(process)
                        .setHost(process.getIncarnationId() + ".worker.invalid")
                        .setHttpPort(8090).setTransportPort(8091).setResultPort(0)
                        .setCopyTlsPort(0).setProtocolVersion(CanonicalProtocolIdentity.PROTOCOL_MAJOR)
                        .setCdcIngestSupported(false).setShuffle(WorkerShuffleDeployment.newBuilder()
                                .setMode(WorkerShuffleDeployment.Mode.NATIVE))
                        .setCapabilityInventory(TestWorkerInfoBuilder.canonicalInventory().toByteString()).build();
                if (endpoint.isPresent()) {
                    var actual = endpoint.orElseThrow();
                    var shuffle = actual.shuffleDeployment();
                    var deploymentConfig = WorkerShuffleDeployment.newBuilder()
                            .setMode(WorkerShuffleDeployment.Mode.valueOf(shuffle.mode()));
                    if (shuffle.provider() != null) deploymentConfig.setProvider(shuffle.provider());
                    registration = registration.toBuilder().setHost(actual.host()).setHttpPort(actual.httpPort())
                            .setTransportPort(actual.transportPort()).setResultPort(actual.resultServerPort())
                            .setCopyTlsPort(actual.copyTaskTlsPort()).setProtocolVersion(actual.protocolVersion())
                            .setCdcIngestSupported(actual.cdcIngestSupported()).setShuffle(deploymentConfig)
                            .setCapabilityInventory(actual.capabilityInventory().toByteString()).build();
                }
                var session = client.workerMembership(MetaWireCodec.decodeRoute(route.wire()), registration, LEASE);
                var membership = new WorkerHardMembership(session, LEASE, CALL, Duration.ofSeconds(8), fleet.renewal);
                var worker = new Worker(identity, deployment, membership, new AtomicBoolean());
                fleet.workers.put(identity.workerId(), worker);
                var ready = membership.registerReady(predecessor);
                if (!process.equals(ready.getFence().getIdentity())) {
                    throw new IllegalStateException("Actual lease belongs to another Worker process");
                }
                membership.startRenewal(() -> worker.fenced().set(true));
            } finally {
                if (!fleet.workers.containsKey(identity.workerId())) deployment.close();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Worker enrollment could not be confirmed", failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during Worker enrollment", failure);
        }
        await().atMost(Duration.ofSeconds(15)).until(() -> {
            if (fleet.workers.get(identity.workerId()).fenced().get()) {
                throw new IllegalStateException("Worker lost its registered lease");
            }
            return registry().getWorker(identity.workerId()).filter(
                    worker -> worker.registrationIdentity().equals(identity)).isPresent();
        });
    }

    @Override
    public void close() throws Exception {
        if (owner) fleet.close();
        else if (coordinator.isStarted()) coordinator.shutdown();
    }

    private record Worker(WorkerRegistrationIdentity identity, MetaClientDeployment deployment,
            WorkerHardMembership membership, AtomicBoolean fenced) implements AutoCloseable {
        @Override
        public void close() {
            try (deployment; membership) {
                membership.beginDrain();
                membership.unregisterAfterDrain();
            }
        }
    }

    private static final class Fleet implements AutoCloseable {
        private final String peerKey = UUID.randomUUID().toString();
        private final String secret = UUID.randomUUID().toString();
        private final String key = "ordinary-test";
        private final String bucket = "ordinary-" + UUID.randomUUID();
        private final Map<String, Worker> workers = new HashMap<>();
        private final ScheduledExecutorService renewal =
                ManagedExecutorFactory.newSingleThreadScheduledExecutor("ordinary-worker-renew");
        private final GenericContainer<?> objects = MinioContainer.create()
                .withEnv("MINIO_ROOT_USER", key).withEnv("MINIO_ROOT_PASSWORD", secret)
                .withCommand("server", "/data");
        private SignedOidcIssuer issuer;
        private MetaCoordinatorFixture authority;

        private ObjectLocation route(String purpose) {
            return ObjectLocation.forRoot(purpose, StorageType.S3, "s3://" + bucket + "/private/" + purpose,
                    "http://" + objects.getHost() + ":" + objects.getMappedPort(9000), "us-east-1",
                    Map.of("access-key-id", key, "secret-access-key", secret), Map.of("path-style-access", "true"));
        }

        void start(Path directory) throws Exception {
            objects.start();
            var journal = route("query-journal");
            try (var client = S3Client.builder().endpointOverride(URI.create(journal.profile().endpoint()))
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(key, secret)))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build()) {
                client.createBucket(request -> request.bucket(bucket));
                client.putBucketVersioning(request -> request.bucket(bucket).versioningConfiguration(
                        config -> config.status(BucketVersioningStatus.ENABLED)));
                if (client.getBucketVersioning(request -> request.bucket(bucket)).status()
                        != BucketVersioningStatus.ENABLED) {
                    throw new IllegalStateException("Original writes require exact version retention");
                }
            }
            issuer = new SignedOidcIssuer();
            authority = new MetaCoordinatorFixture(directory,
                    new MetaCoordinatorFixture.Storage(route("source-frame"), route("catalog-config"), journal));
        }

        @Override
        public void close() throws Exception {
            try (objects; var signer = issuer; var group = authority) {
                RuntimeException failure = null;
                for (var worker : workers.values()) {
                    try {
                        worker.close();
                    } catch (RuntimeException refusal) {
                        if (failure == null) failure = refusal;
                        else failure.addSuppressed(refusal);
                    }
                }
                if (failure != null) throw failure;
            } finally {
                renewal.shutdownNow();
                if (!renewal.awaitTermination(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Worker lease executor failed to stop");
                }
            }
        }
    }
}
