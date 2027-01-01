package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.server.coordinator.bootstrap.catalog.CoordinatorCatalogSynchronizer;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService.LeaderRegistration;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient;
import org.pangrova.metastore.client.CoordinatorMembershipClient.ReadyEndpoint;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QualityResultAuthorityClient;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient;
import org.pangrova.metastore.client.RegistryDiscovery;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.metastore.client.TaskWindowRecovery;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The selected Coordinator's sole Meta runtime: hard membership, bounded lease
 * renewal and authoritative Worker topology discovery. Each enrollment role
 * resolves its own initial route on its dedicated mTLS channel.
 * No legacy PostgreSQL registration or Worker registry write is used here.
 */
public final class CoordinatorMetaRuntime implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorMetaRuntime.class);
    private static final ByteString COORDINATOR_REGISTRY_SCOPE =
            ByteString.copyFromUtf8("system/coordinator-registry/v1");
    private static final ByteString WORKER_REGISTRY_SCOPE =
            ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final ByteString SOURCE_SCOPE =
            ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final ByteString EXECUTION_SCOPE =
            ByteString.copyFromUtf8("system/execution-owner/v1");
    static final int MAX_EXECUTION_ANCHORS = 4096;
    private static final String READY_REQUIRED = "Coordinator Meta hard lease is not Ready";
    private static final int MAX_PORT = 65_535;
    private static final int WORKER_PAGE_MEMBERS = 128;
    private static final int WORKER_PAGE_BYTES = 1_048_576;
    private static final int WORKER_MAX_ROSTER = 1024;
    private static final long WORKER_MAX_STATIC_BYTES = 16L * 1024 * 1024;
    private static final Duration WORKER_MAX_VIEW_LIFETIME = Duration.ofSeconds(30);
    private static final CoordinatorCatalogBaselineClient.Limits BASELINE_LIMITS =
            new CoordinatorCatalogBaselineClient.Limits(128, 1_048_576, 1024, 16L * 1024 * 1024);
    private static final long DEFAULT_LEASE_SECONDS = 30;
    private static final long DEFAULT_BASELINE_BUDGET_SECONDS = 20;

    private final String coordinatorId;
    private final String incarnation;
    private final String host;
    private final WorkerShuffleDeployment shuffleDeployment;
    private final Tuning tuning;
    private final MetaDeploymentSettings deploymentSettings;
    private final MetaClientDeployment deployment;
    private final MetaClient client;
    private final MetaClient issuerClient;
    private final MetaClient providerClient;
    private final MetaClient catalogConfigClient;
    private final MetaClient taskWindowClient;
    private final MetaClient semanticDefinitionClient;
    private final MetaClient qualityResultClient;
    private final SelectedMetaScope rootRoute;
    private final SelectedMetaScope coordinatorRegistryRoute;
    private final SelectedMetaScope sourceRoute;
    private final SelectedMetaScope executionRoute;
    private volatile RegistryDiscovery discovery;
    private final MetaWorkerRegistry workerRegistry;
    private final MetaCdcIssuance cdcIssuance = new MetaCdcIssuance();
    private final Object workerRefreshMonitor = new Object();
    private final Object renewalMonitor = new Object();
    private final ScheduledExecutorService scheduler;
    // One-shot startup publishes the session before Register so cleanup can resolve a lost receipt.
    // Local lease checks must not wait on startup or drain RPCs. Only started permits Ready admission.
    private volatile CoordinatorMembershipSession session;
    private QueryOwnerEndpoint registeredQueryOwner;
    private volatile WorkerManager workerManager;
    private volatile MetaLancePublication lancePublication;
    private volatile MetaRealtimeCreation realtimeCreation;
    private ScheduledFuture<?> renewalTask;
    private ScheduledFuture<?> workerTask;
    private ScheduledFuture<?> catalogTask;
    private CoordinatorCatalogSynchronizer catalogs;
    private volatile boolean stopping;
    private CoordinatorCatalogSynchronizer.Installer catalogBaselineInstaller;
    private boolean startAttempted;
    private volatile boolean started;
    private boolean registered;
    private volatile boolean drainCommitted;
    private volatile boolean retired;
    private volatile boolean closed;

    /** Production Meta runtime with dedicated AuthenticationIssuer and QueryJournalProvider channels. */
    public CoordinatorMetaRuntime(MetaDeploymentSettings.CoordinatorIdentity selected, String coordinatorId,
            String incarnation, String host, WorkerShuffleDeployment shuffleDeployment,
            MetaSqlSessionSettings sqlSessionSettings) {
        this(selected, coordinatorId, incarnation, host, shuffleDeployment, Tuning.defaults(), sqlSessionSettings);
    }

    CoordinatorMetaRuntime(MetaDeploymentSettings.CoordinatorIdentity selected, String coordinatorId,
            String incarnation, String host, WorkerShuffleDeployment shuffleDeployment, Tuning tuning,
            MetaSqlSessionSettings sqlSessionSettings) {
        var settings = Objects.requireNonNull(selected, "selected").deployment();
        Objects.requireNonNull(sqlSessionSettings, "sqlSessionSettings");
        this.coordinatorId = requiredText(coordinatorId, "coordinatorId");
        this.incarnation = requiredText(incarnation, "incarnation");
        this.host = requiredText(host, "host");
        this.shuffleDeployment = Objects.requireNonNull(shuffleDeployment, "shuffleDeployment");
        this.tuning = Objects.requireNonNull(tuning, "tuning");
        this.deploymentSettings = settings;
        MetaClientDeployment opened = new MetaClientDeployment(settings);
        MetaClient openedIssuer = null;
        MetaClient openedProvider = null;
        MetaClient openedCatalog = null;
        MetaClient openedDefinitions = null;
        MetaClient openedResults = null;
        MetaClient openedTaskWindow = null;
        ScheduledExecutorService createdScheduler = null;
        try {
            opened.client().requireLocalLeafSha256(selected.leafSha256());
            SelectedMetaScope selectedRoot = opened.rootScope();
            this.rootRoute = selectedRoot;
            openedIssuer = dedicated(settings, sqlSessionSettings.authenticationIssuerCertificateChain(),
                    sqlSessionSettings.authenticationIssuerPrivateKey());
            openedProvider = dedicated(settings, sqlSessionSettings.queryJournalProviderCertificateChain(),
                    sqlSessionSettings.queryJournalProviderPrivateKey());
            openedTaskWindow = dedicated(settings, sqlSessionSettings.taskWindowCertificateChain(),
                    sqlSessionSettings.taskWindowPrivateKey());
            openedTaskWindow.requireLocalLeafSha256(MetaDeploymentSettings.leafSha256(
                    sqlSessionSettings.taskWindowCertificateChain(),
                    org.pangrova.config.constants.MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN));
            this.issuerClient = openedIssuer;
            this.providerClient = openedProvider;
            this.taskWindowClient = openedTaskWindow;
            this.coordinatorRegistryRoute = selectedRoot.resolve(
                    COORDINATOR_REGISTRY_SCOPE, MetaCallDeadline.absoluteAfter(tuning.callBudget()));
            this.sourceRoute = selectedRoot.on(openedIssuer).resolve(SOURCE_SCOPE,
                    MetaCallDeadline.absoluteAfter(tuning.callBudget()));
            this.executionRoute = selectedRoot.on(openedProvider).resolve(EXECUTION_SCOPE,
                    MetaCallDeadline.absoluteAfter(tuning.callBudget()));
            openedCatalog = selected.catalogConfigProvider().map(this::openProvider).orElse(null);
            this.catalogConfigClient = openedCatalog;
            openedDefinitions = selected.semanticDefinitionProvider().map(this::openProvider).orElse(null);
            openedResults = selected.qualityResultProvider().map(this::openProvider).orElse(null);
            this.semanticDefinitionClient = openedDefinitions;
            this.qualityResultClient = openedResults;
            this.deployment = opened;
            this.client = opened.client();
            this.workerRegistry = new MetaWorkerRegistry(shuffleDeployment, () -> {
                requireLive();
                return currentProcessFence();
            }, tuning.callBudget());
            createdScheduler = ManagedExecutorFactory.newScheduledThreadPool("coordinator-meta", 3);
            this.scheduler = createdScheduler;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure,
                    ResourceCloser.present(createdScheduler, ScheduledExecutorService::shutdownNow),
                    ResourceCloser.present(openedDefinitions, MetaClient::close),
                    ResourceCloser.present(openedResults, MetaClient::close),
                    ResourceCloser.present(openedTaskWindow, MetaClient::close),
                    ResourceCloser.present(openedCatalog, MetaClient::close),
                    ResourceCloser.present(openedProvider, MetaClient::close),
                    ResourceCloser.present(openedIssuer, MetaClient::close),
                    opened::close);
            throw failure;
        }
    }

    private MetaClient openProvider(MetaDeploymentSettings.SourceProviderIdentity role) {
        issuerClient.requireLocalLeafSha256(role.issuerLeafSha256());
        providerClient.requireLocalLeafSha256(role.journalLeafSha256());
        var selected = dedicated(deploymentSettings, role.certificateChain(), role.privateKey());
        try {
            selected.requireLocalLeafSha256(role.leafSha256());
            var deadline = MetaCallDeadline.absoluteAfter(tuning.callBudget());
            var workflow = MetaCallDeadline.start(deadline, tuning.callBudget());
            if (!sourceRoute.wire().equals(rootRoute.on(selected).resolve(SOURCE_SCOPE, deadline).wire())) {
                throw new IllegalStateException("Dedicated provider resolved a different source route");
            }
            String certificate;
            if (role.semanticDefinition() || role.qualityResult()) {
                var route = sourceRoute.on(selected);
                var api = role.qualityResult() ? route.qualityResultAuthority() : route.semanticDefinitionAuthority();
                var proof = api.currentProviderActor(deadline, workflow);
                certificate = api.requireProviderActor(proof, workflow).certificate();
            } else {
                var api = sourceRoute.on(selected).sourceCatalogAuthority();
                var proof = api.currentProviderActor(deadline, workflow);
                certificate = api.requireProviderActor(proof, workflow).certificate();
            }
            if (!role.leafSha256().equals(certificate)) {
                throw new IllegalStateException("Provider enrollment differs from the selected leaf");
            }
            return selected;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, selected::close);
            throw failure;
        }
    }

    private static MetaClient dedicated(MetaDeploymentSettings settings, java.nio.file.Path certificateChain,
            java.nio.file.Path privateKey) {
        return new MetaClient(new MetaClientConfig(settings.host(), settings.port(), settings.tlsServerName(),
                settings.clusterIncarnation(), settings.groupId(), settings.rootCa(),
                certificateChain, privateKey, settings.peerCertificateSha256()));
    }

    /** Registers the exact process, reads the complete fixed catalog baseline proof, then marks Ready. */
    public synchronized void start(int httpPort) {
        if (closed || stopping) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        if (startAttempted) {
            throw new IllegalStateException("Coordinator Meta runtime startup is one-shot");
        }
        if (httpPort <= 0 || httpPort > MAX_PORT) {
            throw new IllegalArgumentException("Coordinator Meta membership requires an actual HTTP port");
        }
        startAttempted = true;
        CoordinatorRegistration registration = CoordinatorRegistration.newBuilder()
                .setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId(coordinatorId).setIncarnation(incarnation))
                .setHost(host).setHttpPort(httpPort).build();
        var endpoint = new QueryOwnerEndpoint(registration.getIdentity().getCoordinatorId(),
                registration.getIdentity().getIncarnation(), registration.getHost(), registration.getHttpPort());
        session = coordinatorRegistryRoute.coordinatorMembership(registration, tuning.lease());
        CoordinatorMembershipReceipt registeredReceipt = session.register(
                MetaCallDeadline.absoluteAfter(tuning.callBudget()));
        if (registeredReceipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED) {
            throw new IllegalStateException("Coordinator Meta registration not committed");
        }
        registeredQueryOwner = endpoint;
        registered = true;
        // Only Renew extends the registered lease. Start its independent owner
        // before catalog materialization and the initial Worker list can block.
        try {
            startRenewal(session);
            installInitialViews();
            int workers = workerRegistry.activeWorkerInfos().size();
            synchronized (renewalMonitor) {
                // Join a concurrent renewal. A missing original receipt must
                // never admit this process, even after a confirmed MarkReady.
                if (session.hasUnresolvedOperation() || !session.readyLeaseLive()) {
                    throw new IllegalStateException("Coordinator startup lacks a confirmed live Ready lease");
                }
                workerTask = scheduler.scheduleWithFixedDelay(this::refreshWorkers,
                        tuning.workerRefresh().toMillis(), tuning.workerRefresh().toMillis(), TimeUnit.MILLISECONDS);
                catalogTask = scheduler.scheduleWithFixedDelay(catalogs,
                        tuning.workerRefresh().toMillis(), tuning.workerRefresh().toMillis(), TimeUnit.MILLISECONDS);
                started = true;
            }
            LOG.info("event=coordinator_meta_membership_ready coordinatorId={} incarnation={} workers={}",
                    coordinatorId, incarnation, workers);
        } finally {
            if (!started) {
                if (workerTask != null) workerTask.cancel(false);
                // Shutdown owns rollback and resolution of any original in doubt.
                stopRenewal();
            }
        }
    }

    private void installInitialViews() {
        catalogs = new CoordinatorCatalogSynchronizer(session, catalogBaselineInstaller,
                tuning.baselineLimits(), tuning.baselineBudget(), tuning.callBudget());
        catalogs.installBaseline();
        SelectedMetaScope selectedWorkerRoute = rootRoute.resolve(WORKER_REGISTRY_SCOPE,
                MetaCallDeadline.absoluteAfter(tuning.callBudget()));
        RegistryDiscovery installedDiscovery = selectedWorkerRoute.registryDiscovery(WORKER_PAGE_MEMBERS,
                WORKER_PAGE_BYTES, WORKER_MAX_ROSTER, WORKER_MAX_STATIC_BYTES, WORKER_MAX_VIEW_LIFETIME);
        discovery = installedDiscovery;
        workerRegistry.install(installedDiscovery);
        workerRegistry.refresh(MetaCallDeadline.absoluteAfter(tuning.workerListDeadline()));
        synchronizeWorkers();
    }

    /** Installs the sole local projection used before MarkReady; must be configured before start. */
    synchronized void configureCatalogBaselineInstaller(CoordinatorCatalogSynchronizer.Installer installer) {
        if (startAttempted || catalogBaselineInstaller != null) {
            throw new IllegalStateException("Coordinator Meta catalog baseline installer is already configured");
        }
        catalogBaselineInstaller = Objects.requireNonNull(installer, "installer");
    }

    MetaCdcIssuance cdcIssuance() {
        return cdcIssuance;
    }

    /** The selected read-only Worker discovery projection. */
    MetaWorkerRegistry workerRegistry() {
        return workerRegistry;
    }

    /** Exact resolved source-authority route on the selected channel. */
    ReadRoute sourceRoute() {
        return sourceRoute.wire();
    }

    /** Exact Meta execution-route authority epoch stamped into issued task attempts. */
    long executionAuthorityEpoch() {
        return executionRoute.authorityEpoch();
    }

    /** Exact selected root route used by the sole Meta channel. */
    ReadRoute rootRoute() {
        return rootRoute.wire();
    }

    /** Current acknowledged own Coordinator process fence; not authorization by itself. */
    synchronized CoordinatorProcessFence currentProcessFence() {
        if (session == null || closed || retired) {
            throw new IllegalStateException("Coordinator Meta membership is not initialized");
        }
        return session.expectedPrivatePeerFence();
    }

    /** HTTP coordinates from the one committed registration, available only under its current Ready lease. */
    QueryOwnerEndpoint readyQueryOwner(MetaCallDeadline workflow) {
        requireConfirmedReady(workflow);
        return registeredQueryOwner;
    }

    ReadyEndpoint readReadyEndpoint(CoordinatorProcessFence requester, ExecutionProcess target,
            Instant deadline, MetaCallDeadline workflow) {
        requireConfirmedReady(workflow);
        if (!requester.equals(currentProcessFence())) throw new IllegalStateException("Requester replaced");
        return coordinatorRegistryRoute.coordinatorMembershipClient(requester.getIdentity())
                .readEndpoint(requester, target, deadline, workflow);
    }

    /** The control lease selects the exact peer. Meta supplies only its live HTTP registration. */
    Optional<LeaderRegistration> readLeaderEndpoint(ExecutionProcess target) {
        try {
            var deadline = MetaCallDeadline.absoluteAfter(tuning.callBudget());
            var workflow = MetaCallDeadline.start(deadline, tuning.callBudget());
            var requester = currentProcessFence();
            var peer = readReadyEndpoint(requester, target, deadline, workflow);
            return Optional.of(epoch -> {
                try {
                    requireConfirmedReady(workflow);
                    if (!requester.equals(currentProcessFence())) return Optional.empty();
                    workflow.requireLive();
                    var owner = peer.owner();
                    var peerHost = owner.origin("http").getHost();
                    return Optional.of(new CoordinatorSnapshot(owner.coordinatorId(), peerHost, owner.port(),
                            CoordinatorRole.LEADER.name(), epoch, peer.lastHeartbeatMs(), peer.registeredAtMs(),
                            peer.lastProcessedInvalidationId(), owner.incarnation()));
                } catch (io.grpc.StatusRuntimeException | IllegalStateException unavailable) {
                    LOG.warn("event=coordinator_leader_observation_expired error={}", unavailable.getClass().getName());
                    return Optional.empty();
                }
            });
        } catch (io.grpc.StatusRuntimeException | IllegalStateException unavailable) {
            LOG.warn("event=coordinator_leader_endpoint_unavailable error={}", unavailable.getClass().getName());
            return Optional.empty();
        }
    }

    /** Fresh current Coordinator enrollment on the selected channel, never a cached identity. */
    CurrentCoordinatorEnrollment readCoordinatorEnrollment(Instant deadline) {
        var selectedClient = this.client;
        if (selectedClient == null || closed || retired) {
            throw new IllegalStateException("Coordinator Meta membership is closed or not initialized");
        }
        var expected = currentProcessFence();
        var response = coordinatorRegistryRoute.coordinatorMembershipClient(expected.getIdentity())
                .readEnrollment(Objects.requireNonNull(deadline, "deadline"));
        if (!response.hasEnrollment() || !expected.equals(response.getEnrollment().getMemberFence())
                || !expected.equals(currentProcessFence())) {
            throw new IllegalStateException("Current Coordinator Meta enrollment is unavailable or replaced");
        }
        return response.getEnrollment();
    }

    /** Re-read the live grant on the execution route before signing a remote read. */
    ExecutionAnchor currentReadOwner(String executionId, Instant deadline, MetaCallDeadline workflow) {
        requireConfirmedReady(workflow);
        var live = executionRoute.on(client).readCurrentExecutionAnchor(executionId, deadline,
                java.util.OptionalLong.empty()).orElseThrow(
                        () -> new IllegalStateException("Read execution no longer has a live owner"));
        requireConfirmedReady(workflow);
        return live;
    }

    org.pangrova.metastore.client.ShuffleProofClient shuffleProof(ExecutionAnchor owner) {
        var budget = Duration.ofSeconds(10);
        var deadline = MetaCallDeadline.absoluteAfter(budget);
        var workflow = MetaCallDeadline.start(deadline, budget);
        requireConfirmedReady(workflow);
        var enrollment = readCoordinatorEnrollment(deadline);
        var identity = enrollment.getMemberFence().getIdentity();
        if (!owner.ownerId().equals(identity.getCoordinatorId())
                || !owner.ownerIncarnation().equals(identity.getIncarnation())) {
            throw new SecurityException("Shuffle checkpoints require the current Coordinator process");
        }
        var selected = client;
        var scope = rootRoute.on(selected).resolve(ByteString.copyFromUtf8("system/shuffle-custody/v1"), deadline);
        requireConfirmedReady(workflow);
        return scope.shuffleProof(executionRoute.on(selected), owner, enrollment.getEnrollmentRevision(),
                deadline, workflow);
    }

    /**
     * Joins one in-flight hard renewal or drain while the original registration remains valid.
     * Routine lease maintenance must not make existing execution authorities transiently unavailable.
     */
    private CoordinatorProcessFence requireRegisteredExecutionFence(String operation) {
        var selected = session;
        if (selected == null || closed || retired) {
            throw new IllegalStateException("Coordinator Meta " + operation + " requires a live registered membership");
        }
        if (!registeredLeaseLive()) {
            var budget = CoordinatorMembershipSession.hardOperationBudget().plusSeconds(1);
            var workflow = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(budget), budget);
            if (stopping) {
                selected.requireConfirmedRegistration(workflow);
            } else {
                selected.requireConfirmedReady(workflow);
            }
            if (closed || retired || session != selected) {
                throw new IllegalStateException("Coordinator Meta " + operation
                        + " requires a live registered membership");
            }
        }
        return selected.expectedPrivatePeerFence();
    }

    /** Dedicated TaskWindow channel bound to the current own process fence. */
    synchronized TaskWindowRecovery taskWindows(int maxAnchors) {
        var fence = requireRegisteredExecutionFence("task window");
        return executionRoute.on(taskWindowClient).executionOwner(fence, maxAnchors)
                .taskWindows();
    }

    /** Original selected execution-owner client bound to the current own process fence. */
    synchronized ExecutionOwnerClient executionOwner(int maxAnchors) {
        var fence = requireRegisteredExecutionFence("execution owner");
        return executionRoute.on(client).executionOwner(fence, maxAnchors);
    }

    /** Exact execution-owner authority for the single Meta anchor store. */
    MetaExecutionAnchorStore.Authority executionAnchorAuthority(int maxAnchors, MetaCallDeadline workflow) {
        workflow.requireLive();
        var selected = session;
        if (selected == null || closed || retired) {
            throw new IllegalStateException("Coordinator Meta execution membership unavailable");
        }
        // Drain holds the runtime monitor across the membership RPC. Join only that
        // selected transition under the caller's budget. Fresh grants still require Ready.
        if (!registeredLeaseLive()) {
            if (stopping) {
                selected.requireConfirmedRegistration(workflow);
            } else {
                requireConfirmedReady(workflow);
            }
        }
        var fence = selected.expectedPrivatePeerFence();
        var owner = executionRoute.on(client).executionOwner(fence, maxAnchors);
        workflow.requireLive();
        if (selected != session || !registeredLeaseLive() || !fence.equals(selected.expectedPrivatePeerFence())) {
            throw new IllegalStateException("Coordinator Meta execution authority changed");
        }
        return new MetaExecutionAnchorStore.Authority(owner, fence,
                java.util.Optional.of(selected), this::requireConfirmedReady);
    }

    /** Original selected query-journal client on the same authenticated channel. */
    synchronized QueryJournalAuthorityClient queryJournalAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return executionRoute.on(client).queryJournalAuthority();
    }

    /** Coordinator-role query-journal client on the selected channel. */
    synchronized QueryJournalAuthorityClient coordinatorQueryJournalAuthority() {
        return queryJournalAuthority();
    }

    /** Dedicated AuthenticationIssuer source channel for exact SQL session authorship. */
    synchronized SourceIssuerAuthorityClient sourceIssuerAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return sourceRoute.sourceIssuerAuthority();
    }

    /** Dedicated AuthenticationIssuer channel used to reopen retained query-journal acceptance. */
    synchronized QueryJournalAuthorityClient issuerQueryJournalAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return executionRoute.on(issuerClient).queryJournalAuthority();
    }

    /** Dedicated QueryJournalProvider channel for original event START/ACK/VERIFY. */
    synchronized QueryJournalAuthorityClient queryJournalProviderAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return executionRoute.queryJournalAuthority();
    }

    /** Require the exact current enrollment before entering a source operation. */
    org.pangrova.metastore.client.SourceCoordinatorActor sourceActor(Instant deadline) {
        var fence = currentProcessFence();
        var identity = fence.getIdentity();
        var enrollment = readCoordinatorEnrollment(deadline);
        if (!enrollment.hasIdentity() || !enrollment.getIdentity().equals(identity)
                || !enrollment.hasEnrollmentRevision() || enrollment.getEnrollmentRevision() <= 0
                || enrollment.getCertificateSha256().size() != 32) {
            throw new IllegalStateException(
                    "Current Coordinator Meta enrollment is unavailable for source authority");
        }
        return new org.pangrova.metastore.client.SourceCoordinatorActor(
                enrollment.getCertificateSha256().toByteArray(), enrollment.getEnrollmentRevision(),
                identity.getCoordinatorId(), identity.getIncarnation());
    }

    synchronized org.pangrova.metastore.client.EmbeddingAuthorityClient embeddingAuthority() {
        return sourceRoute.on(selectedClient()).embeddingAuthority();
    }

    synchronized org.pangrova.metastore.client.AiModelAuthorityClient aiModelAuthority() {
        return sourceRoute.on(selectedClient()).aiModelAuthority();
    }

    synchronized org.pangrova.metastore.client.CdcAuthorityClient cdcAuthority() {
        return sourceRoute.on(selectedClient()).cdcAuthority();
    }

    synchronized org.pangrova.metastore.client.GeneratedPublicationClient generatedPublication() {
        return sourceRoute.on(selectedClient()).generatedPublication();
    }

    synchronized org.pangrova.metastore.client.IndexAuthorityClient indexAuthority() {
        return sourceRoute.on(selectedClient()).indexAuthority();
    }

    synchronized org.pangrova.metastore.client.FileRegistryAuthorityClient fileRegistryAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return sourceRoute.on(client).fileRegistryAuthority();
    }

    synchronized org.pangrova.metastore.client.LineageDeliveryClient lineageDelivery() {
        requireLive();
        return sourceRoute.on(client).lineageDelivery();
    }

    synchronized org.pangrova.metastore.client.SecurityAuditClient securityAudit() {
        requireLive();
        return sourceRoute.on(client).securityAudit();
    }

    synchronized org.pangrova.metastore.client.IndexBuildClient indexBuilds() {
        requireLive();
        return sourceRoute.on(client).indexBuilds();
    }

    synchronized org.pangrova.metastore.client.GenerationClient generationJobs() {
        requireLive();
        return sourceRoute.on(client).generationJobs();
    }

    synchronized org.pangrova.metastore.client.CompactionPageClient compactionPage() {
        requireLive();
        return sourceRoute.on(client).compactionPage();
    }

    synchronized org.pangrova.metastore.client.TableMaintenanceClient tableMaintenance() {
        requireLive();
        return sourceRoute.on(client).tableMaintenance();
    }

    synchronized org.pangrova.metastore.client.PaimonCatalogClient paimonCatalog() {
        requireLive();
        return sourceRoute.on(client).paimonCatalog();
    }

    synchronized org.pangrova.metastore.client.TenantMembershipClient tenantMembership() {
        requireLive();
        return sourceRoute.on(client).tenantMembership();
    }

    synchronized org.pangrova.metastore.client.PrivilegeAuthorityClient privilegeAuthority() {
        requireLive();
        return sourceRoute.on(client).privilegeAuthority();
    }

    synchronized org.pangrova.metastore.client.QualityRuleAuthorityClient qualityRuleAuthority() {
        requireLive();
        return sourceRoute.on(client).qualityRuleAuthority();
    }

    synchronized org.pangrova.metastore.client.MaterializationAuthorityClient materializationAuthority() {
        requireLive();
        return sourceRoute.on(client).materializationAuthority();
    }

    synchronized org.pangrova.metastore.client.OrdinaryIcebergSeedClient icebergSeeds() {
        requireLive();
        return sourceRoute.on(client).icebergSeeds();
    }

    synchronized org.pangrova.metastore.client.OrdinaryIcebergAppendClient icebergAppends() {
        requireLive();
        return sourceRoute.on(client).icebergAppends();
    }

    synchronized org.pangrova.metastore.client.PrivateMaterializationNativeClient privateMaterializationNative() {
        requireLive();
        return sourceRoute.on(client).privateMaterializationNative();
    }

    synchronized org.pangrova.metastore.client.MaterializationDefinitionClient materializationDefinitions() {
        requireLive();
        return sourceRoute.on(client).materializationDefinitions();
    }

    synchronized Optional<org.pangrova.metastore.client.MaterializationDefinitionClient>
            materializationDefinitionProvider() {
        requireLive();
        return Optional.ofNullable(semanticDefinitionClient)
                .map(writer -> sourceRoute.on(writer).materializationDefinitions());
    }

    synchronized org.pangrova.metastore.client.StreamDefinitionClient streamDefinitions() {
        requireLive();
        return sourceRoute.on(client).streamDefinitions();
    }

    synchronized Optional<org.pangrova.metastore.client.StreamDefinitionClient> streamDefinitionProvider() {
        requireLive();
        return Optional.ofNullable(semanticDefinitionClient).map(writer -> sourceRoute.on(writer).streamDefinitions());
    }

    synchronized SemanticDefinitionAuthorityClient semanticDefinitionAuthority() {
        requireLive();
        return sourceRoute.on(client).semanticDefinitionAuthority();
    }

    synchronized Optional<SemanticDefinitionAuthorityClient> semanticDefinitionProvider() {
        requireLive();
        return Optional.ofNullable(semanticDefinitionClient)
                .map(writer -> sourceRoute.on(writer).semanticDefinitionAuthority());
    }

    synchronized QualityResultAuthorityClient qualityResultIssuer() {
        if (closed || retired) throw new IllegalStateException("Coordinator Meta runtime is closed");
        return sourceRoute.on(issuerClient).qualityResultAuthority();
    }

    synchronized QualityResultAuthorityClient qualityResultAuthority() {
        requireLive();
        return sourceRoute.on(client).qualityResultAuthority();
    }

    synchronized Optional<QualityResultAuthorityClient> qualityResultProvider() {
        requireLive();
        return Optional.ofNullable(qualityResultClient)
                .map(writer -> sourceRoute.on(writer).qualityResultAuthority());
    }

    private MetaNativeSlotDeployment nativeSlotDeployment;
    synchronized void installNativeSlots(MetaNativeSlotDeployment.Settings settings,org.pangrova.coordinator.transport.ShuffleTlsConfig tls,String secret){installNativeSlots(settings,tls,secret,()->null);}
    synchronized void installNativeSlots(MetaNativeSlotDeployment.Settings settings,org.pangrova.coordinator.transport.ShuffleTlsConfig tls,String secret,
            java.util.function.Supplier<org.pangrova.coordinator.metadata.PluginConnectorHandleFactory> plugins){
        if(started||closed||retired||nativeSlotDeployment!=null)throw new IllegalStateException("Native provider role is startup-only");
        nativeSlotDeployment=new MetaNativeSlotDeployment(settings,this,tls,secret,plugins);
    }
    synchronized MetaNativeOriginalSlots nativeOriginalSlots(org.pangrova.metastore.client.ManagedFormatIntentCodec.Write write,com.google.protobuf.ByteString admission,
            java.time.Instant end,MetaCallDeadline flow,Runnable current){
        requireLive();if(nativeSlotDeployment==null)throw new IllegalStateException("Original native writer role not installed");
        return nativeSlotDeployment.writer(write,admission,end,flow,current);
    }
    synchronized java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource.Verify> nativeSlotObserver(){
        if(closed||retired)throw new IllegalStateException("Native provider role retired");
        return nativeSlotDeployment==null?java.util.Optional.empty():nativeSlotDeployment.observer();
    }

    synchronized SelectedMetaScope metadataScope() {
        requireLive();
        return sourceRoute.on(client);
    }

    /** Original selected source publication/task client on the same authenticated channel. */
    synchronized SourcePublicationAuthorityClient sourcePublicationAuthority() {
        return sourceRoute.on(selectedClient()).sourcePublicationAuthority();
    }

    /** Managed Iceberg current-pointer CAS authority on the same authenticated channel. */
    synchronized org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient
            managedIcebergCatalogAuthority() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return sourceRoute.on(client).managedIcebergCatalogAuthority();
    }

    org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigPublication catalogWriter() {
        requireLive();
        return catalogs.writer();
    }

    void refreshPublishedCatalog(boolean removed) {
        requireLive();
        catalogs.refreshPublication(removed);
    }

    /** Whether dedicated catalog configuration custody is available in this deployment. */
    public boolean hasCatalogConfigProvider() {
        return catalogConfigClient != null && !stopping && !closed && !retired;
    }

    /** Dedicated role for catalog configuration custody. Each write still requires a current actor proof. */
    public synchronized SourceCatalogAuthorityClient catalogConfigProviderAuthority() {
        if (!hasCatalogConfigProvider()) {
            throw new IllegalStateException("Dedicated Meta CatalogConfigProvider is unavailable");
        }
        return sourceRoute.on(catalogConfigClient).sourceCatalogAuthority();
    }

    /** Selected source catalog/ACL read client on the same authenticated channel. */
    synchronized SourceCatalogAuthorityClient sourceCatalogAuthority() {
        return sourceRoute.on(selectedClient()).sourceCatalogAuthority();
    }

    /** Exact Meta client for role-specific external credentials on this selected route. */
    synchronized MetaClient selectedClient() {
        if (closed || retired) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        return client;
    }

    /** Selected Meta transport settings used only to derive role-specific selected credentials. */
    synchronized MetaDeploymentSettings settings() {
        return deploymentSettings;
    }

    synchronized void attachRealtimeCreation(MetaRealtimeCreation value) {
        if (realtimeCreation != null || closed) {
            throw new IllegalStateException("Realtime initialization owner cannot be replaced");
        }
        realtimeCreation = Objects.requireNonNull(value);
    }

    MetaRealtimeCreation realtimeCreation() {
        if (closed || realtimeCreation == null) {
            throw new IllegalStateException("Original realtime initialization has not been installed");
        }
        return realtimeCreation;
    }

    synchronized void attachLancePublication(MetaLancePublication publication) {
        if (lancePublication != null || closed) {
            throw new IllegalStateException("Lance publication owner cannot be replaced");
        }
        lancePublication = Objects.requireNonNull(publication);
    }

    boolean ordinaryLanceEnrolled() {
        var selected = lancePublication;
        return selected != null && selected.enrolled();
    }

    MetaLancePublication lancePublication() {
        return Objects.requireNonNull(lancePublication, "Missing Lance publication owner");
    }

    synchronized void attachWorkerManager(WorkerManager manager) {
        Objects.requireNonNull(manager, "manager");
        if (workerManager != null) {
            throw new IllegalStateException("Coordinator Meta Worker manager already attached");
        }
        workerManager = manager;
        if (started && !closed && !retired) {
            synchronizeWorkers();
        }
    }

    /** True only while the committed Ready hard lease remains locally live. */
    public boolean readyLeaseLive() {
        if (!started) return false;
        CoordinatorMembershipSession selected = session;
        return selected != null && !stopping && !closed && !retired && selected.readyLeaseLive();
    }

    /** True while the exact current registered hard lease remains locally live, including Draining. */
    public boolean registeredLeaseLive() {
        CoordinatorMembershipSession selected = session;
        return selected != null && !closed && !retired && selected.registeredLeaseLive();
    }

    /** Fails closed when a live Ready Meta hard lease is required. */
    public void requireLive() {
        if (!readyLeaseLive()) {
            throw new IllegalStateException(READY_REQUIRED);
        }
    }

    void requireTenantReady(MetaCallDeadline workflow) {
        requireConfirmedReady(workflow);
    }

    void requireConfirmedReady(MetaCallDeadline workflow) {
        CoordinatorMembershipSession selected = session;
        if (selected == null || !started || stopping || closed || retired) {
            throw new IllegalStateException(READY_REQUIRED);
        }
        selected.requireConfirmedReady(workflow);
        if (selected != session || stopping || closed || retired) {
            throw new IllegalStateException("Coordinator Meta authority changed");
        }
    }

    /** Only a confirmed drain of this started process can outlive Ready for an existing execution. */
    void requireExistingExecutionLease(MetaCallDeadline workflow) {
        workflow.requireLive();
        if (!stopping) {
            requireConfirmedReady(workflow);
            return;
        }
        var selected = session;
        if (selected == null || !started || closed || retired) {
            throw new IllegalStateException(
                    "Coordinator Meta existing execution requires a live Ready or Draining lease");
        }
        // The membership gate publishes the acknowledged lifecycle before drainMembership returns.
        // Join its selected transition without waiting on the runtime monitor or resetting this step's budget.
        selected.requireConfirmedDraining(workflow);
        if (selected != session || closed || retired) {
            throw new IllegalStateException("Coordinator Meta authority changed");
        }
    }

    /** Stops new Meta query readiness while retaining the hard lease through physical drain. */
    public void beginDrain() {
        stopCatalogRefresh();
        drainMembership();
    }

    private void stopCatalogRefresh() {
        CoordinatorCatalogSynchronizer active;
        synchronized (this) {
            stopping = true;
            if (catalogTask != null) catalogTask.cancel(false);
            active = catalogs;
        }
        // Installation can call the catalog graph. Wait outside the runtime monitor
        // so the independent lease owner can keep renewing through physical drain.
        if (active != null) active.close();
    }

    private synchronized void drainMembership() {
        if (closed || retired || drainCommitted) {
            return;
        }
        CoordinatorMembershipSession selected = session;
        if (selected == null || !registered && !selected.hasUnresolvedOperation()) {
            return;
        }
        synchronized (renewalMonitor) {
            try {
                resolveKnown(selected);
                if (!drainCommitted && !retired) {
                    CoordinatorMembershipReceipt drained = selected.beginDrain(
                            MetaCallDeadline.absoluteAfter(tuning.callBudget()));
                    if (drained.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
                        throw new IllegalStateException("Coordinator Meta drain not committed");
                    }
                    drainCommitted = true;
                }
            } catch (RuntimeException failure) {
                LOG.error("event=coordinator_meta_drain_failed coordinatorId={} error={}",
                        coordinatorId, failure.getMessage(), failure);
                throw failure;
            }
        }
    }

    /** Drains and retires the exact membership, then closes discovery, scheduler and the sole channel. */
    public void shutdown() {
        stopCatalogRefresh();
        // A cancelled periodic task may still own an active List or telemetry RPC.
        // Join its bounded refresh before closing discovery and its transport.
        synchronized (workerRefreshMonitor) {
            shutdownMembership();
        }
    }

    private synchronized void shutdownMembership() {
        if (closed) {
            return;
        }
        stopRenewal();
        Throwable failure = null;
        try {
            if (session != null && !retired && (registered || session.hasUnresolvedOperation())) {
                resolveKnown(session);
                if (!retired) {
                    if (!drainCommitted) {
                        CoordinatorMembershipReceipt drained = session.beginDrainForShutdown(
                                MetaCallDeadline.absoluteAfter(tuning.callBudget()));
                        if (drained.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
                            throw new IllegalStateException("Coordinator Meta drain not committed");
                        }
                        drainCommitted = true;
                    }
                    CoordinatorMembershipReceipt retiredReceipt = session.retireForShutdown(
                            MetaCallDeadline.absoluteAfter(tuning.callBudget()));
                    if (retiredReceipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED) {
                        throw new IllegalStateException("Coordinator Meta retirement not committed");
                    }
                    recordDrainProgress(retiredReceipt);
                }
            }
        } catch (RuntimeException | Error membershipFailure) {
            failure = membershipFailure;
        }
        try {
            closeOwnedResources();
        } catch (RuntimeException | Error closeFailure) {
            if (failure == null) {
                failure = closeFailure;
            } else if (failure != closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    private void resolveKnown(CoordinatorMembershipSession selected) {
        if (!selected.hasUnresolvedOperation()) {
            return;
        }
        Optional<CoordinatorMembershipReceipt> resolved = selected.resolvePending(
                MetaCallDeadline.absoluteAfter(tuning.callBudget()));
        if (resolved.isEmpty()) {
            throw new IllegalStateException("Coordinator Meta operation outcome remains unknown");
        }
        recordDrainProgress(resolved.orElseThrow());
        if (!retired) registered = true;
    }

    // Either the lease owner or shutdown can resolve a lost BeginDrain ACK.
    // Once confirmed, shutdown must continue directly to the original retirement.
    private void recordDrainProgress(CoordinatorMembershipReceipt receipt) {
        if (receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
            drainCommitted = true;
        } else if (receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED) {
            retired = true;
            LOG.info("event=coordinator_meta_membership_retired coordinatorId={} incarnation={} revision={}",
                    coordinatorId, incarnation, receipt.getAppliedRevision());
        }
    }

    private void startRenewal(CoordinatorMembershipSession selected) {
        synchronized (renewalMonitor) {
            renewalTask = scheduler.scheduleWithFixedDelay(() -> maintainLease(selected),
                    tuning.renewal().toMillis(), tuning.renewal().toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private void stopRenewal() {
        synchronized (renewalMonitor) {
            if (renewalTask != null) {
                renewalTask.cancel(false);
                renewalTask = null;
            }
        }
    }

    private void maintainLease(CoordinatorMembershipSession selected) {
        // Never wait for the runtime monitor held across one-shot startup.
        synchronized (renewalMonitor) {
            if (renewalTask == null || closed || retired) return;
            try {
                selected.maintainLease().ifPresent(this::recordDrainProgress);
            } catch (RuntimeException failure) {
                LOG.warn("event=coordinator_meta_lease_maintenance_failed coordinatorId={} error={}",
                        coordinatorId, failure.getMessage(), failure);
            }
            if (started && !drainCommitted && !selected.readyLeaseLive()) {
                LOG.warn("event=coordinator_meta_ready_lease_unavailable coordinatorId={}", coordinatorId);
            }
        }
    }

    private void refreshWorkers() {
        synchronized (workerRefreshMonitor) {
            if (closed || retired) {
                return;
            }
            try {
                workerRegistry.refresh(MetaCallDeadline.absoluteAfter(tuning.workerListDeadline()));
            } catch (RuntimeException failure) {
                LOG.warn("event=coordinator_meta_worker_refresh_failed coordinatorId={} error={}",
                        coordinatorId, failure.getMessage(), failure);
            }
            synchronizeWorkers();
        }
    }

    private void synchronizeWorkers() {
        WorkerManager manager = workerManager;
        if (manager == null || closed) {
            return;
        }
        List<WorkerInfo> active;
        try {
            active = workerRegistry.activeWorkerInfos();
        } catch (RuntimeException invalid) {
            LOG.error("event=coordinator_meta_worker_view_invalid coordinatorId={} error={}",
                    coordinatorId, invalid.getMessage(), invalid);
            active = List.of();
        }
        manager.synchronizeAuthoritativeTopology(active);
    }

    private void closeOwnedResources() {
        closed = true;
        ScheduledFuture<?> refresh = workerTask;
        if (refresh != null) {
            refresh.cancel(false);
        }
        RegistryDiscovery selectedDiscovery = discovery;
        ResourceCloser.closeAll(null,
                scheduler::shutdownNow,
                () -> {
                    if (selectedDiscovery != null) {
                        selectedDiscovery.close();
                    }
                },
                ResourceCloser.present(nativeSlotDeployment, MetaNativeSlotDeployment::close),
                ResourceCloser.present(semanticDefinitionClient, MetaClient::close),
                ResourceCloser.present(qualityResultClient, MetaClient::close),
                ResourceCloser.present(catalogConfigClient, MetaClient::close),
                taskWindowClient::close,
                providerClient::close,
                issuerClient::close,
                deployment::close);
    }

    private static String requiredText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    /** Explicit bounded cadence and view limits; production defaults are immutable and bounded. */
    record Tuning(Duration lease, Duration renewal, Duration workerRefresh, Duration callBudget,
                  Duration baselineBudget, Duration workerListDeadline,
                  CoordinatorCatalogBaselineClient.Limits baselineLimits) {
        Tuning {
            Objects.requireNonNull(lease, "lease");
            Objects.requireNonNull(renewal, "renewal");
            Objects.requireNonNull(workerRefresh, "workerRefresh");
            Objects.requireNonNull(callBudget, "callBudget");
            Objects.requireNonNull(baselineBudget, "baselineBudget");
            Objects.requireNonNull(workerListDeadline, "workerListDeadline");
            Objects.requireNonNull(baselineLimits, "baselineLimits");
            if (lease.isZero() || lease.isNegative() || renewal.isZero() || renewal.isNegative()
                    || workerRefresh.isZero() || workerRefresh.isNegative()
                    || callBudget.isZero() || callBudget.isNegative()
                    || baselineBudget.isZero() || baselineBudget.isNegative()
                    || workerListDeadline.isZero() || workerListDeadline.isNegative()
                    || renewal.toMillis() == 0 || workerRefresh.toMillis() == 0
                    || renewal.plus(callBudget).compareTo(lease) >= 0) {
                throw new IllegalArgumentException("Invalid Coordinator Meta runtime bounds");
            }
        }

        static Tuning defaults() {
            return new Tuning(Duration.ofSeconds(DEFAULT_LEASE_SECONDS), Duration.ofSeconds(10),
                    Duration.ofSeconds(1), CoordinatorMembershipSession.hardOperationBudget(),
                    Duration.ofSeconds(DEFAULT_BASELINE_BUDGET_SECONDS), Duration.ofSeconds(5),
                    BASELINE_LIMITS);
        }
    }
}
