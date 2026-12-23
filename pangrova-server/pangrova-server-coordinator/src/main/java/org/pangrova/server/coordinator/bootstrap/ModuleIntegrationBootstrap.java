package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import java.util.List;
import java.util.function.BiFunction;
import org.pangrova.types.value.TypedRow;
import org.pangrova.server.coordinator.governance.InsertQualityRuleExecutor;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.governance.api.quality.WriteQualityGate;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;

import java.util.Optional;
import java.util.function.Supplier;

import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordination.api.leadership.MaintenanceLeadershipListener;
import org.pangrova.coordinator.resilience.resilience4j.ResilienceRegistry;
import org.pangrova.coordinator.generation.DurableGenerationPublisher.PollSettings;
import org.pangrova.governance.api.quality.QualityRuleStore;
import org.pangrova.governance.runtime.GovernanceContext;
import org.pangrova.governance.runtime.GovernanceDeps;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.governance.runtime.quality.AlertChannelRegistry;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.governance.runtime.quality.DataQualityAlerter;
import org.pangrova.governance.runtime.quality.GovernanceStatementHandler;
import org.pangrova.governance.runtime.quality.LogAlertChannel;
import org.pangrova.governance.runtime.quality.QualityScheduleDiscovery;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.publication.GenerationPublicationStore;
import org.pangrova.persistence.governance.postgresql.JdbcGovernanceAuditTrail;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.persistence.streaming.memory.InMemoryCdcRegistrationStore;
import org.pangrova.persistence.streaming.postgresql.JdbcCdcRegistrationStore;
import org.pangrova.security.tenant.QuotaChecker;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.streaming.api.cdc.CdcRegistrationStore;
import org.pangrova.streaming.cdc.CdcRegistrationHandler;
import org.pangrova.table.maintenance.MaintenanceScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import javax.sql.DataSource;

/** Wires optional modules into the coordinator lifecycle. */
final class ModuleIntegrationBootstrap implements MaintenanceLeadershipListener, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ModuleIntegrationBootstrap.class);
    private static final long INDEX_EVAL_TIMEOUT_MS = 5_000;

    private boolean closing;
    private boolean closed;

    private volatile boolean maintenanceLeader;

    // Streaming
    private CdcRegistrationHandler cdcRegistrationHandler;
    private MaintenanceScheduler maintenanceScheduler;
    private org.pangrova.table.api.maintenance.MaintenanceTableSource maintenanceTableSource;
    private ControlledTableMaintenance controlledMaintenance;

    /** Manual statements and the optional periodic scheduler borrow the same maintenance owner. */
    synchronized ControlledTableMaintenance controlledMaintenance(CatalogRegistry catalogs, String coordinatorId) {
        if (closing || closed) {
            throw new IllegalStateException("Coordinator maintenance is closed");
        }
        java.util.Objects.requireNonNull(catalogs, "catalogs");
        if (catalogRegistry != null && catalogRegistry != catalogs) {
            throw new IllegalArgumentException("Maintenance must use the existing catalog authority");
        }
        if (controlledMaintenance == null) {
            catalogRegistry = catalogs;
            controlledMaintenance = new ControlledTableMaintenance(catalogs, catalogs.tableMaintenance(),
                    distributedLease, coordinatorId, new OtelExecutionTraceContextFactory());
        }
        return controlledMaintenance;
    }

    synchronized void installWorkerCompaction(WorkerCompactionRunHost host) {
        if (closing || closed || controlledMaintenance == null) {
            throw new IllegalStateException("Governed coordinator maintenance is not running");
        }
        controlledMaintenance.installWorkerCompaction(host);
    }

    // Governance
    private GovernanceContext governanceModule;
    private org.pangrova.server.coordinator.governance.CoordinatorQualityRuleExecutor qualityExecutor;
    private final java.util.concurrent.atomic.AtomicReference<CoordinatorQualityQueryRunner> qualityRunner =
            new java.util.concurrent.atomic.AtomicReference<>();
    private org.pangrova.transport.client.FlightResultFetcher qualityResultFetcher;
    private BiFunction<ExecutionAnchor, Supplier<List<TypedRow>>, WriteQualityGate> writeQualityGate;
    private LineageEventEmitter lineageEmitter;
    private org.pangrova.server.coordinator.http.endpoint.LineageResource lineageResource;

    // Resilience
    private ResilienceRegistry resilienceRegistry;

    // Tenant
    private TenantResolver tenantResolver;
    private QuotaChecker quotaChecker;
    private org.pangrova.persistence.security.api.tenant.TenantStore tenantStore;

    // Operations
    private org.pangrova.server.coordinator.recovery.RecoveryPlaybook recoveryPlaybook;

    // Indexing
    private IndexingBootstrap indexingBootstrap;
    private IndexQueryBootstrap indexQueryBootstrap;

    // Streaming bootstrap (set externally after build)
    private StreamingBootstrap streamingBootstrap;

    // AI infrastructure maintenance
    private org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask branchTtlCleanupTask;

    @GuardedBy("this")
    private CatalogRegistry catalogRegistry;
    private final CatalogMaintenance catalogMaintenance;

    ModuleIntegrationBootstrap() {
        catalogMaintenance = new CatalogMaintenance();
    }

    ModuleIntegrationBootstrap(ScheduledExecutorService cleanupExecutor) {
        catalogMaintenance = new CatalogMaintenance(cleanupExecutor);
    }

    // Distributed lease (shared across indexing and DT refresh)
    @GuardedBy("this")
    private org.pangrova.persistence.coordination.api.lease.DistributedLease distributedLease;

    @Override
    public synchronized void onLeaderElected() {
        if (closing || maintenanceLeader) {
            return;
        }
        maintenanceLeader = true;
        try {
            startMaintenanceSchedule();
            if (indexingBootstrap != null) {
                indexingBootstrap.onLeaderElected();
            }
            if (streamingBootstrap != null) {
                streamingBootstrap.onLeaderElected();
            }
            if (branchTtlCleanupTask != null) {
                branchTtlCleanupTask.start();
            }
            catalogMaintenance.start();
        } catch (RuntimeException | Error failure) {
            maintenanceLeader = false;
            stopLeaderServices(failure);
            throw failure;
        }
        LOG.info("event=unified_leader_elected");
    }

    @Override
    public synchronized void onLeadershipLost() {
        maintenanceLeader = false;
        stopLeaderServices(null);
        LOG.info("event=unified_leadership_lost");
    }

    private void stopLeaderServices(Throwable failure) {
        ResourceCloser.closeAll(failure, catalogMaintenance::stop,
                ResourceCloser.present(branchTtlCleanupTask, task -> task.stop()),
                ResourceCloser.present(streamingBootstrap, StreamingBootstrap::onLeadershipLost),
                ResourceCloser.present(indexingBootstrap, IndexingBootstrap::onLeadershipLost),
                this::stopMaintenanceSchedule);
    }

    private boolean isMaintenanceLeader() {
        return maintenanceLeader;
    }

    CatalogMaintenance catalogMaintenance() {
        return catalogMaintenance;
    }

    /** Supplies the catalog authority required by governance assembly and streaming. */
    synchronized void setCatalogRegistry(CatalogRegistry catalogs) {
        if (controlledMaintenance != null && catalogRegistry != catalogs) {
            throw new IllegalStateException("Cannot replace the live maintenance catalog authority");
        }
        this.catalogRegistry = catalogs;
    }

    private synchronized CatalogRegistry getCatalogRegistry() {
        return catalogRegistry;
    }

    synchronized void setStreamingBootstrap(StreamingBootstrap streamingBootstrap) {
        this.streamingBootstrap = streamingBootstrap;
    }

    synchronized void setBranchTtlCleanupTask(
            org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask cleanupTask) {
        this.branchTtlCleanupTask = cleanupTask;
    }

    void startStreaming(CoordinatorBootstrapConfig config, DataSource dataSource) {
        startStreaming(config, dataSource, getCatalogRegistry());
    }

    void startStreaming(CoordinatorBootstrapConfig config, DataSource dataSource,
                        org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs) {
        if (!config.streamingEnabled()) {
            LOG.info("Phase skipped: streaming not enabled");
            return;
        }
        setCatalogRegistry(catalogs);
        MaintenanceScheduler scheduler = buildMaintenanceScheduler(catalogs, config);
        this.maintenanceScheduler = scheduler;
        CdcRegistrationStore cdcStore = createCdcRegistrationStore(dataSource);
        cdcRegistrationHandler = new CdcRegistrationHandler(cdcStore);
        LOG.info("Phase: streaming — initialized (cdcRegistrationStore={} "
                        + "maintenanceSource={} periodicScanLeaderGated=true)",
                cdcStore.getClass().getSimpleName(),
                maintenanceTableSource.getClass().getSimpleName());
    }

    private void startMaintenanceSchedule() {
        if (maintenanceScheduler == null || maintenanceTableSource == null) {
            return;
        }
        maintenanceScheduler.startPeriodicScan(maintenanceTableSource);
        LOG.info("event=table_maintenance_schedule_started");
    }

    private void stopMaintenanceSchedule() {
        if (maintenanceScheduler != null) {
            maintenanceScheduler.stopPeriodicScan();
        }
    }

    /** Join the actual automatic table visitors before their query or catalog owners close. */
    void drainTableMaintenance() {
        var scheduler = maintenanceScheduler;
        if (scheduler != null) scheduler.close();
    }

    private static CdcRegistrationStore createCdcRegistrationStore(DataSource dataSource) {
        if (dataSource == null) {
            return new InMemoryCdcRegistrationStore();
        }
        JdbcCdcRegistrationStore jdbcStore = new JdbcCdcRegistrationStore(dataSource);
        return jdbcStore;
    }

    void startGovernance(CoordinatorBootstrapConfig config, DataSource dataSource, ColumnTagService columnTagService) {
        startGovernance(config, dataSource, columnTagService, null);
    }

    void startGovernance(CoordinatorBootstrapConfig config, DataSource dataSource, ColumnTagService columnTagService,
            Supplier<Optional<ScheduledQualityTerm>> scheduledTerm) {
        if (!config.governanceEnabled()) {
            LOG.info("Phase skipped: governance not enabled");
            return;
        }
        if (dataSource == null) {
            throw new IllegalStateException("Enabled governance requires the durable metadata datasource");
        }
        QualityRuleStore ruleStore = new org.pangrova.metadata.governance.TableControlQualityRuleStore(
                java.util.Objects.requireNonNull(getCatalogRegistry(), "catalogRegistry").tableGovernance(),
                org.pangrova.persistence.governance.postgresql.QualityRuleStores.jdbc(dataSource));
        lineageEmitter = LineageBackendConfiguration.createEmitter(
                new org.pangrova.persistence.query.postgresql.lineage.JdbcQueryLineageOutbox(dataSource));
        String lineageNamespace = System.getProperty("pangrova.lineage.namespace", "pangrova");
        lineageResource = new org.pangrova.server.coordinator.http.endpoint.LineageResource(
                new org.pangrova.persistence.query.postgresql.lineage.JdbcLineageQueryRepository(dataSource),
                new org.pangrova.persistence.query.postgresql.audit.JdbcQueryAuditStore(dataSource),
                () -> tenantResolver, lineageNamespace);
        AlertChannelRegistry channelRegistry = new AlertChannelRegistry();
        channelRegistry.register(new LogAlertChannel());
        DataQualityAlerter alerter = new DataQualityAlerter(channelRegistry);
        var qualityRuleExecutor =
                new org.pangrova.server.coordinator.governance.CoordinatorQualityRuleExecutor();
        this.qualityExecutor = qualityRuleExecutor;
        GovernanceStatementHandler handler = new GovernanceStatementHandler(
                ruleStore, qualityRuleExecutor, alerter);
        var audit = new JdbcGovernanceAuditTrail(dataSource);
        CronScheduler cronScheduler = scheduledTerm == null
                ? new CronScheduler(handler, this::isMaintenanceLeader, audit)
                : CronScheduler.forScheduledHandler((rule, observedEpoch) -> scheduledTerm.get()
                        .filter(term -> term.epoch() == observedEpoch).flatMap(term -> {
                            var runner = qualityRunner.get();
                            if (runner == null) return Optional.empty();
                            return handler.handleScheduledRule(rule,
                                    new org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor(
                                            runner.forScheduledTerm(term)));
                        }), this::isMaintenanceLeader, audit);
        if (scheduledTerm != null) {
            var discovery = new QualityScheduleDiscovery(ruleStore, cronScheduler, () ->
                    isMaintenanceLeader() && qualityRunner.get() != null
                            ? scheduledTerm.get().map(ScheduledQualityTerm::epoch).orElse(0L) : 0L);
            catalogMaintenance.setQualityDiscovery(discovery::tick);
        }
        governanceModule = new GovernanceContext(new GovernanceDeps(
                lineageEmitter, handler, null, cronScheduler, columnTagService));
        try {
            // Quality rule schedules start only after the query-owned executor is installed.
            governanceModule.initialize(false);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, this::closeGovernance);
            throw failure;
        }
        writeQualityGate = writeQualityGateEnabled()
                ? (parent, input) -> new org.pangrova.governance.runtime.quality.RuleBasedWriteQualityGate(
                        ruleStore, writeRuleExecutor(parent, input))
                : null;
        LOG.info("event=governance_initialized ruleStore={} stableTagAuthority=true writeQualityGate={}",
                ruleStore.getClass().getSimpleName(), writeQualityGate != null);
    }

    GovernanceContext getGovernanceContext() {
        return governanceModule;
    }

    /** Pre-commit quality gate; null when governance is disabled or the gate is turned off. */
    BiFunction<ExecutionAnchor, Supplier<List<TypedRow>>, WriteQualityGate> getWriteQualityGate() {
        return writeQualityGate;
    }

    private QualityRuleExecutor writeRuleExecutor(ExecutionAnchor parent, Supplier<List<TypedRow>> input) {
        var committed = qualityReadExecutor(parent);
        return parent == null ? committed : new InsertQualityRuleExecutor(committed, input, parent.executionId());
    }

    QualityRuleExecutor qualityReadExecutor(ExecutionAnchor parent) {
        var runner = qualityRunner.get();
        if (runner == null || parent == null) {
            return new org.pangrova.governance.runtime.quality.UnconfiguredQualityRuleExecutor();
        }
        return new org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor(runner.forParent(parent));
    }

    /** Installs the authorized query runner after the query runtime and tenant authority exist. */
    void installQualityQueryRunner(org.pangrova.query.runtime.QueryManager queries,
            TenantResolver tenants,
            org.pangrova.observability.api.tracing.ExecutionTraceContextFactory traces,
            org.pangrova.transport.client.security.ResultTransportSecurity resultSecurity,
            java.time.Duration timeout,
            org.pangrova.table.api.policy.TablePolicyAuthority targets) {
        if (qualityExecutor == null) return;
        if (qualityExecutor.isInstalled()) {
            throw new IllegalStateException("Quality query runner is already installed");
        }
        if (queries == null || tenants == null || targets == null) {
            LOG.warn("event=quality_runner_not_installed reason=missing_{}",
                    queries == null ? "query_manager" : tenants == null ? "tenant_resolver" : "table_authority");
            return;
        }
        var fetcher = new org.pangrova.transport.client.FlightResultFetcher(resultSecurity);
        try {
            var runner = new CoordinatorQualityQueryRunner(
                    queries, tenants, traces, fetcher, timeout, targets);
            qualityExecutor.install(
                    new org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor(runner));
            qualityResultFetcher = fetcher;
            qualityRunner.set(runner);
            governanceModule.schedulePersistedRules();
            LOG.info("event=quality_runner_installed");
        } catch (RuntimeException | Error failure) {
            qualityRunner.set(null);
            ResourceCloser.closeAll(failure, fetcher::close);
            throw failure;
        }
    }

    private static boolean writeQualityGateEnabled() {
        return Boolean.parseBoolean(System.getProperty(
                "pangrova.governance.write-quality-gate.enabled", "true"));
    }

    void startResilience(CoordinatorBootstrapConfig config) {
        if (!config.resilienceEnabled()) {
            LOG.info("Phase skipped: resilience not enabled");
            return;
        }
        java.io.InputStream configStream = getClass().getClassLoader()
                .getResourceAsStream("resilience-defaults.yml");
        java.util.Map<String, org.pangrova.common.resilience.policy.ResiliencePolicyConfig> policies =
                org.pangrova.coordinator.resilience.config.ResilienceConfigLoader.load(configStream);
        resilienceRegistry = new ResilienceRegistry(policies);
        LOG.info("Phase: resilience — initialized (ResilienceRegistry with {} services)", policies.size());
    }

    void startTenant(CoordinatorBootstrapConfig config, DataSource dataSource) {
        if (!config.tenantEnabled()) {
            LOG.info("Phase skipped: tenant not enabled");
            return;
        }
        if (dataSource != null) {
            tenantStore = new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(dataSource);
            LOG.info("Phase: tenant — using JDBC-backed tenant store");
        } else {
            LOG.warn("Phase: tenant — no datasource configured; using InMemoryTenantStore. "
                    + "Tenant state is NOT persisted and will not survive restart. "
                    + "Configure a datasource for production multi-tenancy.");
            tenantStore = new InMemoryTenantStore();
        }
        tenantResolver = new TenantResolver(tenantStore);
        quotaChecker = new QuotaChecker();
        LOG.info("Phase: tenant — initialized");
    }

    public org.pangrova.persistence.security.api.tenant.TenantStore getTenantStore() {
        return tenantStore;
    }

    void startOperations(CoordinatorBootstrapConfig config) {
        if (!config.operationsEnabled()) {
            LOG.info("Phase skipped: operations not enabled");
            return;
        }
        recoveryPlaybook = new org.pangrova.server.coordinator.recovery.RecoveryPlaybook();
        LOG.info("Phase: operations — initialized (unhandled incidents are escalated)");
    }

    CdcLifecycleManager getCdcLifecycleManager() { return cdcRegistrationHandler; }
    MaintenanceScheduler getMaintenanceScheduler() { return maintenanceScheduler; }
    LineageEventEmitter getLineageEmitter() { return lineageEmitter; }

    org.pangrova.server.coordinator.http.endpoint.LineageResource getLineageResource() { return lineageResource; }

    CircuitBreakerPolicy getCircuitBreakerPolicy() { return resilienceRegistry; }
    ResilienceRegistry getResilienceRegistry() { return resilienceRegistry; }
    TenantResolver getTenantResolver() { return tenantResolver; }
    QuotaChecker getQuotaChecker() { return quotaChecker; }
    org.pangrova.server.coordinator.recovery.RecoveryPlaybook getRecoveryPlaybook() { return recoveryPlaybook; }
    IndexingBootstrap getIndexingBootstrap() { return indexingBootstrap; }
    IndexQueryBootstrap getIndexQueryBootstrap() { return indexQueryBootstrap; }
    synchronized org.pangrova.persistence.coordination.api.lease.DistributedLease getDistributedLease() {
        return distributedLease;
    }

    synchronized void setDistributedLease(org.pangrova.persistence.coordination.api.lease.DistributedLease lease) {
        if (controlledMaintenance != null && distributedLease != lease) {
            throw new IllegalStateException("Cannot replace the live maintenance lease authority");
        }
        this.distributedLease = lease;
    }

    void startIndexQuery(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                         org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                         GenerationJobStore artifactBuildStore) {
        try {
            var catalogs = java.util.Objects.requireNonNull(getCatalogRegistry(), "catalogRegistry");
            var accessors = new org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver(catalogs);
            var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation();
            var snapshotValidator = new org.pangrova.coordinator.indexing.ddl.ArtifactSnapshotPinValidator(
                    artifactBuildStore, catalogs,
                    session -> accessors.forSession(session).resolveSnapshotPinProvider(), compilation);
            indexQueryBootstrap = new IndexQueryBootstrap(
                    metadataStore, metricsProvider, INDEX_EVAL_TIMEOUT_MS, 0,
                    catalogs, snapshotValidator::validate, compilation::close);
            LOG.info("Phase: index-query — initialized (query-only split filter)");
        } catch (Exception e) {
            LOG.warn("event=index_query_start_failed error={} action=skip_index_filtering",
                    e.getMessage(), e);
            indexQueryBootstrap = null;
        }
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease) {
        startIndexing(metadataStore, buildClaims, catalog, metricsProvider, accessControl,
                baseIndexPath, lease, null);
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
                       GenerationJobStore artifactBuildStore) {
        startIndexing(metadataStore, buildClaims, catalog, metricsProvider, accessControl,
                baseIndexPath, lease, artifactBuildStore, null);
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
                       GenerationJobStore artifactBuildStore,
                       GenerationPublicationStore artifactPublicationStore) {
        startIndexing(metadataStore, buildClaims, catalog, metricsProvider, accessControl,
                baseIndexPath, lease, artifactBuildStore,
                artifactPublicationStore, null, null);
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
                       GenerationJobStore artifactBuildStore,
                       GenerationPublicationStore artifactPublicationStore,
                       org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection leaderElection) {
        startIndexing(metadataStore, buildClaims, catalog, metricsProvider, accessControl,
                baseIndexPath, lease, artifactBuildStore,
                artifactPublicationStore, leaderElection, null,
                org.pangrova.coordinator.generation.DurableGenerationPublisher.defaultSettings(), null);
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
                       GenerationJobStore artifactBuildStore,
                       GenerationPublicationStore artifactPublicationStore,
                       org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection leaderElection,
                       org.pangrova.indexing.config.IndexingConfig indexingConfig) {
        startIndexing(metadataStore, buildClaims, catalog, metricsProvider, accessControl,
                baseIndexPath, lease, artifactBuildStore, artifactPublicationStore,
                leaderElection, indexingConfig,
                org.pangrova.coordinator.generation.DurableGenerationPublisher.defaultSettings(), null);
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       String baseIndexPath,
                       org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
                       GenerationJobStore artifactBuildStore,
                       GenerationPublicationStore artifactPublicationStore,
                       org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection leaderElection,
                       org.pangrova.indexing.config.IndexingConfig indexingConfig,
                       PollSettings publicationSettings,
                       org.pangrova.security.api.secret.SecretResolver secrets) {
        IndexingBootstrap candidate = null;
        try {
            candidate = new IndexingBootstrap(
                    baseIndexPath, lease, artifactBuildStore,
                    artifactPublicationStore, leaderElection, indexingConfig, publicationSettings);
            candidate.start(metadataStore, buildClaims, catalog, metricsProvider, accessControl, secrets);
            indexingBootstrap = candidate;
            LOG.info("Phase: indexing — initialized");
        } catch (RuntimeException | Error failure) {
            if (candidate != null) {
                ResourceCloser.closeOnFailure(failure, candidate);
            }
            if (failure instanceof Error error) {
                throw error;
            }
            LOG.warn("event=indexing_start_failed error={} action=skip_index_filtering",
                    failure.getMessage(), failure);
        }
    }

    /**
     * Closes all modules in LIFO order (reverse of startup):
     * operations → tenant → resilience → governance → streaming → indexing.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closing = true;
        maintenanceLeader = false;
        ResourceCloser.closeAll(null,
                catalogMaintenance::close, this::closeOperations, this::closeTenant,
                this::closeResilience, this::closeGovernance, this::closeStreaming,
                this::closeIndexing, this::closeIndexQuery);
        closed = true;
    }

    private void closeModule(AutoCloseable resource, String moduleName) {
        if (resource == null) return;
        try {
            resource.close();
            LOG.info("event=module_closed module={}", moduleName);
        } catch (Exception e) {
            throw new IllegalStateException("Module owner has not actually closed: " + moduleName, e);
        }
    }

    private void closeIndexing() {
        closeModule(indexingBootstrap, "indexing");
        indexingBootstrap = null;
    }

    private void closeIndexQuery() {
        closeModule(indexQueryBootstrap, "index_query");
        indexQueryBootstrap = null;
    }

    private void closeStreaming() {
        closeModule(maintenanceScheduler, "streaming");
        maintenanceScheduler = null;
        maintenanceTableSource = null;
        cdcRegistrationHandler = null;
    }

    private void closeGovernance() {
        catalogMaintenance.setQualityDiscovery(null);
        try {
            closeModule(governanceModule, "governance");
        } finally {
            governanceModule = null;
            qualityExecutor = null;
            qualityRunner.set(null);
            lineageEmitter = null;
            lineageResource = null;
            writeQualityGate = null;
            try {
                closeModule(qualityResultFetcher, "quality-result-fetcher");
            } finally {
                qualityResultFetcher = null;
            }
        }
    }

    private void closeResilience() {
        if (resilienceRegistry == null) return;
        resilienceRegistry = null;
        LOG.info("event=module_closed module=resilience");
    }

    private void closeTenant() {
        if (tenantResolver == null && quotaChecker == null) return;
        tenantStore = null;
        tenantResolver = null;
        quotaChecker = null;
        LOG.info("event=module_closed module=tenant");
    }

    private void closeOperations() {
        if (recoveryPlaybook == null) return;
        recoveryPlaybook = null;
        LOG.info("event=module_closed module=operations");
    }

    private MaintenanceScheduler buildMaintenanceScheduler(
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs, CoordinatorBootstrapConfig config) {
        if (catalogs == null) {
            // Metadata-less mode has no ownership records. Keep the scheduler idle
            // rather than maintaining tables nobody has proved Pangrova may touch.
            this.maintenanceTableSource = (after, limit) -> new org.pangrova.table.api.maintenance
                    .MaintenanceTableSource.Page(java.util.List.of(), java.util.Optional.empty());
            return AbsentTableMaintenance.createDefaultScheduler();
        }
        org.pangrova.table.maintenance.TableControlMaintenanceService policies =
                catalogs.tableMaintenance();
        org.pangrova.table.maintenance.MaintenanceConfig maintenanceConfig =
                org.pangrova.table.maintenance.MaintenanceConfig.defaults();
        var executor = controlledMaintenance(catalogs, config.coordinatorId());
        // The same owner is used even if SQL starts before this optional scheduler.
        this.maintenanceTableSource =
                new org.pangrova.coordinator.maintenance.ControlledTableSource(
                        catalogs.tableControl(), policies);
        return new MaintenanceScheduler(
                new org.pangrova.coordinator.maintenance.CoordinatorTableMaintenance(
                        catalogs, policies, executor, maintenanceConfig, new OtelExecutionTraceContextFactory()),
                maintenanceConfig);
    }
}
