package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;

import java.util.Optional;
import java.util.function.Supplier;

import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordination.api.leadership.MaintenanceLeadershipListener;
import org.pangrova.coordinator.resilience.resilience4j.ResilienceRegistry;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.table.maintenance.MaintenanceScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;

/** Wires optional modules into the coordinator lifecycle. */
final class ModuleIntegrationBootstrap implements MaintenanceLeadershipListener, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ModuleIntegrationBootstrap.class);
    private static final long INDEX_EVAL_TIMEOUT_MS = 5_000;

    private boolean closing;
    private boolean closed;

    private volatile boolean maintenanceLeader;
    private volatile CronScheduler metaSchedules;

    // Streaming
    private CdcLifecycleManager cdcRegistrationHandler;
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
                    tableLease, coordinatorId, new OtelExecutionTraceContextFactory());
        }
        return controlledMaintenance;
    }

    synchronized void installWorkerCompaction(WorkerCompactionRunHost host) {
        if (closing || closed || controlledMaintenance == null) {
            throw new IllegalStateException("Governed coordinator maintenance is not running");
        }
        controlledMaintenance.installWorkerCompaction(host);
    }

    // Query owns rule reads and write gates, this host owns the delivery worker.
    private LineageEventEmitter lineageEmitter;

    // Resilience
    private ResilienceRegistry resilienceRegistry;

    // Operations
    private org.pangrova.server.coordinator.recovery.RecoveryPlaybook recoveryPlaybook;

    // Indexing
    private IndexingBootstrap indexingBootstrap;
    private MetaScalarBuildService metaScalar;
    private AutoCloseable metaScalarReconciliation;
    private IndexQueryBootstrap indexQueryBootstrap;

    private MetaStreamDiscovery streamDiscovery;

    // AI infrastructure maintenance
    private org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask branchTtlCleanupTask;

    @GuardedBy("this")
    private CatalogRegistry catalogRegistry;
    private final CatalogMaintenance catalogMaintenance;

    ModuleIntegrationBootstrap() {
        catalogMaintenance = new CatalogMaintenance();
    }

    ModuleIntegrationBootstrap(ScheduledExecutorService catalogScheduler) {
        catalogMaintenance = new CatalogMaintenance(catalogScheduler);
    }

    // Table maintenance lease. Indexing borrows the maintenance election directly.
    @GuardedBy("this")
    private org.pangrova.persistence.coordination.api.lease.DistributedLease tableLease;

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
            if (branchTtlCleanupTask != null) {
                branchTtlCleanupTask.start();
            }
            if (streamDiscovery != null) streamDiscovery.start();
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
                ResourceCloser.present(streamDiscovery, MetaStreamDiscovery::stop),
                ResourceCloser.present(branchTtlCleanupTask, task -> task.stop()),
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

    synchronized void setBranchTtlCleanupTask(
            org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask cleanupTask) {
        this.branchTtlCleanupTask = cleanupTask;
    }

    void startStreaming(CoordinatorBootstrapConfig config, Supplier<CoordinatorMetaRuntime> runtime) {
        startStreaming(config, runtime, java.util.OptionalLong::empty, () -> null);
    }

    void startStreaming(CoordinatorBootstrapConfig config, Supplier<CoordinatorMetaRuntime> runtime,
            Supplier<java.util.OptionalLong> term, Supplier<MetaSourceObjects> objects) {
        if (!config.streamingEnabled()) return;
        if (config.role().isQuery()) cdcRegistrationHandler = new MetaCdcRegistrations(runtime, term, objects);
        if (config.role().isMaintenance()) {
            maintenanceScheduler = buildMaintenanceScheduler(getCatalogRegistry(), config);
        }
    }

    synchronized void installStreamDiscovery(CoordinatorMetaRuntime runtime,
            Supplier<java.util.OptionalLong> term, MetaSourceObjects objects,
            MetaScheduledCdc scheduled, QueryBootstrap query) {
        if (closing || closed || maintenanceLeader || streamDiscovery != null) {
            throw new IllegalStateException("Stream discovery ownership is already established");
        }
        streamDiscovery = new MetaStreamDiscovery(runtime, term, objects, query.cdcWork(scheduled));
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

    /** Publisher creation is deferred until both the query owner and lifecycle are selected. */
    synchronized void startGovernance(CoordinatorBootstrapConfig config, Supplier<LineageEventEmitter> delivery) {
        if (!config.governanceEnabled()) return;
        if (closing || closed || lineageEmitter != null) {
            throw new IllegalStateException("Lineage publisher ownership is already established");
        }
        lineageEmitter = java.util.Objects.requireNonNull(delivery.get(), "lineageEmitter");
    }

    /** Only the elected maintenance host discovers and dispatches scheduled rules. */
    synchronized void installMetaQualitySchedules(CoordinatorMetaRuntime runtime,
            Supplier<Optional<ScheduledQualityTerm>> term, org.pangrova.query.runtime.QueryManager queries,
            org.pangrova.transport.client.FlightResultFetcher results, java.time.Duration timeout,
            MetaScheduledQualityHistory history) {
        if (closing || closed || metaSchedules != null || maintenanceLeader) {
            throw new IllegalStateException("Quality schedule ownership is already established");
        }
        Supplier<Optional<ScheduledQualityTerm>> current = () ->
                maintenanceLeader && metaSchedules != null ? term.get() : Optional.empty();
        var schedules = new MetaQualitySchedules(() -> runtime, current);
        var traces = new OtelExecutionTraceContextFactory();
        var audit = new MetaGovernanceAuditTrail(new MetaSecurityAudit(runtime));
        metaSchedules = CronScheduler.forScheduledHandler(MetaQualitySchedules.audited((rule, epoch, at) ->
                current.get().filter(held -> held.epoch() == epoch).flatMap(held ->
                        MetaScheduledQualityRun.execute(schedules, held, rule, at, queries, traces, results,
                                timeout, history)), schedules::observe),
                this::isMaintenanceLeader, audit);
        catalogMaintenance.setQualityDiscovery(schedules.discovery(metaSchedules));
    }

    /** Join timer callbacks before the Query owner closes its Flight result reader. */
    synchronized void stopMetaQualitySchedules() {
        if (metaSchedules == null) return;
        closing = true;
        maintenanceLeader = false;
        catalogMaintenance.setQualityDiscovery(null);
        ResourceCloser.closeAll(null, catalogMaintenance::close, metaSchedules::close);
        metaSchedules = null;
    }

    /** A scheduled rule cannot be accepted before its execution owner is installed. */
    void validateQualitySchedule(String expression) {
        var scheduler = metaSchedules;
        if (scheduler == null) throw new IllegalStateException("Quality scheduling is not running");
        scheduler.validateSchedule(expression);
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

    CircuitBreakerPolicy getCircuitBreakerPolicy() { return resilienceRegistry; }
    ResilienceRegistry getResilienceRegistry() { return resilienceRegistry; }
    org.pangrova.server.coordinator.recovery.RecoveryPlaybook getRecoveryPlaybook() { return recoveryPlaybook; }
    void startMetaScalar(CoordinatorBootstrapConfig config, org.pangrova.metadata.catalog.registry.CatalogRegistry handles,
            org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection projection,
            org.pangrova.observability.api.metrics.MetricsProvider metrics) {
        if (metaScalar != null) throw new IllegalStateException("Scalar build service already installed");
        metaScalar = MetaScalarBuildService.open(config, handles, projection, metrics);
    }

    synchronized void startMetaScalarReconciliation(MetaIndexDeclarations declarations) {
        if (metaScalar == null || metaScalarReconciliation != null) {
            throw new IllegalStateException("Original scalar reconciliation requires one installed build owner");
        }
        metaScalarReconciliation = declarations.startReconciliation(this::tableMaintenanceLease);
    }

    MetaScalarBuildService getMetaScalar() { return metaScalar; }

    IndexingBootstrap getIndexingBootstrap() { return indexingBootstrap; }
    IndexQueryBootstrap getIndexQueryBootstrap() { return indexQueryBootstrap; }
    synchronized org.pangrova.persistence.coordination.api.lease.DistributedLease tableMaintenanceLease() {
        return tableLease;
    }

    synchronized void bindTableMaintenanceLease(
            org.pangrova.persistence.coordination.api.lease.DistributedLease lease) {
        if (controlledMaintenance != null && tableLease != lease) {
            throw new IllegalStateException("Cannot replace the live maintenance lease authority");
        }
        this.tableLease = java.util.Objects.requireNonNull(lease, "table maintenance lease");
    }

    void startIndexQuery(org.pangrova.persistence.indexing.api.metadata.IndexQueryMetadata metadataStore,
                         org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                         GenerationJobStore artifactBuildStore) {
        var catalogs = java.util.Objects.requireNonNull(getCatalogRegistry(), "catalogRegistry");
        var accessors = new org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver(catalogs);
        var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation();
        try {
            var snapshotValidator = new org.pangrova.coordinator.indexing.ddl.ArtifactSnapshotPinValidator(
                    artifactBuildStore, catalogs,
                    session -> accessors.forSession(session).resolveSnapshotPinProvider(), compilation);
            startIndexQuery(metadataStore, metricsProvider, snapshotValidator::validate, compilation::close);
        } catch (RuntimeException failure) {
            compilation.close();
            throw failure;
        }
    }

    void startIndexQuery(org.pangrova.persistence.indexing.api.metadata.IndexQueryMetadata metadataStore,
                         org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                         java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> validatePin,
                         Runnable closeCompilation) {
        if (indexQueryBootstrap != null) throw new IllegalStateException("Index query already initialized");
        indexQueryBootstrap = new IndexQueryBootstrap(metadataStore, metricsProvider, INDEX_EVAL_TIMEOUT_MS, 0,
                getCatalogRegistry(), validatePin, closeCompilation);
        LOG.info("Phase: index-query — initialized (query-only split filter)");
    }

    void startIndexing(org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore metadataStore,
                       org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository buildClaims,
                       org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
                       org.pangrova.observability.api.metrics.MetricsProvider metricsProvider,
                       org.pangrova.security.api.authorization.AccessControl accessControl,
                       IndexingBootstrap candidate,
                       org.pangrova.security.api.secret.SecretResolver secrets) {
        try {
            candidate.start(metadataStore, buildClaims, catalog, metricsProvider, accessControl, secrets);
            indexingBootstrap = candidate;
            LOG.info("Phase: indexing — initialized");
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, candidate);
            if (failure instanceof Error error) {
                throw error;
            }
            LOG.warn("event=indexing_start_failed error={} action=skip_index_filtering",
                    failure.getMessage(), failure);
        }
    }

    /**
     * Closes all modules in LIFO order (reverse of startup):
     * operations → resilience → governance → streaming → indexing.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closing = true;
        maintenanceLeader = false;
        ResourceCloser.closeAll(null,
                this::stopMetaQualitySchedules, catalogMaintenance::close, this::closeOperations,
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
        ResourceCloser.closeAll(null,
                () -> closeModule(metaScalarReconciliation, "meta_scalar_reconciliation"),
                () -> closeModule(metaScalar, "meta_scalar"),
                () -> closeModule(indexingBootstrap, "indexing"));
        metaScalarReconciliation = null;
        metaScalar = null;
        indexingBootstrap = null;
    }

    private void closeIndexQuery() {
        closeModule(indexQueryBootstrap, "index_query");
        indexQueryBootstrap = null;
    }

    private void closeStreaming() {
        closeModule(streamDiscovery, "stream discovery");
        streamDiscovery = null;
        closeModule(maintenanceScheduler, "streaming");
        maintenanceScheduler = null;
        maintenanceTableSource = null;
        cdcRegistrationHandler = null;
    }

    private void closeGovernance() {
        if (lineageEmitter == null) return;
        closeModule(lineageEmitter::closeAndJoin, "governance-lineage");
        lineageEmitter = null;
    }

    private void closeResilience() {
        if (resilienceRegistry == null) return;
        resilienceRegistry = null;
        LOG.info("event=module_closed module=resilience");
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
