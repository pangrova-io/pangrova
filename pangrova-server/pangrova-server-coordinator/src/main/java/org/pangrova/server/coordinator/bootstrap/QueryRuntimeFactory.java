package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.observability.logging.MdcTaskWrapper;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import javax.sql.DataSource;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.persistence.query.postgresql.session.JdbcSqlSessionStore;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.postgresql.admission.JdbcClusterConcurrencySlots;
import org.pangrova.scheduler.admission.TenantQuotaAdmissionController;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.query.audit.QueryAuditService;
import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.server.coordinator.enums.AuditWriterConfig;
import org.pangrova.server.coordinator.assembly.security.audit.AuditWriterFactory;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Builds the query manager and its durable runtime registries. */
final class QueryRuntimeFactory {

    private static final Logger LOG = LoggerFactory.getLogger(QueryRuntimeFactory.class);
    private static final double DEFAULT_THROTTLE_BURST = 50.0;

    private final Dependencies dependencies;
    private final org.pangrova.query.event.QueryEventDispatcher queryEvents;

    QueryRuntimeFactory(Dependencies dependencies) {
        this.dependencies = dependencies;
        // Query history is durable only with a metadata database. Without one the bus keeps zero listeners, so
        // the audit dispatcher skips event construction rather than buffering records nobody will read.
        java.util.List<org.pangrova.query.api.event.QueryEventListener> historySinks =
                dependencies.metadataDataSource() == null
                        ? java.util.List.of()
                        : java.util.List.of(new org.pangrova.persistence.query.postgresql.event
                                .JdbcQueryEventListener(dependencies.metadataDataSource()));
        this.queryEvents = new org.pangrova.query.event.QueryEventDispatcher(historySinks);
        if (dependencies.metadataDataSource() != null) {
            LOG.info("event=query_event_store_selected type=JDBC");
        } else {
            LOG.warn("event=query_event_store_selected type=none reason=no_datasource");
        }
    }

    WorkerRegistry createWorkerRegistry() {
        if (dependencies.metaWorkerRegistry().isPresent()) {
            LOG.info("event=worker_registry_selected type=MetaServer");
            return dependencies.metaWorkerRegistry().orElseThrow();
        }
        if (dependencies.metadataDataSource() != null) {
            LOG.info("event=worker_registry_selected type=JDBC");
            return new JdbcWorkerRegistry(dependencies.metadataDataSource());
        }
        LOG.warn("event=worker_registry_selected type=InMemory reason=no_datasource");
        return new InMemoryWorkerRegistry();
    }

    QueryStateJournal createStateJournal(
            org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity processIdentity) {
        if (dependencies.metadataDataSource() == null) {
            return new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal();
        }
        var config = new StateJournalConfig("JDBC", null, StateJournalConfig.NONE.flushIntervalMs(),
                StateJournalConfig.NONE.batchSize(), StateJournalConfig.NONE.retentionHours(),
                StateJournalConfig.NONE.maxResidentEvents());
        return org.pangrova.server.coordinator.bootstrap.query.state.QueryStateJournalFactory.create(
                config, dependencies.metadataDataSource(), processIdentity);
    }

    SqlSessionStore createSqlSessionStore(QueryStateJournal journal, boolean durableStatementOwner) {
        var config = dependencies.config();
        var modules = dependencies.moduleBootstrap();
        boolean metaMode = dependencies.metaSqlSessionStore().isPresent()
                || dependencies.metaWorkerRegistry().isPresent();
        boolean eligible = durableStatementOwner
                && config.securityEnabled() && config.tenantEnabled() && config.securityConfig() != null
                && config.securityConfig().authenticatesClients() && config.securityConfig().queryPeerKey() != null
                && modules != null && modules.getTenantResolver() != null && modules.getQuotaChecker() != null;
        if (metaMode) {
            if (!eligible) {
                throw new IllegalStateException(
                        "Meta SQL session endpoint requires durable statement ownership, authenticated "
                                + "tenancy, an active tenant resolver/quota owner and the durable query journal");
            }
            if (dependencies.metaQueryJournal().isEmpty()
                    || dependencies.metaSqlSessionStore().isEmpty()) {
                throw new IllegalStateException(
                        "Meta SQL session endpoint requires the Meta SQL session store and "
                                + "QueryJournal accepted-assignment provider");
            }
            return selectSqlSessionStore(dependencies.metaSqlSessionStore(),
                    dependencies.metaWorkerRegistry(), dependencies.metadataDataSource());
        }
        if (!eligible || journal.durableRetirement().isEmpty()) {
            return null;
        }
        return selectSqlSessionStore(dependencies.metaSqlSessionStore(), dependencies.metaWorkerRegistry(),
                dependencies.metadataDataSource());
    }

    /** Selects one SQL session authority; Meta mode never falls back to the legacy JDBC authority. */
    static SqlSessionStore selectSqlSessionStore(java.util.Optional<SqlSessionStore> metaStore,
            java.util.Optional<WorkerRegistry> metaRegistry, DataSource metadataDataSource) {
        if (metaStore.isPresent()) {
            LOG.info("event=sql_session_store_selected type=MetaServer");
            return metaStore.orElseThrow();
        }
        if (metaRegistry.isPresent()) {
            throw new IllegalStateException(
                    "Meta mode requires MetaSqlSessionStore; no SQL session authority may be silently disabled");
        }
        if (metadataDataSource == null) {
            return null;
        }
        return new JdbcSqlSessionStore(metadataDataSource);
    }

    org.pangrova.ai.control.embedding.EmbeddingModelRegistry createEmbeddingModelRegistry() {
        if (!dependencies.config().embeddingEnabled()) return null;
        if (dependencies.metadataDataSource() == null) {
            throw new IllegalStateException("embedding model catalog requires the durable metadata DataSource");
        }
        var registry = new org.pangrova.persistence.ai.postgresql.embedding.JdbcEmbeddingModelRegistry(
                dependencies.metadataDataSource());
        registry.validateSchema();
        return registry;
    }

    /**
     * Audit events are durable when the metadata DataSource is available and
     * always mirrored to the log. The in-memory deployment explicitly selects
     * log-only auditing; the writer factory never substitutes a requested backend.
     */
    AuditEventEmitter createAuditEmitter() {
        return new AuditEventEmitter(AuditWriterFactory.create(
                dependencies.metadataDataSource() == null ? AuditWriterConfig.LOG : AuditWriterConfig.COMPOSITE,
                dependencies.metadataDataSource()));
    }

    QueryManagerResult buildQueryManager(QueryDispatcher queryDispatcher,
            QueryStateJournal stateJournal, AuditEventEmitter auditEmitter,
            java.util.Optional<org.pangrova.query.api.retention.ReaderPinLifecycle> readerPins,
            SqlSessionStore sqlSessions) {
        java.util.Objects.requireNonNull(stateJournal, "stateJournal must be selected explicitly");
        AsyncSubmitConfig asyncConfig = AsyncSubmitConfig.defaultEnabled();
        ExecutorService asyncExecutor = createAsyncSubmitExecutor();
        ScheduledExecutorService submitDeadlines = ManagedExecutorFactory.newScheduledThreadPool(
                "coordinator-submit-deadline", 2);
        QueryManager queryManager;
        try {
            var admission = org.pangrova.coordinator.query.QueryManagerCollaborators.admission(
                    dependencies.moduleBootstrap().getResilienceRegistry(),
                    new org.pangrova.planner.throttle.QueryThrottlingService(
                            1000, 100.0, DEFAULT_THROTTLE_BURST));
            var audit = org.pangrova.coordinator.query.QueryManagerCollaborators.audit(
                    auditEmitter, dependencies.queryAuditService(),
                    dependencies.moduleBootstrap().getLineageEmitter(),
                    queryDispatcher, queryEvents, stateJournal.commitsLineageFacts(),
                    dependencies.operatorStats());
            QueryJournalLifecyclePort journal = org.pangrova.coordinator.query.QueryManagerCollaborators
                    .journal(stateJournal, audit);
            if (dependencies.metaQueryJournal().isPresent()) {
                journal = dependencies.metaQueryJournal().orElseThrow().open(journal);
            }
            QueryManagerContext context = new QueryManagerContext(
                    queryDispatcher, dependencies.tracingProvider(), dependencies.metricsProvider(),
                    org.pangrova.coordinator.query.QueryManagerCollaborators.tenant(
                            dependencies.moduleBootstrap().getTenantResolver(),
                            dependencies.moduleBootstrap().getQuotaChecker()),
                    admission, audit, journal,
                    null, asyncConfig, asyncExecutor, submitDeadlines,
                    new OtelExecutionTraceContextFactory(), sqlSessions);
            LOG.info("event=async_submit_wired enabled={} submitTimeoutMs={}",
                    asyncConfig.enabled(), asyncConfig.submitTimeoutMs());
            queryManager = new QueryManager(context, readerPins);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure,
                    asyncExecutor::shutdownNow, submitDeadlines::shutdownNow);
            throw failure;
        }
        queryManager.setLocalCoordinatorId(dependencies.config().coordinatorId());
        return new QueryManagerResult(queryManager, auditEmitter, asyncExecutor, submitDeadlines);
    }

    /** Configure tenant budget enforcement before accepting submissions. */
    void configureTenantAdmission(QueryManager manager, WorkerManager workers) {
        var modules = dependencies.moduleBootstrap();
        if (modules == null || modules.getTenantResolver() == null || modules.getQuotaChecker() == null) return;
        if (dependencies.metaQueryJournal().isPresent()) {
            manager.enableDurableTenantCapacity();
        } else if (dependencies.metadataDataSource() != null) {
            JdbcClusterConcurrencySlots.verifyAuthority(dependencies.metadataDataSource());
            manager.enableDurableTenantCapacity();
        } else {
            manager.setClusterAdmissionController(new TenantQuotaAdmissionController(workers.tenantUsageView(), null));
        }
    }

    static ExecutorService createAsyncSubmitExecutor() {
        return new MdcTaskWrapper().wrapExecutorService(
                ManagedExecutorFactory.newBoundedThreadPool("async-query-submit", 4, 128));
    }

    record Dependencies(
            CoordinatorBootstrapConfig config,
            TracingProvider tracingProvider,
            MetricsProvider metricsProvider,
            ModuleIntegrationBootstrap moduleBootstrap,
            DataSource metadataDataSource,
            QueryAuditService queryAuditService,
            OperatorStatsSource operatorStats,
            java.util.Optional<SqlSessionStore> metaSqlSessionStore,
            java.util.Optional<WorkerRegistry> metaWorkerRegistry,
            java.util.Optional<MetaQueryJournalLifecycle.Authority> metaQueryJournal) {
        Dependencies {
            java.util.Objects.requireNonNull(metaSqlSessionStore, "metaSqlSessionStore");
            java.util.Objects.requireNonNull(metaWorkerRegistry, "metaWorkerRegistry");
            java.util.Objects.requireNonNull(metaQueryJournal, "metaQueryJournal");
        }

        Dependencies(
                CoordinatorBootstrapConfig config,
                TracingProvider tracingProvider,
                MetricsProvider metricsProvider,
                ModuleIntegrationBootstrap moduleBootstrap,
                DataSource metadataDataSource,
                QueryAuditService queryAuditService,
                OperatorStatsSource operatorStats,
                java.util.Optional<SqlSessionStore> metaSqlSessionStore,
                java.util.Optional<WorkerRegistry> metaWorkerRegistry) {
            this(config, tracingProvider, metricsProvider, moduleBootstrap, metadataDataSource,
                    queryAuditService, operatorStats, metaSqlSessionStore, metaWorkerRegistry,
                    java.util.Optional.empty());
        }

        Dependencies(
                CoordinatorBootstrapConfig config,
                TracingProvider tracingProvider,
                MetricsProvider metricsProvider,
                ModuleIntegrationBootstrap moduleBootstrap,
                DataSource metadataDataSource,
                QueryAuditService queryAuditService,
                OperatorStatsSource operatorStats) {
            this(config, tracingProvider, metricsProvider, moduleBootstrap, metadataDataSource,
                    queryAuditService, operatorStats, java.util.Optional.empty(), java.util.Optional.empty());
        }

        Dependencies(
                CoordinatorBootstrapConfig config,
                TracingProvider tracingProvider,
                MetricsProvider metricsProvider,
                ModuleIntegrationBootstrap moduleBootstrap,
                DataSource metadataDataSource,
                QueryAuditService queryAuditService,
                OperatorStatsSource operatorStats,
                java.util.Optional<SqlSessionStore> metaSqlSessionStore) {
            this(config, tracingProvider, metricsProvider, moduleBootstrap, metadataDataSource,
                    queryAuditService, operatorStats, metaSqlSessionStore, java.util.Optional.empty());
        }
    }

    record QueryManagerResult(
            QueryManager queryManager,
            AuditEventEmitter auditEmitter,
            ExecutorService asyncExecutor, ScheduledExecutorService submitDeadlines) {
    }
}
