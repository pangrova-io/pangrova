package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.observability.logging.MdcTaskWrapper;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import javax.sql.DataSource;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.query.api.submission.AsyncSubmitConfig;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.TenantAdmissionPort;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManagerContext;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.query.audit.QueryAuditService;
import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.server.coordinator.enums.AuditWriterConfig;
import org.pangrova.server.coordinator.assembly.security.audit.AuditWriterFactory;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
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
        return dependencies.metaWorkerRegistry().orElseThrow(
                () -> new IllegalStateException("Worker discovery requires MetaServer"));
    }

    MetaQueryStateJournal createStateJournal(
            org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity processIdentity,
            CoordinatorMetaTaskSelectionEmitter tasks,
            java.util.function.Function<String, org.pangrova.coordinator.worker.WorkerInfo> workers,
            java.util.function.Function<String, org.pangrova.query.lifecycle.QueryStateMachine> states) {
        dependencies.selectedMetaMembership();
        return new MetaQueryStateJournal(dependencies.metaQueryJournal().orElseThrow(), tasks, workers, states,
                dependencies.config().coordinatorId(), processIdentity.incarnationId());
    }

    MetaSqlSessionStore createSqlSessionStore(boolean durableStatementOwner) {
        var config = dependencies.config();
        var meta = dependencies.selectedMetaMembership();
        boolean eligible = durableStatementOwner
                && config.securityEnabled() && config.tenantEnabled() && config.securityConfig() != null
                && config.securityConfig().authenticatesClients() && config.securityConfig().queryPeerKey() != null;
        if (!eligible) {
            throw new IllegalStateException(
                    "Meta SQL session endpoint requires durable statement ownership, authenticated "
                            + "tenancy and a configured query peer key");
        }
        return meta.store();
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
        var meta = dependencies.selectedMetaMembership();
        if (meta.store() != sqlSessions) {
            throw new IllegalStateException("Query admission requires the selected Meta SQL session store");
        }
        var selected = dependencies.metaQueryJournal().orElseThrow();
        if (!(stateJournal instanceof MetaQueryStateJournal sql) || !sql.belongsTo(selected)) {
            throw new IllegalStateException("Query dispatch requires the selected Meta journal");
        }
        var tenant = tenantAdmission();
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
            journal = selected.open(journal, dependencies.operatorStats());
            QueryManagerContext context = new QueryManagerContext(
                    queryDispatcher, dependencies.tracingProvider(), dependencies.metricsProvider(),
                    tenant, admission, audit, journal,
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

    TenantAdmissionPort tenantAdmission() {
        var sessions = dependencies.selectedMetaMembership();
        return new MetaTenantAdmission(sessions.tenants(), sessions.store().callTimeout());
    }

    void configureTenantAdmission(QueryManager manager) {
        dependencies.selectedMetaMembership();
        manager.enableDurableTenantCapacity();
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
            java.util.Optional<MetaSqlSessionMembership> metaSqlSessionMembership,
            java.util.Optional<WorkerRegistry> metaWorkerRegistry,
            java.util.Optional<MetaQueryJournalLifecycle.Authority> metaQueryJournal) {
        Dependencies {
            java.util.Objects.requireNonNull(metaSqlSessionMembership, "metaSqlSessionMembership");
            java.util.Objects.requireNonNull(metaWorkerRegistry, "metaWorkerRegistry");
            java.util.Objects.requireNonNull(metaQueryJournal, "metaQueryJournal");
        }

        MetaSqlSessionMembership selectedMetaMembership() {
            if (metaSqlSessionMembership.isEmpty() || metaWorkerRegistry.isEmpty() || metaQueryJournal.isEmpty()) {
                throw new IllegalStateException(
                        "Meta queries require Worker discovery, Meta SQL session membership and QueryJournal");
            }
            return metaSqlSessionMembership.orElseThrow();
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
                    queryAuditService, operatorStats, java.util.Optional.empty(), java.util.Optional.empty(),
                    java.util.Optional.empty());
        }
    }

    record QueryManagerResult(
            QueryManager queryManager,
            AuditEventEmitter auditEmitter,
            ExecutorService asyncExecutor, ScheduledExecutorService submitDeadlines) {
    }
}
