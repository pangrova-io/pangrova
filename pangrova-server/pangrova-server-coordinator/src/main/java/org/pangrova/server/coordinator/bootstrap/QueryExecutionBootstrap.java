package org.pangrova.server.coordinator.bootstrap;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.execution.split.StageSplitSource;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.task.CtasTask;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.CopySourceTaskBinder;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.CatalogStatementTasks;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.CreateSchemaTask;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.ShowCatalogsTask;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowTablesTask;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.ShowSchemasTask;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.parser.api.ast.ShowSchemasStatement;
import org.pangrova.parser.api.ast.statement.ShowTablesStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.types.value.TypedRow;
import org.pangrova.coordinator.scheduler.placement.CacheAffinityAssigner;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.speculation.SpeculativeStageHandler;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.query.dispatch.StatementCompletionListener;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.semantic.version.SemanticViewService;
import org.pangrova.query.dispatch.StatementExecutionFactory;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.ShowCatalogsStatement;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.coordinator.query.execution.dispatch.task.SetSessionTask;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.shuffle.api.coordinator.ShuffleCoordinatorSession;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.table.maintenance.MaintenanceScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates execution-related components for the query subsystem: dispatch engine,
 * statement dispatcher, and write-complete callbacks. Extracted from QueryBootstrap
 * to keep bootstrap wiring under the 500-line quality gate.
 */
final class QueryExecutionBootstrap {

    private org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts nativeReadReceiptPorts =
            new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts();

    /** Binds the late Native exact read-receipt authority before the dispatcher is built. */
    void setNativeReadReceiptPorts(
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts ports) {
        this.nativeReadReceiptPorts = java.util.Objects.requireNonNull(ports, "ports must not be null");
    }

    /** Selects the Meta execution-route epoch and exact task-selection emission before dispatch. */
    void configureMetaTaskAuthority(java.util.function.LongSupplier controlEpoch,
            org.pangrova.coordinator.scheduler.MetaTaskSelectionEmitter selectionEmitter) {
        if (metaControlEpoch != null || metaTaskSelectionEmitter != null) {
            throw new IllegalStateException("Meta task authority is already configured");
        }
        metaControlEpoch = Objects.requireNonNull(controlEpoch, "controlEpoch");
        metaTaskSelectionEmitter = Objects.requireNonNull(selectionEmitter, "selectionEmitter");
    }

    private static final Logger LOG = LoggerFactory.getLogger(QueryExecutionBootstrap.class);

    private final CoordinatorBootstrapConfig config;
    private final TracingProvider tracingProvider;
    private final AccessControl accessControl;
    private final MetadataBootstrap metadataBootstrap;
    private final ModuleIntegrationBootstrap moduleBootstrap;
    private final StreamingBootstrap streamingBootstrap;
    private final HighAvailabilityCoordinationService coordinationService;
    private final org.pangrova.shuffle.api.ShuffleExecutionOwnerResolver shuffleOwnerResolver;
    private final javax.sql.DataSource metadataDataSource;
    private final org.pangrova.query.api.session.SqlSessionStore sqlSessions;
    private final org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker writeCommitTracker;
    private final org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator
            generatedValueMaterialization;
    private final org.pangrova.query.api.write.WriteAuthorityResolver writeAuthoritySupplier;
    private java.util.Optional<MetaSourceObjects> sourceObjects;
    private java.util.function.Supplier<CoordinatorQualityQueryRunner.Manual> manualReads;
    private final java.util.function.Function<org.pangrova.coordinator.feature.FeatureSourceCompiler,
            org.pangrova.coordinator.feature.FeatureViewStatementService> featureViewServiceFactory;
    private final java.util.function.Function<org.pangrova.coordinator.feature.FeatureSourceCompiler,
            org.pangrova.coordinator.feature.TrainingDatasetStatementService> trainingDatasetServiceFactory;
    private org.pangrova.coordinator.feature.TrainingDatasetStatementService trainingDatasetService;

    org.pangrova.coordinator.feature.TrainingDatasetStatementService trainingDatasetService() {
        return trainingDatasetService;
    }

    private final org.pangrova.ai.control.embedding.EmbeddingModelRegistry
            embeddingModelRegistry;
    private final org.pangrova.security.audit.AuditEventEmitter auditEmitter;

    private RemoteTaskDispatcher remoteTaskDispatcher;
    private org.pangrova.coordinator.file.importing.StageImportWriteAdmission stageImportWrites;

    void setStageImportWrites(org.pangrova.coordinator.file.importing.StageImportWriteAdmission admission) {
        stageImportWrites = java.util.Objects.requireNonNull(admission);
    }
    private ShuffleCoordinatorSession shuffleSession;
    private java.util.function.LongSupplier metaControlEpoch;
    private org.pangrova.coordinator.scheduler.MetaTaskSelectionEmitter metaTaskSelectionEmitter;
    private CatalogMetadataAuthority metaCatalogAuthority;
    private MetaCatalogDeploymentProjection metaCatalogProjection;
    private org.pangrova.security.api.secret.SecretResolver metaSecrets;

    /** Selects the sole Meta catalog/ACL metadata authority before any SHOW execution. */
    void configureMetaCatalogAuthority(CatalogMetadataAuthority authority, MetaCatalogDeploymentProjection projection,
            java.util.Optional<MetaSourceObjects> objects,
            java.util.function.Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            org.pangrova.security.api.secret.SecretResolver secrets) {
        metaSecrets = secrets;
        if (metaCatalogAuthority != null || metadataFactory != null) {
            throw new IllegalStateException("Meta catalog metadata authority is already configured");
        }
        sourceObjects = Objects.requireNonNull(objects, "objects");
        manualReads = Objects.requireNonNull(reads, "reads");
        metaCatalogProjection = Objects.requireNonNull(projection, "projection");
        metaCatalogAuthority = Objects.requireNonNull(authority, "authority");
    }
    private WorkerManager workerManager;
    private MetaExternalRegistrationTask.Deployment externalRegistrations;

    void configureExternalRegistrations(MetaExternalRegistrationTask.Deployment deployment) {
        if (metadataFactory != null || externalRegistrations != null) {
            throw new IllegalStateException("External registration roles are already frozen");
        }
        externalRegistrations = Objects.requireNonNull(deployment);
    }

    private MetadataExecutionFactory metadataFactory;
    private SqlCompiler compiler;
    private CoordinatorResultService resultService;
    private org.pangrova.coordinator.materialization.MaterializationKernelFactory
            materializationKernels;

    private final QueryFileServices fileServices;
    private final Optional<org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions> copySourceReads;

    // This internal composition root binds the exact optional execution owners.
    @SuppressWarnings("checkstyle:ParameterNumber")
    QueryExecutionBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                         AccessControl accessControl, MetadataBootstrap metadataBootstrap,
                         ModuleIntegrationBootstrap moduleBootstrap, StreamingBootstrap streamingBootstrap,
                         HighAvailabilityCoordinationService coordinationService,
                         org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker writeCommitTracker,
                         org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator
                                 generatedValueMaterialization,
                         java.util.function.Function<org.pangrova.coordinator.feature.FeatureSourceCompiler,
                                 org.pangrova.coordinator.feature.FeatureViewStatementService>
                                 featureViewServiceFactory,
                         java.util.function.Function<org.pangrova.coordinator.feature.FeatureSourceCompiler,
                                 org.pangrova.coordinator.feature.TrainingDatasetStatementService>
                                 trainingDatasetServiceFactory,
                         org.pangrova.ai.control.embedding.EmbeddingModelRegistry
                                 embeddingModelRegistry,
                         org.pangrova.shuffle.api.ShuffleExecutionOwnerResolver shuffleOwnerResolver,
                         javax.sql.DataSource metadataDataSource,
                         org.pangrova.security.audit.AuditEventEmitter auditEmitter,
                         org.pangrova.query.api.session.SqlSessionStore sqlSessions,
                         QueryFileServices fileServices,
                         Optional<org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions> copySourceReads) {
        this.config = config;
        this.tracingProvider = tracingProvider;
        this.accessControl = accessControl;
        this.metadataBootstrap = metadataBootstrap;
        this.moduleBootstrap = moduleBootstrap;
        this.streamingBootstrap = streamingBootstrap;
        this.coordinationService = coordinationService;
        this.shuffleOwnerResolver = shuffleOwnerResolver;
        this.metadataDataSource = metadataDataSource;
        this.sqlSessions = sqlSessions;
        this.fileServices = fileServices;
        this.copySourceReads = java.util.Objects.requireNonNull(copySourceReads);
        this.writeCommitTracker = writeCommitTracker;
        this.generatedValueMaterialization = generatedValueMaterialization;
        this.writeAuthoritySupplier = generatedValueMaterialization == null
                ? null : generatedValueMaterialization::writeAuthority;
        this.featureViewServiceFactory = featureViewServiceFactory;
        this.trainingDatasetServiceFactory = trainingDatasetServiceFactory;
        this.embeddingModelRegistry = embeddingModelRegistry;
        this.auditEmitter = auditEmitter;
    }

    private java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> originalSdkWrites =
            java.util.Optional.empty();

    void setOriginalSdkWrites(
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> runtime) {
        originalSdkWrites = java.util.Objects.requireNonNull(runtime);
    }

    QueryDispatcher buildQueryDispatcher(
            WorkerManager wm, CoordinatorTaskTracker tt, SqlCompiler compilerTemplate,
            TaskScheduler taskScheduler, StageSplitSource stageReads,
            CircuitBreakerPolicy circuitBreaker, CoordinatorResultService resultSvc,
            CacheAffinityAssigner cacheAffinityAssigner,
            SpeculativeStageHandler speculativeStageHandler,
            QueryStateJournal stateJournal, Predicate<QueryStateMachine> reserveStatement,
            org.pangrova.generation.publication.read.PublishedGenerationBindingResolver publishedReads,
            org.pangrova.coordinator.generation.read.GeneratedValueReadResolver generatedValueReads) {
        this.workerManager = java.util.Objects.requireNonNull(wm, "workerManager must not be null");
        this.resultService = java.util.Objects.requireNonNull(resultSvc, "resultService must not be null");
        var nativeCapabilities = org.pangrova.planner.validation.NativeCapabilityRegistry.live(() -> {
            var inventories = wm.getActiveWorkers().stream().map(
                    org.pangrova.coordinator.worker.WorkerInfo::capabilityInventory).toList();
            if (inventories.isEmpty()) {
                throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException();
            }
            return inventories;
        });
        SqlCompiler scopedCompiler = compilerTemplate.withNativeCapabilities(nativeCapabilities);
        this.compiler = scopedCompiler;
        CircuitBreakerPolicy cb = circuitBreaker;
        RemoteTaskDispatcher rtd = new RemoteTaskDispatcher(
                cb != null ? cb : CircuitBreakerPolicy.noOp(), tracingProvider,
                config.internalAuthSecret());
        rtd.setRecoveryWorkers(wm::getActiveWorkers);
        if (metadataBootstrap != null && metadataBootstrap.catalogRegistry() != null) {
            var originalInputStorage = new org.pangrova.coordinator.metadata.OriginalArrowInputStorageAuthority(
                    metadataBootstrap.catalogRegistry());
            rtd.setOriginalInputStorageResolver(originalInputStorage::resolve);
        }
        if (config.shuffleTlsConfig() != null) {
            rtd.configureCopyTaskTls(config.shuffleTlsConfig());
        }
        if (metaControlEpoch != null) {
            rtd.setControlEpochSupplier(metaControlEpoch);
        } else if (coordinationService != null) {
            rtd.setControlEpochSupplier(coordinationService::getCurrentEpoch);
        }
        if (coordinationService != null) {
            rtd.setExecutionOwnerResolver(executionId -> {
                var anchor = coordinationService.requireExecutionAnchor(executionId);
                return new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                        anchor.ownerId(), anchor.ownerIncarnation(),
                        anchor.fencingToken());
            });
        }
        if (metaTaskSelectionEmitter != null) {
            rtd.setMetaTaskSelectionEmitter(metaTaskSelectionEmitter);
        }
        copySourceReads.ifPresent(admissions -> {
            if (accessControl == null || coordinationService == null) {
                throw new IllegalStateException("COPY source reads require guarded execution ownership");
            }
            rtd.setCopySourceBinder(new CopySourceTaskBinder(admissions, coordinationService::requireExecutionAnchor));
        });
        this.remoteTaskDispatcher = rtd;
        shuffleSession = CoordinatorShuffleProviders.open(config, shuffleOwnerResolver);
        var security = new org.pangrova.coordinator.query.execution.SecurityContextBundle(
                accessControl == null
                        ? null
                        : new org.pangrova.coordinator.query.security.AccessControlEnforcer(accessControl),
                accessControl == null ? null : new org.pangrova.planner.security.ColumnMaskApplier(accessControl),
                accessControl == null ? null : new org.pangrova.planner.security.RowFilterApplier(accessControl));
        var scheduling = new org.pangrova.coordinator.query.execution.SchedulingContextBundle(
                rtd, taskScheduler, wm, tt,
                cacheAffinityAssigner, speculativeStageHandler,
                config.spillBudget(),
                moduleBootstrap != null ? moduleBootstrap.getResilienceRegistry() : null);
        QueryDispatcherContext deps = new QueryDispatcherContext(
                scopedCompiler,
                security, scheduling,
                metadataBootstrap == null ? null : metadataBootstrap.catalogRegistry(),
                moduleBootstrap != null ? moduleBootstrap.getLineageEmitter() : null,
                config.effectiveTaskTimeoutSeconds(),
                config.adaptiveQueryEnabled()
                        ? org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.ENABLED
                        : org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.DISABLED,
                shuffleSession, coordinationService,
                coordinationService != null ? config.coordinatorId() : null,
                stateJournal,
                stageReads,
                embeddingModelRegistry, publishedReads, generatedValueReads,
                nativeReadReceiptPorts);
        // Late-binding reference: MERGE and INSERT SELECT dispatch functions need
        // QueryDispatcher, but QueryDispatcher needs StatementDispatcher. Resolve
        // via AtomicReference populated after QueryDispatcher construction.
        var queryDispatcherRef = new AtomicReference<QueryDispatcher>();
        if (generatedValueMaterialization != null) {
            generatedValueMaterialization.bindSourceCompiler(
                    org.pangrova.coordinator.ai.embedding.GeneratedSourceCompiler.fromDispatcher(
                            queryDispatcherRef::get));
        }
        var dispatcher = buildStatementDispatcher(
                scopedCompiler, tt, deps, queryDispatcherRef, this.resultService, reserveStatement);
        var qd = new QueryDispatcher(deps, dispatcher, tracingProvider, writeAuthoritySupplier, originalSdkWrites);
        if (writeCommitTracker != null) {
            qd.setWriteCommitTracker(writeCommitTracker);
        }
        queryDispatcherRef.set(qd);
        return qd;
    }

    private StatementDispatcher buildStatementDispatcher(
            SqlCompiler compilerSnapshot, CoordinatorTaskTracker tt, QueryDispatcherContext deps,
            AtomicReference<QueryDispatcher> queryDispatcherRef,
            CoordinatorResultService resultSvc, Predicate<QueryStateMachine> reserveStatement) {
        if (metaCatalogAuthority != null && (reserveStatement == null || accessControl == null)) {
            throw new IllegalStateException("Meta statements require access control and QueryJournal");
        }
        if (metaCatalogAuthority == null && sqlSessions instanceof MetaSqlSessionStore) {
            throw new IllegalStateException("Meta statements require the catalog ACL authority");
        }
        if (metadataBootstrap == null) {
            if (metaCatalogAuthority == null) return null;
            var tasks = new java.util.HashMap<>(metaSessionTasks(
                    metaCatalogAuthority, metaCatalogProjection, sqlSessions));
            if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority) {
                if (externalRegistrations != null) {
                    var external = new MetaExternalRegistrationTask(
                            authority, metaCatalogProjection, metaSecrets, externalRegistrations);
                    tasks.put(org.pangrova.parser.api.ast.statement.ExternalTableStatement.Register.class, external);
                    tasks.put(org.pangrova.parser.api.ast.statement.ExternalTableStatement.Unregister.class, external);
                }
                tasks.put(ShowSchemasStatement.class, managedSchemas(authority, metaCatalogProjection));
                tasks.put(ShowTablesStatement.class, managedTables(authority, metaCatalogProjection));
                tasks.put(org.pangrova.parser.api.ast.statement.AlterCatalogStatement.class,
                        new MetaAlterCatalogTask(authority, metaCatalogProjection));
                var paimon = new MetaPaimonTables(authority, metaCatalogProjection, metaSecrets,
                        config.core().pluginDirectory());
                tasks.put(org.pangrova.parser.api.ast.statement.CreateTableStatement.class,
                        new MetaCreateTableTask(authority, metaCatalogProjection, metaSecrets,
                                config.core().pluginDirectory(), new MetaPaimonCreateTask(paimon)));
                tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn.class,
                        new MetaPaimonAlterTask(paimon));
                tasks.put(org.pangrova.parser.api.ast.statement.DescribeTableStatement.class,
                        new MetaPaimonDescribeTask(paimon));
            }
            metadataFactory = new MetadataExecutionFactory(tasks);
            registerSecurityTasks();
            registerMetaGovernanceTasks();
            registerSemanticViewTasks(metadataFactory);
            registerStreamTasks();
            registerDataCatalogTasks(queryDispatcherRef);
            if (writeCommitTracker != null && writeCommitTracker.managedInserts().isPresent()) {
                var inserts = org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory.managedInsert(
                        nativeDmlDispatch(queryDispatcherRef), writeCommitTracker.managedInserts().orElseThrow());
                return statementDispatcher(resultSvc, reserveStatement, List.of(metadataFactory, inserts), List.of());
            }
            return statementDispatcher(resultSvc, reserveStatement, List.of(metadataFactory), List.of());
        }
        CatalogRegistry catalog = metadataBootstrap.catalogRegistry();
        IndexingBootstrap indexing = moduleBootstrap != null ? moduleBootstrap.getIndexingBootstrap() : null;
        Consumer<String> writeCallback = buildWriteCompleteCallback(
                moduleBootstrap != null ? moduleBootstrap.getMaintenanceScheduler() : null);

        // DML dispatch function: compiles statement SQL to RelNode, dispatches
        // through QueryDispatcher pipeline. Late-bound via queryDispatcherRef
        // because QueryDispatcher is constructed after StatementDispatcher.
        // Uses startDmlStatement() to bypass StatementDispatchPhase and
        // convert AST → SqlNode → RelNode directly without SQL string round-trip.
        var dmlDispatch = nativeDmlDispatch(queryDispatcherRef);

        var ddlExecutor = new org.pangrova.coordinator.query.statement.DdlExecutor(
                catalog, null,
                org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder::invalidateTableCaches,
                generatedValueMaterialization);
        ddlExecutor.setMetadataService(metadataBootstrap.metadataService());
        if (indexing != null && indexing.getSchemaEvolutionHandler() != null) {
            ddlExecutor.setSchemaEvolutionHandler(indexing.getSchemaEvolutionHandler());
        }
        var showDescribeExecutor = metaCatalogAuthority == null
                ? new org.pangrova.coordinator.query.statement.ShowDescribeExecutor(catalog)
                : new org.pangrova.coordinator.query.statement.ShowDescribeExecutor(
                        catalog, metaCatalogAuthority, metaCatalogProjection);
        var maintenancePolicyService =
                catalog.tableMaintenance();
        var controlledMaintenance = moduleBootstrap != null
                ? moduleBootstrap.controlledMaintenance(catalog, config.coordinatorId())
                : new org.pangrova.coordinator.query.statement.ControlledTableMaintenance(
                        catalog, maintenancePolicyService, null, config.coordinatorId(),
                        new OtelExecutionTraceContextFactory());
        if (config.internalAuthSecret() != null && !config.internalAuthSecret().isBlank()) {
            controlledMaintenance.setReclusterDispatcher(
                    new org.pangrova.coordinator.clustering.WorkerReclusterDispatcher(
                            requireWorkerManager()::getActiveWorkers, config.internalAuthSecret()));
        }
        var maintenanceExecutor = new org.pangrova.coordinator.query.statement.MaintenanceExecutor(
                controlledMaintenance);
        ddlExecutor.setMaintenancePolicyService(maintenancePolicyService);

        if (auditEmitter != null) {
            var tableControlAudit =
                    new org.pangrova.coordinator.query.audit.TableControlAuditEmitter(auditEmitter);
            ddlExecutor.setTableControlAudit(tableControlAudit);
            controlledMaintenance.setTableControlAudit(tableControlAudit);
            metadataBootstrap.addMetadataListener(tableControlAudit);
        }

        var securityApplier = new org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier(
                compilerSnapshot, deps.accessControlEnforcer(),
                deps.columnMaskApplier(), deps.rowFilterApplier());

        // 2-Factory architecture: MetadataExecutionFactory (direct metadata ops)
        // + PlanExecutionFactory (compilation + DAG dispatch).
        var ctas = new CtasTask(ddlExecutor, dmlDispatch, (sql, session) ->
                Objects.requireNonNull(queryDispatcherRef.get(), "QueryDispatcher not initialized")
                        .compileCtasSource(sql, session));
        this.metadataFactory = buildMetadataFactory(
                ddlExecutor, showDescribeExecutor, maintenanceExecutor, controlledMaintenance,
                catalog, dmlDispatch, ctas, queryDispatcherRef::get);
        registerOptionalMetadataTasks(ctas, queryDispatcherRef);
        registerBranchTasks(metadataFactory, catalog, accessControl);
        registerSecurityTasks();
        registerMetaGovernanceTasks();

        var planFactory = new org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory(
                new org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactoryContext(
                        dmlDispatch, writeCallback,
                        (sql, sess) -> {
                            boolean timeTravel = org.pangrova.parser.syntax.TimeTravelSqlClauses
                                    .extract(sql).references().stream()
                                    .anyMatch(ref -> ref.table().timeTravelSpec().isPresent());
                            var explained = securityApplier.compileForExplain(sql, sess, timeTravel);
                            return explained.plan().planExplanation() + System.lineSeparator()
                                    + explained.rewrite().describe();
                        },
                        catalog,
                        generatedValueMaterialization, stageImportWrites));

        var schemaListener = new org.pangrova.coordinator.query.execution.dispatch.listener.SchemaRefreshListener(
                () -> compilerSnapshot, securityApplier::updateCompiler);
        return statementDispatcher(resultSvc, reserveStatement, List.of(metadataFactory, planFactory),
                List.of(schemaListener));
    }

    static ShowSchemasTask managedSchemas(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection) {
        return new ShowSchemasTask((statement, session) -> managedNames(catalogs, projection,
                session, statement.catalogName(), Optional.empty()));
    }

    static ShowTablesTask managedTables(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection) {
        return new ShowTablesTask((statement, session) -> {
            var target = ShowDescribeExecutor.tableNamespace(statement, session);
            return managedNames(catalogs, projection, session, target.catalog(), Optional.of(target.schema()));
        });
    }

    private static List<TypedRow> managedNames(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection, QuerySession session, String name, Optional<String> schema) {
        var tenant = session.tenantId();
        var access = catalogs.listingAccess(session.userIdentity(), tenant, name, schema);
        var catalog = access.catalog(name).orElseThrow(() -> new CatalogBackendException("Catalog unavailable"));
        projection.requireCurrent(tenant, List.of(catalog));
        projection.getCatalogDescriptor(name).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::supportsNameListing)
                .orElseThrow(() -> new CatalogBackendException("Expected a managed Meta catalog"));
        var names = access.visibleNames(catalog, schema);
        var rows = schema.isPresent()
                ? ShowDescribeExecutor.tableRows(names, table -> access.canSelectTable(name, schema.get(), table))
                : ShowDescribeExecutor.schemaRows(names, value -> access.canAccessSchema(name, value));
        projection.requireCurrent(tenant, List.of(catalog));
        access.requireLive();
        return rows;
    }

    /** Statements whose full authorities do not require the connector or table metadata graph. */
    static Map<Class<? extends Statement>, MetadataTask<?>> metaSessionTasks(CatalogMetadataAuthority authority,
            MetaCatalogDeploymentProjection projection, org.pangrova.query.api.session.SqlSessionStore sessions) {
        if (!(sessions instanceof MetaSqlSessionStore metaSessions)) {
            throw new IllegalStateException("Meta statements require the selected Meta SQL session authority");
        }
        return Map.of(ShowCatalogsStatement.class, new ShowCatalogsTask(authority, projection),
                SetSessionStatement.class, new SetSessionTask(metaSessions));
    }

    private StatementDispatcher statementDispatcher(CoordinatorResultService resultSvc,
            Predicate<QueryStateMachine> reserveStatement, List<StatementExecutionFactory<?>> factories,
            List<StatementCompletionListener> listeners) {
        if (embeddingModelRegistry != null) {
            EmbeddingModelTaskRegistrar.register(metadataFactory, embeddingModelRegistry, requireWorkerManager());
        }
        registerStorageProfileTasks(metadataFactory, accessControl);
        registerFileSpaceTasks(metadataFactory, accessControl, auditEmitter);
        // DDL leader routing guard: only instantiated when explicitly enabled via config.
        // Default is OFF — DDL executes on any coordinator, relying on connector-level
        // concurrency control and cross-node invalidation propagation for consistency.
        org.pangrova.coordinator.query.execution.dispatch.DdlLeadershipGuard ddlGuard = null;
        if (config.ddlLeaderRoutingEnabled() && coordinationService != null) {
            ddlGuard = new org.pangrova.coordinator.query.execution.dispatch.DdlLeadershipGuard(
                    coordinationService, config.coordinatorId());
            LOG.info("event=ddl_leader_routing_enabled coordinatorId={}", config.coordinatorId());
        }

        var context = new StatementDispatcherContext(resultSvc, factories, listeners, accessControl, ddlGuard);
        return new StatementDispatcher(context, reserveStatement);
    }

    private static org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction nativeDmlDispatch(
            AtomicReference<QueryDispatcher> dispatcherRef) {
        return org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction.withInternalRoutes(
                (state, session, statement) -> Objects.requireNonNull(dispatcherRef.get(),
                                "QueryDispatcher not initialized")
                        .startDmlStatement(state, statement, session),
                (state, session, statement, admission) -> Objects.requireNonNull(dispatcherRef.get(),
                                "QueryDispatcher not initialized")
                        .startMaterializationInsert(state, statement, session, admission),
                (state, session, admission) -> Objects.requireNonNull(dispatcherRef.get(),
                                "QueryDispatcher not initialized")
                        .startRealtimeCreate(state, session, admission));
    }

    /** Registers metadata tasks whose wiring depends on optional modules. */
    private void registerDataCatalogTasks(AtomicReference<QueryDispatcher> queryDispatcherRef) {
        if (featureViewServiceFactory != null) {
            var featureViewService = featureViewServiceFactory.apply(
                    (sql, actor, selections, metadataOnlyDeployments) -> {
                    QueryDispatcher dispatcher = queryDispatcherRef.get();
                    if (dispatcher == null) {
                        throw new IllegalStateException(
                                "QueryDispatcher not initialized for authenticated Feature compilation");
                    }
                    return dispatcher.compileAuthorizedRelation(sql, actor, selections, metadataOnlyDeployments);
                });
            org.pangrova.coordinator.feature.FeatureViewMetadataTasks.register(
                    metadataFactory, featureViewService);
        }
        if (trainingDatasetServiceFactory != null) {
            trainingDatasetService = trainingDatasetServiceFactory.apply(
                    (sql, actor, selections, metadataOnlyDeployments) -> {
                    QueryDispatcher dispatcher = queryDispatcherRef.get();
                    if (dispatcher == null) {
                        throw new IllegalStateException(
                                "QueryDispatcher not initialized for Training Dataset compilation");
                    }
                    return dispatcher.compileAuthorizedRelation(sql, actor, selections, metadataOnlyDeployments);
                });
            org.pangrova.coordinator.feature.TrainingDatasetMetadataTasks.register(
                    metadataFactory, trainingDatasetService);
        }
    }

    private void registerOptionalMetadataTasks(CtasTask ctas,
            AtomicReference<QueryDispatcher> queryDispatcherRef) {
        if (metaCatalogAuthority != null) {
            registerSemanticViewTasks(metadataFactory);
            registerStreamTasks();
        }
        registerDataCatalogTasks(queryDispatcherRef);
        if (metadataBootstrap.materializationRepository() != null && accessControl != null
                && coordinationService != null && metadataDataSource != null) {
            registerDynamicTableTasks(metadataFactory, ctas);
        }
    }

    /**
     * Builds a MetadataExecutionFactory with control-plane DDL, SHOW/DESCRIBE,
     * and maintenance tasks. Index, stream, dynamic table, and tenant
     * tasks are registered dynamically via registerTask() after construction.
     */
    private org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory buildMetadataFactory(
            org.pangrova.coordinator.query.statement.DdlExecutor ddlExecutor,
            org.pangrova.coordinator.query.statement.ShowDescribeExecutor showDescribeExecutor,
            org.pangrova.coordinator.query.statement.MaintenanceExecutor maintenanceExecutor,
            org.pangrova.coordinator.query.statement.ControlledTableMaintenance controlledMaintenance,
            CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction dmlDispatch, CtasTask ctas,
            java.util.function.Supplier<QueryDispatcher> dispatcher) {
        var tasks = new java.util.HashMap<Class<? extends org.pangrova.parser.api.ast.Statement>,
                MetadataTask<?>>();
        // DDL
        var createTableTask = new org.pangrova.coordinator.query.execution.dispatch.task.CreateTableTask(
                ddlExecutor, originalSdkWrites, dmlDispatch);
        var dropTableTask = new org.pangrova.coordinator.query.execution.dispatch.task.DropTableTask(ddlExecutor);
        var alterTableTask = new org.pangrova.coordinator.query.execution.dispatch.task.AlterTableTask(
                ddlExecutor, originalSdkWrites);
        var createSchemaTask = new CreateSchemaTask(ddlExecutor);
        tasks.put(org.pangrova.parser.api.ast.statement.CreateTableStatement.class, createTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.DropTableStatement.class, dropTableTask);
        var external = new org.pangrova.coordinator.query.execution.dispatch.task.ExternalTableTask(ddlExecutor);
        tasks.put(org.pangrova.parser.api.ast.statement.ExternalTableStatement.Register.class, external);
        tasks.put(org.pangrova.parser.api.ast.statement.ExternalTableStatement.Unregister.class, external);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.DropColumn.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.RenameColumn.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.ChangeColumnType.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.RenameTable.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.SetPartitionSpec.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.CreateBranch.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.DropBranch.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.CreateTag.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.DropTag.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.Adopt.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.Unlink.class, alterTableTask);
        tasks.put(org.pangrova.parser.api.ast.statement.CreateSchemaStatement.class, createSchemaTask);
        CatalogStatementTasks.register(tasks, ddlExecutor, showDescribeExecutor);
        if (metaCatalogAuthority != null) {
            tasks.putAll(metaSessionTasks(metaCatalogAuthority, metaCatalogProjection, sqlSessions));
        } else {
            tasks.put(SetSessionStatement.class,
                    sqlSessions == null ? new SetSessionTask() : new SetSessionTask(sqlSessions));
            tasks.put(ShowCatalogsStatement.class, new ShowCatalogsTask(showDescribeExecutor));
        }
        // CTAS: create table from derived schema, then INSERT SELECT via native DML pipeline
        tasks.put(org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement.class, ctas);
        // SHOW / DESCRIBE
        tasks.put(ShowSchemasStatement.class, new ShowSchemasTask(showDescribeExecutor));
        tasks.put(ShowTablesStatement.class, new ShowTablesTask(showDescribeExecutor));
        tasks.put(org.pangrova.parser.api.ast.statement.ShowTableControlsStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.ShowTableControlsTask(
                        showDescribeExecutor));
        tasks.put(org.pangrova.parser.api.ast.statement.DescribeTableStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.DescribeTableTask(showDescribeExecutor));
        if (generatedValueMaterialization != null && accessControl != null) {
            org.pangrova.coordinator.query.execution.dispatch.task.GeneratedValueBackfillTasks.register(
                    tasks, generatedValueMaterialization, accessControl);
        }
        // Maintenance
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.CompactStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.CompactTask(maintenanceExecutor));
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.VacuumStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.VacuumTask(maintenanceExecutor));
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.OptimizeStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.OptimizeTask(maintenanceExecutor));
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.AnalyzeStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.AnalyzeTask(
                        new org.pangrova.coordinator.query.statement.AnalyzeExecutor(
                                catalogRegistry)));
        org.pangrova.coordinator.query.execution.dispatch.task.ClusteringStatementTasks.register(
                tasks, controlledMaintenance);
        // CALL procedure
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.CallStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.CallProcedureTask(
                        catalogRegistry, controlledMaintenance, dispatcher));
        // Views
        tasks.put(org.pangrova.parser.api.ast.statement.CreateViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.CreateViewTask(catalogRegistry));
        tasks.put(org.pangrova.parser.api.ast.statement.DropViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.DropViewTask(catalogRegistry));
        tasks.put(org.pangrova.parser.api.ast.statement.ShowViewsStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.ShowViewsTask(catalogRegistry));
        // SHOW metadata (redirects to system table queries)
        return new org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory(tasks);
    }

    private void registerStreamTasks() {
        if (!config.streamingEnabled()
                || !(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority)) {
            return;
        }
        var loader = StreamingBootstrap.class.getClassLoader();
        var sources = org.pangrova.streaming.coordinator.CdcSourceRegistry.discover(loader);
        var converters = org.pangrova.streaming.cdc.CdcRecordConverterRegistry.discover(loader);
        java.util.function.Function<StatementExecutionContext, org.pangrova.streaming.coordinator.StreamDdlExecutor>
                stream = context -> new org.pangrova.streaming.coordinator.StreamDdlExecutor(
                        new org.pangrova.streaming.coordinator.StreamDdlContext(
                                new MetaStreamDefinitions(context, authority, sourceObjects), converters, sources));
        java.util.function.Function<String, org.pangrova.coordinator.streaming.enums.EventWorkerCapacity> capacity =
                tenant -> streamingBootstrap == null
                        ? org.pangrova.coordinator.streaming.enums.EventWorkerCapacity.UNOBSERVED
                        : streamingBootstrap.eventWorkerCapacity(tenant);
        metadataFactory.registerTask(org.pangrova.parser.api.ast.statement.stream.CreateStreamStatement.class,
                (stmt, ctx) -> new org.pangrova.coordinator.query.execution.dispatch.task.stream.CreateStreamTask(
                        stream.apply(ctx)).execute(stmt, ctx));
        metadataFactory.registerTask(org.pangrova.parser.api.ast.statement.stream.AlterStreamStatement.class,
                (stmt, ctx) -> new org.pangrova.coordinator.query.execution.dispatch.task.stream.AlterStreamTask(
                        stream.apply(ctx)).execute(stmt, ctx));
        metadataFactory.registerTask(org.pangrova.parser.api.ast.statement.stream.DropStreamStatement.class,
                (stmt, ctx) -> new org.pangrova.coordinator.query.execution.dispatch.task.stream.DropStreamTask(
                        stream.apply(ctx)).execute(stmt, ctx));
        metadataFactory.registerTask(org.pangrova.parser.api.ast.statement.stream.ShowStreamsStatement.class,
                (stmt, ctx) -> new org.pangrova.coordinator.query.execution.dispatch.task.stream.ShowStreamsTask(
                        stream.apply(ctx)).execute(stmt, ctx));
        metadataFactory.registerTask(org.pangrova.parser.api.ast.statement.stream.DescribeStreamStatement.class,
                (stmt, ctx) -> new org.pangrova.coordinator.query.execution.dispatch.task.stream.DescribeStreamTask(
                        stream.apply(ctx), capacity).execute(stmt, ctx));
    }

    private void registerDynamicTableTasks(
            org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory, CtasTask ctas) {
        org.pangrova.coordinator.materialization.MaterializationKernelFactory kernels =
                org.pangrova.server.coordinator.assembly.materialization.MaterializationDdlRegistrar.register(
                        factory,
                        metadataBootstrap.materializationRepository(),
                        metadataBootstrap.materializationCatalog(),
                        metadataBootstrap.catalogRegistry(),
                        Objects.requireNonNull(coordinationService,
                                "Materialization execution authority"),
                        ctas,
                        this::compiler,
                        metadataDataSource,
                        accessControl);
        this.materializationKernels = kernels;
    }

    org.pangrova.coordinator.materialization.MaterializationKernelFactory materializationKernels() {
        return materializationKernels;
    }


    SqlCompiler compiler() {
        return compiler;
    }

    CoordinatorResultService resultService() {
        return resultService;
    }

    private static void registerBranchTasks(
            org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory,
            CatalogRegistry catalogRegistry, AccessControl accessControl) {
        var branchDeps = new org.pangrova.coordinator.ai.branch.BranchDdlContext(catalogRegistry, accessControl);
        var branchExecutor = new org.pangrova.coordinator.ai.branch.BranchDdlExecutor(branchDeps);
        factory.registerTask(org.pangrova.parser.api.ast.statement.UseBranchStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.branch.UseBranchTask(branchExecutor));
        factory.registerTask(org.pangrova.parser.api.ast.statement.CreateBranchStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.branch.CreateBranchTask(branchExecutor));
        factory.registerTask(org.pangrova.parser.api.ast.statement.DropBranchStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.branch.DropBranchTask(branchExecutor));
        factory.registerTask(org.pangrova.parser.api.ast.statement.CreateTagStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.branch.CreateTagTask(branchExecutor));
        factory.registerTask(org.pangrova.parser.api.ast.statement.DropTagStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.branch.DropTagTask(branchExecutor));

    }

    private void registerStorageProfileTasks(
            org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory,
            AccessControl authorization) {
        if (fileServices == null) {
            return;
        }
        var registry = fileServices.profiles();
        factory.registerTask(org.pangrova.parser.api.ast.statement.CreateStorageProfileStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.storage.CreateStorageProfileTask(registry));
        factory.registerTask(org.pangrova.parser.api.ast.statement.DropStorageProfileStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.storage.DropStorageProfileTask(registry));
        factory.registerTask(org.pangrova.parser.api.ast.statement.ShowStorageProfilesStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.storage.ShowStorageProfilesTask(
                        registry, authorization));
    }

    private void registerFileSpaceTasks(
            org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory factory,
            AccessControl authorization,
            org.pangrova.security.audit.AuditEventEmitter auditOutput) {
        if (fileServices == null) {
            return;
        }
        var registry = fileServices.spaces();
        var audit = new org.pangrova.coordinator.query.audit.FileSpaceAuditEmitter(auditOutput::emit);
        org.pangrova.coordinator.query.execution.dispatch.task.file.VolumeTasks.register(
                factory, registry, authorization, audit);
        var access = fileSpaceAccessService(authorization, auditOutput);
        var client = access == null ? null
                : org.pangrova.file.worker.WorkerFileClient
                        .create(config.internalAuthSecret());
        org.pangrova.coordinator.query.execution.dispatch.task.file.StageTasks.register(
                factory, registry, authorization, audit);
        factory.registerTask(org.pangrova.parser.api.ast.statement.ListStageStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.file.ListStageTask(
                        access, client));
        factory.registerTask(org.pangrova.parser.api.ast.statement.RemoveStageStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.file.RemoveStageTask(
                        access, client, client));
    }

    private org.pangrova.file.access.FileSpaceAccessService fileSpaceAccessService(
            AccessControl authorization, org.pangrova.security.audit.AuditEventEmitter auditOutput) {
        if (authorization == null || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            return null;
        }
        var context = org.pangrova.file.access.FileSpaceAccessService.FileSpaceAccessContext
                .of(System.getProperty("pangrova.files.managed-storage-profile", ""),
                        () -> workerManager == null ? java.util.List.of()
                                : workerManager.getActiveWorkers().stream()
                                        .map(worker -> "http://" + worker.host() + ":"
                                                + worker.httpPort())
                                        .toList(),
                        new org.pangrova.file.access.FileGrantAudit(auditOutput::emit),
                        config.internalAuthSecret(), fileServices.subjects());
        return new org.pangrova.file.access.FileSpaceAccessService(fileServices.spaces(),
                fileServices.profiles(), authorization, context);
    }

    Consumer<String> buildWriteCompleteCallback(MaintenanceScheduler ms) {
        if (ms == null) {
            return null;
        }
        return table -> ms.onWriteComplete(
                table, new org.pangrova.connector.api.write.WriteResult(
                        table, 0, 0, 0, 0, java.time.Instant.now()));
    }

    org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl originalResultRecoveryProvider() {
        if (shuffleSession instanceof org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl provider) {
            return provider;
        }
        throw new IllegalStateException("Installed Shuffle provider cannot observe exact original partitions");
    }

    void closeShuffleSession() {
        if (shuffleSession != null) {
            shuffleSession.close();
            shuffleSession = null;
        }
    }

    RemoteTaskDispatcher remoteTaskDispatcher() { return remoteTaskDispatcher; }

    private WorkerManager requireWorkerManager() {
        return java.util.Objects.requireNonNull(
                workerManager, "query execution WorkerManager is not initialized");
    }

    private SemanticViewOperations semanticViews(StatementExecutionContext context) {
        if (!(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority)) {
            throw new IllegalStateException("Semantic Views require a statement-scoped Meta authority");
        }
        var session = context.session();
        var selected = authority.semanticAccess(session.userIdentity(), session.tenantId());
        return SemanticViewService.forStatement(
                new MetaSemanticViewStore(selected, sourceObjects.map(SemanticDefinitionObjects::new), context),
                selected);
    }

    private void registerSecurityTasks() {
        SecurityAdministrationBootstrap.registerPrivileges(metadataFactory, config,
                metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority
                        ? Optional.of(authority::privilegeAdministration) : Optional.empty());
        SecurityAdministrationBootstrap.registerTenants(metadataFactory, config,
                metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority
                        ? Optional.of(authority.tenantAdministration()) : Optional.empty());
    }

    private void registerMetaGovernanceTasks() {
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority) {
            new MetaIndexDeclarations(authority, metaCatalogProjection, metaSecrets).register(metadataFactory);
            new MetaColumnTags(authority, metaCatalogProjection, metaSecrets).register(metadataFactory);
            MetaQualityRules.register(metadataFactory, authority, metaCatalogProjection,
                    sourceObjects, manualReads, config.role().isMaintenance() && moduleBootstrap != null
                            ? Optional.of(moduleBootstrap::validateQualitySchedule) : Optional.empty());
        }
    }

    private void registerSemanticViewTasks(MetadataExecutionFactory factory) {
        factory.registerTask(
                org.pangrova.parser.api.ast.statement.CreateSemanticViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.semanticview.CreateSemanticViewTask(
                        this::semanticViews));
        factory.registerTask(
                org.pangrova.parser.api.ast.statement.PublishSemanticViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.semanticview.PublishSemanticViewTask(
                        this::semanticViews));
        factory.registerTask(
                org.pangrova.parser.api.ast.statement.ShowSemanticViewsStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.semanticview.ShowSemanticViewsTask(
                        this::semanticViews));
    }
}
