package org.pangrova.server.coordinator.bootstrap;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;


import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.execution.split.StageSplitSource;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.CopySourceTaskBinder;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.ShowCatalogsTask;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowTablesTask;
import org.pangrova.coordinator.query.execution.dispatch.task.catalog.ShowSchemasTask;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.parser.api.ast.ShowSchemasStatement;
import org.pangrova.parser.api.ast.statement.ShowTablesStatement;
import org.pangrova.coordinator.scheduler.placement.CacheAffinityAssigner;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.speculation.SpeculativeStageHandler;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.query.dispatch.StatementCompletionListener;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.semantic.version.SemanticViewService;
import org.pangrova.query.dispatch.StatementExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory;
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

    static CatalogRegistry statementCatalog(MetadataBootstrap metadata, MetaCatalogDeploymentProjection projection) {
        if (metadata == null) return null;
        if (projection == null) return metadata.catalogRegistry();
        metadata.catalogRegistry().requireDeploymentOwner(projection);
        return null;
    }

    private final CoordinatorBootstrapConfig config;
    private final TracingProvider tracingProvider;
    private final AccessControl accessControl;
    private final MetadataBootstrap metadataBootstrap;
    private final ModuleIntegrationBootstrap moduleBootstrap;
    private final HighAvailabilityCoordinationService coordinationService;
    private final org.pangrova.shuffle.api.ShuffleExecutionOwnerResolver shuffleOwnerResolver;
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
    private final org.pangrova.ai.control.model.AiModelRegistry aiModelRegistry;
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
    private java.util.function.Supplier<MetaBlobGenesis> originalBlobControls;
    void configureOriginalSqlBlob(java.util.function.Supplier<MetaBlobGenesis> original) {
        if(originalBlobControls!=null)throw new IllegalStateException("Original SQL Blob controls already installed");
        originalBlobControls=java.util.Objects.requireNonNull(original);
    }
    private MetaCatalogDeploymentProjection metaCatalogProjection;
    private org.pangrova.security.api.secret.SecretResolver metaSecrets;
    private org.pangrova.governance.api.audit.GovernanceAuditTrail metaGovernanceAudit;

    /** Binds the durable Meta audit owner shared by rule, tag and execution governance. */
    void configureMetaGovernanceAudit(
            org.pangrova.governance.api.audit.GovernanceAuditTrail audit) {
        if (metadataFactory != null || metaGovernanceAudit != null) {
            throw new IllegalStateException("Meta governance audit must be selected before task registration");
        }
        metaGovernanceAudit = Objects.requireNonNull(audit, "audit");
    }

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
    private Optional<MetaIcebergNativeMembership> nativeProofReader = Optional.empty();
    void configureNativeProofReader(Optional<MetaIcebergNativeMembership> reader) {
        if (metadataFactory != null || nativeProofReader.isPresent()) {
            throw new IllegalStateException("Original native proof reader must be selected before task registration");
        }
        nativeProofReader = Objects.requireNonNull(reader);
    }
    private WorkerManager workerManager;
    private MetaExternalRegistrationTask.Deployment externalRegistrations;
    private MetaPaimonPrivateCreation paimonPrivateCreation;
    private java.util.function.BiFunction<StatementExecutionContext,
            org.pangrova.metastore.client.MaterializationReaderClient.Request,
            org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> materializationDependencyReader;

    private java.util.function.BiConsumer<StatementExecutionContext, MetaMaterializationIntervalRead.Admitted> materializationIntervalRegistrar;

    private java.util.function.BiConsumer<StatementExecutionContext,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> materializationOrdinaryWriterRegistrar;

    void configureMaterializationOrdinaryWriterRegistrar(
            java.util.function.BiConsumer<StatementExecutionContext,
                    org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> registrar) {
        if (metadataFactory != null || materializationOrdinaryWriterRegistrar != null) {
            throw new IllegalStateException("Original materialization writer registrar must precede task registration");
        }
        materializationOrdinaryWriterRegistrar = Objects.requireNonNull(registrar);
    }

    void configureMaterializationIntervalRegistrar(
            java.util.function.BiConsumer<StatementExecutionContext, MetaMaterializationIntervalRead.Admitted> registrar) {
        if (metadataFactory != null || materializationIntervalRegistrar != null) {
            throw new IllegalStateException("Materialization interval registrar must be bound before SQL task registration");
        }
        materializationIntervalRegistrar = Objects.requireNonNull(registrar);
    }

    void configureMaterializationDependencyReader(java.util.function.BiFunction<StatementExecutionContext,
            org.pangrova.metastore.client.MaterializationReaderClient.Request,
            org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> reader) {
        if (metadataFactory != null || materializationDependencyReader != null) {
            throw new IllegalStateException("Materialization dependency reader must be bound before SQL task registration");
        }
        materializationDependencyReader = Objects.requireNonNull(reader);
    }


    void configurePaimonPrivateCreation(MetaPaimonPrivateCreation creation) {
        if (metadataFactory != null || paimonPrivateCreation != null) {
            throw new IllegalStateException("Private Paimon creation must be bound before SQL task registration");
        }
        paimonPrivateCreation = Objects.requireNonNull(creation);
    }
    private Optional<CoordinatorNativeIndexOutputDeployment> nativeIndexOutput = Optional.empty();

    private Optional<MetaIndexDeclarations.GeneratedInput> generatedInput = Optional.empty();
    private Optional<MetaIndexDeclarations.LanceInput> lanceInput = Optional.empty();

    void configureLanceIndex(MetaIndexDeclarations.LanceInput input) {
        if (metadataFactory != null || lanceInput.isPresent()) {
            throw new IllegalStateException("Lance index authority must be bound once before SQL registration");
        }
        lanceInput = Optional.of(input);
    }

    void configureNativeIndexOutput(CoordinatorNativeIndexOutputDeployment deployment,
            Optional<MetaIndexDeclarations.GeneratedInput> input) {
        if (metadataFactory != null || nativeIndexOutput.isPresent()) {
            throw new IllegalStateException("Native index output must be installed before task admission");
        }
        nativeIndexOutput = Optional.of(Objects.requireNonNull(deployment));
        generatedInput = Objects.requireNonNull(input);
    }

    void configureExternalRegistrations(MetaExternalRegistrationTask.Deployment deployment) {
        if (metadataFactory != null || externalRegistrations != null) {
            throw new IllegalStateException("External registration roles are already frozen");
        }
        externalRegistrations = Objects.requireNonNull(deployment);
    }

    private MetadataExecutionFactory metadataFactory;
    private SqlCompiler compiler;
    private CoordinatorResultService resultService;

    private final QueryFileServices fileServices;
    private final Optional<org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions> copySourceReads;

    // This internal composition root binds the exact optional execution owners.
    @SuppressWarnings("checkstyle:ParameterNumber")
    QueryExecutionBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                         AccessControl accessControl, MetadataBootstrap metadataBootstrap,
                         ModuleIntegrationBootstrap moduleBootstrap,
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
                         org.pangrova.ai.control.model.AiModelRegistry aiModelRegistry,
                         org.pangrova.shuffle.api.ShuffleExecutionOwnerResolver shuffleOwnerResolver,
                         org.pangrova.security.audit.AuditEventEmitter auditEmitter,
                         org.pangrova.query.api.session.SqlSessionStore sqlSessions,
                         QueryFileServices fileServices,
                         Optional<org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions> copySourceReads) {
        this.config = config;
        this.tracingProvider = tracingProvider;
        this.accessControl = accessControl;
        this.metadataBootstrap = metadataBootstrap;
        this.moduleBootstrap = moduleBootstrap;
        this.coordinationService = coordinationService;
        this.shuffleOwnerResolver = shuffleOwnerResolver;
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
        this.aiModelRegistry = aiModelRegistry;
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
        rtd.setControlEpochSupplier(Objects.requireNonNull(metaControlEpoch, "Meta execution authority"));
        if (coordinationService != null) {
            rtd.setExecutionOwnerResolver(executionId -> {
                var anchor = coordinationService.requireExecutionAnchor(executionId);
                return new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                        anchor.ownerId(), anchor.ownerIncarnation(),
                        anchor.fencingToken());
            });
        }
        rtd.setMetaTaskSelectionEmitter(Objects.requireNonNull(metaTaskSelectionEmitter, "Meta task selection"));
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
                // The scheduler treats this port as a generic write authority. A Meta writer owns
                // the approved handle for its exact statement, independent of serving cache handles.
                statementCatalog(metadataBootstrap, metaCatalogProjection),
                moduleBootstrap != null ? moduleBootstrap.getLineageEmitter() : null,
                config.effectiveTaskTimeoutSeconds(),
                config.adaptiveQueryEnabled()
                        ? org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.ENABLED
                        : org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.DISABLED,
                shuffleSession, coordinationService,
                coordinationService != null ? config.coordinatorId() : null,
                stateJournal,
                stageReads,
                embeddingModelRegistry, aiModelRegistry, publishedReads, generatedValueReads,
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
                queryDispatcherRef, this.resultService, reserveStatement);
        var qd = new QueryDispatcher(deps, dispatcher, tracingProvider, writeAuthoritySupplier, originalSdkWrites);
        if (writeCommitTracker != null) {
            qd.setWriteCommitTracker(writeCommitTracker);
        }
        queryDispatcherRef.set(qd);
        return qd;
    }

    private StatementDispatcher buildStatementDispatcher(
            AtomicReference<QueryDispatcher> queryDispatcherRef,
            CoordinatorResultService resultSvc, Predicate<QueryStateMachine> reserveStatement) {
        if (metaCatalogAuthority != null && (reserveStatement == null || accessControl == null)) {
            throw new IllegalStateException("Meta statements require access control and QueryJournal");
        }
        if (metaCatalogAuthority == null) {
            if (sqlSessions instanceof MetaSqlSessionStore || metadataBootstrap != null) {
                throw new IllegalStateException("Meta statements require the catalog ACL authority");
            }
            return null;
        }
        if (metadataBootstrap != null) {
            metadataBootstrap.catalogRegistry().requireDeploymentOwner(metaCatalogProjection);
        }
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
            var publication = new MetaCatalogPublicationTask(authority, metaCatalogProjection,
                    Optional.ofNullable(metadataBootstrap).map(MetadataBootstrap::catalogRegistry));
            tasks.put(org.pangrova.parser.api.ast.CreateCatalogStatement.class, publication);
            tasks.put(org.pangrova.parser.api.ast.statement.AlterCatalogStatement.class, publication);
            tasks.put(org.pangrova.parser.api.ast.statement.DropCatalogStatement.class, publication);
            var paimon = new MetaPaimonTables(authority, metaCatalogProjection, metaSecrets,
                    config.core().pluginDirectory());
            tasks.put(org.pangrova.parser.api.ast.statement.CreateTableStatement.class,
                    new MetaCreateTableTask(authority, metaCatalogProjection, metaSecrets,
                            config.core().pluginDirectory(), new MetaPaimonCreateTask(paimon),
                            new MetaLanceCreation(metaCatalogProjection, config.core().pluginDirectory(),
                                    requireWorkerManager()::getActiveWorkers,
                                    () -> new NativeDatasetControlClient(config.internalAuthSecret())),
                            paimonPrivateCreation));
            authority.protectedLance().ifPresent(role -> role.bindManifestControl(
                    new org.pangrova.coordinator.metadata.OrdinaryPublicationStorage(metaSecrets),
                    () -> new NativeDatasetControlClient(config.internalAuthSecret())));
            var lifecycle = new MetaTableLifecycle(authority, metaCatalogProjection);
            tasks.put(org.pangrova.parser.api.ast.statement.CreateSchemaStatement.class, lifecycle);
            tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.RenameTable.class, lifecycle);
            tasks.put(org.pangrova.parser.api.ast.statement.DropTableStatement.class, lifecycle);
            tasks.put(org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn.class,
                    new MetaPaimonAlterTask(paimon));
            tasks.put(org.pangrova.parser.api.ast.statement.DescribeTableStatement.class,
                    new MetaDescribeTask(authority, metaCatalogProjection, metaSecrets, config.core().pluginDirectory()));
        }
        if (metadataBootstrap != null && moduleBootstrap != null) {
            registerCatalogTasks(tasks, metadataBootstrap.catalogRegistry(), queryDispatcherRef::get);
        }
        metadataFactory = new MetadataExecutionFactory(tasks);
        if (metadataBootstrap != null) {
            registerBranchTasks(metadataFactory, metadataBootstrap.catalogRegistry(), accessControl);
        }
        registerSecurityTasks();
        registerMetaGovernanceTasks();
        registerSemanticViewTasks(metadataFactory);
        registerStreamTasks();
        registerDataCatalogTasks(queryDispatcherRef);
        var materializations = metaMaterializations();
        var writers = Optional.ofNullable(writeCommitTracker).flatMap(tracker -> tracker.managedInserts());
        var plans = writers.map(writer -> {
            var dispatch = nativeDmlDispatch(queryDispatcherRef);
            var host = materializations.map(tasksForViews -> tasksForViews.plans(dispatch, writer))
                    .orElseGet(() -> PlanExecutionFactory.managedInsert(dispatch, writer));
            return stageImportWrites == null ? host : host.withStageAdmission(stageImportWrites);
        });
        materializations.ifPresent(tasksForViews -> tasksForViews.register(metadataFactory, plans));
        if (plans.isPresent()) {
            return statementDispatcher(resultSvc, reserveStatement,
                    List.of(metadataFactory, plans.orElseThrow()), List.of());
        }
        return statementDispatcher(resultSvc, reserveStatement, List.of(metadataFactory), List.of());
    }

    static ShowSchemasTask managedSchemas(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection) {
        var names = new MetaCatalogNameListing(catalogs, projection);
        return new ShowSchemasTask((statement, session) -> names.schemaRows(
                session.userIdentity(), session.tenantId(), statement.catalogName()));
    }

    static ShowTablesTask managedTables(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection) {
        var names = new MetaCatalogNameListing(catalogs, projection);
        return new ShowTablesTask((statement, session) -> {
            var target = ShowDescribeExecutor.tableNamespace(statement, session);
            return names.tableRows(session.userIdentity(), session.tenantId(), target.catalog(), target.schema());
        });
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
        if (aiModelRegistry != null) {
            AiModelTaskRegistrar.register(metadataFactory, aiModelRegistry, requireWorkerManager());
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
                    exportSourceCompiler("Feature compilation", queryDispatcherRef));
            org.pangrova.coordinator.feature.FeatureViewMetadataTasks.register(
                    metadataFactory, featureViewService);
        }
        if (trainingDatasetServiceFactory != null) {
            trainingDatasetService = trainingDatasetServiceFactory.apply(
                    exportSourceCompiler("Training Dataset compilation", queryDispatcherRef));
            org.pangrova.coordinator.feature.TrainingDatasetMetadataTasks.register(
                    metadataFactory, trainingDatasetService);
        }
    }

    /** The sole authenticated compiler also exposes retrieval intents frozen for an export source. */
    private static org.pangrova.coordinator.feature.FeatureSourceCompiler exportSourceCompiler(
            String purpose, AtomicReference<QueryDispatcher> queryDispatcherRef) {
        return new org.pangrova.coordinator.feature.FeatureSourceCompiler() {
            private QueryDispatcher dispatcher() {
                QueryDispatcher dispatcher = queryDispatcherRef.get();
                if (dispatcher == null) {
                    throw new IllegalStateException(
                            "QueryDispatcher not initialized for authenticated " + purpose);
                }
                return dispatcher;
            }

            @Override
            public org.pangrova.planner.analysis.AuthorizedRelation compile(String sql,
                    org.pangrova.query.api.session.QuerySession actor,
                    java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                            org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selections,
                    java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                            org.pangrova.connector.api.metadata.SourceCatalogDeployment> metadataOnlyDeployments) {
                return dispatcher().compileAuthorizedRelation(sql, actor, selections, metadataOnlyDeployments);
            }

            @Override
            public CompiledSource compileHistory(String sql, org.pangrova.query.api.session.QuerySession actor,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName name,
                    org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeHistoryBase base) {
                var relation = dispatcher().compileAuthorizedEventHistory(sql, actor, name, base);
                return new CompiledSource(relation, java.util.List.of());
            }

            @Override
            public CompiledSource compileForExport(String sql,
                    org.pangrova.query.api.session.QuerySession actor,
                    java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                            org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selections,
                    java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                            org.pangrova.connector.api.metadata.SourceCatalogDeployment> metadataOnlyDeployments) {
                var compiled = dispatcher().compileAuthorizedExportSource(
                        sql, actor, selections, metadataOnlyDeployments);
                return new CompiledSource(compiled.relation(), compiled.frozenRetrievals());
            }
        };
    }

    private void registerCatalogTasks(Map<Class<? extends Statement>, MetadataTask<?>> tasks,
            CatalogRegistry catalogRegistry, java.util.function.Supplier<QueryDispatcher> dispatcher) {
        var controlledMaintenance = moduleBootstrap.controlledMaintenance(catalogRegistry, config.coordinatorId());
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority) {
            controlledMaintenance.installManagedBlobExpiration(new MetaManagedBlobExpiration(authority,
                    metaCatalogProjection, config.core().pluginDirectory()));
        }
        if (config.internalAuthSecret() != null && !config.internalAuthSecret().isBlank()) {
            controlledMaintenance.setReclusterDispatcher(
                    new org.pangrova.coordinator.clustering.WorkerReclusterDispatcher(
                            requireWorkerManager()::getActiveWorkers, config.internalAuthSecret()));
        }
        if (auditEmitter != null) {
            var audit = new org.pangrova.coordinator.query.audit.TableControlAuditEmitter(auditEmitter);
            controlledMaintenance.setTableControlAudit(audit);
            metadataBootstrap.addMetadataListener(audit);
        }
        var maintenanceExecutor = new org.pangrova.coordinator.query.statement.MaintenanceExecutor(
                controlledMaintenance);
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
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority) {
            tasks.put(org.pangrova.parser.api.ast.statement.ShowClusteringStatusStatement.class,
                    new MetaClusteringStatusTask(authority, metaCatalogProjection, metaSecrets, nativeProofReader));
        }
        // CALL procedure
        tasks.put(org.pangrova.parser.api.ast.statement.maintenance.CallStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.CallProcedureTask(
                        catalogRegistry, controlledMaintenance, dispatcher,
                        metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority
                                ? new MetaOriginalSqlBlobRead(authority,metaCatalogProjection,originalBlobControls,config.core().pluginDirectory())
                                : (table,version,window,context,session,provider)->java.util.Optional.empty()));
        // Views
        tasks.put(org.pangrova.parser.api.ast.statement.CreateViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.CreateViewTask(catalogRegistry));
        tasks.put(org.pangrova.parser.api.ast.statement.DropViewStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.DropViewTask(catalogRegistry));
        tasks.put(org.pangrova.parser.api.ast.statement.ShowViewsStatement.class,
                new org.pangrova.coordinator.query.execution.dispatch.task.ShowViewsTask(catalogRegistry));
    }

    private void registerStreamTasks() {
        if (!config.streamingEnabled()
                || !(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority)) {
            return;
        }
        var loader = MetaStreamDefinitions.class.getClassLoader();
        var sources = org.pangrova.streaming.coordinator.CdcSourceRegistry.discover(loader);
        var converters = org.pangrova.streaming.cdc.CdcRecordConverterRegistry.discover(loader);
        java.util.function.Function<StatementExecutionContext, org.pangrova.streaming.coordinator.StreamDdlExecutor>
                stream = context -> new org.pangrova.streaming.coordinator.StreamDdlExecutor(
                        new org.pangrova.streaming.coordinator.StreamDdlContext(
                                new MetaStreamDefinitions(context, authority, sourceObjects), converters, sources));
        java.util.function.Function<String, org.pangrova.coordinator.streaming.enums.EventWorkerCapacity> capacity =
                // A query process cannot infer a maintenance dispatch pool from local Worker membership.
                tenant -> org.pangrova.coordinator.streaming.enums.EventWorkerCapacity.UNOBSERVED;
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
        var refresh = access == null ? null : new org.pangrova.file.directory.StageDirectoryRefreshService(
                fileServices::directory, access, client, authorization);
        org.pangrova.coordinator.query.execution.dispatch.task.file.StageTasks.register(
                factory, registry, authorization, audit, refresh);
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

    private Optional<MetaMaterializations> metaMaterializations() {
        if (!(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority)) return Optional.empty();
        if (materializationDependencyReader == null || materializationIntervalRegistrar == null
                || materializationOrdinaryWriterRegistrar == null) {
            return Optional.of(new MetaMaterializations(authority, metaCatalogProjection, metaSecrets, sourceObjects));
        }
        return Optional.of(new MetaMaterializations(authority, metaCatalogProjection, metaSecrets, sourceObjects,
                materializationDependencyReader, nativeProofReader, materializationIntervalRegistrar,
                materializationOrdinaryWriterRegistrar));
    }

    private void registerMetaGovernanceTasks() {
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority) {
            var indexDeclarations = new MetaIndexDeclarations(authority, metaCatalogProjection, metaSecrets,
                    () -> config.role().isMaintenance() ? Optional.ofNullable(moduleBootstrap)
                            .map(ModuleIntegrationBootstrap::getMetaScalar) : Optional.empty(),
                    nativeIndexOutput, nativeProofReader, generatedInput, lanceInput);
            indexDeclarations.register(metadataFactory);
            if (config.role().isMaintenance() && config.indexingEnabled() && moduleBootstrap != null
                    && moduleBootstrap.getMetaScalar() != null) {
                moduleBootstrap.startMetaScalarReconciliation(indexDeclarations);
            }
            org.pangrova.governance.runtime.classification.ColumnTagService tagEvents = null;
            if (metaGovernanceAudit != null) {
                tagEvents = org.pangrova.governance.runtime.classification.ColumnTagService.listenerOnly();
                tagEvents.addListener(new org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy(
                        new MetaAuditConfigStore(metaGovernanceAudit)));
            }
            new MetaColumnTags(authority, metaCatalogProjection, metaSecrets, tagEvents).register(metadataFactory);
            MetaQualityRules.register(metadataFactory, authority, metaCatalogProjection,
                    sourceObjects, manualReads, config.role().isMaintenance() && moduleBootstrap != null
                            ? Optional.of(moduleBootstrap::validateQualitySchedule) : Optional.empty(),
                    Optional.ofNullable(metaGovernanceAudit));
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
