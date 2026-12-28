package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.indexing.ddl.OfficialIndexPublicationExecutor;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessTaskRole;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.server.coordinator.http.endpoint.TrainingDatasetsResource;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;

import org.pangrova.coordinator.query.statement.IssuedCompactionStages;

import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;

import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.LanceWorkerStageOperations;

import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import org.pangrova.coordinator.query.scheduling.CoordinatorSpeculativeWorkerInventory;
import org.pangrova.coordinator.query.scheduling.CoordinatorSpeculativeQueryInventory;
import org.pangrova.coordinator.query.scheduling.CoordinatorSpeculativeTaskRegistry;
import org.pangrova.coordinator.query.scheduling.CoordinatorSpeculativeAttemptCanceller;
import org.pangrova.coordinator.query.scheduling.CoordinatorSpeculativeAttemptDispatcher;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ExecutorService;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;
import org.pangrova.query.lifecycle.QueryTimeoutScheduler;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.scheduler.placement.CacheAffinityAssigner;
import org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine;
import org.pangrova.query.api.stage.StageCompletionCallback;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.api.retry.TaskRetryAdmission;
import org.pangrova.scheduler.speculation.DuplicateTaskResolver;
import org.pangrova.scheduler.speculation.SpeculationConfig;
import org.pangrova.scheduler.speculation.SpeculativeStageHandler;
import org.pangrova.scheduler.speculation.SpeculativeTaskLauncher;
import org.pangrova.scheduler.speculation.StragglerDetector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.server.coordinator.bootstrap.query.audit.QueryAuditServices;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.query.api.state.CommittedTaskIssuanceReader;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.protocol.transport.TransportServerLifecycle;
import org.apache.arrow.memory.BufferAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Bootstraps the query subsystem via modular configuration. */
final class QueryBootstrap {

    private org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts nativeReadReceiptPorts =
            new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts();

    /** Binds the late Native exact read-receipt authority before execution wiring starts. */
    void setNativeReadReceiptPorts(
            org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts ports) {
        this.nativeReadReceiptPorts = java.util.Objects.requireNonNull(ports, "ports must not be null");
    }

    private static final Logger LOG = LoggerFactory.getLogger(QueryBootstrap.class);
    private static final long EXECUTOR_DRAIN_TIMEOUT_MILLIS = 5_000;

    private final CoordinatorBootstrapConfig config;
    private final TracingProvider tracingProvider;
    private final MetricsProvider metricsProvider;
    private final AccessControl accessControl;
    private final MetadataBootstrap metadataBootstrap;
    private final ModuleIntegrationBootstrap moduleBootstrap;
    private final javax.sql.DataSource metadataDataSource;
    private final StreamingBootstrap streamingBootstrap;
    private final HighAvailabilityCoordinationService coordinationService;
    private final QueryDurableRecovery durableRecovery;
    private final org.pangrova.security.api.secret.SecretResolver secretResolver;
    private final org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores dataCatalogStores;
    private final CoordinatorJdbcStores jdbcStores;
    private final java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority;
    private org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole blobFlightRole;

    void configureBlobFlight(org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole verified) {
        if (blobFlightRole != null || trainingDatasetReads != null) {
            throw new IllegalStateException("Blob Flight must be bound before Dataset query startup");
        }
        blobFlightRole = java.util.Objects.requireNonNull(verified);
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole ossBlobRestRole;

    void configureOssBlobRest(org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole role) {
        if (ossBlobRestRole != null || trainingDatasetReads != null) {
            throw new IllegalStateException("Public OSS Blob must bind before Dataset query startup");
        }
        ossBlobRestRole = java.util.Objects.requireNonNull(role);
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole ossBlobFlightRole;

    void configureOssBlobFlight(org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole role) {
        if (ossBlobRestRole == null || ossBlobFlightRole != null || trainingDatasetReads != null) {
            throw new IllegalStateException("OSS Blob Flight must bind its own evidence before Dataset query startup");
        }
        ossBlobFlightRole = java.util.Objects.requireNonNull(role);
    }

    private org.pangrova.protocol.catalog.LanceOssTensorReadQualification ossTensorRole;
    private MetaSqlSessionMembership metaSqlSessionMembership;
    private final QueryFileServices fileServices;
    private MetaQueryJournalLifecycle.Authority metaQueryJournal;
    private WorkerRegistry metaWorkerRegistry;
    private java.util.function.LongSupplier metaControlEpoch;

    @FunctionalInterface
    interface MetaTaskEmitterFactory {
        org.pangrova.coordinator.scheduler.MetaTaskSelectionEmitter create(
                CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes);
    }

    private MetaTaskEmitterFactory metaTaskEmitterFactory;
    private org.pangrova.metadata.api.catalog.CatalogMetadataAuthority metaCatalogAuthority;

    private org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection metaCatalogProjection;

    private java.util.Optional<MetaSourceObjects> sourceObjects;
    private org.pangrova.transport.client.FlightResultFetcher qualityResults;
    private org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.Manual qualityReads;

    void configureMetaCatalogAuthority(
            org.pangrova.metadata.api.catalog.CatalogMetadataAuthority authority,
            org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection projection,
            java.util.Optional<MetaSourceObjects> definitions) {
        if (metaCatalogAuthority != null || queryManager != null) {
            throw new IllegalStateException("Meta catalog metadata authority must be bound before query startup");
        }
        sourceObjects = java.util.Objects.requireNonNull(definitions, "definitions");
        metaCatalogProjection = java.util.Objects.requireNonNull(projection, "projection");
        metaCatalogAuthority = java.util.Objects.requireNonNull(authority, "authority");
    }

    org.pangrova.metadata.api.catalog.CatalogMetadataAuthority metaCatalogAuthority() {
        return metaCatalogAuthority;
    }

    QueryFileServices fileServices() {
        return fileServices;
    }

    void configureMetaSqlSessionStore(MetaSqlSessionMembership membership) {
        if (metaSqlSessionMembership != null || sqlSessions != null) {
            throw new IllegalStateException("Meta SQL session store must be bound before query startup");
        }
        metaSqlSessionMembership = java.util.Objects.requireNonNull(membership, "metaSqlSessionMembership");
    }

    /** Selects the Meta QueryJournal accepted-assignment authority before query startup. */
    void configureMetaQueryJournal(MetaQueryJournalLifecycle.Authority provider) {
        if (metaQueryJournal != null || queryManager != null) {
            throw new IllegalStateException("Meta QueryJournal provider must be bound before query startup");
        }
        metaQueryJournal = java.util.Objects.requireNonNull(provider, "metaQueryJournal");
    }

    /** Selects the Meta execution-route control epoch and exact task-selection emission before dispatch. */
    void configureMetaTaskAuthority(java.util.function.LongSupplier controlEpoch,
            MetaTaskEmitterFactory emitterFactory) {
        if (metaControlEpoch != null || queryManager != null) {
            throw new IllegalStateException("Meta task authority must be bound before query startup");
        }
        metaControlEpoch = java.util.Objects.requireNonNull(controlEpoch, "controlEpoch");
        metaTaskEmitterFactory = java.util.Objects.requireNonNull(emitterFactory, "emitterFactory");
    }

    /** Selects the authoritative Meta WorkerRegistry before QueryBootstrap startup. */
    void configureMetaWorkerRegistry(WorkerRegistry registry) {
        if (metaWorkerRegistry != null || queryManager != null) {
            throw new IllegalStateException("Meta Worker registry must be bound before query startup");
        }
        metaWorkerRegistry = java.util.Objects.requireNonNull(registry, "metaWorkerRegistry");
    }

    void configureOssTensor(org.pangrova.protocol.catalog.LanceOssTensorReadQualification role) {
        if (ossTensorRole != null || trainingDatasetReads != null) {
            throw new IllegalStateException("Public OSS tensor must bind before Dataset query startup");
        }
        ossTensorRole = java.util.Objects.requireNonNull(role);
    }

    private final CoordinatorQueryReleasePolicies releasePolicies;

    private WorkerManager workerManager;
    private WorkerRegistry workerRegistry;
    private QueryManager queryManager;
    private final QueryAuditServices queryAuditServices;
    private java.util.concurrent.ExecutorService asyncSubmitExecutor;
    private ScheduledExecutorService submitDeadlines;
    private TaskStatusReceiver taskStatusReceiver;
    private CoordinatorTaskTracker taskTracker;
    private AuditEventEmitter auditEmitter;
    private QueryTimeoutScheduler queryTimeoutScheduler;
    private CircuitBreakerPolicy circuitBreaker;
    private TransportServerLifecycle controlPlaneResultServer;
    private CoordinatorResultService controlPlaneResultService;
    private BufferAllocator controlPlaneResultAllocator;
    private org.pangrova.coordinator.result.CoordinatorResultBuffer controlPlaneResultBuffer;
    private ScheduledExecutorService schedulerExecutor;
    private ExecutorService terminalCleanupExecutor;
    private ExecutorService readerPinRenewalExecutor;
    private ExecutorService shuffleCleanupExecutor;
    private RecoveredTaskDrainPoll recoveredTaskDrains;
    private CacheAffinityAssigner cacheAffinityAssigner;
    private SpeculativeStageHandler speculativeStageHandler;
    private SpeculativeTaskLauncher speculativeTaskLauncher;
    private org.pangrova.scheduler.speculation.SpeculativeExecutionScheduler speculationScheduler;
    private RemoteTaskDispatcher remoteTaskDispatcher;
    private RetainedStageFileRuns retainedStageFileRuns;
    private RetainedStageFileQueryRead retainedStageFileQueryRead;
    private TaskScheduler taskScheduler;
    private org.pangrova.persistence.generation.api.job.GenerationJobStore artifactBuildStore;
    private org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator
            generatedValueMaterialization;
    private org.pangrova.ai.control.embedding.EmbeddingModelRegistry
            embeddingModelRegistry;
    private CoordinatorNativeIndexOutputDeployment nativeIndexOutput;
    private org.pangrova.persistence.generation.api.job.GenerationJobStore.GeneratedAnnModelCheck generatedAnnRead;

    void configureGeneratedAnnRead(
            org.pangrova.persistence.generation.api.job.GenerationJobStore.GeneratedAnnModelCheck check) {
        if (generatedAnnRead != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Generated ANN read must be configured by its original Coordinator");
        }
        generatedAnnRead = java.util.Objects.requireNonNull(check);
    }

    private org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment
            generatedValuesRead;

    void configureGeneratedValuesRead(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment installed) {
        if (generatedValuesRead != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Generated value reader already installed");
        }
        generatedValuesRead = java.util.Objects.requireNonNull(installed);
    }
    private IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;

    void configureIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Original OSS generated source already configured");
        }
        icebergOssGeneratedSource = java.util.Objects.requireNonNull(installed);
    }

    private CoordinatorGeneratedValuesOutputDeployment generatedValuesOutput;

    void configureGeneratedValuesOutput(CoordinatorGeneratedValuesOutputDeployment installed) {
        if (generatedValuesOutput != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Generated values output is already configured");
        }
        generatedValuesOutput = java.util.Objects.requireNonNull(installed);
    }

    void configureNativeIndexOutput(CoordinatorNativeIndexOutputDeployment installed) {
        if (nativeIndexOutput != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Native index output placement must be configured once before dispatch");
        }
        nativeIndexOutput = java.util.Objects.requireNonNull(installed);
    }

    private volatile org.pangrova.coordinator.generation.DurableGenerationDispatcher
            artifactBuildDispatcher;

    org.pangrova.coordinator.generation.GenerationMultipartEndpoint generationMultipart() {
        return new org.pangrova.coordinator.generation.GenerationMultipartEndpoint((peer, attempt) -> {
            var dispatcher = artifactBuildDispatcher;
            return dispatcher == null ? java.util.Optional.empty() : dispatcher.multipartControl(peer, attempt);
        });
    }
    private org.pangrova.coordinator.materialization.MaterializationMaintenance
            materializationMaintenance;
    private QueryDispatcher queryDispatcher;
    private java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> originalSdkWrites =
            java.util.Optional.empty();

    void setOriginalSdkWrites(
            java.util.Optional<org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime> runtime) {
        originalSdkWrites = java.util.Objects.requireNonNull(runtime);
    }

    private org.pangrova.persistence.query.api.state.QueryStateJournal stateJournal;
    private SqlSessionStore sqlSessions;
    private CoordinatorSpeculativeTaskRegistry speculativeTaskRegistry;
    private QueryExecutionBootstrap queryExecutionBootstrap;
    private PaimonWorkerStageOperations paimonStageOperations;
    private boolean compactionStageOperationsClosed;
    private IcebergWorkerStageOperations icebergStageOperations;
    private LanceWorkerStageOperations lanceStageOperations;

    synchronized PaimonWorkerStageOperations paimonStageOperations(
            PaimonAuthoritativeCatalogFactory factory) {
        if (compactionStageOperationsClosed || metadataDataSource == null || stateJournal == null) {
            throw new IllegalStateException("Qualified compaction stage control is unavailable");
        }
        if (paimonStageOperations == null) {
            paimonStageOperations = new PaimonWorkerStageOperations(
                    new org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority(
                            metadataDataSource),
                    factory::stageAccess);
        }
        return paimonStageOperations;
    }

    private synchronized void closeCompactionStageOperations() {
        compactionStageOperationsClosed = true;
        if (paimonStageOperations != null) paimonStageOperations.close();
        if (icebergStageOperations != null) icebergStageOperations.close();
        if (lanceStageOperations != null) lanceStageOperations.close();
    }

    private org.pangrova.coordinator.query.statement.WorkerCompactionRunHost workerCompactionHost;
    private CoordinatorCompactionDeployment.StageControlLifetime compactionStageTransport;
    private boolean workerCompactionClosed;
    private java.util.concurrent.ScheduledFuture<?> workerCompactionExpiryPoll;

    private WorkerCompactionRecoveryRuntime compactionRecovery;

    /** Supplies the initialized Coordinator owners to the explicitly qualified Lance deployment. */
    synchronized LanceRecordedCompactionDeployment.Runtime lanceCompactionRuntime(
            org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess inventory,
            LanceCompactionPlanningArtifact.GrantSource grants) {
        requireWorkerCompactionAvailable();
        return new LanceRecordedCompactionDeployment.Runtime(
                java.util.Objects.requireNonNull(inventory), stateJournal, queryDispatcher.taskDispatcher(),
                queryDispatcher.workerSelector(), workerManager::getActiveWorkers, coordinationService::getCurrentEpoch,
                this::originalLanceCompactionOwner, java.util.Objects.requireNonNull(grants));
    }

    private org.pangrova.execution.api.ownership.ExecutionAnchor originalLanceCompactionOwner(
            org.pangrova.protocol.catalog.CompactionPlanningRequest request) {
        var execution = request.run().runId().toString();
        var owner = coordinationService.requireExecutionAnchor(execution);
        if (!coordinationService.validateDurableExecutionToken(execution, owner.fencingToken())) {
            throw new IllegalStateException("The original Lance compaction execution is no longer owned");
        }
        return owner;
    }

    LanceCompactionPlanningArtifact.GrantSource originalLanceFinalizationGrants(
            LanceCompactionFinalizationBudget budget) {
        return request -> budget.bind(request, originalLanceCompactionOwner(request),
                coordinationService.getCurrentEpoch());
    }

    /** Route exact old maintenance anchors before HA can classify them as ordinary SQL. */
    synchronized void prepareQualifiedCompactionRecovery(CoordinatorCompactionDeployment deployment,
            java.util.Optional<PaimonAuthoritativeCatalogFactory> factory) {
        if (compactionRecovery != null || recoveredTaskDrains == null || metadataDataSource == null
                || coordinationService == null || moduleBootstrap == null
                || moduleBootstrap.getDistributedLease() == null) {
            throw new IllegalStateException("Qualified compaction recovery composition is unavailable");
        }
        var catalogs = metadataBootstrap.catalogRegistry();
        var paimon = new PaimonCompactionRecoveryRuntime(coordinationService,
                moduleBootstrap.getDistributedLease(), catalogs.tableMaintenance(), catalogs.tableControl(),
                new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionRecoveryRetirement(
                        metadataDataSource), factory, deployment);
        compactionRecovery = new WorkerCompactionRecoveryRuntime(coordinationService,
                new org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergCompactionRecoveryRetirement(
                        metadataDataSource), paimon);
        recoveredTaskDrains.installCompactionRecovery(compactionRecovery);
    }

    synchronized void installRetainedStageFileRead(CoordinatorRetainedStageFileDeployment deployment,
            NativeDatasetControlBootstrap catalogs) {
        requireWorkerCompactionAvailable();
        if (retainedStageFileRuns != null || remoteTaskDispatcher == null) {
            throw new IllegalStateException("Retained FILE query owner already installed or unavailable");
        }
        var runs = new RetainedStageFileRuns(deployment.maxConcurrent());
        var issuer = new org.pangrova.coordinator.file.importing.RetainedStageFileIssuer(
                event -> stateJournal.appendTaskIssuancesSync(java.util.List.of(event)), java.time.Clock.systemUTC());
        retainedStageFileQueryRead = new RetainedStageFileQueryRead(issuer, deployment.worker(), runs,
                workerManager::getActiveWorkers, coordinationService::getCurrentEpoch,
                queryDispatcher, remoteTaskDispatcher);
        nativeReadReceiptPorts.bindRetainedFileWriter(deployment.worker(),
                coordinationService::requireExecutionAnchor, catalogs::catalogAuthority);
        retainedStageFileRuns = runs;
    }

    synchronized RetainedStageFileQueryRead requireRetainedStageFileQueryRead() {
        if (retainedStageFileQueryRead == null || compactionStageTransport == null) {
            throw new UnsupportedOperationException("No independently installed retained FILE query owner");
        }
        return retainedStageFileQueryRead;
    }

    /** The transport and Worker route become live before any public query or maintenance entry. */
    synchronized void startQualifiedCompaction(CoordinatorCompactionDeployment deployment,
            java.util.Optional<PaimonAuthoritativeCatalogFactory> factory,
            java.util.Optional<IcebergCompactionCatalogs> iceberg, NativeDatasetControlBootstrap lance) {
        requireWorkerCompactionAvailable();
        config.requireAuthenticatedTenancy();
        var roles = new java.util.HashMap<Class<?>, java.util.function.Supplier<?>>();
        if (stageImports != null) {
            stageImports.frozenReadRuns().ifPresent(runs -> roles.put(FrozenStageReadRuns.class, () -> runs));
        }
        if (retainedStageFileRuns != null) roles.put(RetainedStageFileRuns.class, () -> retainedStageFileRuns);
        deployment.lancePlanning().ifPresent(runs -> roles.put(LanceRecordedPlanningRuns.class, () -> runs));
        factory.ifPresent(paimon -> roles.put(PaimonWorkerStageOperations.class,
                () -> paimonStageOperations(paimon)));
        if (iceberg.isPresent()) {
            var operations = iceberg.orElseThrow().operations(new IssuedCompactionStages(
                    new org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority(
                            metadataDataSource)));
            icebergStageOperations = operations;
            roles.put(IcebergWorkerStageOperations.class, () -> operations);
        }
        if (lance != null) {
            // Exposed only if the independent StageControlFactory explicitly selects the authenticated endpoint.
            lanceStageOperations = new LanceWorkerStageOperations(
                    new IssuedCompactionStages(
                            new org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority(
                                    metadataDataSource)),
                    (original, tenant) -> lance.catalogAuthority(original));
            roles.put(LanceWorkerStageOperations.class,
                    () -> lanceStageOperations);
        }
        compactionStageTransport = java.util.Objects.requireNonNull(
                deployment.stageControl().start(new CoordinatorStageServices(roles)), "qualified stage transport");
        // Retain the opened owner if host installation fails. Bootstrap rollback joins
        // it before stage operations, catalog or persistence can be closed.
        var policy = iceberg.map(catalogs -> catalogs.policy(deployment.policy(),
                java.util.Optional.of(metadataDataSource))).orElse(deployment.policy());
        var grants = iceberg.map(catalogs -> catalogs.grants(deployment.grants())).orElse(deployment.grants());
        grants = new PaimonMowPlacement(deployment.paimonMow()).grants(grants);
        grants = new PaimonDynamicHashPlacement(deployment.paimonDynamicHash()).grants(grants);
        grants = new PaimonLookupMorPlacement(deployment.paimonLookupMor()).grants(grants);
        installWorkerCompaction(policy, grants, deployment.maxActiveRuns(),
                deployment.leaseTtl());
        if (compactionRecovery != null) compactionRecovery.enable();
    }

    /**
     * Installs the actual JDBC-backed Worker route only after the deployment has positively
     * qualified format resources and Worker grants. SQL and the existing scheduled maintenance
     * use one host and one report receiver; no separate local execution path is registered.
     */
    private void requireWorkerCompactionAvailable() {
        if (workerCompactionClosed || workerCompactionHost != null || compactionStageTransport != null
                || metadataDataSource == null || coordinationService == null
                || moduleBootstrap == null || moduleBootstrap.getDistributedLease() == null
                || taskStatusReceiver == null || queryExecutionBootstrap == null || terminalCleanupExecutor == null
                || !(stateJournal instanceof RecoveredTaskDrainJournal)) {
            throw new IllegalStateException("Qualified distributed compaction composition is unavailable");
        }
    }

    private void installWorkerCompaction(
            org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.Policy deployment,
            org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants,
            int maxActiveRuns, java.time.Duration leaseTtl) {
        var drains = (RecoveredTaskDrainJournal) stateJournal;
        var coordinator = new org.pangrova.coordinator.query.statement.WorkerCompactionCoordinator(
                queryDispatcher.taskDispatcher(), stateJournal, drains,
                new org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority(
                        metadataDataSource),
                new org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority(
                        metadataDataSource),
                taskTracker, taskStatusReceiver, queryDispatcher.workerSelector(), grants,
                coordinationService::getCurrentEpoch, java.time.Clock.systemUTC());
        var authorities = new org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.Authorities(
                coordinationService, moduleBootstrap.getDistributedLease(),
                metadataBootstrap.catalogRegistry().tableMaintenance(), config.coordinatorId());
        var host = new org.pangrova.coordinator.query.statement.WorkerCompactionRunHost(
                coordinator, authorities, deployment, java.time.Clock.systemUTC(),
                leaseTtl, maxActiveRuns);
        // Both manual and scheduled execution already share this owner. There is only
        // one publication point, including a query-only role with no scheduled maintenance.
        long interval = Math.max(1, Math.min(config.workerHealthCheckIntervalMs(), leaseTtl.toMillis() / 3));
        var expiryInFlight = new java.util.concurrent.atomic.AtomicBoolean();
        var expiry = schedulerExecutor().scheduleWithFixedDelay(() -> {
            if (!expiryInFlight.compareAndSet(false, true)) return;
            try {
                terminalCleanupExecutor.execute(() -> {
                    try {
                        host.expireIdleRuns();
                    } catch (RuntimeException failure) {
                        LOG.warn("event=worker_compaction_expiry_reconcile_failed", failure);
                    } finally {
                        expiryInFlight.set(false);
                    }
                });
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                expiryInFlight.set(false);
                LOG.warn("event=worker_compaction_expiry_schedule_failed", rejected);
            }
        }, interval, interval, java.util.concurrent.TimeUnit.MILLISECONDS);
        try {
            moduleBootstrap.installWorkerCompaction(host);
        } catch (RuntimeException failure) {
            expiry.cancel(false);
            try {
                host.close();
            } catch (RuntimeException cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        workerCompactionHost = host;
        workerCompactionExpiryPoll = expiry;
    }

    private void closeWorkerCompaction() {
        org.pangrova.coordinator.query.statement.WorkerCompactionRunHost host;
        synchronized (this) {
            workerCompactionClosed = true;
            if (compactionRecovery != null) compactionRecovery.seal();
            if (workerCompactionExpiryPoll != null) workerCompactionExpiryPoll.cancel(false);
            host = workerCompactionHost;
        }
        if (host != null) host.closeAndDrain(EXECUTOR_DRAIN_TIMEOUT_MILLIS);
    }

    private void closeCompactionStageTransport() {
        CoordinatorCompactionDeployment.StageControlLifetime transport;
        synchronized (this) {
            transport = compactionStageTransport;
        }
        if (transport != null) {
            transport.close();
            synchronized (this) {
                compactionStageTransport = null;
            }
        }
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService trainingDatasetReads;
    private java.util.concurrent.ScheduledFuture<?> trainingReadPoll;
    private StageImportRuntime stageImports;
    private java.util.concurrent.ScheduledFuture<?> stageImportPoll;

    QueryExecutionBootstrap queryExecutionBootstrap() {
        return queryExecutionBootstrap;
    }
    private NativeWriteCommitTracker writeCommitTracker;
    private org.pangrova.persistence.query.api.commit.WriteCommitJournal writeCommitJournal;
    private org.pangrova.coordinator.query.task.write.WriteCommitRecoveryService
            writeCommitRecoveryService;
    private SelfIntelligenceBootstrap selfIntelligence;
    private volatile java.util.concurrent.ScheduledFuture<?> artifactPoll;
    private static final long TRAINING_PUBLICATION_POLL_SECONDS = 60;
    private volatile java.util.concurrent.ScheduledFuture<?> trainingPublicationPoll;
    private volatile TrainingDatasetRetentionPoll trainingRetentionPoll;
    private final org.pangrova.server.coordinator.bootstrap.lifecycle.QueryShutdownOwnership shutdownOwnership =
            new org.pangrova.server.coordinator.bootstrap.lifecycle.QueryShutdownOwnership(
                    () -> queryManager, () -> stateJournal, this::drainSubmissions,
                    this::joinCallbacks, this::closeQueryResources);

    QueryBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                   MetricsProvider metricsProvider, AccessControl accessControl,
                   MetadataBootstrap metadataBootstrap, ModuleIntegrationBootstrap moduleBootstrap,
                   javax.sql.DataSource metadataDataSource, CurrentModelAuthority modelAuthority) {
        this(config, tracingProvider, metricsProvider, accessControl,
                metadataBootstrap, moduleBootstrap, metadataDataSource, null, null, null, null,
                metadataDataSource == null ? null : new CoordinatorJdbcStores(metadataDataSource, modelAuthority),
                java.util.Optional.empty(), CoordinatorQueryReleasePolicies.unavailable(), null);
    }

    // Original immutable startup owner; no late enrollment through SQL or Worker traffic.
    @SuppressWarnings("checkstyle:ParameterNumber")
    QueryBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                   MetricsProvider metricsProvider, AccessControl accessControl,
                   MetadataBootstrap metadataBootstrap, ModuleIntegrationBootstrap moduleBootstrap,
                   javax.sql.DataSource metadataDataSource, StreamingBootstrap streamingBootstrap,
                   HighAvailabilityCoordinationService coordinationService,
                   org.pangrova.security.api.secret.SecretResolver secretResolver,
                   org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores dataCatalogStores,
                   CoordinatorJdbcStores jdbcStores,
                   java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority,
                   CoordinatorQueryReleasePolicies releasePolicies, CoordinatorMetaRuntime metaRuntime) {
        this.config = config;
        this.tracingProvider = tracingProvider;
        this.metricsProvider = metricsProvider;
        fileServices = QueryFileServices.select(metaRuntime, metadataDataSource);
        this.accessControl = fileServices == null ? accessControl : fileServices.accessControl(accessControl);
        this.metadataBootstrap = metadataBootstrap;
        this.moduleBootstrap = moduleBootstrap;
        this.metadataDataSource = metadataDataSource;
        if (metaRuntime != null && metadataDataSource == null) {
            this.queryAuditServices = new QueryAuditServices((id, access) ->
                    java.util.Objects.requireNonNull(metaQueryJournal, "Meta journal").publisher()
                            .profileHistory(id, access), metricsProvider);
        } else {
            this.queryAuditServices = new QueryAuditServices(metadataDataSource != null
                    ? new org.pangrova.persistence.query.postgresql.audit.JdbcQueryAuditStore(metadataDataSource)
                    : new org.pangrova.persistence.query.memory.audit.InMemoryQueryAuditStore(), metricsProvider);
        }
        this.streamingBootstrap = streamingBootstrap;
        this.coordinationService = coordinationService;
        durableRecovery = new QueryDurableRecovery(
                config, metadataDataSource, coordinationService);
        this.secretResolver = secretResolver;
        this.dataCatalogStores = dataCatalogStores;
        this.jdbcStores = metadataDataSource == null ? null
                : java.util.Objects.requireNonNull(jdbcStores, "jdbcStores");
        this.paimonSourceAuthority = java.util.Objects.requireNonNull(paimonSourceAuthority, "paimonSourceAuthority");
        this.releasePolicies = java.util.Objects.requireNonNull(releasePolicies, "releasePolicies");
    }

    void start() {
        start(null);
    }

    void start(org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity processIdentity) {
        var dependencies = new QueryRuntimeFactory.Dependencies(
                config, tracingProvider, metricsProvider, moduleBootstrap, metadataDataSource,
                queryAuditServices.auditService(), queryAuditServices.operatorStatsRegistry(),
                java.util.Optional.ofNullable(metaSqlSessionMembership),
                java.util.Optional.ofNullable(metaWorkerRegistry),
                java.util.Optional.ofNullable(metaQueryJournal));
        dependencies.selectedMetaMembership();
        CoordinatorPreflightChecks.validateJdbcConnection(metadataDataSource);
        var runtimeFactory = new QueryRuntimeFactory(dependencies);
        workerRegistry = runtimeFactory.createWorkerRegistry();
        workerManager = new WorkerManager(
                config.workerSuspectThresholdMs(), config.workerDeadThresholdMs(), workerRegistry,
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment(config.shuffleMode().name(),
                        config.shuffleMode() == org.pangrova.config.enums.ShuffleMode.REMOTE
                                ? config.featureFlags().shuffleProvider() : null));
        // P1-5: aggregate per-tenant usage reported by worker heartbeats into a
        // cluster-wide view (phase 1: reporting + aggregation observability).
        workerManager.setTenantUsageAggregator(
                new org.pangrova.coordinator.worker.ClusterTenantUsageAggregator());
        initCoordinatorMetrics();
        taskTracker = new CoordinatorTaskTracker();
        controlPlaneResultService = startControlPlaneResultTransport();
        cacheAffinityAssigner = new CacheAffinityAssigner();
        workerManager.addTopologyListener(cacheAffinityAssigner);
        initializeQueryAuthorities(runtimeFactory, processIdentity);
        speculativeTaskRegistry = new CoordinatorSpeculativeTaskRegistry(
                taskTracker, stateJournal::appendTaskIssuancesSync);
        initSpeculation();
        CatalogRegistry catalog = metadataBootstrap != null
                ? metadataBootstrap.catalogRegistry() : null;
        if (catalog == null && metaTaskEmitterFactory != null
                && metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) {
            this.writeCommitTracker = new NativeWriteCommitTracker(new MetaManagedInsert(
                    source, metaCatalogProjection, secretResolver, config.core().pluginDirectory()));
        } else {
            this.writeCommitTracker = catalog != null || metaTaskEmitterFactory != null
                    ? new NativeWriteCommitTracker() : null;
        }
        org.pangrova.materialization.usecase.ReaderPinLeases readerPinLeases =
                createReaderPinLeases();
        var skipRatios = new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator();
        var compilerFactory = new SqlCompilerFactory(config, metadataBootstrap, readerPinLeases,
                accessControl, skipRatios, indexMetadataStore(moduleBootstrap), createNativeMaterializationCommits());
        SqlCompiler compiler = metadataBootstrap == null
                && metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority
                ? compilerFactory.buildSqlCompiler(metaCatalogAuthority, metaCatalogProjection,
                        new MetaIcebergPlanningRead(metaCatalogProjection, secretResolver))
                : compilerFactory.buildSqlCompiler();
        taskScheduler = QueryPlacementFactory.create(
                moduleBootstrap != null ? moduleBootstrap.getTenantStore() : null, config.query().placementProvider());
        if (metadataDataSource != null) {
            artifactBuildStore = jdbcStores.generations().builds(
                    metadataDataSource);
        }
        embeddingModelRegistry = runtimeFactory.createEmbeddingModelRegistry();
        auditEmitter = runtimeFactory.createAuditEmitter();
        stageImports = new StageImportRuntime.Dependencies(
                metadataDataSource, catalog, accessControl, config, workerManager, auditEmitter,
                moduleBootstrap == null ? null : moduleBootstrap.getTenantResolver(), coordinationService,
                fileServices).open(releasePolicies.exactStage(), secretResolver);
        wireExecutionContext(compiler, createIndexedReads(moduleBootstrap, catalog, skipRatios), catalog);
        var queryManagerResult = runtimeFactory.buildQueryManager(
                queryDispatcher, stateJournal, auditEmitter,
                java.util.Optional.ofNullable(readerPinLeases)
                        .map(org.pangrova.coordinator.materialization.QueryReaderPinLifecycle::new), sqlSessions);
        queryManager = queryManagerResult.queryManager();
        asyncSubmitExecutor = queryManagerResult.asyncExecutor();
        queryDispatcher.setRealtimeCreateCompletionExecutor(asyncSubmitExecutor);
        submitDeadlines = queryManagerResult.submitDeadlines();
        durableRecovery.installShuffleCleanup(queryManager, queryDispatcher);
        taskStatusReceiver = buildTaskStatusReceiver();
        if (stageImports != null) {
            stageImports.start(queryManager, stateJournal, writeCommitJournal,
                    remoteTaskDispatcher);
        }
        if (releasePolicies.retainedRealtimeHistory().isPresent()
                && (queryExecutionBootstrap.trainingDatasetService() == null || moduleBootstrap == null
                    || moduleBootstrap.getTenantResolver() == null || writeCommitJournal == null)) {
            throw new IllegalStateException("Retained event history requires its original Dataset and journal owners");
        }
        if (queryExecutionBootstrap.trainingDatasetService() != null && moduleBootstrap != null
                && moduleBootstrap.getTenantResolver() != null) {
            trainingDatasetReads = new org.pangrova.coordinator.feature.TrainingDatasetReadService(
                    queryExecutionBootstrap.trainingDatasetService(), queryManager, queryDispatcher, taskTracker,
                    stateJournal::appendTaskIssuancesSync,
                    java.time.Duration.ofSeconds(config.effectiveTaskTimeoutSeconds()), java.time.Clock.systemUTC(),
                    releasePolicies.retainedRealtimeHistory(), executionId -> writeCommitJournal == null
                            ? java.util.Optional.empty() : writeCommitJournal.getReceipt(executionId),
                    java.util.Optional.ofNullable(blobFlightRole), java.util.Optional.ofNullable(ossBlobRestRole),
                    java.util.Optional.ofNullable(ossBlobFlightRole));
        }
        startTimeoutScheduler();
        terminalCleanupExecutor = ManagedExecutorFactory.newBoundedThreadPool(
                "coordinator-terminal-cleanup", 2, 32);
        shuffleCleanupExecutor = ManagedExecutorFactory.newBoundedThreadPool(
                "coordinator-shuffle-cleanup", 4, 64);
        if (stateJournal instanceof org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal drainJournal) {
            recoveredTaskDrains = new RecoveredTaskDrainPoll(drainJournal, remoteTaskDispatcher::recoverTaskDrain,
                    this::releaseDrainedRecovery, shuffleCleanupExecutor, config.workerHealthCheckIntervalMs(),
                    trainingDatasetReads == null ? ignored -> { } : trainingDatasetReads::recoveredDrained);
            if (metadataDataSource != null && coordinationService != null) {
                var cdcRecovery = new CdcPreparedRecoveryRuntime(coordinationService,
                        new org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore(
                                metadataDataSource));
                recoveredTaskDrains.installCdcRecovery(cdcRecovery::visit);
            }
        }
        if (readerPinLeases != null) {
            readerPinRenewalExecutor = ManagedExecutorFactory.newBoundedThreadPool(
                    "query-reader-pin-renewal", 1, 1);
            queryManager.startReaderPinRenewal(schedulerExecutor(), readerPinRenewalExecutor);
        }
        queryManager.startPeriodicCleanup(schedulerExecutor(), terminalCleanupExecutor,
                java.time.Duration.ofSeconds(config.queryRetentionSeconds()),
                java.time.Duration.ofSeconds(config.queryCleanupIntervalSeconds()));
        startSpeculationScheduler();
        selfIntelligence = new SelfIntelligenceBootstrap(moduleBootstrap, schedulerExecutor());
        selfIntelligence.initialize();
        selfIntelligence.wireIntoQueryDispatcher(queryDispatcher);
        runtimeFactory.configureTenantAdmission(queryManager, workerManager);
        if (moduleBootstrap != null || metaCatalogAuthority != null && metadataBootstrap == null) {
            var tls = config.shuffleTlsConfig();
            var resultSecurity = tls == null
                    ? org.pangrova.transport.client.security.ResultTransportSecurity.systemTrust(false)
                    : new org.pangrova.transport.client.security.ResultTransportSecurity(
                            true, tls.rootCa(), tls.certificateChain(), tls.privateKey());
            var traces = new OtelExecutionTraceContextFactory();
            var timeout = java.time.Duration.ofSeconds(config.queryTimeoutSeconds());
            if (metaCatalogAuthority != null && metadataBootstrap == null) {
                qualityResults = new org.pangrova.transport.client.FlightResultFetcher(resultSecurity);
                qualityReads = org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.manual(
                        queryManager, traces, qualityResults, timeout);
            } else {
                moduleBootstrap.installQualityQueryRunner(queryManager, moduleBootstrap.getTenantResolver(),
                        traces, resultSecurity, timeout, catalog == null ? null : catalog.tableGovernance());
            }
        }
        durableRecovery.startObservedStaging(catalog);
        LOG.info("event=query_bootstrap_complete speculation={} embedding={}",
                config.speculationEnabled(),
                config.embeddingEnabled());
    }

    void installMetaQualitySchedules(CoordinatorMetaRuntime runtime, Supplier<Optional<ScheduledQualityTerm>> term) {
        if (metadataDataSource != null || metadataBootstrap != null || qualityReads == null || qualityResults == null
                || moduleBootstrap == null || queryManager == null || !config.role().isMaintenance()) {
            throw new IllegalStateException("Scheduled Meta queries require an initialized dedicated query host");
        }
        var provider = runtime.qualityResultProvider().orElseThrow(
                () -> new IllegalStateException("Scheduled Meta queries require QualityResultProvider"));
        var cap = Duration.ofSeconds(2);
        var deadline = MetaCallDeadline.absoluteAfter(cap);
        var workflow = MetaCallDeadline.start(deadline, cap);
        runtime.requireConfirmedReady(workflow);
        provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
        var history = new MetaScheduledQualityHistory(runtime, metaQueryJournal.publisher(),
                sourceObjects.orElseThrow(() -> new IllegalStateException("Missing quality storage")));
        moduleBootstrap.installMetaQualitySchedules(runtime, term, queryManager, qualityResults,
                Duration.ofSeconds(config.queryTimeoutSeconds()), history);
    }

    private void initializeQueryAuthorities(QueryRuntimeFactory runtimeFactory,
            org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity processIdentity) {
        stateJournal = runtimeFactory.createStateJournal(processIdentity);
        sqlSessions = runtimeFactory.createSqlSessionStore(
                processIdentity != null && coordinationService != null && accessControl != null
                        && (metadataBootstrap != null || metaCatalogProjection != null && metaCatalogAuthority != null
                                && metaQueryJournal != null && metaSqlSessionMembership != null));
    }

    QueryMaterializationFactory materializationFactory() {
        var materializationFactory = new QueryMaterializationFactory(
                new QueryMaterializationFactory.Dependencies(
                        config, moduleBootstrap, metadataDataSource, artifactBuildStore,
                        workerManager, taskScheduler, cacheAffinityAssigner,
                        dataCatalogStores, accessControl, embeddingModelRegistry, jdbcStores, secretResolver,
                        paimonSourceAuthority, releasePolicies,
                        fileServices == null ? null : new QueryMaterializationFactory.TrainingFiles(
                                fileServices.spaces(), fileServices.profiles(), fileServices.subjects())),
                java.util.Optional.ofNullable(ossBlobRestRole), java.util.Optional.ofNullable(ossTensorRole));
        if (generatedValuesOutput != null) {
            materializationFactory.configureGeneratedValuesOutput(generatedValuesOutput.enrollment());
        }
        if (generatedValuesRead != null) materializationFactory.configureGeneratedValuesRead(generatedValuesRead);
        if (icebergOssGeneratedSource != null) {
            materializationFactory.configureIcebergOssGeneratedSource(icebergOssGeneratedSource);
        }
        return materializationFactory;
    }

    /** Builds the execution wiring, dispatcher, and speculative dependencies. */
    private void wireExecutionContext(SqlCompiler compiler,
            IndexAwareSplitFetcher indexedReads, CatalogRegistry catalog) {
        var materializationFactory = materializationFactory();
        generatedValueMaterialization = materializationFactory.createGeneratedValue(catalog);
        var generatedValueReads = materializationFactory.createGeneratedValueReads(
                this::validateArtifactSnapshot, catalog);
        var publishedReads = artifactBuildStore == null ? null
                : new org.pangrova.generation.publication.read.PublishedGenerationBindingResolver(
                        artifactBuildStore);
        if (publishedReads != null && generatedAnnRead != null) {
            publishedReads.installGeneratedAnnRead(generatedAnnRead);
        }
        var featureViewService =
                materializationFactory.createFeatureView(catalog, this::validateArtifactSnapshot);
        queryExecutionBootstrap = new QueryExecutionBootstrap(config, tracingProvider, accessControl,
                metadataBootstrap, moduleBootstrap, streamingBootstrap, coordinationService,
                writeCommitTracker, generatedValueMaterialization,
                featureViewService, materializationFactory.createTrainingDataset(
                        catalog, auditEmitter(), this::validateArtifactSnapshot),
                embeddingModelRegistry,
                durableRecovery::resolveShuffleOwner, metadataDataSource, auditEmitter,
                jdbcStores == null ? null : jdbcStores.models(), sqlSessions,
                fileServices);
        queryExecutionBootstrap.setNativeReadReceiptPorts(nativeReadReceiptPorts);
        if (metaCatalogAuthority != null) {
            queryExecutionBootstrap.configureMetaCatalogAuthority(
                    metaCatalogAuthority, metaCatalogProjection, sourceObjects, () -> qualityReads);
        }
        if (metaControlEpoch != null) {
            queryExecutionBootstrap.configureMetaTaskAuthority(metaControlEpoch,
                    metaTaskEmitterFactory.create(taskTracker, writeCommitTracker));
        }
        queryExecutionBootstrap.setOriginalSdkWrites(originalSdkWrites);
        if (stageImports != null) {
            var writes = stageImports.writeAdmission();
            if (writes != null) queryExecutionBootstrap.setStageImportWrites(writes);
        }
        org.pangrova.coordinator.query.execution.split.StageSplitSource stageReads = indexedReads;
        if (metadataBootstrap == null && metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) {
            stageReads = new MetaStageSplitSource(
                    new MetaIcebergStageSplits(source, metaCatalogProjection, secretResolver),
                    id -> queryManager.getStateMachine(id));
        }
        queryDispatcher = queryExecutionBootstrap.buildQueryDispatcher(workerManager, taskTracker,
                compiler, taskScheduler, stageReads, resolveCircuitBreaker(),
                        controlPlaneResultService,
                cacheAffinityAssigner, speculativeStageHandler, stateJournal,
                metaQueryJournal != null ? org.pangrova.query.lifecycle.QueryStateMachine::reserveJournalStatement
                        : metadataDataSource == null ? null
                                : state -> stateJournal.reserveCoordinatorStatement(state.journalGrant()),
                publishedReads, generatedValueReads);
        this.remoteTaskDispatcher = queryExecutionBootstrap.remoteTaskDispatcher();
        if (stateJournal != null) {
            taskTracker.addExecutionDrainListener(actual -> {
                var receipt = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals
                        .compactExecutionDrainReceipt(actual);
                var attempt = receipt.getAttempt();
                var owner = attempt.getExecutionOwner();
                stateJournal.retainJoinedTaskDrain(attempt.getQueryOrJobId(), attempt.getTaskId(),
                        owner.getOwnerIncarnation(), owner.getFencingToken(),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()),
                        receipt.toByteArray());
            });
        }
        if (speculativeTaskLauncher != null) {
            speculativeTaskLauncher.setDispatchDependencies(
                    new CoordinatorSpeculativeAttemptDispatcher(remoteTaskDispatcher, writeCommitTracker),
                    new CoordinatorSpeculativeWorkerInventory(workerManager),
                    speculativeTaskRegistry);
            speculativeTaskLauncher.setCancelRetrier(
                    new CoordinatorSpeculativeAttemptCanceller(queryDispatcher::cancelExactTask));
            taskTracker.addExecutionDrainListener(speculativeTaskLauncher::executionDrained);
        }
    }

    /** The write role owns the indexing bootstrap; a query-only role owns the read bootstrap. */
    static org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore indexMetadataStore(
            ModuleIntegrationBootstrap moduleBootstrap) {
        if (moduleBootstrap == null) return null;
        var indexing = moduleBootstrap.getIndexingBootstrap();
        if (indexing != null) return indexing.getMetadataStore();
        var queryIndexing = moduleBootstrap.getIndexQueryBootstrap();
        return queryIndexing == null ? null : queryIndexing.getMetadataStore();
    }

    static IndexAwareSplitFetcher createIndexedReads(ModuleIntegrationBootstrap moduleBootstrap,
            CatalogRegistry catalog,
            org.pangrova.coordinator.indexing.IndexSkipRatioRecorder skipRatioRecorder) {
        if (moduleBootstrap == null) return null;
        var indexing = moduleBootstrap.getIndexingBootstrap();
        if (indexing != null) {
            return new IndexAwareSplitFetcher(catalog, indexing.getSplitFilter(),
                    indexing.getMetadataStore(), skipRatioRecorder);
        }
        var queryIndexing = moduleBootstrap.getIndexQueryBootstrap();
        return queryIndexing == null ? null : queryIndexing.createSplitFetcher(catalog, skipRatioRecorder);
    }

    void shutdown() {
        shutdownOwnership.close();
    }

    void sealAdmission() { shutdownOwnership.sealAdmission(); }
    void drainQueries() { shutdownOwnership.drainQueries(); }
    void joinSchedulingOwners() { shutdownOwnership.joinSchedulingOwners(); }
    boolean isDrained() { return shutdownOwnership.isDrained(); }

    private void drainSubmissions() {
        sealAdmission();
        closeWorkerCompaction();
        closeCompactionStageTransport();
        closeCompactionStageOperations();
        if (stageImportPoll != null) stageImportPoll.cancel(false);
        if (stageImports != null) stageImports.close();
        if (trainingReadPoll != null) trainingReadPoll.cancel(false);
        if (artifactPoll != null) artifactPoll.cancel(false);
        if (trainingPublicationPoll != null) trainingPublicationPoll.cancel(false);
        if (trainingRetentionPoll != null) trainingRetentionPoll.close();
        if (selfIntelligence != null) selfIntelligence.stopScheduling();
        if (queryDispatcher != null) queryDispatcher.stopRealtimeCreateCompletions();
        if (asyncSubmitExecutor != null) {
            org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(
                    asyncSubmitExecutor, EXECUTOR_DRAIN_TIMEOUT_MILLIS);
        }
        if (artifactBuildDispatcher != null) artifactBuildDispatcher.close();
        if (controlPlaneResultBuffer != null) controlPlaneResultBuffer.seal();
    }

    private void joinCallbacks() {
        ResourceCloser.closeAll(null, durableRecovery::close,
                () -> { if (recoveredTaskDrains != null) recoveredTaskDrains.close(); });
        if (queryManager != null) queryManager.stopPeriodicCleanup();
        ResourceCloser.closeAll(null,
                () -> { if (materializationMaintenance != null) materializationMaintenance.close(); },
                () -> { if (speculationScheduler != null) speculationScheduler.close(); },
                () -> CoordinatorShutdownSequence.stopTimeoutScheduler(queryTimeoutScheduler));
        ResourceCloser.closeAll(null,
                () -> {
                    if (readerPinRenewalExecutor != null) {
                        org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(
                                readerPinRenewalExecutor, EXECUTOR_DRAIN_TIMEOUT_MILLIS);
                    }
                },
                () -> {
                    if (terminalCleanupExecutor != null) {
                        org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(
                                terminalCleanupExecutor, EXECUTOR_DRAIN_TIMEOUT_MILLIS);
                    }
                },
                () -> {
                    if (shuffleCleanupExecutor != null) {
                        org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(
                                shuffleCleanupExecutor, EXECUTOR_DRAIN_TIMEOUT_MILLIS);
                    }
                },
                () -> CoordinatorShutdownSequence.shutdownSchedulerExecutor(submitDeadlines),
                () -> CoordinatorShutdownSequence.shutdownSchedulerExecutor(schedulerExecutor),
                () -> { if (queryDispatcher != null) queryDispatcher.dagEngine().close(); });
    }

    private void closeQueryResources(
            org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorLifecycleAdmission progress) {
        progress.step("shuffle-coordinator", () -> {
            if (queryExecutionBootstrap != null) queryExecutionBootstrap.closeShuffleSession();
        });
        progress.step("audit", () -> CoordinatorShutdownSequence.closeAuditEmitter(auditEmitter));
        progress.step("control-transport", () ->
                CoordinatorShutdownSequence.stopCoordinatorTransport(controlPlaneResultServer));
        progress.step("control-buffer", () -> {
            if (controlPlaneResultBuffer != null) controlPlaneResultBuffer.close();
        });
        progress.step("manual-quality-fetcher", () -> {
            if (qualityResults != null) qualityResults.close();
        });
        progress.step("generated-witness-fetcher", () -> {
            if (generatedInputWitnessFetcher != null) generatedInputWitnessFetcher.close();
        });
        progress.step("transport-allocator", () ->
                CoordinatorShutdownSequence.closeTransportAllocator(controlPlaneResultAllocator));
    }

    /** Starts coordination-dependent background work after the shared authority has started. */
    void startCoordinationLoops() {
        var service = java.util.Objects.requireNonNull(coordinationService, "Query coordination authority");
        if (recoveredTaskDrains != null) recoveredTaskDrains.start(schedulerExecutor());
        if (stageImports != null) {
            stageImportPoll = schedulerExecutor().scheduleWithFixedDelay(() -> {
                try {
                    stageImports.poll();
                } catch (RuntimeException failure) {
                    LOG.warn("event=stage_import_poll_failed", failure);
                }
            }, 0, 1, java.util.concurrent.TimeUnit.SECONDS);
        }
        if (trainingDatasetReads != null) {
            trainingReadPoll = schedulerExecutor().scheduleWithFixedDelay(() -> {
                try {
                    trainingDatasetReads.pollCloseRequests();
                } catch (RuntimeException failure) {
                    LOG.warn("event=training_read_close_reconcile_failed", failure);
                }
            }, 0, config.workerHealthCheckIntervalMs(), java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        java.util.function.LongSupplier activeControlTerm = service::getCurrentEpoch;
        startMaterializationMaintenance(service);
        if (artifactBuildStore == null || artifactBuildDispatcher != null) {
            return;
        }
        artifactBuildDispatcher = new org.pangrova.coordinator.generation.DurableGenerationDispatcher(
                new org.pangrova.coordinator.generation.DurableGenerationDispatcher.Dependencies(
                        artifactBuildStore, taskScheduler, workerManager, remoteTaskDispatcher,
                        taskTracker, config.coordinatorId(), activeControlTerm,
                        new org.pangrova.coordinator.generation.GenerationExecutionOwnership(
                                service, config.coordinatorId()),
                        jdbcStores.generations().stages(
                                metadataDataSource),
                        jdbcStores.generations().exchanges(metadataDataSource),
                        jdbcStores.generations().multipart(metadataDataSource),
                        queryDispatcher.dagEngine(), this::validateArtifactSnapshot,
                        this::prepareArtifactReadReceipts, this::terminalExportInventory, this::computeExportInventory,
                        this::typedOssWorkers),
                new org.pangrova.coordinator.generation.DurableGenerationDispatcher.Settings(
                        config.artifactDispatchLease(), config.artifactDispatchRetryDelay(),
                        config.artifactDispatchMaxInFlight()),
                new OtelExecutionTraceContextFactory());
        if (nativeIndexOutput != null) {
            artifactBuildDispatcher.installNativeIndexWorkers(
                    nativeIndexOutput.geometry().tenant(), nativeIndexOutput.enrolledWriters());
        }
        if (generatedValuesOutput != null) {
            artifactBuildDispatcher.installGeneratedValuesWorker(generatedValuesOutput.enrollment());
        }
        if (generatedValuesRead != null) artifactBuildDispatcher.installGeneratedValuesReader(generatedValuesRead);
        if (icebergOssGeneratedSource != null) {
            artifactBuildDispatcher.installIcebergOssGeneratedSource(icebergOssGeneratedSource);
        }
        artifactPoll = schedulerExecutor().scheduleWithFixedDelay(() -> {
            try {
                artifactBuildDispatcher.pollOnce();
            } catch (RuntimeException failure) {
                LOG.error("event=artifact_dispatch_poll_failed error={}",
                        failure.getMessage(), failure);
            }
        }, 0, 1, java.util.concurrent.TimeUnit.SECONDS);
        var training = queryExecutionBootstrap.trainingDatasetService();
        if (training != null) {
            trainingPublicationPoll = schedulerExecutor().scheduleWithFixedDelay(() -> {
                try {
                    training.reconcilePublications();
                } catch (RuntimeException failure) {
                    LOG.warn("event=training_dataset_publication_poll_failed", failure);
                }
            }, 1, TRAINING_PUBLICATION_POLL_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
            trainingRetentionPoll = new TrainingDatasetRetentionPoll(
                    schedulerExecutor(), training.retentionMaintenance()::poll);
            trainingRetentionPoll.start();
        }
        LOG.info("event=artifact_dispatcher_started coordinatorId={} maxInFlight={}",
                config.coordinatorId(), config.artifactDispatchMaxInFlight());
    }

    private java.util.List<org.pangrova.protocol.v2.DataSplit> prepareArtifactReadReceipts(
            org.pangrova.generation.api.job.GenerationJob job,
            java.util.List<org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation
                    .ReadCandidate> candidates) {
        var training = queryExecutionBootstrap.trainingDatasetService();
        if (training == null) {
            throw new IllegalStateException("Retained materialization has no existing Dataset lifecycle");
        }
        return training.prepareExportReadReceiptCandidates(job, candidates, nativeReadReceiptPorts);
    }

    private java.util.Optional<String> terminalExportInventory(org.pangrova.generation.api.job.GenerationJob job) {
        var training = queryExecutionBootstrap.trainingDatasetService();
        return training == null ? java.util.Optional.empty() : training.terminalExportInventory(job);
    }

    private java.util.Set<String> typedOssWorkers(org.pangrova.generation.api.job.GenerationJob job) {
        var training = queryExecutionBootstrap.trainingDatasetService();
        return training == null ? java.util.Set.of() : training.typedOssWorkers(job);
    }

    private java.util.Optional<String> computeExportInventory(org.pangrova.generation.api.job.GenerationJob job) {
        var training = queryExecutionBootstrap.trainingDatasetService();
        return training == null ? java.util.Optional.empty() : training.computeExportInventory(job);
    }

    private void validateArtifactSnapshot(org.pangrova.generation.api.job.GenerationJob job) {
        if (GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                && job.artifactId().startsWith("training-dataset/")) {
            var training = queryExecutionBootstrap.trainingDatasetService();
            if (training == null) {
                throw new IllegalStateException("Training Dataset artifact has no durable snapshot lifecycle");
            }
            training.validateExportSnapshot(job);
            return;
        }
        var indexing = moduleBootstrap.getIndexingBootstrap();
        if (indexing != null) {
            indexing.validateSnapshotPin(job);
            return;
        }
        if (job.dependencySet().nativeGeneratedVectorIdentity(job.sourceId(), job.sourceSnapshot()).isPresent()) {
            throw new IllegalStateException("Generated ANN requires the original live model measurement owner");
        }
        var queryIndexing = moduleBootstrap.getIndexQueryBootstrap();
        if (queryIndexing != null) {
            queryIndexing.validateSnapshotPin(job);
            return;
        }
        if (GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())) {
            throw new IllegalStateException("Native artifact has no snapshot lifecycle owner");
        }
    }

    private void startMaterializationMaintenance(
            HighAvailabilityCoordinationService service) {
        if (queryExecutionBootstrap == null || queryExecutionBootstrap.materializationKernels() == null
                || metadataDataSource == null || queryManager == null) {
            LOG.info("event=materialization_maintenance_unavailable coordinatorId={}",
                    config.coordinatorId());
            return;
        }
        var kernels = queryExecutionBootstrap.materializationKernels();
        var store = new org.pangrova.coordinator.materialization.CoordinatorPhysicalGenerationStore(
                kernels.catalogs(), new OtelExecutionTraceContextFactory(), kernels.commits());
        var recovery = new org.pangrova.coordinator.materialization.NativeCommitRecovery(
                kernels.commits(), store, kernels.catalogs());
        var maintenanceSettings = org.pangrova.coordinator.materialization.MaterializationMaintenance.Settings
                .defaults(config.coordinatorId());
        materializationMaintenance =
                new org.pangrova.coordinator.materialization.MaterializationMaintenance(
                        kernels, service, config.coordinatorId(), queryManager,
                        recovery,
                        new org.pangrova.coordinator.materialization.MaterializationMaintenance
                                .Dependencies(store, kernels.sourcePinning(), schedulerExecutor(),
                                        org.pangrova.common.concurrency.ManagedExecutorFactory
                                                .newSingleThreadExecutor("materialization-control"),
                                        org.pangrova.common.concurrency.ManagedExecutorFactory
                                                .newBoundedThreadPool("materialization-refresh",
                                                        maintenanceSettings.schedulesPerTick(),
                                                        maintenanceSettings.schedulesPerTick()),
                                        maintenanceSettings),
                                                                new OtelExecutionTraceContextFactory());
        materializationMaintenance.start();
    }

    /** Starts the bounded DDL/SHOW/DML acknowledgement transport, never query rows. */
    private CoordinatorResultService startControlPlaneResultTransport() {
        var started = ControlPlaneResultTransportBootstrap.start(
                config, tracingProvider, schedulerExecutor(), taskTracker::enterQueryOperation);
        controlPlaneResultServer = started.server();
        controlPlaneResultAllocator = started.allocator();
        controlPlaneResultBuffer = started.buffer();
        return started.service();
    }

    ScheduledExecutorService schedulerExecutor() {
        if (schedulerExecutor == null) {
            schedulerExecutor = ManagedExecutorFactory.newSingleThreadScheduledExecutor(
                    "coordinator-health-scheduler");
        }
        return schedulerExecutor;
    }

    /** Reader pins need the durable metadata authority; in-memory mode has no generations to pin. */
    private org.pangrova.materialization.usecase.ReaderPinLeases createReaderPinLeases() {
        if (metadataBootstrap == null) {
            return null;
        }
        var repository = metadataBootstrap.materializationRepository();
        return repository == null ? null
                : org.pangrova.materialization.usecase.ReaderPinLeases.forActiveQueries(
                        repository, java.time.Instant::now);
    }

    private org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits
            createNativeMaterializationCommits() {
        return metadataDataSource == null ? null
                : new org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits(
                        metadataDataSource);
    }

    private void startTimeoutScheduler() {
        java.time.Duration timeout = java.time.Duration.ofSeconds(config.queryTimeoutSeconds());
        java.time.Duration interval = java.time.Duration.ofSeconds(config.timeoutCheckIntervalSeconds());
        queryTimeoutScheduler = new QueryTimeoutScheduler(timeout, interval);
        queryTimeoutScheduler.start(queryManager);
        LOG.info("event=timeout_enforcer_started timeout={}s interval={}s",
                config.queryTimeoutSeconds(), config.timeoutCheckIntervalSeconds());
    }

    private void initSpeculation() {
        // The launcher also dispatches worker-loss task retries, so it exists even
        // when straggler speculation is disabled; only the detector stays gated.
        speculativeTaskLauncher = new SpeculativeTaskLauncher();
        if (!config.speculationEnabled()) {
            return;
        }
        var speculationConfig = new SpeculationConfig(true,
                SpeculationConfig.DEFAULT_DETECTION_INTERVAL_MS, true, true,
                SpeculationConfig.DEFAULT_DATA_SKEW_MULTIPLIER, java.util.Map.of(),
                SpeculationConfig.DEFAULT_MEDIAN_MULTIPLIER,
                config.speculationSingleTaskDurationThresholdMs());
        speculativeStageHandler = new SpeculativeStageHandler(
                speculationConfig, new StragglerDetector(speculationConfig),
                speculativeTaskLauncher,
                speculativeTaskRegistry);
        LOG.info("event=speculation_initialized");
    }

    private void startSpeculationScheduler() {
        if (speculativeStageHandler == null || !speculativeStageHandler.isEnabled()) {
            return;
        }
        speculationScheduler = new org.pangrova.scheduler.speculation.SpeculativeExecutionScheduler(
                speculativeStageHandler,
                new CoordinatorSpeculativeQueryInventory(queryManager),
                speculativeTaskRegistry,
                SpeculationConfig.DEFAULT_DETECTION_INTERVAL_MS);
        speculationScheduler.start();
    }

    private TaskStatusReceiver buildTaskStatusReceiver() {
        CatalogRegistry catalog = metadataBootstrap != null
                ? metadataBootstrap.catalogRegistry() : null;
        DAGDispatchEngine engine = queryDispatcher.dagEngine();
        engine.setOperatorStatsRegistry(queryAuditServices.operatorStatsRegistry());
        writeCommitJournal = WriteCommitComponentFactory.createJournal(metadataDataSource);
        writeCommitRecoveryService = WriteCommitComponentFactory.createRecoveryService(
                writeCommitJournal, catalog,
                WriteCommitComponentFactory.createQuarantineStore(metadataDataSource), originalSdkWrites);
        TaskStatusReceiver receiver = createTaskStatusReceiver(
                catalog, engine, writeCommitJournal);
        originalSdkWrites.ifPresent(receiver::setOriginalSdkWrites);
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) {
            receiver.setManagedWriteQualityGate(new MetaWriteQualityGate(source, metaCatalogProjection,
                    sourceObjects, () -> qualityReads, () -> queryManager));
        }
        if (moduleBootstrap != null && moduleBootstrap.getWriteQualityGate() != null) {
            receiver.setWriteQualityGateWithInput(moduleBootstrap.getWriteQualityGate());
        }
        org.pangrova.coordinator.query.task.write.WriteCommitFencer fencer =
                WriteCommitComponentFactory.createFencer(coordinationService);
        if (fencer != null) {
            receiver.setWriteCommitFencer(fencer);
        }
        return receiver;
    }

    JournaledCdcRuntime.WorkerDispatch cdcWorkerDispatch(HighAvailabilityCoordinationService service) {
        return cdcWorkerDispatch(service, java.util.Optional.empty());
    }

    JournaledCdcRuntime.WorkerDispatch cdcWorkerDispatch(HighAvailabilityCoordinationService service,
            java.util.Optional<IcebergOriginalSdkWriteRuntime> originalIceberg) {
        return new JournaledCdcRuntime.WorkerDispatch(service, queryDispatcher.taskDispatcher(),
                queryDispatcher.workerSelector(), taskTracker, taskStatusReceiver, stateJournal,
                new org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore(
                        metadataDataSource)::record, originalIceberg);
    }

    private boolean releaseDrainedRecovery(org.pangrova.execution.api.ownership.ExecutionAnchor claim) {
        // The same process can claim its own expired grant while local resources still exist.
        var original = queryManager.getStateMachine(claim.executionId());
        if (original != null && !original.physicalCleanupApplied()) return false;
        if (!durableRecovery.releaseRecoveredQuery(claim)) return false;
        if (original != null) original.confirmPhysicalRetirement();
        return true;
    }

    java.util.Set<String> observedRecoveryExecutions(java.util.Set<String> executions) {
        if (!(stateJournal instanceof org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal journal)) {
            throw new IllegalStateException("Durable recovery requires the shared task journal");
        }
        return journal.observedRecoveryExecutions(executions);
    }

    java.util.Set<String> observedCompactionRecoveries(
            java.util.List<org.pangrova.execution.api.ownership.ExecutionAnchor> claims,
            java.util.Set<String> eligible) {
        var recovery = compactionRecovery;
        if (recovery == null) return java.util.Set.of();
        return claims.stream().filter(claim -> eligible.contains(claim.executionId()) && recovery.owns(claim))
                .map(org.pangrova.execution.api.ownership.ExecutionAnchor::executionId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    /** Must be called only by the qualified continuation composition before the ordinary recovery owner starts. */
    synchronized void installOrdinaryQueryContinuation(RecoveredTaskDrainPoll.OrdinaryReadContinuation runtime) {
        if (recoveredTaskDrains == null || queryManager == null
                || config.shuffleMode() != org.pangrova.config.enums.ShuffleMode.REMOTE) {
            throw new IllegalStateException("Ordinary query continuation requires governed remote Shuffle recovery");
        }
        recoveredTaskDrains.installOrdinaryContinuation(runtime);
        queryManager.bindOrdinaryRetryObserver(recoveredTaskDrains::offerOrdinaryRetry);
    }

    /** Explicit assembly for a deployment that qualified the governed remote result continuation. */
    synchronized void installOrdinaryQueryContinuation(CoordinatorOriginalResultRelease release,
            java.util.Optional<CoordinatorOriginalAdaptiveRelease> adaptive) {
        if (!(stateJournal instanceof org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal journal)
                || metadataBootstrap == null || queryExecutionBootstrap == null) {
            throw new IllegalStateException("Original result continuation requires the existing durable query owner");
        }
        var runtime = new OriginalReadContinuationRuntime(queryManager, queryDispatcher, durableRecovery, journal,
                metadataBootstrap.catalogRegistry(), queryExecutionBootstrap.originalResultRecoveryProvider(), release,
                adaptive, submitDeadlines, asyncSubmitExecutor);
        taskTracker.addExecutionDrainListener(actual -> {
            var compact = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals
                    .compactExecutionDrainReceipt(actual);
            var attempt = compact.getAttempt();
            var owner = attempt.getExecutionOwner();
            journal.retainJoinedResultExit(attempt.getQueryOrJobId(), attempt.getTaskId(), owner.getOwnerIncarnation(),
                    owner.getFencingToken(), org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()),
                    compact.toByteArray());
        });
        installOrdinaryQueryContinuation(runtime);
    }

    void trackRecoveredTaskDrains(java.util.List<org.pangrova.execution.api.ownership.ExecutionAnchor> claims) {
        if (recoveredTaskDrains != null) recoveredTaskDrains.track(claims);
    }

    java.util.Set<String> recoverWriteCommitIntents(
            java.util.List<org.pangrova.execution.api.ownership.ExecutionAnchor> claimed) {
        return durableRecovery.recover(claimed, writeCommitRecoveryService);
    }

    /**
     * Chooses the receiver wiring: the speculation-aware variant additionally carries the
     * duplicate-task resolver and remote dispatcher needed to launch a straggler's duplicate and
     * cancel the loser.
     */
    private TaskStatusReceiver createTaskStatusReceiver(
            CatalogRegistry catalog, StageCompletionCallback stageCallback,
            org.pangrova.persistence.query.api.commit.WriteCommitJournal journal) {
        boolean speculative = config.speculationEnabled() && speculativeTaskLauncher != null;
        org.pangrova.coordinator.query.task.report.GenerationWorkReportSink artifactSink =
                artifactBuildStore == null
                        ? org.pangrova.coordinator.query.task.report.GenerationWorkReportSink.rejecting()
                        : new org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink(
                                artifactBuildStore,
                                jdbcStores.generations().stages(
                                        metadataDataSource));
        TaskStatusReceiver receiver = new TaskStatusReceiver(new TaskStatusReceiverContext(
                queryManager, taskTracker, workerManager,
                speculative ? speculativeTaskLauncher : null,
                speculative ? new DuplicateTaskResolver() : null,
                speculative ? remoteTaskDispatcher : null,
                queryManager.getStateJournal(), catalog, writeCommitTracker, stageCallback,
                moduleBootstrap != null ? moduleBootstrap.getLineageEmitter() : null,
                journal, artifactSink));
        receiver.setOperatorStatsRegistry(queryAuditServices.operatorStatsRegistry());
        return receiver;
    }

    private CircuitBreakerPolicy resolveCircuitBreaker() {
        CircuitBreakerPolicy cb = moduleBootstrap != null ? moduleBootstrap.getCircuitBreakerPolicy() : null;
        this.circuitBreaker = cb;
        if (cb == null) {
            LOG.debug("event=circuit_breaker_skip reason=resilience_disabled");
        }
        return cb;
    }

    private void initCoordinatorMetrics() {
        if (metricsProvider == null) {
            return;
        }
        new org.pangrova.observability.sdk.metrics.CoordinatorMetrics(
                metricsProvider, () -> (double) workerManager.getActiveWorkers().size());
        LOG.info("event=coordinator_metrics_initialized");
    }

    WorkerManager workerManager() { return workerManager; }
    WorkerRegistry workerRegistry() {
        return java.util.Objects.requireNonNull(workerRegistry, "Worker registry not initialized");
    }
    AuditEventEmitter auditEmitter() { return auditEmitter; }
    org.pangrova.persistence.query.api.commit.WriteCommitJournal writeCommitJournal() { return writeCommitJournal; }
    MetricsProvider metricsProvider() {
        return metricsProvider;
    }

    SqlSessionResource sqlSessionResource(org.pangrova.security.authentication.AuthenticationManager authentication) {
        if (sqlSessions == null) return null;
        return new SqlSessionResource(sessionMembership(metaSqlSessionMembership, sqlSessions), authentication);
    }

    static MetaSqlSessionMembership sessionMembership(MetaSqlSessionMembership membership, SqlSessionStore store) {
        if (membership == null || membership.store() != store) {
            throw new IllegalStateException("Meta SQL session membership must own the selected SQL session store");
        }
        return membership;
    }

    AccessControl accessControl() { return accessControl; }

    org.pangrova.security.tenant.TenantResolver tenantResolver() {
        return moduleBootstrap == null ? null : moduleBootstrap.getTenantResolver();
    }

    org.pangrova.server.coordinator.http.endpoint.LineageResource lineageResource() {
        if (metaQueryJournal != null && metadataDataSource == null) {
            return org.pangrova.server.coordinator.http.endpoint.LineageResource.terminalHistory(
                    queryManager::readAccess, metaQueryJournal.publisher()::lineageHistory,
                    System.getProperty("pangrova.lineage.namespace", "pangrova"));
        }
        return moduleBootstrap == null ? null : moduleBootstrap.getLineageResource();
    }

    org.pangrova.protocol.http.TaskFileCustodyReply proveOriginalRetainedBlobResult(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.http.TaskFileCustodyRequest proof,
            org.pangrova.protocol.v2.TaskRequest retained) {
        if (trainingDatasetReads == null || (blobFlightRole == null && ossBlobFlightRole == null)) {
            throw new IllegalStateException("Original retained Blob query owner is not installed");
        }
        return trainingDatasetReads.proveOriginalRetainedBlobResult(peer, proof, retained);
    }

    org.pangrova.protocol.http.TaskFileCustodyReply proveOriginalHistoryRead(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.http.TaskFileCustodyRequest proof,
            org.pangrova.protocol.v2.TaskRequest retained) {
        if (trainingDatasetReads == null) {
            throw new IllegalStateException("Original retained history query owner is not installed");
        }
        return trainingDatasetReads.proveOriginalHistoryRead(peer, proof, retained);
    }

    java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedHistoryAccess>
            retainedRealtimeHistory() {
        return trainingDatasetReads == null ? java.util.Optional.empty() : trainingDatasetReads.retainedHistoryAccess();
    }

    java.util.concurrent.CompletionStage<org.pangrova.query.api.submission.QuerySubmissionResult>
            submitOfficialRankedRead(TrustedOfficialRankedRead request, QuerySession caller) {
        String queryId = java.util.UUID.randomUUID().toString();
        return queryManager.submitAdmittedRead(queryId, "READ ORIGINAL OFFICIAL INDEX", caller,
                (state, session) -> queryDispatcher.startOfficialRankedRead(state, request.sourceSelect(),
                        session, request.table(), request.selected(), request.accepted(), request.intent()));
    }

    java.util.concurrent.CompletionStage<org.pangrova.query.api.submission.QuerySubmissionResult>
            submitRetainedStageFileInsert(String queryId, String sql, QuerySession caller,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName target,
                    org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits,
                    TrustedRetainedFileInsertSource source, NativeDatasetControlBootstrap catalogOwner) {
        requireRetainedStageFileQueryRead();
        var statement = new org.pangrova.parser.syntax.AntlrSqlParser().parse(sql);
        return queryManager.submitAdmittedWrite(queryId, sql, caller.withQueryId(queryId), (state, session) -> {
            if (!state.hasJournalOwnership() || state.journalGrant() == null
                    || !queryId.equals(state.journalGrant().executionId())) {
                throw new IllegalStateException("Retained FILE INSERT lacks its original admitted write grant");
            }
            var input = new org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission(
                    queryId, session.tenantId(), target, limits);
            return queryDispatcher.startRetainedFileInsert(state, statement, session, input,
                    authorized -> selectRetainedFile(authorized, source, catalogOwner));
        });
    }

    private org.pangrova.coordinator.query.execution.dispatch.RetainedStageFileInsert selectRetainedFile(
            org.pangrova.query.api.session.QuerySession admitted, TrustedRetainedFileInsertSource source,
            NativeDatasetControlBootstrap catalogOwner) {
        try (var operation = admitted.queryAuthority().orElseThrow().enterOperation()) {
            var anchor = coordinationService.requireExecutionAnchor(admitted.queryId());
            var table = source.table();
            var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(table.schema(), table.table());
            var connector = org.pangrova.coordinator.query.session.SessionContextConverter
                    .toConnectorSession(admitted, table.catalog(), table.schema());
            var metadata = metadataBootstrap.catalogRegistry().queryCatalog(table.catalog(), connector).metadata();
            var selection = metadata.bindRead(connector, metadata.getTableHandle(connector, name)
                    .withTimeTravelSnapshot(Long.toString(source.version())));
            var snapshot = metadata.retainedPublication(connector, selection).orElseThrow();
            if (snapshot.version() != source.version() || !snapshot.membershipId().equals(source.membershipId())
                    || !snapshot.tenant().equals(admitted.tenantId())) {
                throw new IllegalArgumentException("Retained FILE differs from the selected accepted publication");
            }
            var key = new org.pangrova.connector.api.metadata.SourceTableKey(admitted.tenantId(), name);
            var file = source.file();
            var row = new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection(
                    key, snapshot, anchor, source.field(), file.publicationId(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(file.uri()), file.object().checksum(),
                    file.object().size(), file.mimeType());
            return new org.pangrova.coordinator.query.execution.dispatch.RetainedStageFileInsert(
                    table, selection, row, file, source.destinationColumn(),
                    catalogOwner.catalogAuthority(snapshot.deployment()));
        }
    }

    java.util.concurrent.CompletionStage<byte[]> submitRetainedStageFile(
            TrustedRetainedStageFileRequest request, QuerySession caller, NativeDatasetControlBootstrap catalogOwner) {
        var read = requireRetainedStageFileQueryRead();
        String queryId = java.util.UUID.randomUUID().toString();
        var result = new java.util.concurrent.atomic.AtomicReference<byte[]>();
        return queryManager.submitAdmittedRead(queryId, "READ ORIGINAL RETAINED STAGE FILE", caller,
                (state, session) -> {
                    if (!state.hasJournalOwnership() || state.journalGrant() == null
                            || !queryId.equals(state.journalGrant().executionId())
                            || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Retained FILE lacks its original admitted query grant");
                    }
                    var anchor = coordinationService.requireExecutionAnchor(queryId);
                    var source = request.snapshot();
                    var table = request.table();
                    var file = request.file();
                    var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(
                            table.schema(), table.table());
                    var key = new org.pangrova.connector.api.metadata.SourceTableKey(session.tenantId(), name);
                    var selected = new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection(
                            key, source, anchor, request.field(), file.publicationId(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(file.uri()), file.object().checksum(),
                            file.object().size(), file.mimeType());
                    var authority = catalogOwner.catalogAuthority(source.deployment());
                    result.set(read.read(session, table, request.selection(), authority, selected, file,
                            request.offset(), request.bytes()).content());
                    state.markNoResult();
                    state.toFinisher().run();
                    return java.util.concurrent.CompletableFuture.completedFuture(QueryDispatchOutcome.none());
                }).thenApply(status -> {
                    if (!queryId.equals(status.queryId()) || status.state() != QueryState.FINISHED
                            || status.resultDisposition() != ResultDisposition.NONE) {
                        throw new IllegalStateException("Original retained FILE read did not finish");
                    }
                    return java.util.Objects.requireNonNull(result.get(), "Missing original retained FILE window");
                });
    }

    java.util.concurrent.CompletionStage<SourceSnapshot> publishOfficialIndex(
            OfficialIndexPublicationExecutor.Request request,
            QuerySession caller) {
        var publication = new OfficialIndexPublicationExecutor(
                metadataBootstrap.catalogRegistry(), accessControl);
        return submitOfficialIndexPublication("PUBLISH ORIGINAL OFFICIAL INDEX", caller,
                session -> publication.publish(session, request));
    }

    java.util.concurrent.CompletionStage<SourceSnapshot> publishScalarIndex(
            OfficialIndexPublicationExecutor.ScalarRequest request, QuerySession caller) {
        var publication = new OfficialIndexPublicationExecutor(
                metadataBootstrap.catalogRegistry(), accessControl);
        return submitOfficialIndexPublication("PUBLISH ORIGINAL SCALAR INDEX", caller,
                session -> publication.publishScalar(session, request));
    }

    private java.util.concurrent.CompletionStage<SourceSnapshot> submitOfficialIndexPublication(
            String label, QuerySession caller, java.util.function.Function<QuerySession, SourceSnapshot> publication) {
        String queryId = java.util.UUID.randomUUID().toString();
        var result = new java.util.concurrent.atomic.AtomicReference<SourceSnapshot>();
        return queryManager.submitAdmittedWrite(queryId, label, caller,
                (state, session) -> {
                    if (!state.hasJournalOwnership() || state.journalGrant() == null
                            || !queryId.equals(state.journalGrant().executionId())
                            || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Official index publication lacks its original query grant");
                    }
                    result.set(publication.apply(session));
                    state.markNoResult();
                    state.toFinisher().run();
                    return java.util.concurrent.CompletableFuture.completedFuture(
                            QueryDispatchOutcome.none());
                }).thenApply(status -> {
                    if (!queryId.equals(status.queryId())
                            || status.state() != QueryState.FINISHED
                            || status.resultDisposition() != ResultDisposition.NONE) {
                        throw new IllegalStateException("Original official index query did not finish");
                    }
                    return java.util.Objects.requireNonNull(result.get(), "Missing original index publication");
                });
    }

    java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedPartitionEnrollment>
            retainedSelectedOssDataset() {
        if (trainingDatasetReads == null || releasePolicies.selectedOssPartition().isEmpty()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(trainingDatasetReads.retainedPartitionEnrollment());
    }

    record DatasetQualificationServices(
            org.pangrova.coordinator.feature.TrainingDatasetStatementService statements,
            org.pangrova.coordinator.feature.TrainingDatasetReadService reads) { }

    /** Package-private embedding seam, not a route or a feature flag. */
    DatasetQualificationServices datasetQualificationServices() {
        return new DatasetQualificationServices(java.util.Objects.requireNonNull(
                queryExecutionBootstrap.trainingDatasetService()),
                java.util.Objects.requireNonNull(trainingDatasetReads));
    }

    private java.util.List<TrainingDatasetsResource.HistorySource> retainedHistorySources(
            QuerySession session, String stream,
            java.util.Optional<TrainingDatasetsResource.HistoryInterval> interval) {
        return retainedHistorySelection(session, stream, (table, epoch) -> {
            var history = trainingDatasetReads.retainedHistoryAccess().orElseThrow();
            var selected = history.committedBatches(session, table, stream, epoch, () -> interval
                    .map(bounds -> writeCommitJournal.committedCdcRange(session.tenantId(), stream, epoch,
                            bounds.first(), bounds.last()))
                    .orElseGet(() -> writeCommitJournal.committedCdcEventHead(session.tenantId(), stream, epoch)));
            return java.util.Optional.of(selected.stream()
                    .map(batch -> historySource(stream, table, batch)).toList());
        }).orElseGet(java.util.List::of);
    }

    private java.util.Optional<TrainingDatasetsResource.HistoryProgress> retainedHistoryProgress(
            QuerySession session, String stream) {
        return retainedHistorySelection(session, stream, (table, epoch) -> {
            var history = trainingDatasetReads.retainedHistoryAccess().orElseThrow();
            return history.committedProgress(session, table, stream, epoch,
                            () -> writeCommitJournal.committedCdcEventProgress(session.tenantId(), stream, epoch))
                    .map(progress -> new TrainingDatasetsResource.HistoryProgress(
                            historySource(stream, table, progress.batch()), progress));
        });
    }

    private static TrainingDatasetsResource.HistorySource historySource(String stream,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            org.pangrova.coordinator.feature.TrainingDatasetReadService.CommittedBatch batch) {
        return new TrainingDatasetsResource.HistorySource(stream, table.catalog(), table.schema(),
                table.table(), batch.baseSnapshotId(), batch.executionId());
    }

    /** Resolve and recheck the exact tenant, stream incarnation and target around every authorized journal read. */
    private <T> java.util.Optional<T> retainedHistorySelection(QuerySession session, String stream,
            java.util.function.BiFunction<org.pangrova.connector.api.metadata.table.QualifiedTableName,
                    String, java.util.Optional<T>> lookup) {
        if (streamingBootstrap == null || writeCommitJournal == null) return java.util.Optional.empty();
        var described = streamingBootstrap.getDdlExecutor().describe(stream, session.tenantId())
                .filter(state -> state.targetKind() == org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE);
        if (described.isEmpty()) return java.util.Optional.empty();
        var state = described.orElseThrow();
        var table = org.pangrova.connector.api.metadata.table.QualifiedTableName.resolve(
                java.util.List.of(state.targetTable().split("\\.")));
        var epoch = state.checkpointId();
        var selected = lookup.apply(table, epoch);
        if (streamingBootstrap.getDdlExecutor().describe(stream, session.tenantId())
                .filter(current -> current.targetKind() == state.targetKind()
                        && epoch.equals(current.checkpointId()) && state.targetTable().equals(current.targetTable()))
                .isEmpty()) return java.util.Optional.empty();
        return selected;
    }

    TrainingDatasetsResource trainingDatasetsResource() {
        if (trainingDatasetReads == null) return null;
        return new TrainingDatasetsResource(
                trainingDatasetReads, moduleBootstrap.getTenantResolver(), new OtelExecutionTraceContextFactory(),
                java.time.Clock.systemUTC(), config.physicalDatasetQualificationEnabled(),
                this::retainedHistorySources, this::retainedHistoryProgress);
    }

    org.pangrova.server.coordinator.http.endpoint.file.StageImportsResource stageImportsResource() {
        return stageImports == null ? null : stageImports.publicResource();
    }

    org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource stageImportSourceResource() {
        return stageImports == null ? null : stageImports.privateResource();
    }

    StageImportRuntime exactStage(TrustedExactStageRelease owner) {
        if (stageImports == null || releasePolicies.exactStage().filter(installed -> installed == owner).isEmpty()) {
            throw new IllegalStateException("Exact FILE preparation requires the original deployment owner");
        }
        return stageImports;
    }

    void recoverStageImport(org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        // Missing configuration must retain the exact old parent rather than retire it as an ordinary SQL orphan.
        if (stageImports != null) stageImports.recover(anchor);
    }

    QueryManager queryManager() { return queryManager; }
    QueryAuditServices queryAuditServices() { return queryAuditServices; }
    TaskStatusReceiver taskStatusReceiver() { return taskStatusReceiver; }
    private org.pangrova.coordinator.feature.GeneratedInputWitnessDispatchOwner generatedInputWitness;
    private org.pangrova.transport.client.FlightResultFetcher generatedInputWitnessFetcher;

    void installGeneratedInputWitness(GeneratedInputWitnessTaskRole role) {
        if (generatedInputWitness != null || trainingDatasetReads == null
                || !(stateJournal instanceof org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal)) {
            throw new IllegalStateException(
                    "Generated witness requires the original durable Dataset and query journal");
        }
        var tls = config.shuffleTlsConfig();
        if (tls == null) {
            throw new IllegalStateException("Generated witness requires the authenticated Flight transport");
        }
        var fetcher = new org.pangrova.transport.client.FlightResultFetcher(
                new org.pangrova.transport.client.security.ResultTransportSecurity(
                        true, tls.rootCa(), tls.certificateChain(), tls.privateKey()));
        try {
            var owner = new org.pangrova.coordinator.feature.GeneratedInputWitnessDispatchOwner(
                    queryDispatcher, taskTracker, stateJournal::appendTaskIssuancesSync, role,
                    java.time.Clock.systemUTC());
            queryExecutionBootstrap.trainingDatasetService().installNativeGeneratedWitness(owner,
                    (parent, detail, dispatch, deadlineEpochMs, requireCurrent) -> {
                        var state = queryManager.getStateMachine(parent.queryId());
                        if (state == null || !state.hasJournalOwnership() || state.journalGrant() == null
                                || state.isTerminal()) {
                            throw new IllegalStateException("Generated witness requires its original active parent");
                        }
                        var grant = state.journalGrant();
                        long deadline = Math.min(deadlineEpochMs, Math.min(grant.expiresAt().toEpochMilli(),
                                System.currentTimeMillis() + java.time.Duration.ofSeconds(
                                        config.effectiveTaskTimeoutSeconds()).toMillis()));
                        return org.pangrova.server.coordinator.governance.GeneratedInputWitnessFlightReadback.execute(
                                queryManager, fetcher, parent, grant, detail, deadline, dispatch, requireCurrent)
                                .stream().map(row ->
                                        new org.pangrova.coordinator.feature.TrainingDatasetStatementService
                                                .NativeWitnessRow(
                                                row.sourceObjectId(), row.ordinal(), row.physicalPosition(),
                                                row.inputSha256())).toList();
                    });
            generatedInputWitnessFetcher = fetcher;
            generatedInputWitness = owner;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, fetcher::close);
            throw failure;
        }
    }

    org.pangrova.protocol.http.TaskFileCustodyReply proveGeneratedInputWitness(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.http.TaskFileCustodyRequest proof, org.pangrova.protocol.v2.TaskRequest retained) {
        if (generatedInputWitness == null) throw new IllegalStateException("Generated witness is not enrolled");
        return generatedInputWitness.prove(peer, proof, retained);
    }

    CoordinatorTaskTracker taskTracker() { return taskTracker; }

    ExternalIcebergIssuedReadVerifier externalIcebergVerifier(
            org.pangrova.protocol.catalog.IcebergMixedReadQualification role, ExternalTableMetadataControl external) {
        if (!(stateJournal instanceof CommittedTaskIssuanceReader journal)) {
            throw new IllegalStateException(
                    "External Iceberg reads require the original committed task issuance authority");
        }
        var authority = java.util.Objects.requireNonNull(coordinationService, "Query coordination authority");
        return new ExternalIcebergIssuedReadVerifier(journal, authority::currentDurableExecutionAnchor,
                taskTracker, workerManager::getActiveWorkers, authority::getCurrentEpoch,
                role, metadataBootstrap.catalogRegistry(), external);
    }
    CircuitBreakerPolicy circuitBreaker() { return circuitBreaker; }
    /** Exposed for lifecycle tests; this server only carries control-plane statements. */
    TransportServerLifecycle coordinatorTransportServer() { return controlPlaneResultServer; }
    CacheAffinityAssigner cacheAffinityAssigner() { return cacheAffinityAssigner; }
    QueryDispatcher queryDispatcher() { return queryDispatcher; }

    /**
     * Retries one task whose worker was declared dead. The replacement identity is
     * admitted onto its Stage before dispatch, so a late report from the dead attempt
     * can neither complete nor fail the Stage.
     *
     * @return true when a replacement was dispatched; false when no retry is possible
     */
    boolean retryTaskOnDeadWorker(String queryId, String taskId, String deadWorkerId) {
        if (speculativeTaskLauncher == null || queryDispatcher == null) {
            return false;
        }
        var engine = queryDispatcher.dagEngine();
        int maxRetries = config.query().workerMaxRetry();
        try {
            String retryId = speculativeTaskLauncher.retryFailedTask(
                    queryId, taskId, deadWorkerId,
                    new TaskRetryAdmission() {
                        @Override
                        public boolean reserve(String candidateId) {
                            return engine.tryPrepareTaskRetry(
                                    queryId, taskId, candidateId, maxRetries);
                        }

                        @Override
                        public void rollback(String candidateId) {
                            engine.rollbackTaskRetry(queryId, taskId, candidateId);
                        }
                    });
            return retryId != null;
        } catch (RuntimeException failure) {
            LOG.warn("event=task_retry_dispatch_failed queryId={} taskId={} workerId={} error={}",
                    queryId, taskId, deadWorkerId, failure.getMessage());
            return false;
        }
    }
    NativeWriteCommitTracker writeCommitTracker() {
        return writeCommitTracker;
    }
}
