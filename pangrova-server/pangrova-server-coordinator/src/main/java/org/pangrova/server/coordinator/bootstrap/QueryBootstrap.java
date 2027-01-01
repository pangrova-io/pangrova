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
import org.pangrova.coordinator.query.task.ManagedWriteJournal;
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
    private final HighAvailabilityCoordinationService coordinationService;
    private final QueryDurableRecovery durableRecovery;
    private final org.pangrova.security.api.secret.SecretResolver secretResolver;
    private final CoordinatorDataCatalog.Stores dataCatalogStores;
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
        CoordinatorMetaTaskSelectionEmitter create(
                CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes);
    }

    private MetaTaskEmitterFactory metaTaskEmitterFactory;
    private CoordinatorMetaTaskSelectionEmitter metaSelection;
    private org.pangrova.metadata.api.catalog.CatalogMetadataAuthority metaCatalogAuthority;

    private org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection metaCatalogProjection;

    private java.util.Optional<MetaSourceObjects> sourceObjects;
    private Optional<MetaIcebergNativeMembership> nativeProofReader = Optional.empty();

    void configureNativeProofReader(MetaIcebergNativeMembership reader) {
        if (nativeProofReader.isPresent() || queryDispatcher != null) {
            throw new IllegalStateException("Native proof reader must be configured before query planning");
        }
        nativeProofReader = Optional.of(java.util.Objects.requireNonNull(reader));
    }
    private org.pangrova.transport.client.FlightResultFetcher qualityResults;
    private org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.Manual qualityReads;

    private MetaExternalRegistrationTask.Deployment externalRegistrations;

    void configureExternalRegistrations(MetaExternalRegistrationTask.Deployment deployment) {
        if (queryManager != null || externalRegistrations != null) {
            throw new IllegalStateException("External registration roles are already frozen");
        }
        externalRegistrations = java.util.Objects.requireNonNull(deployment);
    }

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

    Optional<org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions> copySourceReads() {
        return Optional.ofNullable(fileServices).map(QueryFileServices::copySourceReads);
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
    private final CoordinatorMetaRuntime metaRuntime;
    private org.pangrova.governance.api.audit.GovernanceAuditTrail metaGovernanceAudit;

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
    private final GenerationServices generation;
    private final MetaGenerationJobs generationJobs;
    private org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator
            generatedValueMaterialization;
    private org.pangrova.ai.control.embedding.EmbeddingModelRegistry
            embeddingModelRegistry;
    private org.pangrova.ai.control.model.AiModelRegistry aiModelRegistry;
    private CoordinatorNativeIndexOutputDeployment nativeIndexOutput;
    private CoordinatorNativeIndexReadDeployment nativeIndexReader;

    void configureNativeIndexReader(CoordinatorNativeIndexReadDeployment installed) {
        if (nativeIndexReader != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Native index reader must be configured once before dispatch");
        }
        nativeIndexReader = java.util.Objects.requireNonNull(installed);
    }

    private record AnnModel(
            org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.GeneratedAnnReadCheck read,
            org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver.MeasurementAuthority measurement) {}

    private AnnModel annModel;

    void configureGeneratedAnn(
            org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.GeneratedAnnReadCheck read,
            org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver.MeasurementAuthority measurement) {
        if (annModel != null || queryExecutionBootstrap != null || artifactBuildDispatcher != null) {
            throw new IllegalStateException("Generated ANN evidence must be configured once before dispatch");
        }
        annModel = new AnnModel(java.util.Objects.requireNonNull(read), java.util.Objects.requireNonNull(measurement));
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
    private QueryDispatcher queryDispatcher;
    private MetaManagedInsert managedInserts;
    private MetaMaterializationReaderOwners materializationReaderOwners;
    private MetaPaimonPrivateCreation paimonPrivateCreation;

    void configurePaimonPrivateCreation(MetaPaimonPrivateCreation original) {
        if (paimonPrivateCreation != null || managedInserts != null || queryDispatcher != null) {
            throw new IllegalStateException("Private Paimon owner must be configured once before dispatch");
        }
        paimonPrivateCreation = java.util.Objects.requireNonNull(original);
    }

    MetaPaimonPrivateCreation paimonPrivateCreation() { return paimonPrivateCreation; }
    private java.util.function.Supplier<MetaBlobGenesis> blobGenesis;
    private MetaIndexDeclarations.LanceInput lanceInput;
    private NativeDatasetControlBootstrap exportControls;

    synchronized void bindNativeCatalogs(NativeDatasetControlBootstrap controls,
            org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess inventory,
            java.util.function.Supplier<MetaSourceObjects> sourceFrames) {
        if (blobGenesis != null || managedInserts != null || queryExecutionBootstrap != null) {
            throw new IllegalStateException("Native catalog access must be installed once before dispatch");
        }
        java.util.Objects.requireNonNull(sourceFrames);
        lanceInput = new MetaIndexDeclarations.LanceInput(
                java.util.Objects.requireNonNull(controls), java.util.Objects.requireNonNull(inventory));
        exportControls = controls;
        blobGenesis = () -> controls.metaBlobGenesis(sourceFrames);
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) {
            source.paimon().ifPresent(reader -> reader.bindLogicalQualification(controls::supportsPaimonOssLogicalRoot));
        }
    }
    MetaOriginalSqlBlobRead originalSqlBlob() {
        if(!(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) || blobGenesis==null)throw new IllegalStateException("No current managed SQL Blob reader");
        return new MetaOriginalSqlBlobRead(source,metaCatalogProjection,blobGenesis,config.core().pluginDirectory());
    }
    private MetaWriteQualityGate managedQuality;
    private MetaWriteJournal managedJournal;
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
    private java.nio.file.Path compactionCustody;
    private IcebergCompactionObservation icebergCompactionObservation = IcebergCompactionObservation.none();
    private MetaCompactionStages compactionStages;
    private MetaTableMaintenanceStore compactionStore;
    private org.pangrova.table.maintenance.TableControlMaintenanceService compactionHistory;

    synchronized MetaTableMaintenanceStore compactionStore() {
        if (compactionStore == null) {
            compactionStore = new MetaTableMaintenanceStore(java.util.Objects.requireNonNull(metaRuntime));
        }
        return compactionStore;
    }

    synchronized org.pangrova.table.maintenance.TableControlMaintenanceService compactionHistory() {
        if (compactionHistory == null) {
            compactionHistory = new org.pangrova.table.maintenance.TableControlMaintenanceService(compactionStore());
        }
        return compactionHistory;
    }

    void configureCompactionCustody(java.nio.file.Path admission) {
        if (compactionCustody != null || queryManager != null) {
            throw new IllegalStateException("Compaction custody is already frozen");
        }
        compactionCustody = java.util.Objects.requireNonNull(admission);
    }

    MetaCompactionPages compactionPages() {
        return compactionStages().pages();
    }

    /** The default observation reports nothing; only an explicit owner installs an observer. */
    synchronized void configureIcebergCompactionObservation(IcebergCompactionObservation observation) {
        if (compactionStages != null) {
            throw new IllegalStateException("Iceberg compaction observation is already frozen");
        }
        icebergCompactionObservation = java.util.Objects.requireNonNull(observation);
    }

    synchronized MetaCompactionStages compactionStages() {
        if (compactionStageOperationsClosed || compactionCustody == null || metaRuntime == null) {
            throw new IllegalStateException("Missing Meta compaction authority");
        }
        if (compactionStages == null) {
            var objects = sourceObjects.orElseThrow(
                    () -> new IllegalStateException("Missing exact compaction object store"));
            var windows = new TaskWindowObjects(objects.location(), objects.provider());
            var pages = new MetaCompactionPages(metaRuntime, windows, objects, compactionCustody,
                    (group, attempt) -> compactionStages().receipt(group, attempt), icebergCompactionObservation);
            compactionStages = new MetaCompactionStages(metaRuntime, windows, objects, compactionCustody, pages);
        }
        return compactionStages;
    }

    private boolean compactionStageOperationsClosed;
    private IcebergWorkerStageOperations icebergStageOperations;
    private LanceWorkerStageOperations lanceStageOperations;

    synchronized PaimonWorkerStageOperations paimonStageOperations(
            MetaPaimonCompactions factory) {
        if (compactionStageOperationsClosed || metaRuntime == null) {
            throw new IllegalStateException("Qualified compaction stage control is unavailable");
        }
        if (paimonStageOperations == null) {
            paimonStageOperations = new PaimonWorkerStageOperations(
                    compactionStages(),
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
                java.util.Objects.requireNonNull(inventory), compactionStages(), queryDispatcher.taskDispatcher(),
                queryDispatcher.workerSelector(), workerManager::getActiveWorkers, metaRuntime::executionAuthorityEpoch,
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
                metaRuntime.executionAuthorityEpoch());
    }

    /** A Meta run and its Worker pages share the same execution grant. */
    synchronized void prepareQualifiedCompactionRecovery() {
        if (compactionRecovery != null || metaRuntime == null || coordinationService == null
                || moduleBootstrap == null || moduleBootstrap.tableMaintenanceLease() == null) {
            throw new IllegalStateException("Qualified compaction recovery composition is unavailable");
        }
        compactionRecovery = new WorkerCompactionRecoveryRuntime(coordinationService, compactionHistory(),
                compactionStore(), config.coordinatorId());
        if (recoveredTaskDrains != null) recoveredTaskDrains.installCompactionRecovery(compactionRecovery);
    }

    synchronized void installRetainedStageFileRead(CoordinatorRetainedStageFileDeployment deployment,
            NativeDatasetControlBootstrap catalogs) {
        requireWorkerCompactionAvailable();
        if (retainedStageFileRuns != null || remoteTaskDispatcher == null) {
            throw new IllegalStateException("Retained FILE query owner already installed or unavailable");
        }
        var journal = new MetaStageReaderJournal(java.util.Objects.requireNonNull(metaRuntime));
        var runs = new RetainedStageFileRuns(deployment.maxConcurrent(), journal);
        var issuer = new org.pangrova.coordinator.file.importing.RetainedStageFileIssuer(
                journal, java.time.Clock.systemUTC());
        retainedStageFileQueryRead = new RetainedStageFileQueryRead(issuer, deployment.worker(), runs,
                workerManager::getActiveWorkers, metaRuntime::executionAuthorityEpoch,
                queryDispatcher, remoteTaskDispatcher);
        nativeReadReceiptPorts.bindRetainedFileWriter(deployment.worker(),
                coordinationService::requireExecutionAnchor, catalogs::stageFiles);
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
            java.util.Optional<MetaPaimonCompactions> factory,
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
            var operations = iceberg.orElseThrow().operations(new IssuedCompactionStages(compactionStages()));
            icebergStageOperations = operations;
            roles.put(IcebergWorkerStageOperations.class, () -> operations);
        }
        if (lance != null) {
            if (lanceInput == null || lanceInput.controls() != lance) {
                throw new IllegalStateException("Lance compaction requires the installed native catalog authority");
            }
            var nativeInventory = lanceInput.inventory();
            // Exposed only if the independent StageControlFactory explicitly selects the authenticated endpoint.
            lanceStageOperations = new LanceWorkerStageOperations(
                    new IssuedCompactionStages(compactionStages()),
                    request -> lance.meta().openLanceStage(request, compactionStages(), nativeInventory));
            roles.put(LanceWorkerStageOperations.class,
                    () -> lanceStageOperations);
        }
        compactionStageTransport = java.util.Objects.requireNonNull(
                deployment.stageControl().start(new CoordinatorStageServices(roles)), "qualified stage transport");
        // Retain the opened owner if host installation fails. Bootstrap rollback joins
        // it before stage operations, catalog or persistence can be closed.
        var policy = iceberg.map(catalogs -> catalogs.policy(deployment.policy())).orElse(deployment.policy());
        if (factory.isPresent()) policy = factory.orElseThrow().policy(policy);
        var grants = iceberg.map(catalogs -> catalogs.grants(deployment.grants())).orElse(deployment.grants());
        grants = new PaimonMowPlacement(deployment.paimonMow()).grants(grants);
        grants = new PaimonDynamicHashPlacement(deployment.paimonDynamicHash()).grants(grants);
        grants = new PaimonLookupMorPlacement(deployment.paimonLookupMor()).grants(grants);
        installWorkerCompaction(policy, grants, deployment.maxActiveRuns(),
                deployment.leaseTtl());
        if (compactionRecovery != null) {
            compactionRecovery.installDrains(compactionStages(), queryDispatcher.taskDispatcher());
            factory.ifPresent(paimon -> compactionRecovery.installSealedPaimon(
                    new MetaPaimonSealedRecovery(paimon, moduleBootstrap.tableMaintenanceLease(), deployment.leaseTtl())));
            compactionRecovery.enable();
        }
    }

    /** Checks that SQL and scheduled compaction can share one Worker host and report receiver. */
    private void requireWorkerCompactionAvailable() {
        if (workerCompactionClosed || workerCompactionHost != null || compactionStageTransport != null
                || metaRuntime == null || compactionCustody == null || coordinationService == null
                || moduleBootstrap == null || moduleBootstrap.tableMaintenanceLease() == null
                || taskStatusReceiver == null || queryExecutionBootstrap == null || terminalCleanupExecutor == null) {
            throw new IllegalStateException("Qualified distributed compaction composition is unavailable");
        }
    }

    private void installWorkerCompaction(
            org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.Policy deployment,
            org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants,
            int maxActiveRuns, java.time.Duration leaseTtl) {
        var stages = compactionStages();
        var coordinator = new org.pangrova.coordinator.query.statement.WorkerCompactionCoordinator(
                queryDispatcher.taskDispatcher(), stages, stages.pages(),
                taskTracker, taskStatusReceiver, queryDispatcher.workerSelector(), grants,
                metaRuntime::executionAuthorityEpoch, java.time.Clock.systemUTC());
        var authorities = new org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.Authorities(
                coordinationService, moduleBootstrap.tableMaintenanceLease(),
                compactionHistory(), config.coordinatorId(), compactionRecovery::publication);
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
                        compactionRecovery.poll();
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
    private MetaRetainedEventSource retainedEventSource;
    private StageImportRuntime stageImports;
    private java.util.concurrent.ScheduledFuture<?> stageImportPoll;

    QueryExecutionBootstrap queryExecutionBootstrap() {
        return queryExecutionBootstrap;
    }
    private NativeWriteCommitTracker writeCommitTracker;
    private Optional<IcebergOriginalSdkWriteDeployment> icebergWriteDeployment = Optional.empty();

    private Optional<PaimonOriginalSdkWriteDeployment> paimonWriteDeployment = Optional.empty();

    void setPaimonWriteDeployment(PaimonOriginalSdkWriteDeployment deployment) {
        if (writeCommitTracker != null || paimonWriteDeployment.isPresent()) {
            throw new IllegalStateException("Cannot replace a selected Paimon deployment");
        }
        paimonWriteDeployment = Optional.of(deployment);
    }

    void setIcebergWriteDeployment(IcebergOriginalSdkWriteDeployment deployment) {
        if (writeCommitTracker != null || icebergWriteDeployment.isPresent()) {
            throw new IllegalStateException("Cannot replace a selected Iceberg deployment");
        }
        icebergWriteDeployment = Optional.of(deployment);
    }

    /** Explicit domain capabilities. The SQL host cannot manufacture a second store for these roles. */
    record PublicationServices(
            java.util.Optional<org.pangrova.persistence.query.api.commit.WriteCommitJournal> commits,
            java.util.Optional<GenerationServices> generation) {
        PublicationServices {
            java.util.Objects.requireNonNull(commits, "publication journal");
            java.util.Objects.requireNonNull(generation, "generation");
            if (generation.isPresent() && commits.isEmpty()) {
                throw new IllegalStateException("This publication role requires an explicit commit journal");
            }
        }
    }

    private final java.util.Optional<PublicationServices> publications;
    private SelfIntelligenceBootstrap selfIntelligence;
    private volatile java.util.concurrent.ScheduledFuture<?> artifactPoll;
    private MetaGeneratedMaintenanceLoop metaGeneratedMaintenance;
    private java.util.concurrent.ScheduledExecutorService metaMaterializationScheduler;
    private static final long TRAINING_PUBLICATION_POLL_SECONDS = 60;
    private volatile java.util.concurrent.ScheduledFuture<?> trainingPublicationPoll;
    private volatile TrainingDatasetRetentionPoll trainingRetentionPoll;
    private final org.pangrova.server.coordinator.bootstrap.lifecycle.QueryShutdownOwnership shutdownOwnership =
            new org.pangrova.server.coordinator.bootstrap.lifecycle.QueryShutdownOwnership(
                    () -> queryManager, () -> stateJournal, this::drainSubmissions,
                    this::joinCallbacks, this::closeQueryResources);

    QueryBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                   MetricsProvider metricsProvider, AccessControl accessControl,
                   MetadataBootstrap metadataBootstrap, ModuleIntegrationBootstrap moduleBootstrap) {
        this(config, tracingProvider, metricsProvider, accessControl,
                metadataBootstrap, moduleBootstrap, java.util.Optional.empty(), java.util.Optional.empty(), null, null, null,
                java.util.Optional.empty(), CoordinatorQueryReleasePolicies.unavailable(), null);
    }

    // Original immutable startup owner; no late enrollment through SQL or Worker traffic.
    @SuppressWarnings("checkstyle:ParameterNumber")
    QueryBootstrap(CoordinatorBootstrapConfig config, TracingProvider tracingProvider,
                   MetricsProvider metricsProvider, AccessControl accessControl,
                   MetadataBootstrap metadataBootstrap, ModuleIntegrationBootstrap moduleBootstrap,
                   java.util.Optional<PublicationServices> publications,
                   java.util.Optional<org.pangrova.persistence.query.api.lifecycle.ShuffleCleanupIntentStore> cleanup,
                   HighAvailabilityCoordinationService coordinationService,
                   org.pangrova.security.api.secret.SecretResolver secretResolver,
                   CoordinatorDataCatalog.Stores dataCatalogStores,
                   java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority,
                   CoordinatorQueryReleasePolicies releasePolicies, CoordinatorMetaRuntime metaRuntime) {
        this.config = config;
        this.tracingProvider = tracingProvider;
        this.metricsProvider = metricsProvider;
        fileServices = metaRuntime == null ? null : QueryFileServices.fromMeta(metaRuntime);
        this.metaRuntime = metaRuntime;
        this.accessControl = fileServices == null ? accessControl : fileServices.accessControl(accessControl);
        this.metadataBootstrap = metadataBootstrap;
        this.moduleBootstrap = moduleBootstrap;
        this.queryAuditServices = new QueryAuditServices((id, access) ->
                originalPublisher()
                        .profileHistory(id, access), metricsProvider);
        this.publications = java.util.Objects.requireNonNull(publications, "publications");
        this.generation = publications.flatMap(PublicationServices::generation).orElse(null);
        this.generationJobs = new MetaGenerationJobs(() -> metaRuntime, metadataBootstrap == null ? null
                : new MetaDatasetExportDispatch(metadataBootstrap.catalogRegistry(),
                        () -> sourceObjects == null ? null : sourceObjects.orElse(null)),
                metadataBootstrap == null ? null : new MetaGeneratedAnnDispatch(metadataBootstrap.catalogRegistry(),
                        () -> sourceObjects == null ? null : sourceObjects.orElse(null),
                        () -> java.util.Optional.ofNullable(annModel).map(AnnModel::measurement)));
        this.coordinationService = coordinationService;
        durableRecovery = new QueryDurableRecovery(config.shuffleMode(), cleanup, coordinationService);
        this.secretResolver = secretResolver;
        this.dataCatalogStores = dataCatalogStores;
        this.paimonSourceAuthority = java.util.Objects.requireNonNull(paimonSourceAuthority, "paimonSourceAuthority");
        this.releasePolicies = java.util.Objects.requireNonNull(releasePolicies, "releasePolicies");
    }

    void start() {
        start(null);
    }

    void start(org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity processIdentity) {
        var dependencies = new QueryRuntimeFactory.Dependencies(
                config, tracingProvider, metricsProvider, moduleBootstrap,
                queryAuditServices.operatorStatsRegistry(),
                java.util.Optional.ofNullable(metaSqlSessionMembership),
                java.util.Optional.ofNullable(metaWorkerRegistry),
                java.util.Optional.ofNullable(metaQueryJournal).map(authority -> authority.withStages(() ->
                        Optional.ofNullable(stageImports).map(StageImportRuntime::writeAdmission).orElseThrow(
                                () -> new SecurityException("No Stage publication authority installed")))));
        dependencies.selectedMetaMembership();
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
        taskTracker.installOriginalDispatchResolver(request -> compactionStages()
                .resolveOriginalDispatch(org.pangrova.protocol.maintenance.CompactionStageCodec
                        .decodeTask(request.taskRequest()))
                .map(org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority
                        .OriginalDispatch::resolved));
        controlPlaneResultService = startControlPlaneResultTransport();
        cacheAffinityAssigner = new CacheAffinityAssigner();
        workerManager.addTopologyListener(cacheAffinityAssigner);
        if (metaTaskEmitterFactory == null
                || !(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source)) {
            throw new IllegalStateException("Query dispatch requires the selected Meta catalog and task authority");
        }
        managedInserts = new MetaManagedInsert(
                source, metaCatalogProjection, secretResolver, config.core().pluginDirectory(),
                icebergWriteDeployment, paimonWriteDeployment, () -> queryDispatcher.workerSelector(),
                () -> java.util.Objects.requireNonNull(stageImports, "No Stage authority").writeAdmission(),
                () -> java.util.Objects.requireNonNull(blobGenesis, "No Meta Blob GENESIS authority").get(),
                paimonPrivateCreation, nativeProofReader);
        writeCommitTracker = new NativeWriteCommitTracker(managedInserts);
        initializeQueryAuthorities(runtimeFactory, processIdentity);
        moduleBootstrap.startGovernance(config, () -> LineageBackendConfiguration.createEmitter(metaRuntime));
        speculativeTaskRegistry = new CoordinatorSpeculativeTaskRegistry(
                taskTracker, stateJournal::appendTaskIssuancesSync);
        initSpeculation();
        CatalogRegistry catalog = metadataBootstrap == null ? null : metadataBootstrap.catalogRegistry();
        if (generation != null && catalog != generation.catalogs()) {
            throw new IllegalStateException("Generation and SQL require the same installed catalog handles");
        }
        var skipRatios = new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator();
        var compilerFactory = new SqlCompilerFactory(metadataBootstrap);
        source.paimon().ifPresent(reader -> reader.bindQueryStates(
                id -> queryManager == null ? null : queryManager.getStateMachine(id)));
        source.protectedLance().ifPresent(reader -> reader.bindQueryStates(
                id -> queryManager == null ? null : queryManager.getStateMachine(id)));
        materializationReaderOwners = new MetaMaterializationReaderOwners(source, metaCatalogProjection,
                secretResolver, id -> queryManager == null ? null : queryManager.getStateMachine(id), this::originalPublisher);
        taskTracker.addQueryRetirementListener(materializationReaderOwners::retire);
        SqlCompiler compiler = compilerFactory.buildSqlCompiler(source, metaCatalogProjection,
                new MetaIcebergPlanningRead(metaCatalogProjection, secretResolver,
                        Optional.of(materializationReaderOwners::emptyPlanning), Optional.of(new MetaOrdinaryDatasetSnapshots(
                                id -> queryManager == null ? null : queryManager.getStateMachine(id)))),
                materializationReaderOwners::planning);
        taskScheduler = QueryPlacementFactory.createShared(config.query().placementProvider());
        embeddingModelRegistry = config.embeddingEnabled() ? new MetaEmbeddingRegistry(metaRuntime) : null;
        aiModelRegistry = metaRuntime == null ? null : new MetaAiModelRegistry(metaRuntime);
        auditEmitter = runtimeFactory.createAuditEmitter(new MetaSecurityAudit(metaRuntime));
        metaGovernanceAudit = metaRuntime == null ? null
                : new MetaGovernanceAuditTrail(new MetaSecurityAudit(metaRuntime));
        stageImports = new StageImportRuntime.Dependencies(
                accessControl, config, workerManager, auditEmitter, coordinationService, fileServices)
                .open(releasePolicies.exactStage(), secretResolver);
        wireExecutionContext(compiler, createIndexedReads(moduleBootstrap, catalog, skipRatios), catalog);
        var queryManagerResult = runtimeFactory.buildQueryManager(
                queryDispatcher, stateJournal, auditEmitter,
                java.util.Optional.empty(), sqlSessions);
        queryManager = queryManagerResult.queryManager();
        asyncSubmitExecutor = queryManagerResult.asyncExecutor();
        queryDispatcher.setRealtimeCreateCompletionExecutor(asyncSubmitExecutor);
        submitDeadlines = queryManagerResult.submitDeadlines();
        durableRecovery.installShuffleCleanup(queryManager, queryDispatcher);
        taskStatusReceiver = buildTaskStatusReceiver(source);
        if (stageImports != null) {
            stageImports.start(queryManager, () -> originalPublisher()::stageChild, remoteTaskDispatcher);
        }
        if (releasePolicies.retainedRealtimeHistory().isPresent()) {
            if (queryExecutionBootstrap.trainingDatasetService() == null || moduleBootstrap == null
                    || !config.streamingEnabled() || !config.role().isQuery() || metaQueryJournal == null) {
                throw new IllegalStateException("Retained history requires streaming QUERY, Dataset and journal");
            }
            retainedEventSource = new MetaRetainedEventSource(source, sourceObjects.orElseThrow(
                    () -> new IllegalStateException("Retained event history requires protected stream definitions")));
        }
        if (queryExecutionBootstrap.trainingDatasetService() != null && moduleBootstrap != null) {
            trainingDatasetReads = new org.pangrova.coordinator.feature.TrainingDatasetReadService(
                    queryExecutionBootstrap.trainingDatasetService(), queryManager, queryDispatcher, taskTracker,
                    stateJournal::appendTaskIssuancesSync,
                    java.time.Duration.ofSeconds(config.effectiveTaskTimeoutSeconds()), java.time.Clock.systemUTC(),
                    releasePolicies.retainedRealtimeHistory(),
                    (session, table, id) -> {
                        if (retainedEventSource == null) throw new IllegalStateException("Missing history authority");
                        return retainedEventSource.original(session, table, id);
                    },
                    java.util.Optional.ofNullable(blobFlightRole), java.util.Optional.ofNullable(ossBlobRestRole),
                    java.util.Optional.ofNullable(ossBlobFlightRole));
            if(blobGenesis!=null) trainingDatasetReads.bindOriginalDatasetBlob(new MetaDatasetBlobRead(
                    source,blobGenesis,secretResolver,config.core().pluginDirectory()));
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
        }
        queryManager.startPeriodicCleanup(schedulerExecutor(), terminalCleanupExecutor,
                java.time.Duration.ofSeconds(config.queryRetentionSeconds()),
                java.time.Duration.ofSeconds(config.queryCleanupIntervalSeconds()));
        startSpeculationScheduler();
        selfIntelligence = new SelfIntelligenceBootstrap(moduleBootstrap, schedulerExecutor());
        selfIntelligence.initialize();
        selfIntelligence.wireIntoQueryDispatcher(queryDispatcher);
        runtimeFactory.configureTenantAdmission(queryManager);
        if (metaCatalogAuthority != null) {
            var tls = config.shuffleTlsConfig();
            var resultSecurity = tls == null
                    ? org.pangrova.transport.client.security.ResultTransportSecurity.systemTrust(false)
                    : new org.pangrova.transport.client.security.ResultTransportSecurity(
                            true, tls.rootCa(), tls.certificateChain(), tls.privateKey());
            var traces = new OtelExecutionTraceContextFactory();
            var timeout = java.time.Duration.ofSeconds(config.queryTimeoutSeconds());
            qualityResults = new org.pangrova.transport.client.FlightResultFetcher(resultSecurity);
            qualityReads = org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.manual(
                    queryManager, traces, qualityResults, timeout);
        }
        LOG.info("event=query_bootstrap_complete speculation={} embedding={}",
                config.speculationEnabled(),
                config.embeddingEnabled());
    }

    MetaCdcWork cdcWork(MetaScheduledCdc scheduled) {
        if (!config.role().isMaintenance() || !config.streamingEnabled() || managedInserts == null
                || managedQuality == null || managedJournal == null || taskStatusReceiver == null
                || scheduled.publisher() != metaQueryJournal.publisher()) {
            throw new IllegalStateException("CDC requires the original initialized maintenance query owner");
        }
        var completions = new org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry(taskTracker);
        var dispatcher = org.pangrova.coordinator.streaming.WorkerCdcTaskDispatcher.managed(
                queryDispatcher.taskDispatcher(), queryDispatcher.workerSelector(), taskTracker,
                stateJournal::appendTaskIssuancesSync);
        taskStatusReceiver.setCdcCompletions(completions);
        return new MetaCdcWork(scheduled, managedInserts, managedQuality, managedJournal, dispatcher, completions);
    }

    void installMetaQualitySchedules(CoordinatorMetaRuntime runtime, Supplier<Optional<ScheduledQualityTerm>> term) {
        if (metaCatalogAuthority == null || qualityReads == null || qualityResults == null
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
        metaSelection = metaTaskEmitterFactory.create(taskTracker, writeCommitTracker);
        stateJournal = runtimeFactory.createStateJournal(processIdentity, metaSelection, workerManager::getWorker,
                id -> queryManager.getStateMachine(id));
        sqlSessions = runtimeFactory.createSqlSessionStore(
                processIdentity != null && coordinationService != null && accessControl != null
                        && metaCatalogProjection != null && metaCatalogAuthority != null
                        && metaQueryJournal != null && metaSqlSessionMembership != null);
    }

    QueryMaterializationFactory materializationFactory() {
        var materializationFactory = new QueryMaterializationFactory(
                new QueryMaterializationFactory.Dependencies(
                        config, moduleBootstrap, generation,
                        workerManager, taskScheduler, cacheAffinityAssigner,
                        dataCatalogStores, accessControl, embeddingModelRegistry, secretResolver,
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
        // Governed Feature/Dataset exports freeze the same exact model revision live SQL resolves.
        if (metaRuntime != null) {
            materializationFactory.configureModelIdentities(new MetaExportModelIdentity(metaRuntime));
        }
        // A Meta-owned ASYNC append is discovered from its original committed journal.
        // The older installed synchronous/backfill service keeps its own explicit qualification,
        // and must never concurrently own the same generated publication.
        if (metaRuntime == null || generation != null) {
            generatedValueMaterialization = materializationFactory.createGeneratedValue(catalog, this::writeCommitJournal);
        }
        var generatedValueReads = materializationFactory.createGeneratedValueReads(
                this::validateArtifactSnapshot, catalog);
        var publishedReads = generation == null ? null
                : new org.pangrova.generation.publication.read.PublishedGenerationBindingResolver(
                        generation.jobs());
        MetaNativeIndexReads nativeIndexReads = null;
        var generatedInput = java.util.Optional.<MetaIndexDeclarations.GeneratedInput>empty();
        if (generation == null && metaRuntime != null && catalog != null
                && metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority
                && sourceObjects != null && sourceObjects.isPresent()) {
            var overlay = new MetaGeneratedOverlayReads(authority, this::originalPublisher,
                    sourceObjects::orElseThrow, catalog);
            generatedValueReads = new org.pangrova.coordinator.generation.read.GeneratedValueReadResolver(overlay, catalog);
            publishedReads = org.pangrova.generation.publication.read.PublishedGenerationBindingResolver
                    .foreground(overlay);
            if (nativeIndexOutput != null && annModel != null) {
                generatedInput = java.util.Optional.of(new MetaIndexDeclarations.GeneratedInput(
                        overlay, annModel.measurement(), java.util.Optional.ofNullable(generatedValuesRead),
                        java.util.Optional.ofNullable(icebergOssGeneratedSource)));
            }
            if (nativeIndexReader != null) {
                nativeIndexReads = new MetaNativeIndexReads(authority, this::originalPublisher, id -> {
                    var original = queryManager == null ? null : queryManager.getStateMachine(id);
                    return original == null ? null : original.getSql();
                }, nativeIndexReader);
                publishedReads.installNativeIndexReader(nativeIndexReads);
            }
        }
        if (publishedReads != null && annModel != null) {
            publishedReads.installGeneratedAnnRead(annModel.read());
        }
        var featureViewService =
                materializationFactory.createFeatureView(catalog, this::validateArtifactSnapshot);
        queryExecutionBootstrap = new QueryExecutionBootstrap(config, tracingProvider, accessControl,
                metadataBootstrap, moduleBootstrap, coordinationService,
                writeCommitTracker, generatedValueMaterialization,
                featureViewService, materializationFactory.createTrainingDataset(
                        catalog, auditEmitter(), this::validateArtifactSnapshot),
                embeddingModelRegistry, aiModelRegistry,
                durableRecovery::resolveShuffleOwner, auditEmitter,
                sqlSessions, fileServices, copySourceReads());
        queryExecutionBootstrap.setNativeReadReceiptPorts(nativeReadReceiptPorts);
        if (blobGenesis != null) queryExecutionBootstrap.configureOriginalSqlBlob(blobGenesis);
        if (lanceInput != null) queryExecutionBootstrap.configureLanceIndex(lanceInput);
        if (paimonPrivateCreation != null) queryExecutionBootstrap.configurePaimonPrivateCreation(paimonPrivateCreation);
        queryExecutionBootstrap.configureMaterializationOwners(materializationReaderOwners);
        queryExecutionBootstrap.configureNativeProofReader(nativeProofReader);
        if (nativeIndexOutput != null) {
            queryExecutionBootstrap.configureNativeIndexOutput(nativeIndexOutput, generatedInput);
        }
        if (metaCatalogAuthority != null) {
            if (externalRegistrations != null) {
                queryExecutionBootstrap.configureExternalRegistrations(externalRegistrations);
            }
            queryExecutionBootstrap.configureMetaCatalogAuthority(
                    metaCatalogAuthority, metaCatalogProjection, sourceObjects, () -> qualityReads, secretResolver);
            if (metaGovernanceAudit != null) {
                queryExecutionBootstrap.configureMetaGovernanceAudit(metaGovernanceAudit);
            }
        }
        queryExecutionBootstrap.configureMetaTaskAuthority(metaControlEpoch, metaSelection);
        queryExecutionBootstrap.setOriginalSdkWrites(originalSdkWrites);
        if (stageImports != null) {
            var writes = stageImports.writeAdmission();
            if (writes != null) queryExecutionBootstrap.setStageImportWrites(writes);
        }
        org.pangrova.coordinator.query.execution.split.StageSplitSource stageReads = indexedReads;
        if (metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source) {
            stageReads = new MetaStageSplitSource(source,
                    new MetaIcebergStageSplits(source, metaCatalogProjection, secretResolver),
                    id -> queryManager.getStateMachine(id), nativeProofReader);
        }
        queryDispatcher = queryExecutionBootstrap.buildQueryDispatcher(workerManager, taskTracker,
                compiler, taskScheduler, stageReads, resolveCircuitBreaker(),
                        controlPlaneResultService,
                cacheAffinityAssigner, speculativeStageHandler, stateJournal,
                org.pangrova.query.lifecycle.QueryStateMachine::reserveJournalStatement,
                publishedReads, generatedValueReads);
        if (nativeIndexReads != null) queryDispatcher.installPhysicalIndexLookup(nativeIndexReads);
        this.remoteTaskDispatcher = queryExecutionBootstrap.remoteTaskDispatcher();
        if (stateJournal instanceof RecoveredTaskDrainJournal) {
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
    static org.pangrova.persistence.indexing.api.metadata.IndexQueryMetadata indexMetadataStore(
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
        if (metaGeneratedMaintenance != null) metaGeneratedMaintenance.close();
        if (metaMaterializationScheduler != null) {
            metaMaterializationScheduler.shutdownNow();
            org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(metaMaterializationScheduler, 30_000);
        }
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
        if (recoveredTaskDrains != null) recoveredTaskDrains.close();
        if (queryManager != null) queryManager.stopPeriodicCleanup();
        ResourceCloser.closeAll(null,
                () -> { if (speculationScheduler != null) speculationScheduler.close(); },
                () -> CoordinatorShutdownSequence.stopTimeoutScheduler(queryTimeoutScheduler));
        ResourceCloser.closeAll(null,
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
    void startMetaMaterializationScheduler(
            org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection election) {
        if (!config.role().isMaintenance() || metaRuntime == null || queryManager == null) return;
        if (metaMaterializationScheduler != null) throw new IllegalStateException("Materialization scheduler already started");
        java.util.function.Supplier<Optional<MetaMaterializationScheduler.Leadership>> leadership = () -> {
            var epoch = election.verifiedHeldEpoch();
            if (epoch.isEmpty()) return Optional.empty();
            return Optional.of(new MetaMaterializationScheduler.Leadership(
                    metaRuntime.currentProcessFence(), epoch.orElseThrow()));
        };
        var scheduler = new MetaMaterializationScheduler(metaRuntime, leadership,
                queryManager, new OtelExecutionTraceContextFactory(), Duration.ofSeconds(config.queryTimeoutSeconds()));
        var cleanup = new MetaMaterializationCleanup(metaRuntime, metaCatalogProjection, secretResolver, leadership);
        // Isolate provider I/O from refresh admission, health and leadership renewal.
        metaMaterializationScheduler = ManagedExecutorFactory.newScheduledThreadPool(
                "meta-materialization-scheduler", 2);
        metaMaterializationScheduler.scheduleWithFixedDelay(() -> {
            try {
                cleanup.tick();
            } catch (java.io.IOException | RuntimeException unavailable) {
                LOG.warn("event=meta_materialization_cleanup_deferred", unavailable);
            }
        }, 0, 1, java.util.concurrent.TimeUnit.SECONDS);
        metaMaterializationScheduler.scheduleWithFixedDelay(() -> {
            try {
                scheduler.tick();
            } catch (RuntimeException unavailable) {
                LOG.warn("event=meta_materialization_scheduler_deferred", unavailable);
            }
        }, 0, 1, java.util.concurrent.TimeUnit.SECONDS);
    }

    void startMetaGeneratedMaintenance(java.util.function.Supplier<MetaSourceObjects> objects,
            org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection election) {
        if (!config.role().isMaintenance() || metaRuntime == null || generation != null
                || metadataBootstrap == null || queryDispatcher == null || artifactBuildDispatcher == null) {
            return;
        }
        if (metaGeneratedMaintenance != null) throw new IllegalStateException("Generated maintenance already started");
        var catalogs = metadataBootstrap.catalogRegistry();
        var builds = new MetaGeneratedBuilds(() -> metaRuntime, catalogs);
        var compiler = new org.pangrova.coordinator.ai.embedding.GeneratedAppendCompiler(builds,
                new org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner(catalogs),
                queryDispatcher.workerSelector(), config.baseIndexPath(), catalogs,
                new OtelExecutionTraceContextFactory());
        if (generatedValuesOutput != null) compiler.installVersionedOutput(generatedValuesOutput.enrollment());
        if (icebergOssGeneratedSource != null) compiler.installIcebergOssGeneratedSource(icebergOssGeneratedSource,
                config.trainingDatasetSourceReadBytesPerTask());
        compiler.bindSourceCompiler(org.pangrova.coordinator.ai.embedding.GeneratedSourceCompiler.fromDispatcher(
                () -> queryDispatcher));
        var maintenance = new MetaGeneratedMaintenance(() -> metaRuntime, originalPublisher(), catalogs,
                compiler, builds, new MetaGeneratedOutputs(() -> metaRuntime, objects));
        metaGeneratedMaintenance = new MetaGeneratedMaintenanceLoop(maintenance, election);
        metaGeneratedMaintenance.start();
    }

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
        // Generation attempts carry the Meta route epoch. Dedicated QUERY processes do not elect a leader.
        var activeControlTerm = java.util.Objects.requireNonNull(metaControlEpoch, "Meta execution authority");
        if (artifactBuildDispatcher != null) {
            return;
        }
        artifactBuildDispatcher = new org.pangrova.coordinator.generation.DurableGenerationDispatcher(
                new org.pangrova.coordinator.generation.DurableGenerationDispatcher.Dependencies(
                        generationJobs, taskScheduler, workerManager, remoteTaskDispatcher,
                        taskTracker, config.coordinatorId(), activeControlTerm,
                        new org.pangrova.coordinator.generation.GenerationExecutionOwnership(
                                service, config.coordinatorId()),
                        generationJobs, java.util.Optional.ofNullable(generation).map(services ->
                                new org.pangrova.coordinator.generation.DurableGenerationDispatcher.StageServices(
                                        services.stages(), services.exchanges())),
                        new MetaGenerationMultipart(() -> metaRuntime),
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
        var originals = generationJobs.exportReadOriginals(job, candidates);
        var selected = training.prepareExportReadReceiptCandidates(job, candidates, nativeReadReceiptPorts,
                exportControls.exportPlanner(originals));
        return generationJobs.verifyExportReadReceipts(job, candidates, selected);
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
        if (metaRuntime != null && generation == null
                && GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())
                && job.idempotencyKey().startsWith("generated-append-v17:")) {
            if (metadataBootstrap == null) throw new IllegalStateException("Generated append lacks its catalog owner");
            MetaGeneratedBuilds.validateHeld(() -> metaRuntime, metadataBootstrap.catalogRegistry(), job);
            return;
        }
        if (GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                && job.artifactId().startsWith("training-dataset/")) {
            var training = queryExecutionBootstrap.trainingDatasetService();
            if (training == null) {
                throw new IllegalStateException("Training Dataset artifact has no durable snapshot lifecycle");
            }
            training.validateExportSnapshot(job);
            return;
        }
        if (metaRuntime != null && generation == null && nativeIndexOutput != null
                && (GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType()))) {
            if (job.dependencySet().nativeGeneratedVectorIdentity(job.sourceId(), job.sourceSnapshot()).isPresent()
                    && annModel == null) {
                throw new IllegalStateException("Generated ANN requires a qualified model measurement");
            }
            generationJobs.validateNativeIndex(job, nativeIndexOutput);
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

    private TaskStatusReceiver buildTaskStatusReceiver(CoordinatorMetaCatalogAuthority source) {
        DAGDispatchEngine engine = queryDispatcher.dagEngine();
        engine.setOperatorStatsRegistry(queryAuditServices.operatorStatsRegistry());
        managedQuality = new MetaWriteQualityGate(source, metaCatalogProjection,
                sourceObjects, () -> qualityReads, () -> queryManager);
        managedJournal = WriteCommitComponentFactory.managedJournal(metaQueryJournal);
        var managedWrite = new ManagedWriteJournal.CommitAuthority(managedQuality, managedJournal);
        TaskStatusReceiver receiver = createTaskStatusReceiver(engine, managedWrite);
        originalSdkWrites.ifPresent(receiver::setOriginalSdkWrites);
        receiver.setWriteCommitFencer(WriteCommitComponentFactory.createFencer(coordinationService));
        return receiver;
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
        if (!(stateJournal instanceof MetaReadCheckpoints checkpoints)) {
            throw new IllegalStateException("Original read recovery requires Meta checkpoints");
        }
        checkpoints.bindOriginalRecovery(original -> {
            var active = checkpoints.current(original.queryId());
            if (active.isEmpty()) return coordinationService.claimOriginalRead(original);
            // The live original remains the replay endpoint. Only a previously adopted
            // local successor may service another retry without replacing the owner.
            var held = active.orElseThrow();
            if (held.fencingToken() <= original.token()
                    || !held.ownerId().equals(coordinationService.getLocalNodeId())) return Optional.empty();
            var local = coordinationService.requireExecutionAnchor(original.queryId());
            return MetaExecutionGrants.sameOrRenewed(local, held) ? Optional.of(held) : Optional.empty();
        }, durableRecovery::sealJoinedResult, Duration.ofSeconds(config.queryTimeoutSeconds()));
        queryManager.bindOrdinaryRetryObserver(request -> {
            var id = request.original().receipt().queryId();
            if (queryManager.getStateMachine(id) != null) return;
            var local = coordinationService.requireExecutionAnchor(id);
            var current = checkpoints.current(id).orElseThrow();
            if (!MetaExecutionGrants.sameOrRenewed(local, current)) return;
            var proof = checkpoints.select(current);
            if (proof.recovering() && !proof.empty() && !proof.terminal()
                    && queryManager.getStateMachine(id) == null && runtime.mayAwaitRetry(current)) {
                recoveredTaskDrains.offerOrdinaryRetry(current, request);
            }
        });
    }

    /** Explicit assembly for a deployment that qualified the governed remote result continuation. */
    synchronized void installOrdinaryQueryContinuation(CoordinatorOriginalResultRelease release,
            java.util.Optional<CoordinatorOriginalAdaptiveRelease> adaptive) {
        if (!(stateJournal instanceof org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal journal)
                || metadataBootstrap == null || queryExecutionBootstrap == null
                || !(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority source)) {
            throw new IllegalStateException("Original result continuation requires the existing durable query owner");
        }
        var runtime = new OriginalReadContinuationRuntime(queryManager, queryDispatcher, durableRecovery, journal,
                metadataBootstrap.catalogRegistry(), queryExecutionBootstrap.originalResultRecoveryProvider(), release,
                adaptive, submitDeadlines, asyncSubmitExecutor,
                new MetaIcebergStageSplits(source, metaCatalogProjection, secretResolver), nativeProofReader);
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

    /** The speculative receiver also needs the duplicate launcher and the dispatcher to cancel losers. */
    private TaskStatusReceiver createTaskStatusReceiver(
            StageCompletionCallback stageCallback,
            ManagedWriteJournal.CommitAuthority managedWrite) {
        boolean speculative = config.speculationEnabled() && speculativeTaskLauncher != null;
        org.pangrova.coordinator.query.task.report.GenerationWorkReportSink artifactSink =
                new org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink(
                        generationJobs, java.util.Optional.ofNullable(generation).map(GenerationServices::stages),
                        java.time.Clock.systemUTC(), materializationFactory().generationReports());
        TaskStatusReceiver receiver = new TaskStatusReceiver(new TaskStatusReceiverContext(
                queryManager, taskTracker, workerManager,
                speculative ? speculativeTaskLauncher : null,
                speculative ? new DuplicateTaskResolver() : null,
                speculative ? remoteTaskDispatcher : null,
                queryManager.getStateJournal(), null, writeCommitTracker, stageCallback,
                moduleBootstrap != null ? moduleBootstrap.getLineageEmitter() : null,
                null, managedWrite, artifactSink));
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

    MetaQueryJournalPublisher originalPublisher() {
        return java.util.Objects.requireNonNull(metaQueryJournal, "Meta journal").publisher();
    }

    org.pangrova.coordinator.materialization.MaterializationReadPins.Pin materializationPin(
            org.pangrova.connector.api.query.ConnectorQueryAuthority lifetime,
            org.pangrova.connector.api.metadata.SelectedTableRead selected) {
        return java.util.Objects.requireNonNull(materializationReaderOwners, "Missing original reader owner")
                .pin(lifetime, selected);
    }

    MetaWriteJournal managedJournal() {
        return java.util.Objects.requireNonNull(managedJournal, "Meta publication journal");
    }

    WorkerManager workerManager() { return workerManager; }
    WorkerRegistry workerRegistry() {
        return java.util.Objects.requireNonNull(workerRegistry, "Worker registry not initialized");
    }
    AuditEventEmitter auditEmitter() { return auditEmitter; }
    org.pangrova.persistence.query.api.commit.WriteCommitJournal writeCommitJournal() {
        return publications.flatMap(PublicationServices::commits).orElseThrow(() -> new IllegalStateException(
                "A specialized publication requires its own Meta execution and commit authority"));
    }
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

    org.pangrova.security.api.tenant.ActiveTenantResolver tenantResolver() {
        return java.util.Objects.requireNonNull(metaSqlSessionMembership, "Meta membership must be selected");
    }

    org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource qualityMeasurementResource() {
        if (!(metaCatalogAuthority instanceof CoordinatorMetaCatalogAuthority authority)) return null;
        return new org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource(
                queryManager::readAccess, new MetaWriteQualityHistory(authority, metaCatalogProjection));
    }

    org.pangrova.server.coordinator.http.endpoint.LineageResource lineageResource() {
        var publisher = originalPublisher();
        var emitter = moduleBootstrap.getLineageEmitter();
        return org.pangrova.server.coordinator.http.endpoint.LineageResource.terminalHistory(
                queryManager::readAccess, publisher::lineageHistory, publisher::datasetLineage,
                emitter == null ? System.getProperty("pangrova.lineage.namespace", "pangrova") : emitter.namespace());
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

    java.util.Optional<org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource.HistoryProof>
            historyProof(org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource.HistoryObservation observations) {
        if (retainedEventSource == null) return java.util.Optional.empty();
        return java.util.Optional.of(new org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource.HistoryProof(
                (peer, proof) -> {
            metaRuntime.requireLive();
            var original = taskTracker.getTaskRequest(proof.getTaskId());
            if (original == null) throw new IllegalStateException("Original history task is unavailable");
            var result = trainingDatasetReads.proveOriginalHistoryRead(peer, proof, original.taskRequest());
            metaRuntime.requireLive();
            return result;
        }, observations));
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
                    TrustedRetainedFileInsertSource source, NativeDatasetControlBootstrap catalogOwner,
                    org.pangrova.common.client.query.QueryOwnerEndpoint endpoint,
                    org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof) {
        requireRetainedStageFileQueryRead();
        if (!queryId.equals(caller.queryId()) || !proof.identity().equals(caller.userIdentity())) {
            throw new SecurityException("Retained FILE query differs from its authenticated caller");
        }
        var request = source.bind(proof, endpoint, queryId, caller.tenantId(), sql, target, limits);
        var statement = new org.pangrova.parser.syntax.AntlrSqlParser().parse(sql);
        var file = new MetaRetainedFileAdmission(queryId, caller.tenantId(), request, target, source, proof);
        return queryManager.submitAuthenticatedFileInsert(sql, caller, request, proof, file, (state, session) -> {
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
            var original = managedInserts.retainedFileSource(admitted, table, source.version(), source.field());
            var selection = original.selection();
            var snapshot = original.snapshot();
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
                    catalogOwner.stageFiles(snapshot.deployment()));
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
        return retainedHistorySelection(session, stream, (table, epoch, commits) -> {
            var history = trainingDatasetReads.retainedHistoryAccess().orElseThrow();
            var selected = history.committedBatches(session, table, stream, epoch, commits::original,
                    () -> interval.map(bounds -> commits.committedCdcRange(bounds.first(), bounds.last()))
                            .orElseGet(commits::committedCdcEventHead));
            return java.util.Optional.of(selected.stream()
                    .map(batch -> historySource(stream, table, batch)).toList());
        }).orElseGet(java.util.List::of);
    }

    private java.util.Optional<TrainingDatasetsResource.HistoryProgress> retainedHistoryProgress(
            QuerySession session, String stream) {
        return retainedHistorySelection(session, stream, (table, epoch, commits) -> {
            var history = trainingDatasetReads.retainedHistoryAccess().orElseThrow();
            return history.committedProgress(session, table, stream, epoch, commits::original,
                            commits::committedCdcEventProgress)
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
            MetaRetainedEventSource.Lookup<T> lookup) {
        return retainedEventSource == null ? java.util.Optional.empty()
                : retainedEventSource.select(session, stream, lookup);
    }

    TrainingDatasetsResource trainingDatasetsResource() {
        if (trainingDatasetReads == null) return null;
        return new TrainingDatasetsResource(
                trainingDatasetReads, tenantResolver(), new OtelExecutionTraceContextFactory(),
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

    MetaIcebergServingReads icebergServingReads() {
        return new MetaIcebergServingReads(secretResolver, nativeProofReader,
                id -> queryManager == null ? null : queryManager.getStateMachine(id));
    }

    QueryManager queryManager() { return queryManager; }

    void observeOriginalProposals(MetaReadCheckpoints.ProposalObserver observer) {
        if (!(stateJournal instanceof MetaReadCheckpoints checkpoints)) {
            throw new IllegalStateException("Original proposals require the active Meta journal");
        }
        checkpoints.observeOriginalProposals(observer);
    }
    QueryAuditServices queryAuditServices() { return queryAuditServices; }
    TaskStatusReceiver taskStatusReceiver() { return taskStatusReceiver; }
    private org.pangrova.coordinator.feature.GeneratedInputWitnessDispatchOwner generatedInputWitness;
    private org.pangrova.transport.client.FlightResultFetcher generatedInputWitnessFetcher;

    void installGeneratedInputWitness(GeneratedInputWitnessTaskRole role) {
        if (generatedInputWitness != null || trainingDatasetReads == null
                || !(stateJournal instanceof CommittedTaskIssuanceReader)) {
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
            org.pangrova.protocol.catalog.IcebergMixedReadQualification role,
            java.util.function.Function<org.pangrova.protocol.v2.SecurityContext,
                    ExternalTableMetadataControl> external,
            java.util.Optional<org.pangrova.protocol.catalog.ExternalPaimonReadQualification> paimon) {
        if (!(stateJournal instanceof CommittedTaskIssuanceReader journal)) {
            throw new IllegalStateException(
                    "External Iceberg reads require the original committed task issuance authority");
        }
        var authority = java.util.Objects.requireNonNull(coordinationService, "Query coordination authority");
        return new ExternalIcebergIssuedReadVerifier(journal, authority::currentDurableExecutionAnchor,
                taskTracker, workerManager::getActiveWorkers, metaRuntime::executionAuthorityEpoch,
                role, metaCatalogProjection, external, paimon);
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
