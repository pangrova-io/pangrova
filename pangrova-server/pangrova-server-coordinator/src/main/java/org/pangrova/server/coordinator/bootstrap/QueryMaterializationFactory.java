package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import org.pangrova.persistence.query.api.commit.WriteCommitJournal;

import org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.feature.DurableFeatureExportService;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.coordinator.feature.DatasetExternalMediaProofs;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.coordinator.feature.FeatureViewStatementService;
import org.pangrova.coordinator.feature.FeatureSourceCompiler;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.scheduler.placement.CacheAffinityAssigner;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.security.api.authorization.AccessControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Creates durable generated-value build and read components and the feature-view service factory. */
final class QueryMaterializationFactory {

    private static final Logger LOG = LoggerFactory.getLogger(QueryMaterializationFactory.class);

    private final Dependencies dependencies;

    private final java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole>
            publicOssBlobRest;
    private final java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification>
            publicOssTensor;

    QueryMaterializationFactory(Dependencies dependencies) {
        this(dependencies, java.util.Optional.empty(), java.util.Optional.empty());
    }

    QueryMaterializationFactory(Dependencies dependencies,
            java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole> publicOss,
            java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> publicTensor) {
        this.dependencies = dependencies;
        publicOssBlobRest = java.util.Objects.requireNonNull(publicOss);
        publicOssTensor = java.util.Objects.requireNonNull(publicTensor);
    }

    private org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment
            generatedValuesOutput;

    void configureGeneratedValuesOutput(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment installed) {
        if (generatedValuesOutput != null) throw new IllegalStateException("Generated values output already set");
        generatedValuesOutput = java.util.Objects.requireNonNull(installed);
    }

    private org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment generatedReader;

    void configureGeneratedValuesRead(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment installed) {
        if (generatedReader != null) throw new IllegalStateException("Generated reader already set");
        generatedReader = java.util.Objects.requireNonNull(installed);
    }

    private IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;

    private org.pangrova.coordinator.feature.FeatureExportModelIdentity modelIdentities;

    /** Installs the model registry identity owner that governed exports freeze model bindings with. */
    void configureModelIdentities(org.pangrova.coordinator.feature.FeatureExportModelIdentity installed) {
        if (modelIdentities != null) throw new IllegalStateException("Export model identity already set");
        modelIdentities = java.util.Objects.requireNonNull(installed);
    }

    void configureIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null) throw new IllegalStateException("Generated source already set");
        icebergOssGeneratedSource = java.util.Objects.requireNonNull(installed);
    }

    GeneratedValueMaterializationCoordinator createGeneratedValue(CatalogRegistry catalog,
            java.util.function.Supplier<WriteCommitJournal> authority) {
        IndexingBootstrap indexing = dependencies.moduleBootstrap() == null
                ? null : dependencies.moduleBootstrap().getIndexingBootstrap();
        if (catalog == null || dependencies.generation() == null || indexing == null) {
            if (dependencies.generation() != null && dependencies.config().role().isMaintenance()
                    || generatedValuesOutput != null || icebergOssGeneratedSource != null
                    || dependencies.synchronousGeneratedWrites().isPresent()) {
                throw new IllegalStateException("Qualified synchronous generated writes require the durable owner");
            }
            LOG.info("event=generated_value_materialization_inactive "
                    + "reason=durable_commit_processor_unavailable");
            return null;
        }
        var writes = Objects.requireNonNull(authority.get(), "Generated-value publication authority");
        var submissions = dependencies.generation().submissions();
        var service = new DurableGeneratedValueBuildService(
                dependencies.generation().jobs(), submissions,
                new SnapshotGenerationSplitPlanner(catalog), workerSelector(),
                dependencies.config().baseIndexPath(), catalog, new OtelExecutionTraceContextFactory());
        if (generatedValuesOutput != null) service.installVersionedOutput(generatedValuesOutput);
        if (icebergOssGeneratedSource != null) {
            service.installIcebergOssGeneratedSource(icebergOssGeneratedSource,
                    dependencies.config().trainingDatasetSourceReadBytesPerTask());
        }
        var coordinator = new GeneratedValueMaterializationCoordinator(catalog, service, writes,
                dependencies.generation().authorization(),
                dependencies.synchronousGeneratedWrites().orElseGet(SynchronousGeneratedWritePolicy::unavailable));
        coordinator.bindCommitSubscription(indexing.registerDurableCommitProcessor(coordinator));
        indexing.registerGeneratedSnapshotCleanup(service::cleanupDrainedSnapshotPins);
        LOG.info("event=generated_value_materialization_wired");
        return coordinator;
    }

    org.pangrova.coordinator.generation.read.GeneratedValueReadResolver createGeneratedValueReads(
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator,
            CatalogRegistry catalog) {
        if (dependencies.generation() == null) {
            return null;
        }
        return new org.pangrova.coordinator.generation.read.GeneratedValueReadResolver(
                dependencies.generation().jobs(),
                dependencies.generation().publications(), sourceValidator, catalog);
    }

    Function<FeatureSourceCompiler, FeatureViewStatementService> createFeatureView(CatalogRegistry catalog,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator) {
        if (catalog == null || dependencies.accessControl() == null || dependencies.dataCatalogStores() == null) {
            return null;
        }
        DurableFeatureExportService exportService;
        if (dependencies.generation() == null) {
            exportService = modelIdentities != null
                    ? new DurableFeatureExportService(dependencies.dataCatalogStores().catalogExports(),
                            new SnapshotGenerationSplitPlanner(catalog), dependencies.config().baseIndexPath(),
                            catalog, workerSelector(), modelIdentities)
                    : new DurableFeatureExportService(dependencies.dataCatalogStores().catalogExports(),
                            new SnapshotGenerationSplitPlanner(catalog), dependencies.config().baseIndexPath(),
                            catalog);
        } else {
            var generated = new org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver(
                    dependencies.generation().publications(),
                    dependencies.generation().jobs(), sourceValidator,
                    java.util.Optional.ofNullable(generatedReader),
                    java.util.Optional.ofNullable(icebergOssGeneratedSource));
            var retrievals = org.pangrova.coordinator.feature.FeatureExportRetrievalGenerations.published(
                    new org.pangrova.generation.publication.read.PublishedGenerationBindingResolver(
                            dependencies.generation().jobs()));
            exportService = modelIdentities != null
                    ? new DurableFeatureExportService(dependencies.dataCatalogStores().catalogExports(),
                            new SnapshotGenerationSplitPlanner(catalog), dependencies.config().baseIndexPath(),
                            catalog, generated, workerSelector(), modelIdentities, retrievals)
                    : new DurableFeatureExportService(dependencies.dataCatalogStores().catalogExports(),
                            new SnapshotGenerationSplitPlanner(catalog), dependencies.config().baseIndexPath(),
                            catalog, generated, workerSelector());
        }
        return compiler -> new FeatureViewStatementService(
                dependencies.dataCatalogStores().features(), exportService,
                dependencies.accessControl(), compiler);
    }

    Function<FeatureSourceCompiler, TrainingDatasetStatementService> createTrainingDataset(
            CatalogRegistry catalog, AuditEventEmitter audit,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator) {
        if (catalog == null || dependencies.dataCatalogStores() == null || dependencies.accessControl() == null
                || dependencies.moduleBootstrap() == null) {
            if (dependencies.releasePolicies().datasetPhysicalServing().isPresent()
                    || dependencies.config().datasetMediaCache().externalReplica()) {
                throw new IllegalStateException("Qualified Dataset releases require the durable owner");
            }
            return null;
        }
        var lifecycle = dependencies.dataCatalogStores().trainingLifecycle();
        var storage = trainingDatasetStorage(audit);
        if (dependencies.generation() == null) {
            var exports = dependencies.dataCatalogStores().trainingDatasets().exports();
            if (dependencies.dataCatalogStores().trainingDatasets() instanceof MetaTrainingDatasets owner
                    && owner.canReadGeneratedObjects()) {
                var generated = new MetaDatasetGeneratedReads(owner, catalog,
                        Optional.ofNullable(generatedReader), Optional.ofNullable(icebergOssGeneratedSource));
                return compiler -> TrainingDatasetStatementService.catalogExports(dependencies.dataCatalogStores().features(),
                        lifecycle, exports, dependencies.accessControl(), compiler, new SnapshotGenerationSplitPlanner(catalog),
                        storage, catalog, dependencies.secretResolver(), dependencies.paimonSourceAuthority(),
                        generated, workerSelector(), modelIdentities);
            }
            if (modelIdentities != null) {
                return compiler -> TrainingDatasetStatementService.catalogExports(dependencies.dataCatalogStores().features(),
                        lifecycle, exports, dependencies.accessControl(), compiler, new SnapshotGenerationSplitPlanner(catalog),
                        storage, catalog, dependencies.secretResolver(), dependencies.paimonSourceAuthority(),
                        workerSelector(), modelIdentities);
            }
            return compiler -> TrainingDatasetStatementService.catalogExports(dependencies.dataCatalogStores().features(),
                    lifecycle, exports, dependencies.accessControl(), compiler, new SnapshotGenerationSplitPlanner(catalog),
                    storage, catalog, dependencies.secretResolver(), dependencies.paimonSourceAuthority());
        }
        var generatedResolver = new org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver(
                dependencies.generation().publications(), dependencies.generation().jobs(),
                sourceValidator, java.util.Optional.ofNullable(generatedReader),
                java.util.Optional.ofNullable(icebergOssGeneratedSource));
        var retrievals = org.pangrova.coordinator.feature.FeatureExportRetrievalGenerations.published(
                new org.pangrova.generation.publication.read.PublishedGenerationBindingResolver(
                        dependencies.generation().jobs()));
        return compiler -> modelIdentities != null
                ? new TrainingDatasetStatementService(dependencies.dataCatalogStores().features(),
                        lifecycle, dependencies.generation().jobs(), dependencies.accessControl(), compiler,
                        new SnapshotGenerationSplitPlanner(catalog), storage, catalog, dependencies.secretResolver(),
                        dependencies.paimonSourceAuthority(), generatedResolver, workerSelector(), modelIdentities,
                        retrievals)
                : new TrainingDatasetStatementService(dependencies.dataCatalogStores().features(),
                        lifecycle, dependencies.generation().jobs(), dependencies.accessControl(), compiler,
                        new SnapshotGenerationSplitPlanner(catalog), storage, catalog, dependencies.secretResolver(),
                        dependencies.paimonSourceAuthority(), generatedResolver, workerSelector());
    }

    TrainingDatasetStatementService.ExportStorage trainingDatasetStorage(AuditEventEmitter audit) {
        return new TrainingDatasetStatementService.ExportStorage(dependencies.config().baseIndexPath(),
                dependencies.trainingFiles() == null ? dependencies.dataCatalogStores().trainingDatasets().profiles()
                        : dependencies.trainingFiles().profiles(),
                dependencies.releasePolicies().datasetPhysicalServing()
                        .orElseGet(DatasetPhysicalServingPolicy::unavailable),
                dependencies.config().trainingDatasetSourceReadBytesPerTask(), publicOssBlobRest,
                externalMediaProofs(audit), publicOssTensor,
                java.util.Optional.ofNullable(dependencies.generation()).map(GenerationServices::publications));
    }

    private java.util.Optional<DatasetExternalMediaProofs> externalMediaProofs(AuditEventEmitter audit) {
        var selected = externalStageAccess(audit);
        if (selected.isEmpty()) {
            return java.util.Optional.empty();
        }
        var access = selected.orElseThrow();
        var config = dependencies.config();
        try {
            var workers = WorkerFileClient.create(config.internalAuthSecret());
            var cache = config.datasetMediaCache();
            return java.util.Optional.of(switch (cache.mode()) {
                case MEMORY -> new DatasetExternalMediaProofs(access, workers);
                case JUICEFS -> DatasetExternalMediaProofs.configured(access, workers,
                        DatasetExternalMediaProofs.ReplicaProfile.JUICEFS, cache.privateRoot().orElseThrow());
                case ALLUXIO -> DatasetExternalMediaProofs.configured(access, workers,
                        DatasetExternalMediaProofs.ReplicaProfile.ALLUXIO, cache.privateRoot().orElseThrow());
            });
        } catch (java.io.IOException invalidReplica) {
            throw new IllegalStateException("Configured Dataset media replica is unavailable", invalidReplica);
        }
    }

    java.util.Optional<FileSpaceAccessService> externalStageAccess(AuditEventEmitter audit) {
        var config = dependencies.config();
        if (!Boolean.getBoolean("pangrova.dataset.external-stage-media-qualification")) {
            if (config.datasetMediaCache().externalReplica()) {
                throw new IllegalStateException("External Dataset media replica requires original qualification");
            }
            return java.util.Optional.empty();
        }
        var files = Objects.requireNonNull(dependencies.trainingFiles(), "Stage media requires the FILE owner");
        config.requireAuthenticatedTenancy();
        var secret = config.internalAuthSecret();
        if (secret == null || secret.isBlank()) {
            throw new IllegalStateException(
                    "External Stage media qualification requires the original Worker FILE role");
        }
        var context = FileSpaceAccessService.FileSpaceAccessContext.of("",
                () -> dependencies.workerManager().getActiveWorkers().stream()
                        .map(worker -> "http://" + worker.host() + ":" + worker.httpPort()).toList(),
                new FileGrantAudit(audit::emit), secret, files.subjects());
        return java.util.Optional.of(new FileSpaceAccessService(
                files.spaces(), files.profiles(), dependencies.accessControl(), context));
    }

    java.util.Optional<java.util.function.BiConsumer<org.pangrova.generation.api.identity.GenerationJobKey,
            org.pangrova.protocol.rest.task.TaskReportEvidence>> generationReports() {
        return java.util.Optional.ofNullable(dependencies.dataCatalogStores())
                .map(stores -> stores.trainingDatasets()::acceptedReport);
    }

    private DefaultWorkerSelector workerSelector() {
        return new DefaultWorkerSelector(
                dependencies.workerManager(), dependencies.taskScheduler(),
                dependencies.cacheAffinityAssigner(), dependencies.config().spillBudget(),
                dependencies.embeddingModelRegistry(), dependencies.accessControl());
    }

    /** Read-only FILE ports for export planning and original Stage proof issuance. */
    record TrainingFiles(FileSpaceLookup spaces, CurrentStorageProfile profiles, FileSpaceAuthority subjects) {
        TrainingFiles {
            Objects.requireNonNull(spaces, "spaces");
            Objects.requireNonNull(profiles, "profiles");
            Objects.requireNonNull(subjects, "subjects");
        }
    }

    record Dependencies(
            CoordinatorBootstrapConfig config,
            ModuleIntegrationBootstrap moduleBootstrap,
            GenerationServices generation,
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            CoordinatorDataCatalog.Stores dataCatalogStores,
            AccessControl accessControl,
            org.pangrova.ai.control.embedding.EmbeddingModelRegistry
                    embeddingModelRegistry,
            org.pangrova.security.api.secret.SecretResolver secretResolver,
            java.util.Optional<TrainingDatasetStatementService.PaimonSourceAuthority> paimonSourceAuthority,
            CoordinatorQueryReleasePolicies releasePolicies,
            TrainingFiles trainingFiles) {
        Dependencies {
            Objects.requireNonNull(releasePolicies, "releasePolicies");
        }

        java.util.Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites() {
            return releasePolicies.synchronousGeneratedWrites();
        }
    }
}
