package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;

import javax.sql.DataSource;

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
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.security.api.authorization.AccessControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.function.Function;

/** Creates durable generated-value build and read components and the feature-view service factory. */
final class QueryMaterializationFactory {

    private static final Logger LOG = LoggerFactory.getLogger(QueryMaterializationFactory.class);

    private final Dependencies dependencies;
    private final PostgresGenerationStores artifactStores;

    private final java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole>
            publicOssBlobRest;
    private final java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification>
            publicOssTensor;

    QueryMaterializationFactory(Dependencies dependencies) {
        this(dependencies, java.util.Optional.empty());
    }

    QueryMaterializationFactory(Dependencies dependencies,
            java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole> publicOss) {
        this(dependencies, publicOss, java.util.Optional.empty());
    }

    QueryMaterializationFactory(Dependencies dependencies,
            java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole> publicOss,
            java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> publicTensor) {
        this.dependencies = dependencies;
        publicOssBlobRest = java.util.Objects.requireNonNull(publicOss);
        publicOssTensor = java.util.Objects.requireNonNull(publicTensor);
        artifactStores = new PostgresGenerationStores(dependencies.modelAuthority(),
                CoordinatorTableWriteAuthority.create());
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

    void configureIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null) throw new IllegalStateException("Generated source already set");
        icebergOssGeneratedSource = java.util.Objects.requireNonNull(installed);
    }

    GeneratedValueMaterializationCoordinator createGeneratedValue(CatalogRegistry catalog) {
        IndexingBootstrap indexing = dependencies.moduleBootstrap() == null
                ? null : dependencies.moduleBootstrap().getIndexingBootstrap();
        if (catalog == null || dependencies.metadataDataSource() == null
                || dependencies.artifactBuildStore() == null || indexing == null) {
            if (generatedValuesOutput != null || icebergOssGeneratedSource != null
                    || dependencies.synchronousGeneratedWrites().isPresent()) {
                throw new IllegalStateException("Qualified synchronous generated writes require the durable owner");
            }
            LOG.info("event=generated_value_materialization_inactive "
                    + "reason=durable_commit_processor_unavailable");
            return null;
        }
        var submissions = artifactStores.generatedSubmissions(dependencies.metadataDataSource());
        var service = new DurableGeneratedValueBuildService(
                dependencies.artifactBuildStore(), submissions,
                new SnapshotGenerationSplitPlanner(catalog), workerSelector(),
                dependencies.config().baseIndexPath(), catalog, new OtelExecutionTraceContextFactory());
        if (generatedValuesOutput != null) service.installVersionedOutput(generatedValuesOutput);
        if (icebergOssGeneratedSource != null) {
            service.installIcebergOssGeneratedSource(icebergOssGeneratedSource,
                    dependencies.config().trainingDatasetSourceReadBytesPerTask());
        }
        var coordinator = new GeneratedValueMaterializationCoordinator(catalog, service,
                dependencies.metadataDataSource(), new JdbcWriteCommitJournal(
                        dependencies.metadataDataSource()), dependencies.modelAuthority(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication,
                CoordinatorTableWriteAuthority.create(), dependencies.synchronousGeneratedWrites()
                        .orElseGet(SynchronousGeneratedWritePolicy::unavailable));
        coordinator.bindCommitSubscription(indexing.registerDurableCommitProcessor(coordinator));
        indexing.registerGeneratedSnapshotCleanup(service::cleanupDrainedSnapshotPins);
        LOG.info("event=generated_value_materialization_wired");
        return coordinator;
    }

    org.pangrova.coordinator.generation.read.GeneratedValueReadResolver createGeneratedValueReads(
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator,
            CatalogRegistry catalog) {
        if (dependencies.artifactBuildStore() == null) {
            return null;
        }
        java.util.Objects.requireNonNull(dependencies.metadataDataSource(),
                "Published generation reads require their configured persistence provider");
        return new org.pangrova.coordinator.generation.read.GeneratedValueReadResolver(
                dependencies.artifactBuildStore(),
                artifactStores.generatedPublications(dependencies.metadataDataSource()), sourceValidator, catalog);
    }

    Function<FeatureSourceCompiler, FeatureViewStatementService> createFeatureView(CatalogRegistry catalog,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator) {
        if (catalog == null || dependencies.artifactBuildStore() == null
                || dependencies.dataCatalogStores() == null
                || dependencies.moduleBootstrap() == null
                || dependencies.moduleBootstrap().getIndexingBootstrap() == null) {
            return null;
        }
        var exportService = dependencies.metadataDataSource() == null
                ? new DurableFeatureExportService(dependencies.dataCatalogStores().catalogExports(),
                        new SnapshotGenerationSplitPlanner(catalog), dependencies.config().baseIndexPath(), catalog)
                : new DurableFeatureExportService(
                        dependencies.dataCatalogStores().catalogExports(),
                        new SnapshotGenerationSplitPlanner(catalog),
                        dependencies.config().baseIndexPath(), catalog,
                        new org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver(
                                artifactStores.generatedPublications(dependencies.metadataDataSource()),
                                dependencies.artifactBuildStore(), sourceValidator,
                                java.util.Optional.ofNullable(generatedReader),
                                java.util.Optional.ofNullable(icebergOssGeneratedSource)),
                        workerSelector());
        return compiler -> new FeatureViewStatementService(
                dependencies.dataCatalogStores().features(), exportService,
                dependencies.accessControl(), compiler);
    }

    Function<FeatureSourceCompiler, TrainingDatasetStatementService> createTrainingDataset(
            CatalogRegistry catalog, AuditEventEmitter audit,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator) {
        if (catalog == null || dependencies.artifactBuildStore() == null || dependencies.metadataDataSource() == null
                || dependencies.dataCatalogStores() == null || dependencies.accessControl() == null
                || dependencies.moduleBootstrap() == null
                || dependencies.moduleBootstrap().getIndexingBootstrap() == null) {
            if (dependencies.releasePolicies().datasetPhysicalServing().isPresent()
                    || dependencies.config().datasetMediaCache().externalReplica()) {
                throw new IllegalStateException("Qualified Dataset releases require the durable owner");
            }
            return null;
        }
        var database = dependencies.metadataDataSource();
        var lifecycle = DataCatalogStores.trainingDatasets(database, artifactStores.builds(database),
                artifactStores.authority(),
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence());
        var storage = trainingDatasetStorage(audit);
        return compiler -> new TrainingDatasetStatementService(dependencies.dataCatalogStores().features(),
                lifecycle, dependencies.artifactBuildStore(), dependencies.accessControl(), compiler,
                new SnapshotGenerationSplitPlanner(catalog), storage, catalog, dependencies.secretResolver(),
                dependencies.paimonSourceAuthority(),
                new org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver(
                        artifactStores.generatedPublications(database), dependencies.artifactBuildStore(),
                        sourceValidator, java.util.Optional.ofNullable(generatedReader),
                        java.util.Optional.ofNullable(icebergOssGeneratedSource)),
                workerSelector());
    }

    TrainingDatasetStatementService.ExportStorage trainingDatasetStorage(AuditEventEmitter audit) {
        var database = dependencies.metadataDataSource();
        return new TrainingDatasetStatementService.ExportStorage(dependencies.config().baseIndexPath(),
                dependencies.trainingFiles().profiles(),
                dependencies.releasePolicies().datasetPhysicalServing()
                        .orElseGet(DatasetPhysicalServingPolicy::unavailable),
                dependencies.config().trainingDatasetSourceReadBytesPerTask(), publicOssBlobRest,
                externalMediaProofs(audit), publicOssTensor,
                java.util.Optional.of(artifactStores.generatedPublications(database)));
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
        var files = dependencies.trainingFiles();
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
            DataSource metadataDataSource,
            GenerationJobStore artifactBuildStore,
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            DataCatalogStores dataCatalogStores,
            AccessControl accessControl,
            org.pangrova.ai.control.embedding.EmbeddingModelRegistry
                    embeddingModelRegistry,
            CurrentModelAuthority modelAuthority,
            org.pangrova.security.api.secret.SecretResolver secretResolver,
            java.util.Optional<TrainingDatasetStatementService.PaimonSourceAuthority> paimonSourceAuthority,
            CoordinatorQueryReleasePolicies releasePolicies,
            TrainingFiles trainingFiles) {
        Dependencies {
            Objects.requireNonNull(releasePolicies, "releasePolicies");
            if (metadataDataSource != null) {
                Objects.requireNonNull(trainingFiles, "Durable Dataset exports require FILE services");
            }
        }

        java.util.Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites() {
            return releasePolicies.synchronousGeneratedWrites();
        }
    }
}
