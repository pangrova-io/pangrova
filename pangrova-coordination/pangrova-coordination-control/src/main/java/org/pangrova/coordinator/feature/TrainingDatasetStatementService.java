package org.pangrova.coordinator.feature;

import org.pangrova.coordinator.feature.enums.DatasetBlobStorage;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.coordinator.enums.DatasetCreationMode;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import java.util.function.Consumer;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetDerivedMediaOutput;
import org.pangrova.ai.control.feature.DatasetMediaPagedProof;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.TrainingDatasetDefinitions.OrdinaryLanceHolds;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RetainedEventDataset;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.coordinator.feature.TrainingDatasetDefinitionValidator.SourceSelector;
import org.pangrova.coordinator.feature.TrainingDatasetSourceRetention.SourceContext;
import org.pangrova.coordinator.generation.ProtectedSourceSchemaVerifier;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.GenerationPageControl;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation.ReadCandidate;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.v2.DataSplit;

import java.util.Optional;
import java.util.Set;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.coordinator.feature.enums.MaterializedReadAdmission;

/** Authorized immutable Training Dataset SQL operations, backed by the shared Native export engine. */
public final class TrainingDatasetStatementService {
    private static final long RETRY_BACKOFF_SECONDS = 900;
    private static final java.time.Duration MODEL_BINDING_BUDGET = java.time.Duration.ofSeconds(30);
    private static final Logger LOG = LoggerFactory.getLogger(TrainingDatasetStatementService.class);
    private final FeatureCatalogStore catalog;
    private final TrainingDatasetLifecycleStore lifecycle;
    private final ExportOwner exports;
    private final AccessControl access;
    private final FeatureSourceCompiler compiler;
    private final DurableTabularExportPlanner planner;
    private final TrainingDatasetSourceRetention retention;
    private final Optional<DatasetNativeGeneratedValueAuthority> nativeGeneratedValues;
    private final Optional<FeatureExportBindingResolver> modelBindings;
    private volatile NativeWitnessExecution nativeWitnessExecution;
    private static final long NATIVE_WITNESS_TIMEOUT_SECONDS = 60;

    /** Private authenticated transport observes only exact source/ordinal/digest facts. */
    @org.pangrova.common.api.annotation.Internal
    public record NativeWitnessRow(String sourceObjectId, long ordinal, long physicalPosition, String inputSha256) {}

    /** Installed only by the Coordinator's independently signed original Worker owner. */
    @FunctionalInterface
    @org.pangrova.common.api.annotation.Internal
    public interface NativeWitnessReadback {
        List<NativeWitnessRow> execute(QuerySession parent,
                org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail detail,
                org.pangrova.query.lifecycle.QueryExecutionPort.AdmittedRead dispatch,
                long deadlineEpochMs, Runnable requireCurrent);
    }

    private record NativeWitnessExecution(GeneratedInputWitnessDispatchOwner owner, NativeWitnessReadback readback) {}

    /** The original authority remains fail-closed when the independently signed role is not installed. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installNativeGeneratedWitness(GeneratedInputWitnessDispatchOwner owner,
            NativeWitnessReadback readback) {
        if (nativeWitnessExecution != null || nativeGeneratedValues.isEmpty() || externalMediaProofs.isEmpty()) {
            throw new IllegalStateException("Generated witness requires the original generation and Stage owners");
        }
        nativeWitnessExecution = new NativeWitnessExecution(java.util.Objects.requireNonNull(owner),
                java.util.Objects.requireNonNull(readback));
    }

    private final DatasetRetainedSourceAuthority.QualificationPlanner qualification;
    private final StorageAuthorityResolver storageAuthority;
    private final DatasetPhysicalServingPolicy servingPolicy;
    private final Optional<TrainingDatasetReadService.OssBlobRestRole> publicOssBlobRest;
    private final Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> publicOssTensor;
    private final Optional<DatasetExternalMediaProofs> externalMediaProofs;
    private final PhysicalManifestPlanner physicalManifestPlanner;
    private final PartitionManifestPlanner partitionManifestPlanner;
    private final VectorManifestPlanner vectorManifestPlanner;
    private final VectorManifestDescription vectorManifestDescription;
    private final TrainingDatasetRetentionMaintenance retentionMaintenance;
    private final TrainingDatasetDefinitionValidator validator;
    private final Clock clock;

    @FunctionalInterface
    private interface StorageAuthorityResolver {
        org.pangrova.protocol.v2.ArtifactStorageAuthority requireCurrent(Version version);
    }

    @FunctionalInterface
    private interface PhysicalManifestPlanner {
        DatasetPhysicalSplitManifest.StoredPlan prepare(SnapshotRead read, Clock clock,
                Optional<String> expectedPlanSha256);
    }

    @FunctionalInterface
    private interface PartitionManifestPlanner {
        DatasetNativePartitionPlan.Stored prepare(SnapshotRead read, Clock clock,
                Optional<String> expectedPlanSha256);
    }

    @FunctionalInterface
    private interface VectorManifestPlanner {
        DatasetVectorPhysicalManifest.Stored prepare(SnapshotRead read, Clock clock,
                Optional<String> expectedPlanSha256);
    }

    @FunctionalInterface
    private interface VectorManifestDescription {
        java.util.Optional<DatasetPhysicalRead> describe(Version version, TrainingDatasetVersion logical,
                List<SourceHoldStatus> members);
    }

    /** Accepted Meta Paimon versions and the Dataset holds bound to their original publication. */
    @org.pangrova.common.api.annotation.Internal
    public interface PaimonSourceAuthority {
        PaimonRetainedPublication.ObservedMetadata observe(
                SourceCatalogDeployment deployment,
                String tenant, String principal, String schema, String table, long snapshot);

        default boolean privateCreate(QuerySession session) { return false; }

        default PaimonRetainedPublication.ObservedMetadata privateMetadata(SourceCatalogDeployment deployment, QuerySession session,
                String schema, String table, long snapshot, String owner) { throw new SecurityException("No private Paimon enrollment"); }

        default PaimonRetainedPublication.ObservedMetadata heldPrivateMetadata(SourceCatalogDeployment deployment, String tenant,
                String principal, String schema, String table, long snapshot, String owner) { throw new SecurityException("No private Dataset hold"); }

        default void attestPrivateCreate(QuerySession session,TrainingDatasetVersion version,Definition definition,
                List<DatasetSourceHold> members) { throw new SecurityException("No private Paimon enrollment"); }

        void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner);

        PaimonRetainedPublication restore(
                PaimonRetainedPublication.Reference reference, SnapshotPinOwner owner);

        ConnectorReadSelection inspect(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner, Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor)
                throws Exception;

        /** Terminally revoke the original accepted owner, including an uncertain pin, without current-name lookup. */
        void revoke(String tenant, DatasetSourceHold hold);
    }

    /** Export configuration and its metadata-only current profile lookup, never provider credentials. */
    public record ExportStorage(String artifactUri, CurrentStorageProfile profiles,
            DatasetPhysicalServingPolicy servingPolicy, long sourceReadBytesPerComputeTask,
            Optional<TrainingDatasetReadService.OssBlobRestRole> publicOssBlobRest,
            Optional<DatasetExternalMediaProofs> externalMediaProofs,
            Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> publicOssTensor,
            Optional<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore>
                    generatedValues) {
        public ExportStorage(String artifactUri, CurrentStorageProfile profiles,
                DatasetPhysicalServingPolicy servingPolicy, long sourceReadBytesPerComputeTask,
                Optional<TrainingDatasetReadService.OssBlobRestRole> publicOssBlobRest,
                Optional<DatasetExternalMediaProofs> externalMediaProofs,
                Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> publicOssTensor) {
            this(artifactUri, profiles, servingPolicy, sourceReadBytesPerComputeTask, publicOssBlobRest,
                    externalMediaProofs, publicOssTensor, Optional.empty());
        }
        public ExportStorage(String artifactUri, CurrentStorageProfile profiles,
                DatasetPhysicalServingPolicy servingPolicy, long sourceReadBytesPerComputeTask,
                Optional<TrainingDatasetReadService.OssBlobRestRole> publicOssBlobRest,
                Optional<DatasetExternalMediaProofs> externalMediaProofs) {
            this(artifactUri, profiles, servingPolicy, sourceReadBytesPerComputeTask, publicOssBlobRest,
                    externalMediaProofs, Optional.empty());
        }
        public ExportStorage(String artifactUri, CurrentStorageProfile profiles,
                DatasetPhysicalServingPolicy servingPolicy, long sourceReadBytesPerComputeTask,
                Optional<TrainingDatasetReadService.OssBlobRestRole> publicOssBlobRest) {
            this(artifactUri, profiles, servingPolicy, sourceReadBytesPerComputeTask, publicOssBlobRest,
                    Optional.empty());
        }

        public ExportStorage(String artifactUri, CurrentStorageProfile profiles) {
            this(artifactUri, profiles, DatasetPhysicalServingPolicy.unavailable(), 0);
        }

        public ExportStorage(String artifactUri, CurrentStorageProfile profiles, long sourceReadBytesPerComputeTask) {
            this(artifactUri, profiles, DatasetPhysicalServingPolicy.unavailable(), sourceReadBytesPerComputeTask);
        }

        public ExportStorage(String artifactUri, CurrentStorageProfile profiles,
                DatasetPhysicalServingPolicy servingPolicy) {
            this(artifactUri, profiles, servingPolicy, 0);
        }

        /** Existing deployments remain closed for OSS Blob enrollment without independent evidence. */
        public ExportStorage(String artifactUri, CurrentStorageProfile profiles,
                DatasetPhysicalServingPolicy servingPolicy, long sourceReadBytesPerComputeTask) {
            this(artifactUri, profiles, servingPolicy, sourceReadBytesPerComputeTask, Optional.empty());
        }

        public ExportStorage {
            Objects.requireNonNull(publicOssBlobRest);
            Objects.requireNonNull(publicOssTensor);
            Objects.requireNonNull(generatedValues);
            Objects.requireNonNull(externalMediaProofs);
            Objects.requireNonNull(artifactUri);
            Objects.requireNonNull(profiles);
            Objects.requireNonNull(servingPolicy);
            if (sourceReadBytesPerComputeTask < 0) throw new IllegalArgumentException("Negative source read budget");
        }
    }

    /** Wires the exact catalog, durable job, policy, connector and storage owners. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, String artifactUri, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority) {
        this(catalog, lifecycle, jobs, access, compiler, splitPlanner,
                new ExportStorage(artifactUri, name -> java.util.Optional.empty()), catalogs, secrets,
                paimonSourceAuthority, Clock.systemUTC());
    }

    /** Uses the supplied lifecycle clock for publication and read admission. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, String artifactUri, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority, Clock clock) {
        this(catalog, lifecycle, jobs, access, compiler, splitPlanner,
                new ExportStorage(artifactUri, name -> java.util.Optional.empty()), catalogs, secrets,
                paimonSourceAuthority, clock);
    }

    /** Production assembly borrows the existing current profile authority for new exports. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority) {
        this(catalog, lifecycle, jobs, access, compiler, splitPlanner, storage, catalogs, secrets,
                paimonSourceAuthority, Clock.systemUTC());
    }

    /** Uses the same generated publication owner and exact registered background Worker as Feature export. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers) {
        this(catalog, lifecycle, ExportOwner.from(jobs), access, compiler, splitPlanner, storage, catalogs, secrets,
                paimonSourceAuthority, Clock.systemUTC(),
                Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(generated, workers)),
                Optional.empty());
    }

    /**
     * Enables model-backed Dataset export once the model registry owner is assembled next to the
     * same query placement authority that authorizes model usage for live SQL.
     */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        this(catalog, lifecycle, jobs, access, compiler, splitPlanner, storage, catalogs, secrets,
                paimonSourceAuthority, generated, workers, modelIdentities, null);
    }

    /** Adds exact published retrieval generations beside the model registry identity owner. */
    public TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        this(catalog, lifecycle, ExportOwner.from(jobs), access, compiler, splitPlanner, storage, catalogs, secrets,
                paimonSourceAuthority, Clock.systemUTC(),
                Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(generated, workers)),
                modelBindings(workers, modelIdentities, retrievals));
    }

    private TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            GenerationJobStore jobs, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority, Clock clock) {
        this(catalog, lifecycle, ExportOwner.from(jobs), access, compiler, splitPlanner, storage, catalogs, secrets,
                paimonSourceAuthority, clock, Optional.empty(), Optional.empty());
    }

    /** The retained export is looked up only through its original Dataset binding. */
    public record ExportOwner(GenerationPageControl jobs,
            java.util.function.Function<Version, Optional<GenerationManifest>> manifest) {
        public ExportOwner {
            Objects.requireNonNull(jobs);
            Objects.requireNonNull(manifest);
        }

        static ExportOwner from(GenerationJobStore jobs) {
            return new ExportOwner(jobs, version -> {
                var binding = version.export().orElseThrow();
                var definition = version.definition();
                return jobs.findPublishedGeneration(definition.key().id().tenantId(), binding.artifactId(),
                        binding.generation(), definition.source().snapshot());
            });
        }
    }

    @FunctionalInterface
    public interface GeneratedInputs {
        org.pangrova.coordinator.generation.read.DurableGeneratedReads open(TrainingDatasetLifecycleStore.Key dataset,String originalPrincipal);
    }
    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,TrainingDatasetLifecycleStore lifecycle,
            ExportOwner exports,AccessControl access,FeatureSourceCompiler compiler,SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage,CatalogRegistry catalogs,org.pangrova.security.api.secret.SecretResolver secrets,
            Optional<PaimonSourceAuthority> paimon,GeneratedInputs inputs,org.pangrova.coordinator.scheduler.placement.WorkerSelector workers) {
        return catalogExports(catalog, lifecycle, exports, access, compiler, splitPlanner, storage, catalogs, secrets,
                paimon, inputs, workers, null);
    }

    /** Dataset export with the model identity owner that authorizes its generated source queries. */
    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,
            TrainingDatasetLifecycleStore lifecycle, ExportOwner exports, AccessControl access,
            FeatureSourceCompiler compiler, SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets, Optional<PaimonSourceAuthority> paimon,
            GeneratedInputs inputs, org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        return catalogExports(catalog, lifecycle, exports, access, compiler, splitPlanner, storage, catalogs,
                secrets, paimon, inputs, workers, modelIdentities, null);
    }

    /** Dataset export with exact model and published retrieval identity owners. */
    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,
            TrainingDatasetLifecycleStore lifecycle, ExportOwner exports, AccessControl access,
            FeatureSourceCompiler compiler, SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets, Optional<PaimonSourceAuthority> paimon,
            GeneratedInputs inputs, org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        return new TrainingDatasetStatementService(catalog,lifecycle,exports,access,compiler,splitPlanner,storage,catalogs,secrets,paimon,
                Clock.systemUTC(),Optional.of(DurableTabularExportPlanner.GeneratedExportAdmission.dataset(inputs,workers)),
                modelBindings(workers, modelIdentities, retrievals));
    }

    /** Dataset export without generated inputs still keeps its exact model identity owner. */
    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,
            TrainingDatasetLifecycleStore lifecycle, ExportOwner exports, AccessControl access,
            FeatureSourceCompiler compiler, SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets, Optional<PaimonSourceAuthority> paimon,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        return catalogExports(catalog, lifecycle, exports, access, compiler, splitPlanner, storage, catalogs,
                secrets, paimon, workers, modelIdentities, null);
    }

    /** Dataset export without generated inputs but with exact published retrieval generations. */
    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,
            TrainingDatasetLifecycleStore lifecycle, ExportOwner exports, AccessControl access,
            FeatureSourceCompiler compiler, SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets, Optional<PaimonSourceAuthority> paimon,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        return new TrainingDatasetStatementService(catalog, lifecycle, exports, access, compiler,
                splitPlanner, storage, catalogs, secrets, paimon, Clock.systemUTC(), Optional.empty(),
                modelBindings(workers, modelIdentities, retrievals));
    }

    static Optional<FeatureExportBindingResolver> modelBindings(
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        return modelBindings(workers, modelIdentities, null);
    }

    static Optional<FeatureExportBindingResolver> modelBindings(
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        if (modelIdentities == null) {
            return Optional.empty();
        }
        return Optional.of(new FeatureExportBindingResolver(Objects.requireNonNull(workers), modelIdentities,
                retrievals));
    }

    public static TrainingDatasetStatementService catalogExports(FeatureCatalogStore catalog,
            TrainingDatasetLifecycleStore lifecycle, ExportOwner exports, AccessControl access,
            FeatureSourceCompiler compiler, SnapshotGenerationSplitPlanner splitPlanner,
            ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets, Optional<PaimonSourceAuthority> paimon) {
        return new TrainingDatasetStatementService(catalog, lifecycle, exports, access, compiler,
                splitPlanner, storage, catalogs, secrets, paimon, Clock.systemUTC(), Optional.empty(),
                Optional.empty());
    }

    private TrainingDatasetStatementService(FeatureCatalogStore catalog, TrainingDatasetLifecycleStore lifecycle,
            ExportOwner exports, AccessControl access, FeatureSourceCompiler compiler,
            SnapshotGenerationSplitPlanner splitPlanner, ExportStorage storage, CatalogRegistry catalogs,
            org.pangrova.security.api.secret.SecretResolver secrets,
            java.util.Optional<PaimonSourceAuthority> paimonSourceAuthority, Clock clock,
            Optional<DurableTabularExportPlanner.GeneratedExportAdmission> generatedExports,
            Optional<FeatureExportBindingResolver> modelBindings) {
        Objects.requireNonNull(catalogs);
        this.modelBindings = Objects.requireNonNull(modelBindings);
        this.catalog = Objects.requireNonNull(catalog);
        this.lifecycle = Objects.requireNonNull(lifecycle);
        this.exports = Objects.requireNonNull(exports);
        this.access = Objects.requireNonNull(access);
        this.compiler = Objects.requireNonNull(compiler);
        servingPolicy = storage.servingPolicy();
        publicOssBlobRest = storage.publicOssBlobRest();
        publicOssTensor = storage.publicOssTensor();
        externalMediaProofs = storage.externalMediaProofs();
        nativeGeneratedValues = storage.generatedValues().map(metadata -> {
            if (!(exports.jobs() instanceof GenerationJobStore owner)) {
                throw invalid("Generated exports require their own retained source authority");
            }
            return new DatasetNativeGeneratedValueAuthority(owner, metadata, splitPlanner);
        });
        planner = new DurableTabularExportPlanner(splitPlanner, storage.artifactUri(), catalogs, storage.profiles(),
                storage.sourceReadBytesPerComputeTask(), generatedExports);
        validator = new TrainingDatasetDefinitionValidator(generatedExports.isPresent());
        retention = new TrainingDatasetSourceRetention(catalogs, paimonSourceAuthority,
                lifecycle instanceof OrdinaryLanceHolds owner ? Optional.of(owner) : Optional.empty());
        qualification = DatasetRetainedSourceAuthority.qualificationPlanner(catalogs, retention);
        storageAuthority = version -> TrainingDatasetStorageAuthority.requireCurrentTarget(catalogs, version,
                lifecycle.sourceHolds(version.definition().key()).size(), independentTarget(version));
        physicalManifestPlanner = (read, lifecycleClock, expectedPlan) -> DatasetPhysicalSplitPlan.prepareStored(
                read, catalogs, retention, lifecycle, lifecycleClock, expectedPlan);
        partitionManifestPlanner = (read, lifecycleClock, expectedPlan) -> DatasetNativePartitionPlan.prepare(
                read, catalogs, retention, lifecycle, lifecycleClock, expectedPlan);
        vectorManifestPlanner = (read, lifecycleClock, expectedPlan) -> DatasetVectorPhysicalManifest.prepare(
                read, catalogs, retention, lifecycle, lifecycleClock, expectedPlan);
        vectorManifestDescription = (version, logical, members) -> members.size() == 1
                ? describeSingletonManifest(version, logical, members.get(0), catalogs, lifecycle, clock)
                : DatasetVectorPhysicalManifest.describe(version, logical, members, catalogs, lifecycle, clock);
        this.clock = Objects.requireNonNull(clock);
        retentionMaintenance = new TrainingDatasetRetentionMaintenance(lifecycle, exports.jobs(), this::releaseSources,
                this::manifest,
                new TrainingDatasetArtifactReclaimer(catalogs, secrets, lifecycle, clock, catalog)::reclaim,
                clock);
    }

    /**
     * Exact owner-verified model and retrieval bindings under the original publication session.
     * Without an assembled model identity owner every model/retrieval export stage stays closed.
     */
    private FeatureExportBindingAdmission admission(QuerySession session, String stagePrefix) {
        if (modelBindings.isEmpty() || session == null || session.userIdentity() == null) {
            return FeatureExportBindingAdmission.NONE;
        }
        var resolver = modelBindings.orElseThrow();
        var scope = new FeatureExportBindingResolver.Scope(session.tenantId(), session.userIdentity(),
                clock.instant().plus(MODEL_BINDING_BUDGET));
        return new FeatureExportBindingAdmission() {
            @Override public FeatureExportBindings resolve(AuthorizedRelation relation) {
                return resolve(relation, List.of());
            }

            @Override public FeatureExportBindings resolve(AuthorizedRelation relation,
                    List<org.pangrova.execution.stage.intent.RetrievalGenerationIntent> frozenRetrievals) {
                return resolver.resolve(relation.stageGraph(), scope, stagePrefix, frozenRetrievals);
            }
        };
    }

    /** Read dispatch borrows precisely the release policy already owned by this Dataset service. */
    DatasetPhysicalServingPolicy servingPolicy() {
        return servingPolicy;
    }

    /** Metadata-only qualification evidence from the same authority that admitted the statement. */
    public List<SourceHoldStatus> retainedSourceReceipts(Key key) {
        return lifecycle.sourceHolds(key);
    }

    /** The immutable read receipt does not authorize a new read or close. */
    public Optional<TrainingDatasetLifecycleStore.ReadLease> retainedReadReceipt(String tenant, String readId) {
        return lifecycle.findRead(tenant, readId);
    }

    // The original authority provides exact operations rather than exporting its writable store.
    Optional<TrainingDatasetLifecycleStore.ReadLease> readLeaseByExecution(String executionId) {
        return lifecycle.findReadByExecution(executionId);
    }

    TrainingDatasetLifecycleStore.ReadLease checkSnapshotRead(
            TrainingDatasetLifecycleStore.ReadRequest request, Instant now) {
        return lifecycle.requireCurrentSnapshotRead(request, now);
    }

    TrainingDatasetLifecycleStore.ReadLease prepareReadLease(
            TrainingDatasetLifecycleStore.ReadRequest request, Intent intent, Instant now) {
        return lifecycle.prepareRead(request, intent, now);
    }

    /** The same original lease admission, with the current authenticated original data ancestry. */
    TrainingDatasetLifecycleStore.ReadLease prepareDerivedReadLease(
            TrainingDatasetLifecycleStore.ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity subject, DatasetDerivedMediaAuthority expected,
            Instant now) {
        return lifecycle.prepareDerivedSnapshotRead(request, intent, subject, expected, now);
    }

    Optional<DatasetDerivedMediaAuthority> currentDerivedReadAuthority(SnapshotRead read, QuerySession session,
            Runnable requireOwner) {
        if (read.derivedAuthority().isPresent()) {
            var expected = read.derivedAuthority().orElseThrow();
            requireOwner.run();
            mediaPublication().requireCurrentPublishedDerivedMediaAuthority(read.version().definition().key(),
                    session.userIdentity(), expected, clock.instant());
            requireOwner.run();
            return Optional.of(expected);
        }
        if (read.logical() == null) return Optional.empty();
        var document = CanonicalJsonMapper.readValueUnchecked(
                read.logical().definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        if (!document.has("external_media_derivation")) return Optional.empty();
        var definition = validator.validatePublic(read.logical().definitionJson(), false);
        var recipe = TrainingDatasetDefinitionValidator.externalMediaDerivation(definition);
        if (recipe.isEmpty()) return Optional.empty();
        var original = requireOwner(
                recipe.orElseThrow().requireOriginalInput(read.version().definition().key()), session);
        var originalDocument = CanonicalJsonMapper.readValueUnchecked(
                original.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        if (!DatasetMediaPageDeclaration.isPaged(originalDocument.get("external_media"))) return Optional.empty();
        if (originalDocument.has("external_media_derivation")) {
            throw invalid("A recursive paged original requires its complete current Stage ancestry qualification");
        }
        // The original inline path retains one bounded source page per retry.
        // A qualified paged output above reuses the exact early-read witness instead.
        var witness = advanceDerivedMediaInput(read.version().definition().key(), read.intent(), session,
                definition.retentionUntil(), recipe.orElseThrow(), requireOwner).orElseThrow();
        if (!witness.complete()) {
            throw invalid("Original derived read Stage authority recheck is incomplete; retry the same read");
        }
        requireOwner.run();
        return Optional.of(witness);
    }

    TrainingDatasetLifecycleStore.ReadLease prepareQualificationReadLease(
            TrainingDatasetLifecycleStore.ReadRequest request, Intent intent, Instant now) {
        return lifecycle.prepareMaterializedQualificationRead(request, intent, now);
    }

    boolean activateReadLease(TrainingDatasetLifecycleStore.ReadRequest request, Instant now) {
        return lifecycle.activateRead(request, now);
    }

    Optional<TrainingDatasetLifecycleStore.ReadLease> closeReadLease(
            String tenant, String executionId, String principal, Instant now) {
        return lifecycle.requestClose(tenant, executionId, principal, now);
    }

    boolean acknowledgeReadDrain(TrainingDatasetLifecycleStore.ReadRequest request,
            org.pangrova.protocol.v2.TaskReport report, Instant now) {
        // Metrics, error details and output data are not part of the physical retirement authority.
        var proof = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(report.getAttempt())
                .setExecutionDrainState(report.getExecutionDrainState()).build();
        return lifecycle.recordDrained(request, proof.toByteArray(), now);
    }

    DatasetRealtimeHistoryManifest.Stored reopenHistoryManifest(
            RetainedHistoryRead history, Clock operationClock, String expectedPlanSha256) {
        return DatasetRealtimeHistoryManifest.reopen(history, lifecycle, operationClock, expectedPlanSha256);
    }

    void checkPreparingHistory(TrainingDatasetLifecycleStore.ReadRequest lease, Clock operationClock) {
        DatasetRealtimeHistoryManifest.requirePreparing(lifecycle, lease, operationClock);
    }

    DatasetRealtimeHistoryManifest.Stored prepareHistoryManifest(RetainedHistoryRead history,
            TrainingDatasetLifecycleStore.ReadRequest lease, RealtimeEventHistoryAuthority.ReadPlanner historyPlanner,
            RealtimeEventHistoryAuthority.HistoryReadGrant grant,
            RealtimeEventHistoryAuthority.HistoryReadTarget target,
            Clock operationClock) {
        return DatasetRealtimeHistoryManifest.prepare(
                history, lifecycle, lease, historyPlanner, grant, target, operationClock);
    }

    <T> void reconcileReadLeases(TrainingDatasetReadReconciler reconciler,
            java.util.concurrent.ConcurrentNavigableMap<String, T> localReads,
            java.util.function.Function<T, TrainingDatasetLifecycleStore.ReadRequest> requestOf,
            java.util.function.Predicate<String> queryRetired, Consumer<String> cancelRead,
            Consumer<TrainingDatasetLifecycleStore.ReadLease> closeRead, Clock operationClock) {
        reconciler.poll(localReads, requestOf, lifecycle, queryRetired, cancelRead, closeRead, operationClock);
    }

    /** Public creation admits only a qualified source/strategy. */
    public Version create(CreateTrainingDatasetStatement statement, QuerySession session) {
        if (!retention.privatePaimonCreator(session)) return create(statement, session, DatasetCreationMode.PUBLIC);
        // The explicitly pre-enrolled operation creates and qualifies one private hold under the same actual
        // foreground admission. This neither publishes it nor issues a data-read lease.
        var candidate=createQualificationCandidate(statement,session);
        var key=candidate.definition().key();
        if (!candidate.definition().privateSingletonQualification() || !retention.privatePaimonCreator(session)) throw denied();
        var receipt=qualifyPublication(key,session);
        var held=requireVersion(key);
        if (receipt.memberCount()!=1 || held.state()!=TrainingDatasetState.PUBLISHING
                || held.pinState()!=TrainingDatasetPinState.PINNED || held.readManifestSha256().isPresent()) throw denied();
        return held;
    }

    /** Uses the same authenticated create path without opening multi-source publication or read admission. */
    @org.pangrova.common.api.annotation.Internal
    public Version createQualificationCandidate(CreateTrainingDatasetStatement statement, QuerySession session) {
        return createCandidate(statement, session, DatasetCreationMode.QUALIFICATION);
    }

    /** Enrolls an internal multi-input materialization with the ordinary serving connector capability SPI. */
    @org.pangrova.common.api.annotation.Internal
    public Version createMaterializedQualificationCandidate(CreateTrainingDatasetStatement statement,
            QuerySession session) {
        return createCandidate(statement, session, DatasetCreationMode.MATERIALIZED_QUALIFICATION);
    }

    /** Controlled process-only typed singleton candidate, never a public release admission. */
    @org.pangrova.common.api.annotation.Internal
    public Version createTypedMaterializedQualificationCandidate(CreateTrainingDatasetStatement statement,
            QuerySession session) {
        return createCandidate(statement, session, DatasetCreationMode.TYPED_MATERIALIZED_QUALIFICATION);
    }

    /** Establishes the immutable internal definition. Creating one does not issue a hold or confer read authority. */
    @org.pangrova.common.api.annotation.Internal
    public Version createDeclaredPartitionCandidate(CreateTrainingDatasetStatement statement, QuerySession session) {
        var owner = session.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            var key = key(statement.datasetName(), statement.version(), session);
            var id = key.id();
            access.checkCanCreateTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
            var requested = validator.validate(statement.definitionJson());
            if (requested.sources().size() != 1 || requested.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                    || !requested.retentionUntil().isAfter(clock.instant())) {
                throw invalid("Declared partition requires one fixed source and future retention");
            }
            var selectedSession = sourceSession(session, requested);
            var pinOwner = SnapshotPinOwner.forTrainingDataset(keyDigest(key)).id();
            var context = retention.capturePartitionContext(selectedSession, requested.primary(), pinOwner);
            var definition = validator.enrollDeclaredPartition(requested, context.fingerprint());
            var compiled = compileDeclaredPartition(definition, selectedSession, context);
            var relation = compiled.relation();
            var output = validator.verifyCompiled(definition, relation,
                    admission(selectedSession, "training-dataset-compile")
                            .resolve(relation, compiled.frozenRetrievals()));
            var candidate = new TrainingDatasetVersion(id, key.version(), principal(session),
                    definition.sourceSnapshots(), Map.of(), null, relation.planBytes(),
                    Sha256Digests.sha256Hex(relation.planBytes()), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                    definition.schemaJson(), definition.lineageJson(), definition.canonicalJson(),
                    definition.sha256(), clock.instant());
            var hold = context.member();
            var durable = new Definition(key, hold.source(), relation.outputNames(), output.base64(), output.sha256(),
                    definition.retentionUntil(), pinOwner, definition.strategy(), hold.catalogSha256(), false, false);
            if (owner.isClosed()) throw invalid("Declared partition enrollment lost its original query");
            context.source().deployment().verifyCurrent();
            return lifecycle.createWithSources(candidate, durable, List.of(hold), statement.ifNotExists(),
                    clock.instant());
        }
    }

    private FeatureSourceCompiler.CompiledSource compileDeclaredPartition(
            TrainingDatasetDefinitionValidator.Definition definition,
            QuerySession session, TrainingDatasetSourceRetention.DeclaredPartitionContext context) {
        var compiled = compiler.compileForExport(definition.query(), session,
                Map.of(definition.primary().name(), context.declaration().selection()), Map.of());
        var relation = compiled.relation();
        var member = context.member();
        DatasetSelectedSourceEvidence.requireSelection(member, exactScan(relation, definition.primary()),
                relation.requireSourceSchema(member.source().id()));
        context.source().deployment().verifyCurrent();
        return compiled;
    }

    /** Only the original read owner can resolve the actual journal receipt into an immutable history definition. */
    Version createRealtimeHistoryCandidate(CreateTrainingDatasetStatement statement, QuerySession session,
            String executionId, TrainingDatasetReadService.HistoryReceipts receipts) {
        var owner = session.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            var key = key(statement.datasetName(), statement.version(), session);
            var id = key.id();
            access.checkCanCreateTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
            var requested = validator.validate(statement.definitionJson());
            if (requested.sources().size() != 1 || requested.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                    || !requested.retentionUntil().isAfter(clock.instant())) {
                throw invalid("Retained history requires one fixed source and future retention");
            }
            var selectedSession = historySourceSession(session, requested);
            var pinOwner = SnapshotPinOwner.forTrainingDataset(keyDigest(key)).id();
            var context = retention.captureHistoryContext(selectedSession, requested.primary(), pinOwner,
                    historyDataset(key, Optional.empty()));
            // A caller-supplied execution ID must not probe the global journal before source authorization.
            // Compile the exact protected projection first. Enrollment adds only the private receipt selector.
            var compiled = compileHistory(requested, selectedSession, context);
            var relation = compiled.relation();
            var output = validator.verifyCompiled(requested, relation,
                    admission(selectedSession, "training-dataset-compile")
                            .resolve(relation, compiled.frozenRetrievals()));
            var receipt = enrollmentReceipt(session, requested.primary(), executionId, receipts);
            var original = requireOriginalHistoryReceipt(session, requested.primary(), receipt);
            var sourceName = requested.primary().name();
            var selected = new RealtimeEventHistoryAuthority.Selection(
                    new org.pangrova.connector.api.metadata.SourceTableKey(session.tenantId(),
                            new org.pangrova.connector.api.metadata.table.SchemaTableName(
                                    sourceName.schema(), sourceName.table())),
                    context.base().publication(), SnapshotPinOwner.fromId(pinOwner),
                    receipt.checkpoint().commitFingerprint(),
                    original.streamId(), original.sourceEpoch(), original.physicalSource().orElseThrow());
            var selector = TrainingDatasetSourceRetention.historySelector(selected);
            context.restore(selector);
            var definition = validator.enrollRealtimeHistory(statement.definitionJson(), selector).definition();
            var candidate = new TrainingDatasetVersion(id, key.version(), principal(session),
                    definition.sourceSnapshots(), Map.of(), null, relation.planBytes(),
                    Sha256Digests.sha256Hex(relation.planBytes()), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                    definition.schemaJson(), definition.lineageJson(), definition.canonicalJson(),
                    definition.sha256(), clock.instant());
            var hold = context.hold();
            var durable = new Definition(key, hold.source(), relation.outputNames(), output.base64(), output.sha256(),
                    definition.retentionUntil(), pinOwner, definition.strategy(), hold.catalogSha256(), false, false);
            if (owner.isClosed()) throw invalid("Retained history enrollment lost its original query");
            context.context().deployment().verifyCurrent();
            return lifecycle.createWithSources(candidate, durable, List.of(hold), statement.ifNotExists(),
                    clock.instant());
        }
    }

    static TrainingDatasetReadService.HistoryReceipt enrollmentReceipt(QuerySession caller,
            TrainingDatasetDefinitionValidator.SourceSelector source, String executionId,
            TrainingDatasetReadService.HistoryReceipts receipts) {
        return receipts.original(caller, source.name(), executionId)
                .filter(receipt -> executionId.equals(receipt.checkpoint().queryId())
                        && receipt.baseSnapshotId() == source.snapshotId()
                        && matchesHistorySource(caller, source.name(), receipt))
                .orElseThrow(() -> invalid("Original committed event receipt is unavailable"));
    }

    static org.pangrova.connector.api.commit.CdcSourceCommitIdentity requireOriginalHistoryReceipt(
            QuerySession session, TrainingDatasetDefinitionValidator.SourceSelector source,
            TrainingDatasetReadService.HistoryReceipt receipt) {
        if (receipt.baseSnapshotId() != source.snapshotId() || !matchesHistorySource(session, source.name(), receipt)) {
            throw invalid("Original committed event receipt differs from the retained Dataset source");
        }
        var sourceIdentity = receipt.checkpoint().cdcSource();
        if (sourceIdentity.eventTimeEvidence().orElseThrow().ranges().stream()
                .noneMatch(range -> range.decodedEnvelopes() > 0)) {
            throw invalid("A control-only checkpoint cannot be pinned as an event batch");
        }
        return sourceIdentity;
    }

    static boolean matchesHistorySource(QuerySession session,
            org.pangrova.connector.api.metadata.table.QualifiedTableName name,
            TrainingDatasetReadService.HistoryReceipt receipt) {
        var checkpoint = receipt.checkpoint();
        return checkpoint.state() == org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED
                && receipt.tenantId().equals(session.tenantId()) && receipt.table().equals(name)
                && receipt.baseSnapshotId() > 0 && checkpoint.cdcSource().physicalSource().isPresent()
                && checkpoint.cdcSource().eventTimeEvidence().isPresent();
    }

    void authorizeHistorySource(QuerySession caller,
            org.pangrova.connector.api.metadata.table.QualifiedTableName name) {
        access.checkRetainedEventHistory(caller.userIdentity(), caller.tenantId(),
                name.catalog(), name.schema(), name.table(), false);
    }

    private FeatureSourceCompiler.CompiledSource compileHistory(
            TrainingDatasetDefinitionValidator.Definition definition,
            QuerySession session, TrainingDatasetSourceRetention.HistoryContext context) {
        var compiled = compiler.compileHistory(definition.query(), session, definition.primary().name(), context.base());
        var relation = compiled.relation();
        DatasetSelectedSourceEvidence.requireSelection(context.hold(), exactScan(relation, definition.primary()),
                relation.requireSourceSchema(context.hold().source().id()));
        context.context().deployment().verifyCurrent();
        return compiled;
    }

    private Version createCandidate(CreateTrainingDatasetStatement statement, QuerySession session,
            DatasetCreationMode mode) {
        var owner = session.queryAuthority().orElseThrow(() ->
                new IllegalStateException("Private Dataset enrollment requires its live query owner"));
        try (var operation = owner.enterOperation()) {
            return create(statement, session, mode);
        }
    }

    private Version create(CreateTrainingDatasetStatement statement, QuerySession session, DatasetCreationMode mode) {
        Key key = key(statement.datasetName(), statement.version(), session);
        var id = key.id();
        access.checkCanCreateTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
        var definition = switch (mode) {
            case MATERIALIZED_QUALIFICATION -> validator.validateMaterializedQualification(statement.definitionJson());
            case TYPED_MATERIALIZED_QUALIFICATION -> validator.enrollTypedMaterializedQualification(
                    statement.definitionJson(), servingPolicy.observedTypedInventory().orElseThrow(() ->
                            invalid("Private typed qualification requires its observed process inventory")));
            case PUBLIC -> validator.validatePublic(statement.definitionJson(),
                    servingPolicy.publicMaterializedEnabled(), servingPolicy.typedMaterializedEnabled(),
                    servingPolicy.typedIcebergOssSourceEnabled(), servingPolicy.typedShuffleEnabled());
            case QUALIFICATION -> validator.validate(statement.definitionJson());
        };
        if (mode == DatasetCreationMode.PUBLIC) {
            validator.requireProducerSourceConsistency(definition);
        }
        var externalMedia = TrainingDatasetDefinitionValidator.externalMedia(definition);
        boolean pagedMedia = TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).isPresent();
        if ((externalMedia.isPresent() || pagedMedia)
                && (mode != DatasetCreationMode.PUBLIC || externalMediaProofs.isEmpty())) {
            throw invalid("External Dataset media is unavailable without its authorized proof role");
        }
        if (externalMedia.isPresent()) {
            validator.requireNewDerivedOutput(definition);
            DatasetExternalMediaQualityPolicy.requireCanonicalSimilarityEvidence(definition);
            DatasetExternalMediaQualityPolicy.requireValidatorProducer(
                    definition, key.id().tenantId(), principal(session));
        }
        if (externalMedia.isPresent() || pagedMedia || typedMaterialized(definition.schemaJson(), definition.strategy())
                || (mode == DatasetCreationMode.PUBLIC && definition.sources().size() > 1
                && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED)) {
            return withPublicMaterializedOwner(session, checkOwner ->
                    enrollDefinition(statement, session, mode, key, definition, checkOwner));
        }
        return enrollDefinition(statement, session, mode, key, definition, () -> {});
    }

    private Version enrollDefinition(CreateTrainingDatasetStatement statement, QuerySession session,
            DatasetCreationMode mode, Key key, TrainingDatasetDefinitionValidator.Definition definition,
            Runnable checkOwner) {
        var id = key.id();
        checkOwner.run();
        if (TrainingDatasetDefinitionValidator.externalMediaDerivation(definition)
                .filter(DatasetExternalMediaDerivation::pagedOutput).isPresent()) {
            if (mode != DatasetCreationMode.PUBLIC) throw invalid("Paged derived Dataset requires its public owner");
            requireOrdinaryPagedDerivation(key, session, definition);
        }
        if (mode.metadataQualification() && definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw invalid("Dataset qualification requires a snapshot definition");
        }
        if (!definition.retentionUntil().isAfter(clock.instant())) {
            throw invalid("Training Dataset retention must be in the future");
        }
        QuerySession sourceSession = sourceSession(session, definition);
        String versionOwner = SnapshotPinOwner.forTrainingDataset(keyDigest(key)).id();
        boolean privatePaimon = retention.privatePaimonCreator(session);
        if(privatePaimon && (!mode.metadataQualification() || definition.sources().size()!=1)) {
            throw invalid("Private Paimon enrollment is a single metadata source only");
        }
        var contexts = definition.sources().stream()
                .map(selector -> {
                    checkOwner.run();
                    if(privatePaimon) return retention.capturePrivatePaimon(sourceSession,selector,versionOwner);
                    return retention.captureSourceContext(sourceSession, selector, mode.metadataQualification(),
                            definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                                    && definition.sources().size() > 1);
                }).toList();
        boolean privateSingleton = mode.metadataQualification() && contexts.size() == 1;
        if (privateSingleton) requirePrivateSingleton(contexts);
        checkOwner.run();
        var originalOss = mode == DatasetCreationMode.PUBLIC && contexts.size() == 1
                && definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                ? declarePublicOssEnrollment(definition, contexts.get(0), versionOwner)
                : Optional.<TrainingDatasetSourceRetention.DeclaredPartitionContext>empty();
        var compiledSource = originalOss.map(original ->
                        compileDeclaredPartition(definition, sourceSession, original))
                .orElseGet(() -> compileSelected(definition.query(), sourceSession, contexts, mode));
        var compiled = compiledSource.relation();
        if (originalOss.isPresent() && (TrainingDatasetDefinitionValidator.externalMedia(definition).isPresent()
                || TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).isPresent())) {
            throw invalid("The retained Blob publication is separate from the external Stage proof cohort");
        }
        originalOss.ifPresent(original -> requirePublicOssProjection(definition, compiled, original));
        checkOwner.run();
        var output = validator.verifyCompiled(definition, compiled,
                admission(sourceSession, "training-dataset-compile")
                        .resolve(compiled, compiledSource.frozenRetrievals()));
        boolean physicalTypedOss = mode == DatasetCreationMode.PUBLIC && contexts.size() == 1
                && servingPolicy.typedIcebergOssSourceEnabled()
                && ConnectorFormat.ICEBERG.connectorId().equals(contexts.get(0).deployment().descriptor().provider())
                && contexts.get(0).deployment().descriptor().properties().getOrDefault("warehouse", "")
                        .startsWith("oss://");
        if (typedMaterialized(definition.schemaJson(), definition.strategy())) {
            requireTypedCompilation(compiled, contexts.size(), physicalTypedOss,
                    mode == DatasetCreationMode.PUBLIC && servingPolicy.typedShuffleEnabled());
        }
        requireMultiMediaPermissions(definition, compiled);
        if (!TrainingDatasetDefinitionValidator.externalMediaAssociation(definition).isEmpty()) {
            checkOwner.run();
            requireExternalMediaRole().requireCurrentStages(session.userIdentity(), id.tenantId(),
                    TrainingDatasetDefinitionValidator.externalMedia(definition).orElseThrow().members());
            checkOwner.run();
        }
        requireNativeGeneratedReceipt(key, session, definition, compiled, contexts, checkOwner);
        var members = originalOss.map(original -> List.of(original.member()))
                .orElseGet(() -> enrollMembers(definition.strategy(), compiled, contexts, versionOwner, checkOwner));
        if (mode == DatasetCreationMode.PUBLIC && members.size() > 1
                && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
            requirePublicMaterializedSources(members.stream().map(DatasetSourceHold::source).toList());
            planner.validatePublicMaterializedCompilation(compiled);
            planner.validatePublicMaterializedDestination(id.catalogName(), id.tenantId());
        }
        var primary = members.get(0);
        var persistedDefinition = definition;
        if (typedMaterialized(definition.schemaJson(), definition.strategy())) {
            var cohort = members.stream().map(DatasetSourceHold::source).toList();
            boolean independent = mode == DatasetCreationMode.PUBLIC && cohort.size() == 1
                    && !TrainingDatasetSourceRetention.name(primary.source()).catalog().equals(id.catalogName());
            if (physicalTypedOss && independent && !planner.independentOssDestination()
                    && servingPolicy.typedIcebergOssInventory(cohort.stream().map(SourceVersion::from).toList())
                            .isPresent()) {
                persistedDefinition = validator.enrollIndependentTypedTarget(definition,
                        planner.exactTypedTarget(id.catalogName(), id.tenantId(), false), false, true);
            } else if (independent
                    && (planner.independentOssDestination()
                            ? servingPolicy.typedIndependentOssInventory(cohort.stream().map(SourceVersion::from)
                                    .toList()).isPresent()
                            : servingPolicy.typedIndependentS3Inventory(cohort.stream().map(SourceVersion::from)
                                    .toList()).isPresent())) {
                boolean oss = planner.independentOssDestination();
                persistedDefinition = validator.enrollIndependentTypedTarget(definition,
                        planner.exactTypedTarget(id.catalogName(), id.tenantId(), oss), oss);
            }
            requireTypedDefinitionInventory(persistedDefinition.canonicalJson(), cohort, key);
        }
        if (TrainingDatasetDefinitionValidator.externalMediaDerivation(definition)
                .filter(DatasetExternalMediaDerivation::pagedOutput).isPresent()
                && !ConnectorFormat.ICEBERG.formatName().equals(primary.source().format())) {
            throw invalid("Ordinary paged derived publication requires its independent Iceberg output");
        }
        var candidate = new TrainingDatasetVersion(id, key.version(), principal(session),
                definition.sourceSnapshots(), Map.of(), null, compiled.planBytes(),
                Sha256Digests.sha256Hex(compiled.planBytes()), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                persistedDefinition.schemaJson(), persistedDefinition.lineageJson(),
                persistedDefinition.canonicalJson(),
                persistedDefinition.sha256(), clock.instant());
        contexts.forEach(retention::verifySourceContext);
        var durable = new Definition(key, primary.source(), compiled.outputNames(), output.base64(), output.sha256(),
                definition.retentionUntil(), versionOwner, definition.strategy(), primary.catalogSha256(),
                privateSingleton, mode == DatasetCreationMode.PUBLIC && members.size() > 1);
        if ((mode.requiresLiveOwner() || originalOss.isPresent())
                && session.queryAuthority().orElseThrow().isClosed()) {
            throw invalid("Dataset enrollment lost its original query owner");
        }
        checkOwner.run();
        if(privatePaimon) retention.attestPrivatePaimon(session,candidate,durable,members);
        return lifecycle.createWithSources(candidate, durable, members, statement.ifNotExists(),
                clock.instant());
    }

    private Optional<TrainingDatasetSourceRetention.DeclaredPartitionContext> declarePublicOssEnrollment(
            TrainingDatasetDefinitionValidator.Definition definition, SourceContext context, String owner) {
        if (!TrainingDatasetSourceRetention.lanceOssContext(context)) return Optional.empty();
        if (tensorDefinition(definition.canonicalJson())) {
            return retention.declarePublicOssTensorEnrollment(context, owner, requirePublicOssTensor());
        }
        return retention.declarePublicOssBlobEnrollment(context, owner,
                publicOssBlobRest.orElseThrow(() -> invalid("Public OSS Blob requires its own release")));
    }

    org.pangrova.protocol.catalog.LanceOssTensorReadQualification requirePublicOssTensor() {
        return publicOssTensor.orElseThrow(() -> invalid("Public OSS tensor requires its own independent release"));
    }

    static boolean tensorDefinition(String canonical) {
        var node = CanonicalJsonMapper.readValueUnchecked(canonical, com.fasterxml.jackson.databind.JsonNode.class);
        return !TrainingDatasetTensorLayout.read(node).isEmpty()
                || !TrainingDatasetVariableTensorLayout.read(node).isEmpty();
    }

    static boolean ossTensorSnapshot(SnapshotRead read) {
        return read.logical() != null && ossTensorSnapshot(read.version().definition(), read.logical());
    }

    /** The existing public OSS tensor strategy, evaluated before sealing a physical manifest. */
    public static boolean ossTensorSnapshot(
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition definition,
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        return definition.source().location().startsWith("oss://")
                && ConnectorFormat.LANCE.formatName().equals(definition.source().format())
                && tensorDefinition(logical.definitionJson());
    }

    private static void requirePublicOssProjection(TrainingDatasetDefinitionValidator.Definition definition,
            AuthorizedRelation compiled, TrainingDatasetSourceRetention.DeclaredPartitionContext original) {
        if (tensorDefinition(definition.canonicalJson())) {
            if (!compiled.splitIndependent() || compiled.sources().size() != 1
                    || compiled.stageGraph().stages().size() != 1 || !compiled.stageGraph().transfers().isEmpty()
                    || TrainingDatasetDefinitionValidator.externalMedia(definition).isPresent()) {
                throw invalid("OSS tensor snapshot requires its one original independent source scan");
            }
            return; // verifyCompiled independently validates every fixed and variable tensor output.
        }
        requirePublicOssBlobProjection(definition, compiled, original);
    }

    private static void requirePublicOssBlobProjection(TrainingDatasetDefinitionValidator.Definition definition,
            AuthorizedRelation compiled, TrainingDatasetSourceRetention.DeclaredPartitionContext original) {
        var handle = original.declaration().selection().handle();
        String column = compiled.outputNames().stream().filter(name -> handle.supportsBlobWindow(name, 0))
                .findFirst().orElseThrow(() -> invalid("Public OSS enrollment requires a managed Blob projection"));
        DatasetBlobSourceAdmission.requireRawProjection(compiled, definition.primary().name(), column);
    }

    private static Version withPublicMaterializedOwner(QuerySession session,
            java.util.function.Function<Runnable, Version> action) {
        var owner = session.queryAuthority().orElseThrow(() ->
                new IllegalStateException("Public retained materialization requires its live query owner"));
        try (var operation = owner.enterOperation()) {
            Runnable checkOwner = () -> {
                if (owner.isClosed()) throw invalid("Public retained materialization lost its query owner");
            };
            checkOwner.run();
            return action.apply(checkOwner);
        }
    }

    private static void requirePrivateSingleton(List<SourceContext> contexts) {
        if (contexts.size() != 1 || contexts.get(0).paimon().isEmpty()
                || contexts.get(0).deployment().descriptor().deploymentUse()
                        != CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            throw invalid("Private singleton qualification requires its verified private Paimon deployment");
        }
    }

    private FeatureSourceCompiler.CompiledSource compileSelected(String query, QuerySession session,
            List<SourceContext> contexts, DatasetCreationMode mode) {
        return mode.metadataQualification()
                || contexts.stream().anyMatch(context -> context.held().isPresent()
                        || (context.materializedVector() && context.paimon().isPresent()))
                ? compiler.compileForExport(query, session, retention.selectContexts(contexts),
                        retention.metadataOnlyDeployments(contexts))
                : compiler.compileForExport(query, session, Map.of(), Map.of());
    }

    /** Every member is observed and schema-verified before the one durable enrollment transaction. */
    private List<DatasetSourceHold> enrollMembers(TrainingDatasetReadStrategy strategy, AuthorizedRelation compiled,
            List<SourceContext> contexts, String versionOwner, Runnable checkOwner) {
        var members = new ArrayList<DatasetSourceHold>();
        for (var context : contexts) {
            checkOwner.run();
            var selector = context.selector();
            var scan = exactScan(compiled, selector);
            var selection = scan.readBinding().orElseThrow();
            String deployment = context.deployment().fingerprint();
            Source source = retention.observe(context, strategy, selection);
            checkOwner.run();
            String owner = members.isEmpty() ? versionOwner : SnapshotPinOwner.forTrainingDataset(
                    DatasetSourceHold.ownerDigest(versionOwner, source.id())).id();
            Optional<DatasetSourceHold.GeneratedIceberg> generated = Optional.empty();
            if (ConnectorFormat.ICEBERG.formatName().equals(source.format()) && selection.declaration().metadata().properties()
                    .containsKey(org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.PAYLOAD_PROPERTY)) {
                var current = context.deployment().descriptor();
                var definitions = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(
                        selection.declaration().requireExactDeclaration().properties());
                if (!ConnectorFormat.ICEBERG.connectorId().equals(current.provider()) || definitions.getDefinitionsCount() == 0) {
                    throw invalid("Generated Dataset source changed during CREATE");
                }
                // This capture cannot reinterpret an external catalog or install ASYNC service for a SYNC declaration.
                var props = current.properties();
                var type = props.getOrDefault("type", props.getOrDefault("catalog-type", "")).trim();
                var consumed = FeatureExportStageGraph.consumedGeneratedColumns(compiled.stageGraph()).getOrDefault(
                        List.of(selector.name().catalog(), selector.name().schema(), selector.name().table()), Set.of());
                if (!consumed.isEmpty() && "meta".equalsIgnoreCase(type) && !props.containsKey("catalog-impl")
                        && (!props.containsKey("catalog-type") || "meta".equalsIgnoreCase(props.get("catalog-type").trim()))
                        && definitions.getDefinitionsList().stream().allMatch(column -> column.getExecutionMode()
                                == org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC)) {
                    generated = Optional.of(new DatasetSourceHold.GeneratedIceberg(current.incarnationId(),
                            current.revision(), Sha256Digests.sha256Hex(definitions.toByteArray()),
                            consumed.stream().sorted(org.pangrova.common.text.Utf8Order::compareUnsigned).toList()));
                }
            }
            DatasetSourceHold.OrdinaryIceberg ordinary = null;
            var descriptor = context.deployment().descriptor();
            if (strategy == TrainingDatasetReadStrategy.SNAPSHOT && ConnectorFormat.ICEBERG.formatName().equals(source.format())
                    && ConnectorFormat.ICEBERG.connectorId().equals(descriptor.provider())
                    && !selection.declaration().metadata().properties()
                            .containsKey(org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.PAYLOAD_PROPERTY)
                    && "meta".equalsIgnoreCase(descriptor.properties().getOrDefault("type", ""))
                    && !descriptor.properties().containsKey("catalog-impl")
                    && "meta".equalsIgnoreCase(descriptor.properties().getOrDefault("catalog-type", "meta"))) {
                var sdk = scan.relationAuthority().selected().orElseThrow(
                        () -> invalid("Dataset requires the original positive managed Iceberg head"));
                if (!sdk.name().toString().equals(source.id())
                        || !sdk.identity().formatTableUuid().equals(source.uuid())
                        || !Long.toString(sdk.snapshot()).equals(source.snapshot())
                        || !sdk.deployment().incarnation().equals(descriptor.incarnationId())
                        || sdk.deployment().revision() != descriptor.revision()) {
                    throw invalid("Dataset and selected Iceberg source differ");
                }
                ordinary = new DatasetSourceHold.OrdinaryIceberg(descriptor.incarnationId(), descriptor.revision(),
                        sdk.headRevision(), sdk.headSha256(), sdk.metadata().sha256());
            }
            var member = new DatasetSourceHold(source, deployment, selection.sourceIdentity(), owner, generated.orElse(null), ordinary);
            DatasetSelectedSourceEvidence.requireSelection(member, scan,
                    compiled.requireSourceSchema(source.id()));
            members.add(member);
        }
        return List.copyOf(members);
    }

    /** Reserves retention, pins the source, and submits the exact asynchronous Native export. */
    public Version publish(PublishTrainingDatasetStatement statement, QuerySession session) {
        Key key = key(statement.datasetName(), statement.version(), session);
        var candidate = requireOwner(key, session);
        var document = org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                candidate.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        Version version = requireVersion(key);
        var stored = authorizePublicSources(version, candidate, session);
        if (document.has("external_media")) {
            // Reject before starting publication work, including replay of a previously sealed root.
            mediaPublication();
        }
        if (version.definition().publicMaterializedVector(stored.size())
                || typedMaterialized(candidate.schemaJson(), version.definition().strategy())
                || isPublicOssBlobPublication(version, stored) || document.has("external_media")) {
            return withPublicMaterializedOwner(session, checkOwner ->
                    publishVersion(key, candidate, version, stored, session, checkOwner));
        }
        return publishVersion(key, candidate, version, stored, session, () -> {});
    }

    private Version publishVersion(Key key, TrainingDatasetVersion candidate, Version version,
            List<SourceHoldStatus> stored, QuerySession session, Runnable checkOwner) {
        checkOwner.run();
        if (hasPagedDerivation(CanonicalJsonMapper.readValueUnchecked(candidate.definitionJson(),
                com.fasterxml.jackson.databind.JsonNode.class))) {
            requireOrdinaryPagedDerivation(key, session, validator.validatePublic(candidate.definitionJson(), false));
            if (!ConnectorFormat.ICEBERG.formatName().equals(version.definition().source().format())) {
                throw invalid("Ordinary paged derived publication requires its independent Iceberg output");
            }
        }
        requireSourceDeployment(version);
        boolean oss = isPublicOssBlobPublication(version, stored);
        if (!oss && version.definition().strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                && version.state() == TrainingDatasetState.PUBLISHED) {
            // A logical publication has no physical export to refresh.
            validateRetainedSource(version);
            if (hasExternalMedia(candidate)) {
                if (version.definition().publicSnapshotVector()) {
                    var current = compileVersion(candidate, version, stored, session, checkOwner);
                    requireMultiMediaPermissions(current.definition(), current.relation());
                    if (!version.intent().orElseThrow().equals(current.intent())) {
                        throw invalid("Multi-source media publication authority changed");
                    }
                }
                var originalDefinition = validator.validatePublic(candidate.definitionJson(), false);
                if (TrainingDatasetDefinitionValidator.pagedExternalMedia(originalDefinition).isPresent()) {
                    var page = lifecycle.externalMediaPage(key, 0).orElseThrow();
                    if (!Sha256Digests.equalSha256(page.definitionSha256(), candidate.definitionSha256())
                            || !page.retainThrough().equals(version.definition().retentionUntil())) {
                        throw invalid("Original paged media proof no longer matches its publication");
                    }
                    var pagedRecipe = TrainingDatasetDefinitionValidator.externalMediaDerivation(originalDefinition);
                    if (pagedRecipe.isPresent()) {
                        var derived = pagedRecipe.orElseThrow();
                        derived.requirePagedOutputSchema(version.definition().outputSchemaSha256());
                        requireDerivedPublicationAvailable(key, version.readManifestSha256().orElseThrow(),
                                originalDefinition);
                        requireDerivedMediaInput(key, version.intent().orElseThrow(), session,
                                originalDefinition.retentionUntil(), derived, checkOwner);
                    }
                    checkOwner.run();
                    return version;
                }
                var mediaRole = requireExternalMediaRole();
                var root = lifecycle.externalMedia(key).orElseThrow();
                if (!root.definitionSha256().equals(candidate.definitionSha256())
                        || !root.retainThrough().equals(version.definition().retentionUntil())) {
                    throw invalid("Original Dataset external-media proof no longer matches its publication");
                }
                var definition = validator.validatePublic(candidate.definitionJson(), false);
                requireDerivedPublicationAvailable(key, version.readManifestSha256().orElseThrow(), definition);
                var publishedIntent = version.intent().orElseThrow();
                TrainingDatasetDefinitionValidator.externalMediaDerivation(definition).ifPresent(input ->
                        requireDerivedMediaInput(key, publishedIntent, session,
                                definition.retentionUntil(), input, checkOwner));
                DatasetExternalMediaQualityPolicy.requireOriginalDecision(definition, root,
                        lifecycle.externalMediaQuality(key));
                var declaration = TrainingDatasetDefinitionValidator.externalMedia(definition).orElseThrow();
                var originals = declaration.members();
                mediaRole.requireCurrentStages(session.userIdentity(), key.id().tenantId(), originals);
                requireManagedCustody(key, version.readManifestSha256().orElseThrow(), root.sha256(),
                        declaration, originals);
                checkOwner.run();
            }
            return version;
        }
        if (version.export().isPresent()
                && (version.state() == TrainingDatasetState.PUBLISHING
                    || version.state() == TrainingDatasetState.PUBLISHED)) {
            exports.jobs().loadAuthorizedDispatchSpec(key.id().tenantId(), version.export().orElseThrow().jobId());
            checkOwner.run();
            return refresh(version);
        }
        boolean published = version.state() == TrainingDatasetState.PUBLISHED;
        if (version.state() != TrainingDatasetState.DEFINED && version.state() != TrainingDatasetState.PUBLISHING
                && !(oss && published)) {
            throw invalid("Training Dataset version cannot enter publication from " + version.state());
        }
        var publication = compileVersion(candidate, version, stored, session, checkOwner, false, oss);
        if (oss && published) {
            return requirePublicOssBlobPublished(candidate, version, publication, checkOwner);
        }
        var definition = publication.definition();
        var compiled = publication.relation();
        var intent = publication.intent();
        requireMultiMediaPermissions(definition, compiled);
        var selectedAtPublication = exactSelection(compiled, definition.primary());
        version = confirmPublicationHolds(version, publication, checkOwner);
        if (oss) {
            validatePublicOssBlobPublication(version, publication, checkOwner);
            return lifecycle.markSnapshotPublished(key, new SnapshotPublication(
                    snapshotFingerprint(version.definition(), candidate, intent,
                            publication.members().get(0).readIdentity()),
                    publication.members().get(0).readIdentity(), clock.instant()), intent, clock.instant());
        }
        if (version.export().isPresent()) {
            checkOwner.run();
            return refresh(version);
        }
        if (version.definition().publicSnapshotVector() && !hasExternalMedia(candidate)) {
            validateRetainedSource(version);
            return lifecycle.markSnapshotPublished(key, new SnapshotPublication(
                    vectorFingerprint(version.definition(), candidate, intent, publication.members()),
                    publication.members().get(0).readIdentity(), clock.instant()), intent, clock.instant());
        }
        if (definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
            return submitRetainedExport(version, candidate, publication, principal(session), checkOwner);
        }
        boolean vector = version.definition().publicSnapshotVector();
        if (!vector) {
            var primary = publication.contexts().get(0);
            retention.verifySourceContext(primary);
            if (!version.definition().source().equals(retention.observe(primary, definition.strategy(),
                    selectedAtPublication))) {
                throw invalid("Dataset selected physical source differs from definition");
            }
            ProtectedSourceSchemaVerifier.verifySelected(definition.primary().name(), selectedAtPublication, compiled);
        }
        requireSourceDeployment(version);
        validateRetainedSource(version);
        String sourceReadIdentity = vector ? publication.members().get(0).readIdentity()
                : selectedAtPublication.sourceIdentity();
        String fingerprint = vector ? vectorFingerprint(version.definition(), candidate, intent, publication.members())
                : snapshotFingerprint(version.definition(), candidate, intent, sourceReadIdentity);
        var publicationIdentity = new SnapshotPublication(fingerprint, sourceReadIdentity, clock.instant());
        var pagedMedia = TrainingDatasetDefinitionValidator.pagedExternalMedia(definition);
        if (pagedMedia.isPresent()) {
            return publishPagedMedia(key, version, candidate, intent, publicationIdentity,
                    pagedMedia.orElseThrow(), session, checkOwner);
        }
        var externalMedia = TrainingDatasetDefinitionValidator.externalMedia(definition);
        if (externalMedia.isPresent()) {
            var inline = mediaPublication().beginInlineMediaPublication(key, publicationIdentity, intent);
            requireNativeGeneratedReceipt(key, session, definition, compiled, publication.contexts(), checkOwner);
            var recipe = TrainingDatasetDefinitionValidator.externalMediaDerivation(definition);
            var derivedAuthority = recipe.flatMap(input -> advanceDerivedMediaInput(
                    key, intent, session, definition.retentionUntil(), input, checkOwner));
            if (derivedAuthority.isPresent() && !derivedAuthority.orElseThrow().complete()) {
                return requireVersion(key);
            }
            var mediaRole = requireExternalMediaRole();
            var declaration = externalMedia.orElseThrow();
            Runnable checkCustody = () -> lifecycle.requireManagedExternalMediaPublication(
                    key, intent, candidate.definitionSha256(), clock.instant());
            var proof = mediaRole.prove(session.userIdentity(), key.id().tenantId(), declaration,
                    candidate.definitionSha256(), version.definition().retentionUntil(), checkOwner, checkCustody);
            var decision = DatasetExternalMediaQualityPolicy.requirePublication(definition, proof, key.id().tenantId(),
                    principal(session),
                    () -> mediaRole.verifyQualitySliceDigests(session.userIdentity(), key.id().tenantId(),
                            declaration, proof, () -> {
                                checkOwner.run();
                                if (!declaration.managedPublications().isEmpty()) {
                                    checkCustody.run();
                                }
                            }));
            String observedSchema = version.definition().outputSchemaSha256();
            recipe.ifPresent(derived -> {
                derived.requireOutput(observedSchema, proof);
                inspectDerivedMediaInput(key, session, definition.retentionUntil(), derived);
            });
            requireSourceDeployment(version);
            validateRetainedSource(version);
            checkOwner.run();
            return inline.publish(proof, decision, derivedAuthority, clock.instant());
        }
        return lifecycle.markSnapshotPublished(key, publicationIdentity, intent, clock.instant());
    }

    private Version publishPagedMedia(Key key, Version version, TrainingDatasetVersion candidate, Intent intent,
            SnapshotPublication publication, DatasetMediaPageDeclaration.Header header, QuerySession session,
            Runnable requireOwner) {
        var definition = validator.validatePublic(candidate.definitionJson(), false);
        var recipe = TrainingDatasetDefinitionValidator.externalMediaDerivation(definition);
        var sourceAuthority = recipe.flatMap(derived -> {
            derived.requirePagedOutputSchema(version.definition().outputSchemaSha256());
            return advanceDerivedMediaInput(key, intent, session, definition.retentionUntil(), derived, requireOwner);
        });
        if (sourceAuthority.isPresent() && !sourceAuthority.orElseThrow().complete()) {
            return requireVersion(key);
        }
        var role = requireExternalMediaRole();
        var subject = session.userIdentity();
        boolean quality = org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.isPaged(
                CanonicalJsonMapper.readValueUnchecked(
                        candidate.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class)
                        .get("external_media_quality"));
        var witness = mediaPublication().beginPagedMediaAuthority(
                key, intent, mediaAuthoritySubject(subject), clock.instant());
        if (quality && witness.checkedPages() == witness.provedPages()) {
            var nextQuality = lifecycle.nextPagedQualityProof(key, intent, witness, clock.instant());
            if (nextQuality.isPresent()) {
                var page = nextQuality.orElseThrow();
                var declaration = page.declaration().declaration();
                requirePagedSourceAssociation(definition, declaration);
                Runnable current = () -> {
                    requireOwner.run();
                    if (!declaration.managedPublications().isEmpty()) {
                        lifecycle.requirePagedMediaPublicationCustody(
                                key, intent, page.declaration().ordinal(), clock.instant());
                    }
                };
                var slices = role.verifyQualitySliceDigests(subject, key.id().tenantId(), declaration,
                        page.retained(), current);
                requireOwner.run();
                lifecycle.recordPagedQualityProof(key, intent, witness, page.declaration().ordinal(),
                        slices.verifiedRoster(page.retained()), clock.instant());
                return requireVersion(key);
            }
        }
        if (witness.checkedPages() < witness.provedPages()) {
            // Prior physical proof remains durable across restart or real authority mutation.
            // Recheck original Stage metadata and exact managed custody, never transfer those bytes again.
            var page = lifecycle.pagedMediaAuthorityPage(key, intent, witness, clock.instant());
            requirePagedSourceAssociation(definition, page.declaration());
            requireOwner.run();
            role.requireCurrentStages(subject, key.id().tenantId(), page.declaration().members());
            // The original exact managed custody is rechecked in the authority acknowledgment transaction.
            requireOwner.run();
            witness = lifecycle.recordPagedMediaAuthority(key, intent, witness, page.ordinal(), clock.instant());
            if (quality || witness.checkedPages() < witness.provedPages()
                    || witness.provedPages() < header.pageCount()) {
                return requireVersion(key);
            }
        } else if (witness.provedPages() < header.pageCount()) {
            var next = lifecycle.nextPagedMediaProof(key, intent, clock.instant());
            if (next.isPresent()) {
                var page = next.orElseThrow();
                requirePagedSourceAssociation(definition, page.declaration());
                recipe.ifPresent(derived -> DatasetDerivedMediaOutput.requireCompletePage(page.declaration()));
                Runnable custody = () -> lifecycle.requirePagedMediaPublicationCustody(
                        key, intent, page.ordinal(), clock.instant());
                var proof = role.prove(subject, key.id().tenantId(), page.declaration(),
                        candidate.definitionSha256(), version.definition().retentionUntil(), requireOwner, custody);
                requireSourceDeployment(version);
                validateRetainedSource(version);
                requireOwner.run();
                lifecycle.recordPagedMediaProof(key, intent, page.ordinal(), proof, clock.instant());
                // A changed original revision leaves the independent proof durable, but no current Stage witness.
                witness = lifecycle.recordPagedMediaAuthority(key, intent, witness, page.ordinal(), clock.instant());
                if (quality || witness.checkedPages() < witness.provedPages()
                        || witness.provedPages() < header.pageCount()) {
                    return requireVersion(key);
                }
            }
        }
        requireOwner.run();
        if (quality && !lifecycle.advancePagedQualityScan(key, intent, witness, clock.instant())) {
            return requireVersion(key);
        }
        if (recipe.isPresent()) {
            inspectDerivedMediaInput(key, session, definition.retentionUntil(), recipe.orElseThrow());
            requireOwner.run();
            return mediaPublication().markPagedDerivedSnapshotPublished(key, publication, intent, witness,
                    sourceAuthority.orElse(null), clock.instant());
        }
        return mediaPublication().markPagedSnapshotPublished(key, publication, intent, witness, clock.instant());
    }

    private static void requirePagedSourceAssociation(TrainingDatasetDefinitionValidator.Definition definition,
            DatasetExternalMediaManifest.Declaration declaration) {
        if (TrainingDatasetDefinitionValidator.externalMediaDerivation(definition)
                .filter(DatasetExternalMediaDerivation::pagedOutput).isPresent()
                && !declaration.managedPublications().isEmpty()) {
            throw invalid("Managed output custody is not qualified for ordinary paged derived delivery");
        }
        org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.requirePage(
                TrainingDatasetDefinitionValidator.multiExternalMedia(definition)
                        ? definition.sourceSnapshots().keySet() : java.util.Set.of(), declaration);
    }

    static String mediaAuthoritySubject(org.pangrova.security.api.identity.UserIdentity subject) {
        // Current authenticated groups/attributes drive Stage RBAC and can change independently of PostgreSQL.
        // A token refresh with identical effective claims need not discard proof.
        return DatasetDerivedMediaAuthority.subjectSha256(subject);
    }

    private void requireNativeGeneratedReceipt(Key key, QuerySession session,
            TrainingDatasetDefinitionValidator.Definition definition, AuthorizedRelation relation,
            List<TrainingDatasetSourceRetention.SourceContext> contexts, Runnable requireOwner) {
        TrainingDatasetDefinitionValidator.externalMediaDerivation(definition).ifPresent(recipe -> {
            if (recipe.nativeGeneratedValue() == null) return;
            if (contexts.size() != 1) throw invalid("Native generated receipt requires one retained Dataset source");
            var authority = nativeGeneratedValues.orElseThrow(
                    () -> invalid("Native generated receipt requires its original publication owner"));
            try {
                // Keep the old default-denied admission and exact source/model verification if no trusted readback
                // was configured. No producer-supplied verdict or legacy format can stand in for this operation.
                var execution = nativeWitnessExecution;
                if (execution == null) {
                    authority.require(key.id().tenantId(), recipe, definition, relation, contexts.get(0),
                            exactSelection(relation, definition.primary()));
                    throw invalid(
                            "Native generated derivation requires trusted original Worker input witness readback");
                }
                var prepared = authority.prepare(key.id().tenantId(), recipe, definition, relation, contexts.get(0),
                        exactSelection(relation, definition.primary()));
                requireNativeGeneratedRoster(key, session, definition, recipe, prepared, execution, requireOwner);
            } catch (IllegalArgumentException malformedReceipt) {
                throw invalid(malformedReceipt.getMessage());
            }
        });
    }

    private void requireNativeGeneratedRoster(Key key, QuerySession session,
            TrainingDatasetDefinitionValidator.Definition definition, DatasetExternalMediaDerivation recipe,
            DatasetNativeGeneratedValueAuthority.PreparedWitness prepared, NativeWitnessExecution execution,
            Runnable requireOwner) {
        var input = recipe.original();
        var inputKey = recipe.requireOriginalInput(key);
        var parent = session.queryAuthority().orElseThrow(
                () -> invalid("Native witness requires its original admitted Dataset query"));
        if (parent.isClosed()) throw invalid("Native witness original parent is retired");
        requireOwner.run();
        var original = externalMediaAuthority(inputKey, session, input.manifestSha256());
        original.requireSingletonDerivation();
        if (original.paged() != null || original.retainThrough().isBefore(definition.retentionUntil())) {
            throw invalid("Native witness requires its independently retained complete inline Stage source");
        }
        var root = lifecycle.externalMedia(inputKey).orElseThrow(
                () -> invalid("Native witness original Stage root is missing"));
        if (!Sha256Digests.equalSha256(root.sha256(), input.mediaRootSha256())
                || root.members().size() != prepared.detail().getRowCount()) {
            throw invalid("Native witness original Stage root differs from the complete generated extent");
        }
        var media = requireExternalMediaRole();
        original.declaration().require(root);
        Runnable current = () -> {
            if (parent.isClosed()) throw invalid("Native witness original parent is retired");
            requireOwner.run();
            prepared.source().requireCurrent();
            requireDerivedReadAvailable(inputKey, input.manifestSha256(), requireOwner(inputKey, session));
            if (!root.equals(lifecycle.externalMedia(inputKey).orElseThrow())) {
                throw invalid("Original selected Stage media root changed");
            }
            media.requireCurrentStages(session.userIdentity(), key.id().tenantId(), original.declaration().members());
            requireManagedCustody(inputKey, input.manifestSha256(), input.mediaRootSha256(),
                    original.declaration(), original.declaration().members());
        };
        current.run();
        var stage = media.verifyQualitySliceDigests(session.userIdentity(), key.id().tenantId(),
                original.declaration(), root, requireOwner);
        current.run();
        stage.requireDistinct(root);
        long deadline = Math.min(clock.instant().plusSeconds(NATIVE_WITNESS_TIMEOUT_SECONDS).toEpochMilli(),
                Math.min(root.retainThrough().toEpochMilli(), definition.retentionUntil().toEpochMilli()));
        var rows = execution.readback().execute(session, prepared.detail(),
                execution.owner().read(prepared.detail(), prepared.source(), deadline), deadline, current);
        verifyNativeWitnessRows(root, stage, prepared.detail(), rows);
        // This check is outside the private child capacity and may itself authorize an older derived ancestor.
        if (!original.equals(externalMediaAuthority(inputKey, session, input.manifestSha256()))) {
            throw invalid("Native witness original Stage authority changed during actual readback");
        }
        current.run();
    }

    static DatasetNativeInputRoster.BoundRoster verifyNativeWitnessRows(DatasetExternalMediaManifest root,
            DatasetMediaSliceDigests stage, org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail detail,
            List<NativeWitnessRow> rows) {
        var original = GeneratedInputWitnessReadContract.requireDetail(detail);
        if (rows == null || rows.size() != original.rows()) {
            throw invalid("Native witness result differs from its admitted original extent");
        }
        var bySource = new java.util.HashMap<String, List<DatasetNativeInputRoster.ObservedRow>>();
        for (var row : rows) {
            if (!original.pairs().containsKey(row.sourceObjectId())) {
                throw invalid("Native witness returned a foreign original source");
            }
            bySource.computeIfAbsent(row.sourceObjectId(), ignored -> new java.util.ArrayList<>())
                    .add(new DatasetNativeInputRoster.ObservedRow(row.ordinal(), row.physicalPosition(),
                            row.inputSha256(), true));
        }
        var observed = new java.util.ArrayList<DatasetNativeInputRoster.ObservedSource>();
        bySource.forEach((source, values) -> {
            values.sort(java.util.Comparator.comparingLong(DatasetNativeInputRoster.ObservedRow::ordinal));
            var pair = original.pairs().get(source);
            observed.add(new DatasetNativeInputRoster.ObservedSource(pair.values(), pair.locators(), values));
        });
        return DatasetNativeInputRoster.verify(root, stage, original.original(), observed);
    }

    private record DerivedMediaInputs(ExternalMediaAuthority input, ExternalMediaAuthority predecessor) {
        boolean paged() {
            return input.paged() != null || (predecessor != null && predecessor.paged() != null);
        }
    }

    private void requireDerivedMediaInput(Key target, Intent intent, QuerySession session, Instant outputHorizon,
            DatasetExternalMediaDerivation recipe, Runnable requireOwner) {
        var witness = advanceDerivedMediaInput(target, intent, session, outputHorizon, recipe, requireOwner);
        if (witness.isPresent()) {
            if (!witness.orElseThrow().complete()) {
                throw invalid("Original derived media authority recheck is incomplete; retry the same PUBLISH");
            }
            mediaPublication().requirePublishedDerivedMediaAuthority(
                    target, mediaAuthoritySubject(session.userIdentity()), clock.instant());
        }
    }

    /** Only ordinary paged outputs with their exact original data chain, up to the existing ancestry limit. */
    private DatasetExternalMediaDerivation requireOrdinaryPagedDerivation(Key target, QuerySession session,
            TrainingDatasetDefinitionValidator.Definition definition) {
        var rootRecipe = ordinaryPagedOutput(definition);
        var recipe = rootRecipe;
        var current = target;
        var seen = new java.util.HashSet<Key>();
        seen.add(target);
        boolean nested = false;
        for (int depth = 0; depth < 16; depth++) {
            var input = recipe.requireOriginalInput(current);
            if (!seen.add(input)) throw invalid("Cyclic ordinary paged Dataset ancestry");
            var logical = requireOwner(input, session);
            var original = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                    com.fasterxml.jackson.databind.JsonNode.class);
            if (!DatasetMediaPageDeclaration.isPaged(original.get("external_media"))) {
                throw invalid("Paged derived Dataset requires its original raw multi-source paged ancestry");
            }
            boolean derived = original.has("external_media_derivation");
            boolean multi = org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.multi(original);
            boolean singleton = !derived && !multi;
            if (recipe.supersedes() != null && (nested || derived)) {
                throw invalid("Paged audit predecessor requires the direct ordinary original");
            }
            if (recipe.supersedes() != null) {
                requireOrdinaryAuditPredecessor(current, session, recipe);
            }
            if (nested || derived || singleton) {
                var version = requireVersion(input);
                if (version.state() != TrainingDatasetState.PUBLISHED
                        || !version.definition().retentionUntil().isAfter(clock.instant())
                        || version.readManifestSha256().filter(recipe.original().manifestSha256()::equals).isEmpty()) {
                    throw invalid("Recursive paged Dataset requires its retained original published input");
                }
                var members = authorizePublicSources(version, logical, session);
                var validate = retention.ownerValidator(version, members);
                for (var member : members) {
                    authorizeReviewMetadata(access, session.userIdentity(),
                            TrainingDatasetSourceRetention.name(member.hold().source()));
                    validate.accept(member.hold());
                }
                if (derived && !ConnectorFormat.ICEBERG.formatName().equals(version.definition().source().format())) {
                    throw invalid("Ordinary recursive paged delivery requires independently retained Iceberg outputs");
                }
                if (singleton) requireOrdinarySingletonPagedSource(version);
            }
            if (!derived) {
                if (!multi && !singleton) {
                    throw invalid("Paged derived Dataset requires its original raw multi-source paged ancestry");
                }
                return rootRecipe;
            }
            recipe = ordinaryPagedOutput(validator.validatePublic(logical.definitionJson(), false));
            current = input;
            nested = true;
        }
        throw invalid("Ordinary paged Dataset ancestry exceeds its original bounded depth");
    }

    private void requireOrdinaryAuditPredecessor(Key target, QuerySession session,
            DatasetExternalMediaDerivation recipe) {
        var prior = recipe.requirePredecessor(target).orElseThrow();
        var logical = requireOwner(prior, session);
        var version = requireVersion(prior);
        ordinaryPagedOutput(validator.validatePublic(logical.definitionJson(), false));
        if (version.state() != TrainingDatasetState.PUBLISHED
                || !version.definition().retentionUntil().isAfter(clock.instant())
                || version.readManifestSha256().filter(recipe.supersedes().manifestSha256()::equals).isEmpty()
                || version.definition().publicSnapshotVector()
                || !ConnectorFormat.ICEBERG.formatName().equals(version.definition().source().format())) {
            throw invalid("Audit predecessor requires the exact independently retained earlier paged output");
        }
    }

    private static void requireOrdinarySingletonPagedSource(Version source) {
        if (source.definition().publicSnapshotVector()
                || !java.util.Set.of(ConnectorFormat.ICEBERG.formatName(), ConnectorFormat.PAIMON.formatName(),
                        ConnectorFormat.LANCE.formatName()).contains(source.definition().source().format())) {
            throw invalid("Paged singleton media requires its original retained Iceberg, Paimon or Lance snapshot");
        }
    }

    private static void requireManagedPagedSource(Version source) {
        if (source.definition().publicSnapshotVector()
                || !ConnectorFormat.LANCE.formatName().equals(source.definition().source().format())) {
            throw invalid("Paged managed media requires its original retained single Lance FILE snapshot");
        }
    }

    private static DatasetExternalMediaDerivation ordinaryPagedOutput(
            TrainingDatasetDefinitionValidator.Definition definition) {
        var recipe = TrainingDatasetDefinitionValidator.externalMediaDerivation(definition).orElseThrow();
        if (!recipe.pagedOutput() || recipe.nativeGeneratedValue() != null
                || definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT || definition.sources().size() != 1
                || tensorDefinition(definition.canonicalJson())) {
            throw invalid("Paged derived Dataset requires its ordinary independent singleton output");
        }
        return recipe;
    }

    private Optional<DatasetDerivedMediaAuthority> qualifyOrdinaryPagedDerivedRead(Key key, Version version,
            TrainingDatasetVersion logical, QuerySession caller) {
        if (!ConnectorFormat.ICEBERG.formatName().equals(version.definition().source().format())) {
            throw invalid("Ordinary paged derived delivery requires its independent Iceberg output");
        }
        if (!lifecycle.externalMediaApprovalChainAvailable(key, version.readManifestSha256().orElseThrow(),
                clock.instant())) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Derived Dataset access requires its original retained media lineage and approvals");
        }
        var definition = validator.validatePublic(logical.definitionJson(), false);
        var recipe = requireOrdinaryPagedDerivation(key, caller, definition);
        var owner = caller.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            Runnable current = () -> {
                if (owner.isClosed()) throw invalid("Paged derived Dataset lost its original query owner");
            };
            var witness = advanceDerivedMediaInput(key, version.intent().orElseThrow(), caller,
                    definition.retentionUntil(), recipe, current).orElseThrow();
            if (!witness.complete()) {
                throw invalid("Original derived read Stage authority recheck is incomplete; retry the same read");
            }
            current.run();
            mediaPublication().requireCurrentPublishedDerivedMediaAuthority(key, caller.userIdentity(), witness,
                    clock.instant());
            current.run();
            return Optional.of(witness);
        }
    }

    private DerivedMediaInputs inspectDerivedMediaInput(Key target, QuerySession session, Instant outputHorizon,
            DatasetExternalMediaDerivation recipe) {
        var input = recipe.original();
        var inputKey = recipe.requireOriginalInput(target);
        var original = externalMediaAuthority(inputKey, session, input.manifestSha256());
        if (!recipe.pagedOutput()) {
            original.requireSingletonDerivation();
        } else if (original.paged() == null || recipe.nativeGeneratedValue() != null
                || (recipe.supersedes() != null && original.derivedAuthority().isPresent())) {
            throw invalid("Paged derived Dataset requires its qualified original paged input");
        } else if (original.sourceOwners().isEmpty() && original.derivedAuthority().isEmpty()) {
            requireOrdinarySingletonPagedSource(requireVersion(inputKey));
        }
        if (original.retainThrough().isBefore(outputHorizon)) {
            throw invalid("Derived media retention cannot outlive its exact required original input");
        }
        externalMediaPage(inputKey, original, 0, input.mediaRootSha256());
        if (original.paged() == null) {
            requireExternalMediaRole().requireCurrentStages(session.userIdentity(), target.id().tenantId(),
                    original.declaration().members());
            requireManagedCustody(inputKey, input.manifestSha256(), input.mediaRootSha256(),
                    original.declaration(), original.declaration().members());
        }
        if (!original.equals(recheckExternalMediaAuthority(inputKey, session, input.manifestSha256(), original))) {
            throw invalid("Derived media input authority changed during publication");
        }
        var previous = recipe.requirePredecessor(target).map(prior -> {
            var witness = recipe.supersedes();
            if (recipe.pagedOutput()) requireOrdinaryAuditPredecessor(target, session, recipe);
            // Audit ancestry, not an input whose bytes will be delivered.
            var authority = retainedExternalMediaAuthority(prior, session, witness.manifestSha256(), false);
            authority.requireSingletonDerivation();
            externalMediaPage(prior, authority, 0, witness.mediaRootSha256());
            if (authority.paged() == null) {
                requireExternalMediaRole().requireCurrentStages(
                        session.userIdentity(), target.id().tenantId(), authority.declaration().members());
            }
            return authority;
        }).orElse(null);
        return new DerivedMediaInputs(original, previous);
    }

    /** One bounded original source page per public publication request; no premature output. */
    private Optional<DatasetDerivedMediaAuthority> advanceDerivedMediaInput(Key target, Intent intent,
            QuerySession session, Instant outputHorizon, DatasetExternalMediaDerivation recipe, Runnable requireOwner) {
        var inputs = inspectDerivedMediaInput(target, session, outputHorizon, recipe);
        if (!inputs.paged()) return Optional.empty();
        requireOwner.run();
        var witness = mediaPublication().beginDerivedMediaAuthority(
                target, intent, mediaAuthoritySubject(session.userIdentity()), clock.instant());
        if (witness.complete()) return Optional.of(witness);
        var cursor = witness.next();
        boolean input = cursor.role() == DatasetDerivedMediaAuthority.Role.INPUT;
        var sourceKey = input ? recipe.requireOriginalInput(target) : recipe.requirePredecessor(target).orElseThrow();
        var reference = input ? recipe.original() : recipe.supersedes();
        var authority = input ? inputs.input() : inputs.predecessor();
        var page = originalMediaPage(sourceKey, authority, cursor.ordinal(), reference.mediaRootSha256());
        if (recipe.pagedOutput() && !page.declaration().managedPublications().isEmpty()) {
            if (!input || recipe.supersedes() != null || !inputs.input().sourceOwners().isEmpty()
                    || inputs.input().derivedAuthority().isPresent()) {
                throw invalid("Managed original custody requires the original single Lance FILE snapshot");
            }
            requireManagedPagedSource(requireVersion(sourceKey));
        }
        requireExternalMediaRole().requireCurrentStages(session.userIdentity(), target.id().tenantId(),
                page.declaration().members());
        // The exact managed input custody is independently rechecked in the durable authority acknowledgement.
        requireOwner.run();
        return Optional.of(lifecycle.recordDerivedMediaAuthority(target, intent, witness, cursor, clock.instant()));
    }

    private void requireDerivedPublicationAvailable(Key key, String manifest,
            TrainingDatasetDefinitionValidator.Definition definition) {
        if (!derivedMediaAvailable(key, manifest, definition)) {
            throw invalid("Derived Dataset publication requires its original retained media lineage and approvals");
        }
    }

    private boolean derivedMediaAvailable(Key key, String manifest,
            TrainingDatasetDefinitionValidator.Definition definition) {
        return TrainingDatasetDefinitionValidator.externalMediaDerivation(definition).isEmpty()
                || lifecycle.externalMediaApprovalChainAvailable(key, manifest, clock.instant());
    }

    private void requireDerivedReadAvailable(Key key, String manifest, TrainingDatasetVersion logical) {
        var document = org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        if (hasPagedDerivation(document)) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Paged derived Dataset delivery requires its current original Stage ancestry qualification");
        }
        if (document.has("external_media_derivation")
                && !lifecycle.externalMediaApprovalChainAvailable(key, manifest, clock.instant())) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Derived Dataset access requires its original retained media lineage and approvals");
        }
    }

    private static boolean hasPagedDerivation(com.fasterxml.jackson.databind.JsonNode document) {
        return document.path("external_media_derivation").has("outputDeclaration");
    }

    /** Authenticates only the original Dataset source owner and independently scoped logical media declaration. */
    private ExternalMediaAuthority externalMediaAuthority(Key key, QuerySession caller, String manifestSha256) {
        return retainedExternalMediaAuthority(key, caller, manifestSha256, true);
    }

    private ExternalMediaAuthority retainedExternalMediaAuthority(Key key, QuerySession caller,
            String manifestSha256, boolean deliveringData) {
        return retainedExternalMediaAuthority(key, caller, manifestSha256, deliveringData, Optional.empty());
    }

    private ExternalMediaAuthority recheckExternalMediaAuthority(Key key, QuerySession caller, String manifestSha256,
            ExternalMediaAuthority original) {
        if (original.derivedAuthority().isEmpty()) return externalMediaAuthority(key, caller, manifestSha256);
        return retainedExternalMediaAuthority(key, caller, manifestSha256, false, original.derivedAuthority());
    }

    private ExternalMediaAuthority retainedExternalMediaAuthority(Key key, QuerySession caller,
            String manifestSha256, boolean deliveringData, Optional<DatasetDerivedMediaAuthority> known) {
        requireExternalMediaRole();
        if (known.isPresent()) {
            var logical = requireOwner(key, caller);
            requireOrdinaryPagedDerivation(key, caller, validator.validatePublic(logical.definitionJson(), false));
            mediaPublication().requireCurrentPublishedDerivedMediaAuthority(
                    key, caller.userIdentity(), known.orElseThrow(), clock.instant());
        }
        var lifetime = caller.queryAuthority().orElse(null);
        if (lifetime != null && !lifetime.isClosed() && lifecycle.qualifiesOriginalOrdinaryAncestor(
                key, manifestSha256, lifetime.queryId(), caller.userIdentity(), clock.instant())) {
            // Only the target DSR1 can open rows. For one retained ancestor, validate its metadata without
            // compiling another table scan (which would silently resolve the latest rather than the original head).
            var logical = requireOwner(key, caller);
            var version = requireVersion(key);
            var definition = validator.validatePublic(logical.definitionJson(), false);
            var members = authorizePublicSources(version, logical, caller);
            var held = DatasetRetainedSourceAuthority.requireSinglePinned(version, members);
            if (TrainingDatasetDefinitionValidator.multiExternalMedia(definition) || lifetime.isClosed()) {
                throw invalid("Ordinary ancestor lacks a single authorized retained source");
            }
            var permissions = version.intent().orElseThrow().authorizationScope().permissions().stream()
                    .filter(v -> v.privilege() == org.pangrova.security.api.enums.Privilege.SELECT).toList();
            requireExactMultiMediaPermissions(java.util.Set.of(TrainingDatasetSourceRetention.name(held.source()).toString()), permissions);
            validateRetainedSource(version);
            var association = TrainingDatasetDefinitionValidator.externalMediaAssociation(definition);
            var owners = requireMediaSourceOwners(version, logical, members, false, association, retention.ownerValidator(version, members));
            var witness = lifecycle.originalSnapshotAncestry(key, caller.userIdentity(), manifestSha256, clock.instant());
            if (known.isPresent() && !known.equals(witness) || lifetime.isClosed()
                    || !lifecycle.qualifiesOriginalOrdinaryAncestor(key, manifestSha256, lifetime.queryId(),
                            caller.userIdentity(), clock.instant())) throw invalid("Original Dataset ancestor changed");
            return new ExternalMediaAuthority(logical.definitionSha256(), version.definition().retentionUntil(),
                    TrainingDatasetDefinitionValidator.externalMedia(definition).orElse(null),
                    TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).orElse(null), association, owners, witness);
        }
        var read = snapshotRead(key, caller, manifestSha256, false, false, deliveringData);
        requireUntransformedExternalMedia(read.relation().requireReadPermissions());
        var definition = validator.validatePublic(read.logical().definitionJson(), false);
        requireMultiMediaPermissions(definition, read.relation());
        var declaration = TrainingDatasetDefinitionValidator.externalMedia(definition).orElse(null);
        var paged = TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).orElse(null);
        var through = read.version().definition().retentionUntil();
        if (!through.isAfter(clock.instant())) {
            throw invalid("Dataset external media proof no longer matches its original version");
        }
        var association = TrainingDatasetDefinitionValidator.externalMediaAssociation(definition);
        var owners = requireMediaSourceOwners(read.version(), read.logical(), read.members(),
                TrainingDatasetDefinitionValidator.multiExternalMedia(definition), association,
                read.validateOwner());
        if (known.isPresent()) {
            mediaPublication().requireCurrentPublishedDerivedMediaAuthority(
                    key, caller.userIdentity(), known.orElseThrow(), clock.instant());
        }
        return new ExternalMediaAuthority(read.logical().definitionSha256(), through, declaration, paged,
                association, owners, known.isPresent() ? known : read.derivedAuthority());
    }

    static void requireMultiMediaPermissions(TrainingDatasetDefinitionValidator.Definition definition,
            AuthorizedRelation relation) {
        if (!TrainingDatasetDefinitionValidator.multiExternalMedia(definition)) return;
        requireExactMultiMediaPermissions(definition.sourceSnapshots().keySet(), relation.requireReadPermissions());
    }

    static void requireExactMultiMediaPermissions(java.util.Set<String> sources,
            List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission> permissions) {
        requireUntransformedExternalMedia(permissions);
        var selected = permissions.stream().map(permission -> permission.table().toString())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (permissions.size() != selected.size() || !selected.equals(sources)) {
            throw invalid("Multi-source media requires exact untransformed authority for every frozen source");
        }
    }

    static Map<String, DatasetSourceHold> requireMediaSourceOwners(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored, boolean multi, Map<String, String> association,
            Consumer<DatasetSourceHold> validateOwner) {
        if (!multi) {
            validateOwner.accept(DatasetRetainedSourceAuthority.requireSinglePinned(version, stored));
            return Map.of();
        }
        if (!version.definition().publicSnapshotVector()) {
            throw invalid("Multi-source media has no original public frozen vector");
        }
        var members = DatasetRetainedSourceAuthority.validate(version, logical, stored);
        DatasetRetainedSourceAuthority.requirePinned(version, members);
        var owners = members.stream().map(SourceHoldStatus::hold).collect(java.util.stream.Collectors
                .toUnmodifiableMap(hold -> hold.source().id(), hold -> hold));
        if (!owners.keySet().containsAll(association.values())) {
            throw invalid("Multi-source media lacks its mapped original source owner");
        }
        members.forEach(member -> validateOwner.accept(member.hold()));
        return owners;
    }

    static void requireUntransformedExternalMedia(
            List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission> permissions) {
        if (permissions.isEmpty() || permissions.stream().anyMatch(permission ->
                permission.observedPolicy().rowFilter().isPresent()
                || permission.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent))) {
            throw invalid("Raw external media cannot bypass current Dataset row or column policy");
        }
    }

    record ExternalMediaAuthority(String definitionSha256, Instant retainThrough,
            DatasetExternalMediaManifest.Declaration declaration, DatasetMediaPageDeclaration.Header paged,
            Map<String, String> sourceAssociation, Map<String, DatasetSourceHold> sourceOwners,
            Optional<DatasetDerivedMediaAuthority> derivedAuthority) {
        ExternalMediaAuthority(String definitionSha256, Instant retainThrough,
                DatasetExternalMediaManifest.Declaration declaration, DatasetMediaPageDeclaration.Header paged,
                Map<String, String> sourceAssociation, Map<String, DatasetSourceHold> sourceOwners) {
            this(definitionSha256, retainThrough, declaration, paged, sourceAssociation, sourceOwners,
                    Optional.empty());
        }

        ExternalMediaAuthority(String definitionSha256, Instant retainThrough,
                DatasetExternalMediaManifest.Declaration declaration) {
            this(definitionSha256, retainThrough, declaration, null, Map.of(), Map.of());
        }

        ExternalMediaAuthority(String definitionSha256, Instant retainThrough,
                DatasetExternalMediaManifest.Declaration declaration, DatasetMediaPageDeclaration.Header paged) {
            this(definitionSha256, retainThrough, declaration, paged, Map.of(), Map.of());
        }

        ExternalMediaAuthority {
            sourceAssociation = Map.copyOf(sourceAssociation);
            sourceOwners = Map.copyOf(sourceOwners);
            if ((declaration == null) == (paged == null)
                    || (!sourceAssociation.isEmpty() && (declaration == null || sourceOwners.isEmpty()))
                    || (declaration != null && sourceAssociation.isEmpty() != sourceOwners.isEmpty())) {
                throw invalid("Dataset has no single original external media declaration");
            }
        }

        String sourceId(String member, DatasetExternalMediaManifest.Declaration originalPage) {
            if (sourceOwners.isEmpty()) return null;
            String source = (paged == null ? sourceAssociation : originalPage.sourceAssociations()).get(member);
            if (source == null || !sourceOwners.containsKey(source)
                    || !source.equals(sourceOwners.get(source).source().id())) {
                throw invalid("External media member has no original associated source owner");
            }
            return source;
        }

        void requireSingletonDerivation() {
            if (!sourceOwners.isEmpty()) {
                throw invalid("Derived media cannot borrow the multi-source association cohort");
            }
        }
    }

    record ExternalMediaDescription(DatasetExternalMediaManifest.Page proof, Map<String, String> sourceIds) {
        ExternalMediaDescription {
            sourceIds = Map.copyOf(sourceIds);
        }
    }

    private record OriginalMediaPage(DatasetExternalMediaManifest.Page proof,
            DatasetExternalMediaManifest.Declaration declaration) {}


    DatasetMediaPageDeclaration.Progress describeMediaDeclarationProgress(Key key, QuerySession session) {
        var logical = requireOwner(key, session);
        var version = requireVersion(key);
        authorizePublicSources(version, logical, session);
        requireExternalMediaRole();
        return lifecycle.mediaDeclarationProgress(key, principal(session), clock.instant());
    }

    DatasetMediaPageDeclaration.Header recordMediaDeclarationPage(Key key, QuerySession session,
            DatasetMediaPageDeclaration.Page page, Runnable requireCurrent) {
        var logical = requireOwner(key, session);
        var version = requireVersion(key);
        var owners = authorizePublicSources(version, logical, session);
        var definition = validator.validatePublic(logical.definitionJson(), false);
        if (TrainingDatasetDefinitionValidator.multiExternalMedia(definition)) {
            owners.forEach(member -> authorizeReviewMetadata(access, session.userIdentity(),
                    TrainingDatasetSourceRetention.name(member.hold().source())));
        }
        var header = TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).orElseThrow(
                () -> invalid("Dataset version has no original paged media declaration"));
        page.require(header);
        requirePagedSourceAssociation(definition, page.declaration());
        if (TrainingDatasetDefinitionValidator.externalMediaDerivation(definition)
                .filter(DatasetExternalMediaDerivation::pagedOutput).isPresent()
                && !page.declaration().managedPublications().isEmpty()) {
            throw invalid("Managed output custody is not qualified for ordinary paged derived delivery");
        }
        requireCurrent.run();
        requireExternalMediaRole().requireCurrentStages(session.userIdentity(), key.id().tenantId(),
                page.declaration().members());
        requireCurrent.run();
        lifecycle.appendMediaDeclarationPage(
                key, logical.definitionSha256(), principal(session), page, clock.instant());
        return header;
    }

    ExternalMediaDescription externalMediaDescription(Key key, QuerySession caller, String manifestSha256,
            int page, String expectedRoot) {
        var authorized = externalMediaAuthority(key, caller, manifestSha256);
        var selected = originalMediaPage(key, authorized, page, expectedRoot);
        var originals = selected.declaration().members();
        requireExternalMediaRole().requireCurrentStages(caller.userIdentity(), key.id().tenantId(), originals);
        requireManagedCustody(key, manifestSha256, selected.proof().rootSha256(), selected.declaration(), originals);
        if (!authorized.equals(externalMediaAuthority(key, caller, manifestSha256))) {
            throw invalid("Original external media authority changed during page discovery");
        }
        var sources = new java.util.HashMap<String, String>();
        for (var member : selected.proof().members()) {
            String source = authorized.sourceId(member.memberId(), selected.declaration());
            if (source != null) sources.put(member.memberId(), source);
        }
        return new ExternalMediaDescription(selected.proof(), sources);
    }

    private DatasetExternalMediaManifest.Page externalMediaPage(Key key, ExternalMediaAuthority authority,
            int ordinal, String expectedRoot) {
        return originalMediaPage(key, authority, ordinal, expectedRoot).proof();
    }

    private OriginalMediaPage originalMediaPage(Key key, ExternalMediaAuthority authority,
            int ordinal, String expectedRoot) {
        int width = DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        int maxPages = authority.paged() == null
                ? DatasetExternalMediaManifest.MAX_DECLARED_MEMBERS / width : authority.paged().pageCount();
        if (ordinal < 0 || ordinal >= maxPages || (ordinal != 0 && expectedRoot == null)) {
            throw invalid("External Dataset media page requires its original root and bounded ordinal");
        }
        var page = lifecycle.externalMediaPage(key, ordinal).orElseThrow(
                () -> invalid("External Dataset media page is outside its original root"));
        if (authority.paged() != null) {
            var original = lifecycle.externalMediaDeclarationPage(key, ordinal).orElseThrow();
            original.require(authority.paged());
            org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation.requirePage(
                    authority.sourceOwners().keySet(), original.declaration());
            if (page.ordinal() != ordinal || page.memberCount() != authority.paged().memberCount()
                    || !DatasetMediaPagedProof.FORMAT.equals(page.proofFormat())
                    || !Sha256Digests.equalSha256(authority.definitionSha256(), page.definitionSha256())
                    || !authority.retainThrough().equals(page.retainThrough())
                    || (expectedRoot != null && !Sha256Digests.equalSha256(page.rootSha256(), expectedRoot))) {
                throw invalid("Paged media continuation differs from its original verified root");
            }
            original.declaration().require(new DatasetExternalMediaManifest(
                    authority.definitionSha256(), authority.retainThrough(), page.members()));
            return new OriginalMediaPage(page, original.declaration());
        }
        var legacy = requireOriginalExternalMediaPage(authority, page, ordinal, expectedRoot);
        int start = ordinal * width;
        var originals = authority.declaration().members().subList(start, start + page.members().size());
        var managed = new java.util.HashMap<String, java.util.UUID>();
        originals.forEach(member -> Optional.ofNullable(
                authority.declaration().managedPublications().get(member.memberId()))
                .ifPresent(publication -> managed.put(member.memberId(), publication)));
        return new OriginalMediaPage(legacy, new DatasetExternalMediaManifest.Declaration(originals, managed));
    }

    static DatasetExternalMediaManifest.Page requireOriginalExternalMediaPage(ExternalMediaAuthority authorized,
            DatasetExternalMediaManifest.Page page, int ordinal, String expectedRoot) {
        if (page.proofFormat() != null || (ordinal != 0 && expectedRoot == null)
                || (expectedRoot != null && !Sha256Digests.equalSha256(page.rootSha256(), expectedRoot))) {
            throw invalid("External media continuation differs from its original verified root");
        }
        var declared = authorized.declaration().members();
        if (!authorized.definitionSha256().equals(page.definitionSha256())
                || !authorized.retainThrough().equals(page.retainThrough())
                || ordinal != page.ordinal() || declared.size() != page.memberCount()) {
            throw invalid("Dataset external media page no longer matches its original version");
        }
        int start = ordinal * DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        for (int i = 0; i < page.members().size(); i++) {
            var retained = page.members().get(i);
            var original = declared.get(start + i);
            if (retained.retainedUntil().isBefore(authorized.retainThrough())
                    || !original.prove(retained.object(), retained.objectSha256(), retained.retainedUntil())
                        .equals(retained)) {
                throw invalid("Dataset external media page changed an originally proved member");
            }
        }
        return page;
    }

    boolean externalMediaEnabled() { return externalMediaProofs.isPresent(); }

    List<DatasetExternalMediaWindowBatch.SelectedPart> readExternalMediaWindows(Key key, QuerySession caller,
            String manifestSha256, String mediaRootSha256,
            List<DatasetExternalMediaWindowBatch.SelectedRequest> requests, Instant ownerDeadline,
            Runnable requireOwner) {
        var authority = externalMediaAuthority(key, caller, manifestSha256);
        var loaded = new java.util.HashMap<Integer, OriginalMediaPage>();
        var selections = authority.paged() == null
                ? DatasetExternalMediaBatchSelection.resolve(authority.declaration(), requests,
                        page -> externalMediaPage(key, authority, page, mediaRootSha256))
                : DatasetExternalMediaBatchSelection.resolveLocated(requests,
                        member -> locateMember(key, authority, mediaRootSha256, member, loaded));
        var originals = selections.stream().map(DatasetExternalMediaBatchSelection.Member::original).toList();
        Runnable requireCurrent = () -> {
            requireOwner.run();
            if (!authority.equals(externalMediaAuthority(key, caller, manifestSha256))) {
                throw invalid("Original external media authority changed before delivery");
            }
            var managed = selections.stream().filter(DatasetExternalMediaBatchSelection.Member::managed)
                    .map(item -> item.original().memberId()).collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (!managed.isEmpty()) {
                lifecycle.requireExternalMediaCustody(key, manifestSha256, mediaRootSha256, managed, clock.instant());
            }
        };
        var owner = requireExternalMediaRole();
        var subject = caller.userIdentity();
        String tenant = key.id().tenantId();
        requireCurrent.run();
        owner.requireCurrentStages(subject, tenant, originals);
        var identity = new DatasetMediaRangeCache.Identity(
                tenant, subject.principal(), manifestSha256, mediaRootSha256);
        var parts = new java.util.HashMap<String, DatasetExternalMediaWindowBatch.SelectedPart>();
        for (var selection : selections) {
            // The original member routes through its mapped independent source owner, not the primary source.
            if (!authority.sourceOwners().isEmpty()) {
                if (authority.paged() == null) {
                    authority.sourceId(selection.original().memberId(), authority.declaration());
                }
                requireCurrent.run();
            }
            var result = owner.readBatch(subject, tenant, selection.original(), selection.retained(),
                    selection.horizon(), ownerDeadline, selection.windows(), requireCurrent, identity);
            for (var part : result) {
                parts.put(part.requestId(), new DatasetExternalMediaWindowBatch.SelectedPart(
                        selection.original().memberId(), part));
            }
        }
        owner.requireCurrentStages(subject, tenant, originals);
        requireCurrent.run();
        return requests.stream().map(request -> Objects.requireNonNull(parts.get(request.request().requestId())))
                .toList();
    }

    private DatasetExternalMediaBatchSelection.Located locateMember(Key key, ExternalMediaAuthority authority,
            String expectedRoot, String memberId, java.util.Map<Integer, OriginalMediaPage> loaded) {
        int ordinal;
        if (authority.paged() == null) {
            var originals = authority.declaration().members();
            int index = java.util.stream.IntStream.range(0, originals.size())
                    .filter(i -> originals.get(i).memberId().equals(memberId)).findFirst()
                    .orElseThrow(() -> invalid("No original authorized media member"));
            ordinal = index / DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        } else {
            ordinal = lifecycle.externalMediaDeclarationOrdinal(key, memberId).orElseThrow(
                    () -> invalid("No original authorized paged media member"));
        }
        var original = loaded.computeIfAbsent(ordinal,
                page -> originalMediaPage(key, authority, page, expectedRoot));
        var declared = original.declaration().members();
        int index = java.util.stream.IntStream.range(0, declared.size())
                .filter(i -> declared.get(i).memberId().equals(memberId)).findFirst()
                .orElseThrow(() -> invalid("Original media membership lookup differs from its page"));
        authority.sourceId(memberId, original.declaration());
        return new DatasetExternalMediaBatchSelection.Located(
                declared.get(index), original.proof().members().get(index),
                original.proof().retainThrough(), original.declaration().managedPublications().containsKey(memberId));
    }

    private void requireManagedCustody(Key key, String manifest, String root,
            DatasetExternalMediaManifest.Declaration declaration,
            List<DatasetExternalMediaManifest.DeclaredMember> selected) {
        var managed = declaration.managedPublications().keySet();
        if (!managed.isEmpty()) {
            var members = selected.stream().map(DatasetExternalMediaManifest.DeclaredMember::memberId)
                    .filter(managed::contains).collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (!members.isEmpty()) {
                lifecycle.requireExternalMediaCustody(key, manifest, root, members, clock.instant());
            }
        }
    }

    DatasetExternalMediaAnnotation.Event recordExternalMediaAnnotation(Key key, QuerySession caller,
            DatasetExternalMediaAnnotation.Command command, Runnable requireJournalOwnership) {
        var target = command.target();
        var authorized = annotationReviewAuthority(key, caller, target.manifestSha256());
        var member = locateMember(key, authorized, target.mediaRootSha256(), target.memberId(),
                new java.util.HashMap<>());
        target.requireMember(member.retained());
        requireExternalMediaRole().requireCurrentStages(caller.userIdentity(), key.id().tenantId(),
                List.of(member.original()));
        if (!authorized.equals(annotationReviewAuthority(key, caller, target.manifestSha256()))) {
            throw invalid("Original annotation review authority changed before recording the decision");
        }
        requireJournalOwnership.run();
        return lifecycle.appendExternalMediaAnnotation(key, command, principal(caller), clock.instant());
    }

    private ExternalMediaAuthority annotationReviewAuthority(Key key, QuerySession caller, String manifestSha256) {
        requireExternalMediaRole();
        var id = key.id();
        principal(caller);
        if (!id.tenantId().equals(caller.tenantId())) {
            throw denied();
        }
        authorizeTarget(key, caller);
        var logical = catalog.findTrainingDataset(id, key.version()).orElseThrow(
                () -> invalid("Training Dataset version does not exist"));
        var original = requireVersion(key);
        var horizon = original.definition().retentionUntil();
        if (original.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || original.state() != TrainingDatasetState.PUBLISHED || !horizon.isAfter(clock.instant())
                || original.readManifestSha256()
                        .filter(observed -> Sha256Digests.equalSha256(observed, manifestSha256)).isEmpty()) {
            throw invalid("Annotation requires the original retained Dataset release");
        }
        var members = authorizePublicSources(original, logical, caller);
        var definition = validator.validatePublic(logical.definitionJson(), false);
        var declaration = TrainingDatasetDefinitionValidator.externalMedia(definition).orElse(null);
        var paged = TrainingDatasetDefinitionValidator.pagedExternalMedia(definition).orElse(null);
        var association = TrainingDatasetDefinitionValidator.externalMediaAssociation(definition);
        var validateOwner = retention.ownerValidator(original, members);
        var owners = requireMediaSourceOwners(original, logical, members,
                TrainingDatasetDefinitionValidator.multiExternalMedia(definition), association, hold -> {
                    authorizeReviewMetadata(access, caller.userIdentity(),
                            TrainingDatasetSourceRetention.name(hold.source()));
                    // Review has no row/byte route and does not impersonate the original owner.
                    validateOwner.accept(hold);
                });
        return new ExternalMediaAuthority(logical.definitionSha256(), horizon, declaration, paged,
                association, owners);
    }

    static void authorizeReviewMetadata(AccessControl access, org.pangrova.security.api.identity.UserIdentity reviewer,
            org.pangrova.connector.api.metadata.table.QualifiedTableName source) {
        var authorization = access.beginReadAuthorization(reviewer);
        authorization.requireSelect(source.catalog(), source.schema(), source.table());
        authorization.requireUnfilteredMetadata(source.catalog(), source.schema(), source.table());
    }

    TrainingDatasetReadService.QualityAccess externalMediaQualityDescription(Key key, QuerySession caller,
            String manifestSha256, String mediaRootSha256, Runnable requireOwner) {
        var authority = externalMediaAuthority(key, caller, manifestSha256);
        if (authority.paged() != null) {
            return pagedQualityDescription(key, caller, manifestSha256, mediaRootSha256, requireOwner, authority);
        }
        var selectedPage = originalMediaPage(key, authority, 0, mediaRootSha256);
        var selected = selectedPage.proof();
        var original = authority.paged() == null ? authority.declaration().members()
                : selectedPage.declaration().members();
        requireOwner.run();
        requireExternalMediaRole().requireCurrentStages(caller.userIdentity(), key.id().tenantId(), original);
        var quality = lifecycle.externalMediaQuality(key);
        quality.ifPresent(decision -> {
            var logical = requireOwner(key, caller);
            var definition = validator.validatePublic(logical.definitionJson(), false);
            decision.require(authority.definitionSha256(), selected.rootSha256(),
                    TrainingDatasetDefinitionValidator.externalMediaQualityFingerprint(definition), original.size());
            decision.requirePolicy(TrainingDatasetDefinitionValidator.externalMediaQualityDocument(definition));
        });
        requireOwner.run();
        if (!authority.equals(externalMediaAuthority(key, caller, manifestSha256))) {
            throw invalid("Original Dataset quality receipt is no longer available");
        }
        requireExternalMediaRole().requireCurrentStages(caller.userIdentity(), key.id().tenantId(), original);
        return new TrainingDatasetReadService.QualityAccess(quality, 0, 0, 0);
    }


    private TrainingDatasetReadService.QualityAccess pagedQualityDescription(Key key, QuerySession caller,
            String manifestSha256, String root, Runnable requireRead, ExternalMediaAuthority authority) {
        var stored = lifecycle.externalMediaQuality(key);
        if (stored.isEmpty()) {
            return new TrainingDatasetReadService.QualityAccess(Optional.empty(), 0, 0, 0);
        }
        var logical = requireOwner(key, caller);
        var definition = CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        var policy = org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.readHeader(
                definition.get("external_media_quality"), authority.paged());
        var decision = stored.orElseThrow();
        if (!DatasetExternalMediaQualityDecision.EXACT_MEDIA_V2.equals(decision.algorithm())) {
            throw invalid("Paged media requires its original independently verified quality receipt");
        }
        decision.require(authority.definitionSha256(), root,
                org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.policySha256(policy),
                authority.paged().memberCount());
        decision.requirePolicy(definition.get("external_media_quality"));
        var subject = caller.userIdentity();
        requireRead.run();
        var checked = mediaPublication().beginPublishedQualityAuthority(key, root, principal(caller),
                mediaAuthoritySubject(subject), clock.instant());
        if (checked.checkedPages() < checked.provedPages()) {
            int ordinal = checked.checkedPages();
            var page = originalMediaPage(key, authority, ordinal, root);
            var originals = page.declaration().members();
            requireExternalMediaRole().requireCurrentStages(subject, key.id().tenantId(), originals);
            requireManagedCustody(key, manifestSha256, root, page.declaration(), originals);
            requireRead.run();
            checked = lifecycle.recordPublishedQualityAuthority(key, root, principal(caller), checked, ordinal,
                    clock.instant());
        }
        requireRead.run();
        if (!authority.equals(externalMediaAuthority(key, caller, manifestSha256))) {
            throw invalid("Original Dataset quality receipt is no longer available");
        }
        // Recheck original revision/subject as the last metadata operation. Mutation causes a reset, never a grant.
        checked = mediaPublication().beginPublishedQualityAuthority(key, root, principal(caller),
                mediaAuthoritySubject(subject), clock.instant());
        return new TrainingDatasetReadService.QualityAccess(
                checked.checkedPages() == authority.paged().pageCount() ? stored : Optional.empty(),
                checked.generation(), checked.checkedPages(), authority.paged().pageCount());
    }

    /** A live Stage observation alone cannot authorize a later transaction or a retained page. */
    private TrainingDatasetLifecycleStore mediaPublication() {
        requireExternalMediaRole().requirePublicationOrder(lifecycle);
        return lifecycle;
    }

    private DatasetExternalMediaProofs requireExternalMediaRole() {
        return externalMediaProofs.orElseThrow(() ->
                invalid("External Dataset media is unavailable without its authorized proof role"));
    }

    private static boolean hasExternalMedia(TrainingDatasetVersion logical) {
        return CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(),
                com.fasterxml.jackson.databind.JsonNode.class).has("external_media");
    }

    static boolean isPublicOssBlobPublication(Version version, List<SourceHoldStatus> stored) {
        return version.definition().strategy() == TrainingDatasetReadStrategy.SNAPSHOT && stored.size() == 1
                && !version.definition().privateSingletonQualification() && !version.definition().publicSnapshotVector()
                && ConnectorFormat.LANCE.formatName().equals(stored.get(0).hold().source().format())
                && DatasetBlobStorage.OSS.matches(stored.get(0).hold().source().location());
    }

    private Version requirePublicOssBlobPublished(TrainingDatasetVersion logical, Version version,
            CompiledVersion compiled, Runnable checkOwner) {
        validatePublicOssBlobPublication(version, compiled, checkOwner);
        var source = compiled.members().get(0);
        var snapshot = version.snapshot().orElseThrow();
        if (!version.intent().orElseThrow().equals(compiled.intent())
                || !snapshot.sourceReadIdentity().equals(source.readIdentity())
                || !Sha256Digests.equalSha256(snapshot.manifestSha256(),
                        snapshotFingerprint(version.definition(), logical, compiled.intent(), source.readIdentity()))) {
            throw invalid("Original public OSS Blob publication changed during replay");
        }
        return version;
    }

    private void validatePublicOssBlobPublication(Version version, CompiledVersion compiled, Runnable checkOwner) {
        checkOwner.run();
        var expected = compiled.originalOss().orElseThrow();
        var hold = DatasetRetainedSourceAuthority.requireSinglePinned(version,
                lifecycle.sourceHolds(version.definition().key()));
        if (!expected.member().equals(hold)) throw invalid("Original public OSS Blob hold changed");
        retention.validateDeclaredHold(version, hold);
        var current = declarePublicOssEnrollment(compiled.definition(), expected.source(), hold.owner())
                .orElseThrow();
        if (!expected.member().equals(current.member()) || !expected.publication().equals(current.publication())
                || !expected.worker().equals(current.worker())) {
            throw invalid("Original public OSS Blob source or registered Worker changed");
        }
        checkOwner.run();
    }

    private Version submitRetainedExport(Version version, TrainingDatasetVersion logical, CompiledVersion publication,
            String principal, Runnable checkOwner) {
        checkOwner.run();
        var key = version.definition().key();
        var statuses = DatasetRetainedSourceAuthority.validate(version, logical, lifecycle.sourceHolds(key));
        DatasetRetainedSourceAuthority.requirePinned(version, statuses);
        if (!statuses.stream().map(SourceHoldStatus::hold).toList().equals(publication.members())) {
            throw invalid("Training export retained sources changed after compilation");
        }
        var inputs = new ArrayList<RetainedTrainingExportSources.Member>();
        for (int i = 0; i < statuses.size(); i++) {
            checkOwner.run();
            var member = statuses.get(i);
            var context = publication.contexts().get(i);
            retention.verifySourceContext(context);
            retention.validate(version, member, statuses.size());
            inputs.add(retention.exportMember(version, member, statuses.size(), context, checkOwner));
        }
        checkOwner.run();
        var prepared = planner.prepareRetained(
                publication.exportDefinition(), principal, publication.relation(), inputs,
                version.definition().retainedMaterializedVector(statuses.size()),
                version.definition().privateMaterializedVector(statuses.size()),
                typedMaterialized(logical.schemaJson(), version.definition().strategy())
                        ? Optional.of(requireTypedDefinitionInventory(logical.definitionJson(), sources(statuses), key))
                        : Optional.empty(), DatasetTypedMaterializedQualification.independentTarget(logical),
                typedOssWorkers(version, sources(statuses)),
                admission(publication.selectedSession(), publication.exportDefinition().artifactId())
                        .resolve(publication.relation(), publication.frozenRetrievals()));
        statuses.forEach(member -> {
            checkOwner.run();
            retention.validate(version, member, statuses.size());
        });
        if (prepared.declaredProfile().isPresent()) {
            checkOwner.run();
            planner.verifyPreparedStorageProfile(prepared, key.id().tenantId());
        }
        checkOwner.run();
        return lifecycle.bindExport(key, prepared.request(), prepared.job(), prepared.dispatch(), prepared.pages(),
                java.util.Base64.getEncoder().encodeToString(prepared.storageAuthority().toByteArray()),
                clock.instant());
    }

    /** Submits the actual generic Native export for a private retained materialization vector. */
    @org.pangrova.common.api.annotation.Internal
    public Version publishMaterializedQualificationCandidate(Key key, QuerySession session) {
        var owner = session.queryAuthority().orElseThrow(() ->
                new IllegalStateException("Private Dataset export requires its live query owner"));
        try (var operation = owner.enterOperation()) {
            var logical = requireOwner(key, session);
            var version = requireVersion(key);
            var stored = authorizeSource(version, logical, session);
            authorizeTarget(key, session);
            if (DatasetTypedMaterializedQualification.inventory(logical).isPresent()) {
                requireTypedDefinitionInventory(logical.definitionJson(), sources(stored), key);
            }
            if (!(version.definition().privateMaterializedVector(stored.size())
                        || DatasetTypedMaterializedQualification.inventory(logical).isPresent())
                    || !version.definition().retentionUntil().isAfter(clock.instant())) {
                throw invalid("Materialized qualification requires an unexpired retained input vector");
            }
            if (version.export().isPresent()
                    && (version.state() == TrainingDatasetState.PUBLISHING
                        || version.state() == TrainingDatasetState.PUBLISHED)) {
                DatasetRetainedSourceAuthority.requireCandidateCaller(key, version.intent().orElseThrow(), session);
                exports.jobs().loadAuthorizedDispatchSpec(key.id().tenantId(), version.export().orElseThrow().jobId());
                validateRetainedSource(version);
                if (owner.isClosed()) throw invalid("Private Dataset export lost its query owner");
                return refresh(version);
            }
            if (version.state() != TrainingDatasetState.DEFINED && version.state() != TrainingDatasetState.PUBLISHING) {
                throw invalid("Materialized Dataset qualification cannot enter publication from " + version.state());
            }
            var publication = compileVersion(logical, version, stored, session);
            DatasetRetainedSourceAuthority.requireCandidateCaller(key, publication.intent(), session);
            if (owner.isClosed()) throw invalid("Private Dataset export lost its query owner");
            version = confirmPublicationHolds(version, publication);
            if (owner.isClosed()) throw invalid("Private Dataset export lost its query owner");
            if (version.export().isPresent()) {
                validateRetainedSource(version);
                return refresh(version);
            }
            return submitRetainedExport(version, logical, publication, principal(session), () -> {
                if (owner.isClosed()) throw invalid("Private Dataset export lost its query owner");
            });
        }
    }

    /** Completes only the protected multi-source metadata qualification, never a public publication. */
    @org.pangrova.common.api.annotation.Internal
    public SnapshotQualificationReceipt qualifyPublication(Key key, QuerySession session) {
        return qualifyRetainedPlan(key, session, publication -> qualification.qualifyCandidate(lifecycle, key,
                publication.intent(), clock.instant(), session, publication.relation()));
    }

    /** Metadata only: the immutable retained source qualification and exact relational allocation. */
    @org.pangrova.common.api.annotation.Internal
    public record MaterializationInputQualification(SnapshotQualificationReceipt sourceQualification,
            String stageGraphSha256, String allocationSha256, Map<String, Integer> sourceSplitCounts,
            int partitionCount) {
        public MaterializationInputQualification {
            Objects.requireNonNull(sourceQualification);
            sourceSplitCounts = Map.copyOf(sourceSplitCounts);
            if (!Sha256Digests.isSha256Hex(stageGraphSha256) || !Sha256Digests.isSha256Hex(allocationSha256)
                    || sourceSplitCounts.size() != sourceQualification.memberCount()
                    || sourceSplitCounts.values().stream().anyMatch(count -> count < 0)
                    || partitionCount <= 0) {
                throw new IllegalArgumentException("Invalid retained materialization input plan receipt");
            }
        }
    }

    /**
     * Qualifies metadata for a future retained materialization of the exact private snapshot compilation.
     * The same observation records the existing immutable source qualification and computes the real
     * relational stage allocation. No job, output reservation, read lease, or Native task is issued.
     */
    @org.pangrova.common.api.annotation.Internal
    public MaterializationInputQualification qualifyRetainedMaterializationInputs(Key key, QuerySession session) {
        return qualifyRetainedPlan(key, session, publication -> qualification.qualifyMaterializationInputs(lifecycle,
                key, publication.intent(), clock.instant(), session, publication.relation()));
    }

    private <T> T qualifyRetainedPlan(Key key, QuerySession session,
            java.util.function.Function<CompiledVersion, T> qualify) {
        var candidate = requireOwner(key, session);
        var version = requireVersion(key);
        var members = authorizeQualification(version, candidate, session);
        try (var operation = session.queryAuthority().orElseThrow().enterOperation()) {
            var publication = compileVersion(candidate, version, members, session);
            DatasetRetainedSourceAuthority.requireCandidateCaller(key, publication.intent(), session);
            if (session.queryAuthority().orElseThrow().isClosed()) {
                throw invalid("Dataset qualification query closed during compilation");
            }
            confirmPublicationHolds(version, publication);
            return qualify.apply(publication);
        }
    }

    /** Reconstructs the immutable selection after restart before the existing private metadata lease. */
    @org.pangrova.common.api.annotation.Internal
    public DatasetRetainedSourceAuthority.PreparedQualificationPlan prepareQualificationRead(ReadRequest request,
            QuerySession session) {
        var key = request.key();
        var candidate = requireOwner(key, session);
        var version = requireVersion(key);
        var members = authorizeQualification(version, candidate, session);
        if (version.state() != TrainingDatasetState.PUBLISHING) {
            throw invalid("Dataset qualification read requires a pending qualified publication");
        }
        try (var operation = session.queryAuthority().orElseThrow().enterOperation()) {
            var publication = compileVersion(candidate, version, members, session);
            DatasetRetainedSourceAuthority.requireCandidateCaller(key, publication.intent(), session);
            if (!version.intent().orElseThrow().equals(publication.intent())) {
                throw invalid("Dataset qualification authorization differs from its immutable publication");
            }
            return qualification.prepareQualificationPlan(lifecycle, request, publication.intent(),
                    clock.instant(), session, publication.relation());
        }
    }

    private List<SourceHoldStatus> authorizeQualification(Version version, TrainingDatasetVersion candidate,
            QuerySession session) {
        var members = authorizeSource(version, candidate, session);
        authorizeTarget(version.definition().key(), session);
        if (!version.definition().qualifiesMemberCount(members.size())
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || (version.state() != TrainingDatasetState.DEFINED
                    && version.state() != TrainingDatasetState.PUBLISHING)
                || !version.definition().retentionUntil().isAfter(clock.instant())) {
            throw invalid("Dataset qualification requires an unexpired qualified snapshot candidate");
        }
        return members;
    }

    private record CompiledDeclaredPartition(TrainingDatasetDefinitionValidator.Definition definition,
            QuerySession session, TrainingDatasetSourceRetention.DeclaredPartitionContext context,
            AuthorizedRelation relation, Intent intent, List<SourceHoldStatus> members) {}

    private CompiledDeclaredPartition compileDeclaredPartition(Key key, QuerySession caller,
            TrainingDatasetVersion logical, Version version) {
        var stored = validator.restoreDeclaredPartition(logical);
        var definition = stored.definition();
        requirePersistedDefinition(logical, version, definition);
        var members = authorizeSource(version, logical, caller);
        authorizeTarget(key, caller);
        if (members.size() != 1 || version.definition().publicSourceVector()
                || version.definition().privateSingletonQualification()
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw invalid("Declared partition requires its original private scalar source");
        }
        var session = sourceSession(caller, definition);
        var context = retention.declarePartitionContext(session, definition.primary(),
                version.definition().pinOwner(), version.definition().sourceCatalogSha256());
        if (!context.member().equals(members.get(0).hold())
                || !Sha256Digests.equalSha256(context.fingerprint(), stored.declarationSha256())) {
            throw invalid("Declared partition differs from its immutable enrollment");
        }
        var compiledSource = compileDeclaredPartition(definition, session, context);
        var relation = compiledSource.relation();
        var output = validator.verifyCompiled(definition, relation,
                admission(session, "training-dataset-compile")
                        .resolve(relation, compiledSource.frozenRetrievals()));
        if (!Sha256Digests.equalSha256(output.sha256(), version.definition().outputSchemaSha256())
                || !relation.outputNames().equals(version.definition().columns())
                || !Sha256Digests.matchesSha256(relation.planBytes(), logical.normalizedPlanSha256())) {
            throw invalid("Declared partition compilation differs from its immutable version");
        }
        var export = new DurableTabularExportPlanner.ExportDefinition(key.id().tenantId(),
                CatalogExportKind.TRAINING_DATASET, key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName(), key.version(), version.definition().source().id(),
                definition.sha256(), "training-dataset/" + keyDigest(key));
        var intent = new Intent(principal(caller), DurableTabularExportPlanner.authorizationScope(export, relation));
        return new CompiledDeclaredPartition(definition, session, context, relation, intent, members);
    }

    /** Private publication uses the same durable intent and requires the independently verified Native source. */
    @org.pangrova.common.api.annotation.Internal
    public Version publishDeclaredPartitionCandidate(Key key, QuerySession caller) {
        var owner = caller.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            var logical = requireOwner(key, caller);
            var version = requireVersion(key);
            var compiled = compileDeclaredPartition(key, caller, logical, version);
            var hold = compiled.context().member();
            if (!version.definition().retentionUntil().isAfter(clock.instant()) || owner.isClosed()) {
                throw invalid("Original partition publication is no longer active");
            }
            if (version.state() == TrainingDatasetState.PUBLISHED) {
                requireDeclaredPartitionPublication(logical, version, compiled);
                retention.heldContext(compiled.session(), compiled.definition().primary(), hold);
                return version;
            }
            if (version.state() != TrainingDatasetState.DEFINED && version.state() != TrainingDatasetState.PUBLISHING) {
                throw invalid("Declared partition cannot enter publication from its current state");
            }
            lifecycle.reservePublication(key, compiled.intent(), clock.instant());
            var pinned = lifecycle.confirmSourceHold(key, compiled.intent(), hold, member -> {
                if (owner.isClosed()) throw invalid("Declared partition publication lost its original query");
                retention.pinDeclaredPartition(compiled.context(), member);
            }, clock.instant());
            DatasetRetainedSourceAuthority.requireSinglePinned(pinned, lifecycle.sourceHolds(key));
            // A recovered PINNED receipt alone is insufficient: re-open the original signed Native source.
            retention.heldContext(compiled.session(), compiled.definition().primary(), hold);
            if (owner.isClosed() || !pinned.definition().retentionUntil().isAfter(clock.instant())) {
                throw invalid("Original partition publication is no longer active");
            }
            var publication = new SnapshotPublication(snapshotFingerprint(pinned.definition(), logical,
                    compiled.intent(), hold.readIdentity()), hold.readIdentity(), clock.instant());
            return lifecycle.markSnapshotPublished(key, publication, compiled.intent(), clock.instant());
        }
    }

    private static void requireDeclaredPartitionPublication(TrainingDatasetVersion logical, Version version,
            CompiledDeclaredPartition compiled) {
        var readIdentity = compiled.context().member().readIdentity();
        var expected = snapshotFingerprint(version.definition(), logical, compiled.intent(), readIdentity);
        if (!version.intent().orElseThrow().equals(compiled.intent())
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(readIdentity)
                || !Sha256Digests.equalSha256(expected, version.snapshot().orElseThrow().manifestSha256())) {
            throw invalid("Declared partition publication differs from its original immutable owner");
        }
    }

    private record CompiledHistory(TrainingDatasetDefinitionValidator.Definition definition,
            DatasetRealtimeHistorySelector selector, QuerySession session,
            TrainingDatasetSourceRetention.HistoryContext context, AuthorizedRelation relation,
            Intent intent, List<SourceHoldStatus> members) {}

    private CompiledHistory compileRetainedHistory(Key key, QuerySession caller,
            TrainingDatasetVersion logical, Version version) {
        var selected = validator.restoreRealtimeHistory(logical);
        var definition = selected.definition();
        requirePersistedDefinition(logical, version, definition);
        var members = authorizeHistoryMembers(version, logical, caller);
        authorizeTarget(key, caller);
        if (members.size() != 1 || version.definition().publicSourceVector()
                || version.definition().privateSingletonQualification()
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw invalid("Retained event history requires its original private scalar source");
        }
        var session = historySourceSession(caller, definition);
        var context = retention.restoreHistoryContext(session, definition.primary(), selected.selector(),
                version.definition().pinOwner(), version.definition().sourceCatalogSha256(),
                historyDataset(key, version.readManifestSha256()));
        if (!context.hold().equals(members.get(0).hold())) {
            throw invalid("Retained event source differs from its immutable enrollment");
        }
        var compiledSource = compileHistory(definition, session, context);
        var compiled = compiledSource.relation();
        var output = validator.verifyCompiled(definition, compiled,
                admission(session, "training-dataset-compile")
                        .resolve(compiled, compiledSource.frozenRetrievals()));
        if (!Sha256Digests.equalSha256(output.sha256(), version.definition().outputSchemaSha256())
                || !compiled.outputNames().equals(version.definition().columns())
                || !Sha256Digests.matchesSha256(compiled.planBytes(), logical.normalizedPlanSha256())) {
            throw invalid("Retained event compilation differs from its immutable version");
        }
        var exportDefinition = new DurableTabularExportPlanner.ExportDefinition(key.id().tenantId(),
                CatalogExportKind.TRAINING_DATASET, key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName(), key.version(), version.definition().source().id(),
                definition.sha256(), "training-dataset/" + keyDigest(key));
        var intent = new Intent(principal(caller),
                DurableTabularExportPlanner.authorizationScope(exportDefinition, compiled));
        return new CompiledHistory(definition, selected.selector(), session, context, compiled, intent, members);
    }

    org.pangrova.metadata.api.catalog.CatalogDescriptor retainedHistoryDescriptor(Key key, QuerySession caller) {
        var logical = requireOwner(key, caller);
        var version = requireVersion(key);
        DatasetRealtimeHistorySelector.fromDefinition(logical).orElseThrow(
                () -> invalid("Missing original retained history selector"));
        authorizeHistoryMembers(version, logical, caller);
        authorizeTarget(key, caller);
        return retention.requireDeployment(TrainingDatasetSourceRetention.name(version.definition().source()),
                key.id().tenantId(), version.definition().sourceCatalogSha256()).descriptor();
    }

    /** The private logical reference only becomes visible to its original internal history owner. */
    @org.pangrova.common.api.annotation.Internal
    public Version publishRealtimeHistoryCandidate(Key key, QuerySession caller,
            RealtimeEventHistoryAuthority.ReadPlanner historyPlanner,
            org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits limits) {
        var owner = caller.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            var logical = requireOwner(key, caller);
            var version = requireVersion(key);
            var compiled = compileRetainedHistory(key, caller, logical, version);
            var hold = compiled.context().hold();
            if (!version.definition().retentionUntil().isAfter(clock.instant())) {
                throw invalid("Retained event history retention expired");
            }
            if (version.state() == TrainingDatasetState.PUBLISHED) {
                requireHistoryPublication(logical, version, compiled.intent(), hold);
                lifecycle.requireHistoryHold(version, hold, clock.instant());
                return version;
            }
            if (version.state() != TrainingDatasetState.DEFINED && version.state() != TrainingDatasetState.PUBLISHING) {
                throw invalid("Retained history cannot enter publication from its current state");
            }
            limits.requireCurrent();
            version = lifecycle.reservePublication(key, compiled.intent(), clock.instant());
            if (owner.isClosed()) throw invalid("Retained history publication lost its original query");
            version = lifecycle.confirmHistoryHold(key, compiled.intent(), hold, clock.instant());
            var selection = compiled.context().restore(compiled.selector()).bind(historyDataset(key, Optional.empty()));
            var page = historyPlanner.planRetainedRealtimeEventPage(compiled.context().context().connector(), selection,
                    "", 1, limits);
            page.requireSelection(selection, "", 1, limits);
            if (page.stages().isEmpty()) {
                throw invalid("Retained history lacks its original committed stage");
            }
            if (owner.isClosed()) throw invalid("Retained history publication lost its original query");
            compiled.context().context().deployment().verifyCurrent();
            limits.requireCurrent();
            var publication = new SnapshotPublication(snapshotFingerprint(version.definition(), logical,
                    compiled.intent(), hold.readIdentity()), hold.readIdentity(), clock.instant());
            return lifecycle.markSnapshotPublished(key, publication, compiled.intent(), clock.instant());
        }
    }

    private static void requireHistoryPublication(TrainingDatasetVersion logical, Version version, Intent intent,
            DatasetSourceHold hold) {
        if (!version.intent().orElseThrow().equals(intent)
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(hold.readIdentity())
                || !Sha256Digests.equalSha256(version.snapshot().orElseThrow().manifestSha256(),
                        snapshotFingerprint(version.definition(), logical, intent, hold.readIdentity()))) {
            throw invalid("Retained history publication differs from its original immutable owner");
        }
    }

    private record CompiledVersion(TrainingDatasetDefinitionValidator.Definition definition,
            QuerySession selectedSession, List<SourceContext> contexts, AuthorizedRelation relation,
            DurableTabularExportPlanner.ExportDefinition exportDefinition, Intent intent,
            List<DatasetSourceHold> members,
            Optional<TrainingDatasetSourceRetention.DeclaredPartitionContext> originalOss,
            List<org.pangrova.execution.stage.intent.RetrievalGenerationIntent> frozenRetrievals) {}

    /** Publication and read preparation share the exact immutable definition, compilation and source vector. */
    private CompiledVersion compileVersion(TrainingDatasetVersion candidate, Version version,
            List<SourceHoldStatus> stored, QuerySession session) {
        return compileVersion(candidate, version, stored, session, () -> {});
    }

    private CompiledVersion compileVersion(TrainingDatasetVersion candidate, Version version,
            List<SourceHoldStatus> stored, QuerySession session, Runnable checkOwner) {
        return compileVersion(candidate, version, stored, session, checkOwner, false);
    }

    private CompiledVersion compileVersion(TrainingDatasetVersion candidate, Version version,
            List<SourceHoldStatus> stored, QuerySession session, Runnable checkOwner, boolean heldOss) {
        return compileVersion(candidate, version, stored, session, checkOwner, heldOss, false);
    }

    private CompiledVersion compileVersion(TrainingDatasetVersion candidate, Version version,
            List<SourceHoldStatus> stored, QuerySession session, Runnable checkOwner,
            boolean heldOss, boolean publicOssPublication) {
        checkOwner.run();
        var mode = DatasetTypedMaterializedQualification.inventory(candidate).isPresent()
                ? DatasetCreationMode.TYPED_MATERIALIZED_QUALIFICATION
                : storedCreationMode(version.definition(), stored.size());
        var definition = switch (mode) {
            case MATERIALIZED_QUALIFICATION -> validator.validateMaterializedQualification(candidate.definitionJson());
            case TYPED_MATERIALIZED_QUALIFICATION -> validator.restoreTypedMaterializedQualification(candidate);
            default -> DatasetTypedMaterializedQualification.independentTarget(candidate).isPresent()
                    ? validator.restoreIndependentTypedTarget(candidate)
                    : validator.validatePublic(candidate.definitionJson(),
                    version.definition().publicMaterializedVector(stored.size())
                            && servingPolicy.publicMaterializedEnabled(), servingPolicy.typedMaterializedEnabled(),
                    servingPolicy.typedIcebergOssSourceEnabled(), servingPolicy.typedShuffleEnabled());
        };
        requirePersistedDefinition(candidate, version, definition);
        var selectedSession = sourceSession(session, definition);
        var enrolled = stored.stream().map(SourceHoldStatus::hold).collect(java.util.stream.Collectors
                .toUnmodifiableMap(hold -> hold.source().id(), hold -> hold));
        var contexts = definition.sources().stream()
                .map(selector -> {
                    checkOwner.run();
                    var hold = enrolled.get(selector.name().toString());
                    if (hold == null) throw invalid("Dataset source lacks its original registered hold");
                    if (heldOss) return retention.heldContext(selectedSession, selector, hold);
                    return retention.restoreSourceContext(selectedSession, selector, mode.metadataQualification(),
                            definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                                    && definition.sources().size() > 1, hold);
                }).toList();
        if (version.definition().privateSingletonQualification()) requirePrivateSingleton(contexts);
        if (definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
            if (mode == DatasetCreationMode.MATERIALIZED_QUALIFICATION) {
                var target = version.definition().key().id();
                planner.validateMaterializedDestination(target.catalogName(), target.tenantId());
            } else if (version.definition().publicMaterializedVector(stored.size())) {
                var target = version.definition().key().id();
                planner.validatePublicMaterializedDestination(target.catalogName(), target.tenantId());
            } else if (DatasetTypedMaterializedQualification.independentTarget(candidate).isPresent()) {
                requireTypedDefinitionInventory(candidate.definitionJson(), sources(stored),
                        version.definition().key());
            } else {
                planner.validateTrainingStorage(contexts.get(0));
            }
        }
        checkOwner.run();
        var originalOss = publicOssPublication ? Optional.of(declarePublicOssEnrollment(definition, contexts.get(0),
                version.definition().pinOwner()).orElseThrow())
                : Optional.<TrainingDatasetSourceRetention.DeclaredPartitionContext>empty();
        var compiledSource = originalOss.map(original ->
                        compileDeclaredPartition(definition, selectedSession, original))
                .orElseGet(() -> compileSelected(definition.query(), selectedSession, contexts, mode));
        var compiled = compiledSource.relation();
        originalOss.ifPresent(original -> requirePublicOssProjection(definition, compiled, original));
        checkOwner.run();
        var output = validator.verifyCompiled(definition, compiled,
                admission(selectedSession, "training-dataset-compile")
                        .resolve(compiled, compiledSource.frozenRetrievals()));
        if (typedMaterialized(definition.schemaJson(), definition.strategy())) {
            boolean physicalTyped = DatasetTypedMaterializedQualification.independentTarget(candidate)
                    .filter(DatasetTypedMaterializedQualification.IndependentTarget::ossSource).isPresent();
            requireTypedCompilation(compiled, contexts.size(), physicalTyped,
                    mode == DatasetCreationMode.PUBLIC && servingPolicy.typedShuffleEnabled());
            requireTypedDefinitionInventory(candidate.definitionJson(), sources(stored),
                        version.definition().key());
        }
        if (!output.sha256().equals(version.definition().outputSchemaSha256())
                || !compiled.outputNames().equals(version.definition().columns())
                || !Sha256Digests.matchesSha256(compiled.planBytes(), candidate.normalizedPlanSha256())) {
            throw invalid("Training Dataset compilation differs from immutable version");
        }
        var members = originalOss.map(original -> List.of(original.member()))
                .orElseGet(() -> enrollMembers(definition.strategy(), compiled, contexts,
                        version.definition().pinOwner(), checkOwner));
        if (!members.equals(stored.stream().map(SourceHoldStatus::hold).toList())) {
            throw invalid("Dataset selected source membership changed");
        }
        contexts.forEach(retention::verifySourceContext);
        Key key = version.definition().key();
        var exportDefinition = new DurableTabularExportPlanner.ExportDefinition(key.id().tenantId(),
                CatalogExportKind.TRAINING_DATASET, key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName(), key.version(), version.definition().source().id(),
                definition.sha256(), "training-dataset/" + keyDigest(key));
        var intent = new Intent(principal(session),
                DurableTabularExportPlanner.authorizationScope(exportDefinition, compiled));
        return new CompiledVersion(definition, selectedSession, contexts, compiled, exportDefinition, intent,
                members, originalOss, compiledSource.frozenRetrievals());
    }

    private static DatasetCreationMode storedCreationMode(Definition definition, int memberCount) {
        if (definition.privateMaterializedVector(memberCount)) {
            return DatasetCreationMode.MATERIALIZED_QUALIFICATION;
        }
        if (definition.privateSingletonQualification() || (memberCount > 1 && !definition.publicSourceVector())) {
            return DatasetCreationMode.QUALIFICATION;
        }
        return DatasetCreationMode.PUBLIC;
    }

    /** Public lineage metadata deliberately excludes physical URI, owner, credentials and execution identity. */
    public record SourceVersion(String sourceId, String format, String snapshot) {
        private static final int MAX_SOURCE_ID_LENGTH = 2048;
        private static final int MAX_FORMAT_LENGTH = 64;
        private static final int MAX_SNAPSHOT_LENGTH = 1024;

        public SourceVersion {
            // Match the durable source ID/snapshot/format column bounds.
            if (!bounded(sourceId, MAX_SOURCE_ID_LENGTH) || !bounded(format, MAX_FORMAT_LENGTH)
                    || !bounded(snapshot, MAX_SNAPSHOT_LENGTH)) {
                throw new IllegalArgumentException("Invalid Dataset source version");
            }
            String[] components = sourceId.split("\\.", -1);
            if (components.length != 3 || java.util.Arrays.stream(components).anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Dataset source version requires a qualified source");
            }
        }

        private static boolean bounded(String value, int maximum) {
            return value != null && !value.isBlank() && value.codePointCount(0, value.length()) <= maximum;
        }

        private static SourceVersion from(Source source) {
            return new SourceVersion(source.id(), source.format(), source.snapshot());
        }
    }

    /** Authorized logical version and its immutable enrolled source set, never a public read grant. */
    public record VersionDescription(Version version, List<SourceVersion> sourceVersions,
            java.util.Optional<TrainingDatasetLifecycleStore.PublishedArrowSchema> arrowSchema,
            List<TrainingDatasetTensorLayout> tensorColumns,
            List<TrainingDatasetVariableTensorLayout> variableTensorColumns) {
        public VersionDescription(Version version, List<SourceVersion> sourceVersions,
                java.util.Optional<TrainingDatasetLifecycleStore.PublishedArrowSchema> arrowSchema) {
            this(version, sourceVersions, arrowSchema, List.of(), List.of());
        }
        public VersionDescription(Version version, List<SourceVersion> sourceVersions) {
            this(version, sourceVersions, java.util.Optional.empty());
        }

        public VersionDescription {
            Objects.requireNonNull(version, "Dataset version");
            Objects.requireNonNull(arrowSchema, "optional Arrow schema");
            tensorColumns = List.copyOf(tensorColumns);
            variableTensorColumns = List.copyOf(variableTensorColumns);
            sourceVersions = List.copyOf(sourceVersions);
            if (sourceVersions.isEmpty() || sourceVersions.size() > DatasetSourceHold.MAX_SOURCES
                    || !sourceVersions.get(0).equals(SourceVersion.from(version.definition().source()))) {
                throw new IllegalArgumentException("Dataset source version set differs from its definition");
            }
            for (int i = 1; i < sourceVersions.size(); i++) {
                if (org.pangrova.common.text.Utf8Order.compareUnsigned(
                        sourceVersions.get(i - 1).sourceId(), sourceVersions.get(i).sourceId()) >= 0) {
                    throw new IllegalArgumentException("Dataset source versions must be unique and canonical");
                }
            }
        }
    }

    /** Inspects a version under its immutable owner and current source/target authority. */
    public Version describe(Key key, QuerySession session) {
        return describeVersion(key, session).version();
    }

    /** Inspect every enrolled logical source only after all current SELECT and target ALTER checks succeed. */
    public VersionDescription describeVersion(Key key, QuerySession session) {
        return describeVersion(key, session, MaterializedReadAdmission.ORDINARY);
    }


    /** Explicit zero-row metadata discovery; no object URI, read lease or Worker task is issued. */
    public VersionDescription describeEmptyResult(Key key, QuerySession session) {
        return describeEmptyResult(key, session, MaterializedReadAdmission.ORDINARY);
    }

    /** Exact empty schema observation in the same private typed qualification process. */
    @org.pangrova.common.api.annotation.Internal
    public VersionDescription describeEmptyTypedQualificationResult(Key key, QuerySession session) {
        if (DatasetTypedMaterializedQualification.inventory(requireOwner(key, session)).isEmpty()) {
            throw invalid("Empty typed qualification requires its original private candidate");
        }
        return describeEmptyResult(key, session, MaterializedReadAdmission.QUALIFICATION);
    }

    private VersionDescription describeEmptyResult(Key key, QuerySession session, MaterializedReadAdmission admission) {
        var description = describeVersion(key, session, admission);
        var version = description.version();
        if (version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || version.state() != TrainingDatasetState.PUBLISHED
                || version.published().orElseThrow().rowCount() != 0
                || !version.definition().retentionUntil().isAfter(clock.instant())) {
            throw invalid("Arrow schema metadata requires an active published empty materialized result");
        }
        validateRetainedSource(version);
        storageAuthority.requireCurrent(version);
        var proof = lifecycle.emptyResultSchema(
                key, manifest(version), version.intent().orElseThrow(), clock.instant());
        if (!version.definition().retentionUntil().isAfter(clock.instant())) {
            throw invalid("Training Dataset retention promise expired while retrieving schema");
        }
        return new VersionDescription(version, description.sourceVersions(), java.util.Optional.of(proof),
                description.tensorColumns(), description.variableTensorColumns());
    }

    java.util.Optional<DatasetPhysicalRead> describePublicPhysical(Key key, QuerySession caller,
            VersionDescription authorized) {
        var version = authorized.version();
        if (version.state() != TrainingDatasetState.PUBLISHED
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !version.definition().key().equals(key)
                || !version.definition().retentionUntil().isAfter(clock.instant())) {
            return java.util.Optional.empty();
        }
        var logical = requireOwner(key, caller);
        var members = authorizePublicSources(version, logical, caller);
        var sources = members.stream().map(member -> member.hold().source()).toList();
        if (!publicPhysicalCohort(version, sources)) return Optional.empty();
        validateRetainedSource(version);
        return vectorManifestDescription.describe(version, logical, members);
    }

    boolean publicPhysicalCohort(Version version, List<Source> sources) {
        var definition = version.definition();
        if (sources.size() == 1) {
            return definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                    && !definition.privateSingletonQualification() && !definition.publicSnapshotVector()
                    && definition.source().equals(sources.get(0))
                    && servingPolicy.approvesRetainedSingleton(sources);
        }
        return definition.publicSnapshotVector() && servingPolicy.approvesRetained(sources);
    }

    // This GET-style capability probe never enumerates objects, seals a manifest, or creates a lease.
    private static Optional<DatasetPhysicalRead> describeSingletonManifest(Version version,
            TrainingDatasetVersion logical, SourceHoldStatus member, CatalogRegistry catalogs,
            TrainingDatasetLifecycleStore lifecycle, Clock clock) {
        var hold = member.hold();
        var source = hold.source();
        var name = TrainingDatasetSourceRetention.name(source);
        var selected = TrainingDatasetSourceRetention.physicalDeployment(
                catalogs, version, source, hold.catalogSha256());
        if (selected.isEmpty()) return Optional.empty();
        var descriptor = selected.orElseThrow();
        try {
            var route = DatasetVectorPhysicalManifest.route(descriptor, source);
            var intent = version.intent().orElseThrow();
            var logicalManifest = version.readManifestSha256().orElseThrow();
            return inspectSingletonPhysicalDescription(logical.normalizedPlan(),
                    List.of(name.catalog(), name.schema(), name.table()), logicalManifest, route.revisionScopeSha256(),
                    () -> lifecycle.physicalManifests().find(version.definition().key(), intent, clock.instant()));
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
    }

    static Optional<DatasetPhysicalRead> inspectSingletonPhysicalDescription(byte[] protectedPlan, List<String> source,
            String logicalManifest, String scope,
            java.util.function.Supplier<Optional<org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header>>
                    existingManifest) {
        try {
            new PhysicalLocatorPagePlan(protectedPlan, source);
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
        var header = existingManifest.get();
        if (header.isPresent() && (!Sha256Digests.equalSha256(header.orElseThrow().logicalManifestSha256(),
                logicalManifest) || !Sha256Digests.equalSha256(header.orElseThrow().storageScopeSha256(), scope))) {
            return Optional.empty();
        }
        return Optional.of(new DatasetPhysicalRead(DatasetPhysicalRead.CONTRACT_VERSION,
                header.map(org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header::planSha256).orElse(null),
                PhysicalLocatorPagePlan.MAX_PAGE_ROWS));
    }

    /** Internal process-selected mode; no caller metadata or public route can select qualification. */
    private VersionDescription describeVersion(Key key, QuerySession session, MaterializedReadAdmission admission) {
        var candidate = requireOwner(key, session);
        if (TrainingDatasetDefinitionValidator.isDeclaredPartition(candidate)) {
            throw invalid("Declared partition has no ordinary Dataset description");
        }
        if (DatasetRealtimeHistorySelector.fromDefinition(candidate).isPresent()) {
            throw invalid("Private retained event history has no ordinary Dataset description");
        }
        Version version = requireVersion(key);
        var members = authorizeSource(version, candidate, session);
        authorizeTarget(key, session);
        boolean typedCandidate = DatasetTypedMaterializedQualification.inventory(candidate).isPresent();
        boolean qualifiedCandidate = version.definition().privateMaterializedVector(members.size()) || typedCandidate;
        if (typedCandidate && !typedMaterialized(candidate.schemaJson(), version.definition().strategy())) {
            throw invalid("Private typed qualification lost its original VECTOR declaration");
        }
        if (typedMaterialized(candidate.schemaJson(), version.definition().strategy())) {
            if (typedCandidate != (admission == MaterializedReadAdmission.QUALIFICATION)) {
                throw invalid("Typed materialized Dataset requires its original private or public release");
            }
            requireTypedDefinitionInventory(candidate.definitionJson(), sources(members), key);
        }
        if (version.definition().publicMaterializedVector(members.size())) {
            if (admission != MaterializedReadAdmission.ORDINARY) {
                throw invalid("Public materialized Dataset does not use a private qualification lease");
            }
            requirePublicMaterializedSources(sources(members));
        }
        if (admission == MaterializedReadAdmission.ORDINARY && qualifiedCandidate) {
            throw invalid("Private materialized Dataset qualification has no public description or read route");
        }
        if (admission == MaterializedReadAdmission.QUALIFICATION && !qualifiedCandidate) {
            throw invalid("Materialized qualification read requires its exact retained candidate");
        }
        if (version.export().isPresent()
                && (version.state() == TrainingDatasetState.PUBLISHING
                    || version.state() == TrainingDatasetState.PUBLISHED)) {
            exports.jobs().loadAuthorizedDispatchSpec(key.id().tenantId(), version.export().orElseThrow().jobId());
        }
        var sourceVersions = members.stream().map(member -> SourceVersion.from(member.hold().source())).toList();
        Version current = refresh(version);
        var definition = current.state() == TrainingDatasetState.PUBLISHED
                ? publishedTensorDefinition(candidate) : com.fasterxml.jackson.databind.node.MissingNode.getInstance();
        return new VersionDescription(current, sourceVersions, java.util.Optional.empty(),
                TrainingDatasetTensorLayout.read(definition), TrainingDatasetVariableTensorLayout.read(definition));
    }

    private static com.fasterxml.jackson.databind.JsonNode publishedTensorDefinition(TrainingDatasetVersion logical) {
        var definition = CanonicalJsonMapper.readValueUnchecked(
                logical.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        if (!definition.has(TrainingDatasetTensorLayout.FIELD)
                && !definition.has(TrainingDatasetVariableTensorLayout.FIELD)) {
            return com.fasterxml.jackson.databind.node.MissingNode.getInstance();
        }
        String canonical = CanonicalJsonMapper.writeValueAsStringUnchecked(
                org.pangrova.ai.control.feature.DatasetDefinitionJson.canonicalize(definition));
        if (!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(canonical), logical.definitionSha256())) {
            throw invalid("Tensor Dataset layout differs from the original immutable definition");
        }
        return definition;
    }

    /** Revokes new reads while preserving acknowledged retention and physical drain. */
    public Version retire(Key key, QuerySession session) {
        requireOwner(key, session);
        authorizeTarget(key, session);
        Version version = lifecycle.retire(key, clock.instant());
        version.export().ifPresent(export -> exports.jobs().cancelJob(key.id().tenantId(), export.jobId(),
                "Training Dataset retired", clock.instant()));
        return version;
    }

    /** Invoked at each existing generic dispatcher admission, before claiming any source work. */
    public void validateExportSnapshot(GenerationJob job) {
        requireExportVersion(job);
    }

    private Version requireExportVersion(GenerationJob job) {
        var version = lifecycle.findExport(job.tenantId(), job.jobId()).orElseThrow(
                () -> new IllegalStateException("Training Dataset export has no durable lifecycle"));
        if (version.state() != TrainingDatasetState.PUBLISHING
                || !version.definition().retentionUntil().isAfter(clock.instant())) {
            throw new SnapshotExpiredException(job.sourceSnapshot(), "Training Dataset publication is no longer open");
        }
        var source = version.definition().source();
        var export = version.export().orElseThrow();
        if (version.pinState() != TrainingDatasetPinState.PINNED
                || !source.id().equals(job.sourceId()) || !source.snapshot().equals(job.sourceSnapshot())
                || !export.artifactId().equals(job.artifactId())
                || !export.generation().equals(job.stagingGeneration())) {
            throw new IllegalStateException("Training Dataset export source identity mismatch");
        }
        exports.jobs().loadAuthorizedDispatchSpec(job.tenantId(), job.jobId());
        storageAuthority.requireCurrent(version);
        var retained = validateRetainedSource(version);
        if (typedJob(job)) requireTypedVersionInventory(version, sources(retained));
        return version;
    }

    /** Returns only the release's independently qualified Native inventory for the existing original job. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<String> terminalExportInventory(GenerationJob job) {
        return retainedExportInventory(job, false);
    }

    /** Separate release proof for the original Intermediate Native + Shuffle stage. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<String> computeExportInventory(GenerationJob job) {
        return retainedExportInventory(job, true);
    }

    private Optional<String> retainedExportInventory(GenerationJob job, boolean compute) {
        boolean typed = typedJob(job);
        if (typed) {
            if (compute && job.dependencySet().tabularInputs().orElseThrow().snapshots().size() == 1) {
                return Optional.empty();
            }
            var version = requireExportVersion(job);
            var typedSources = sources(lifecycle.sourceHolds(version.definition().key()));
            if (compute && (!version.definition().publicMaterializedVector(typedSources.size())
                    || typedSources.size() != 2 || !servingPolicy.typedShuffleEnabled())) {
                return Optional.empty();
            }
            var storage = storageAuthority.requireCurrent(version);
            if (storage.getExactRevisionScopeSha256().size() != 32 || (!storage.getRequireS3Version()
                    && independentTarget(version).filter(
                            DatasetTypedMaterializedQualification.IndependentTarget::oss).isEmpty())) {
                return Optional.empty();
            }
            return Optional.of(requireTypedVersionInventory(version, typedSources));
        }
        if (!(compute ? servingPolicy.computeExportEnabled() : servingPolicy.terminalExportEnabled())
                || !job.artifactId().startsWith("training-dataset/")) {
            return Optional.empty();
        }
        var version = requireExportVersion(job);
        var members = lifecycle.sourceHolds(version.definition().key());
        if (!version.definition().retainedMaterializedVector(members.size())
                && (compute || !singleMaterializedExport(version, members))) return Optional.empty();
        var storage = storageAuthority.requireCurrent(version);
        if (!storage.getRequireS3Version() || storage.getExactRevisionScopeSha256().size() != 32) {
            return Optional.empty();
        }
        var sources = sources(members);
        if (version.definition().publicMaterializedVector(members.size())
                && publicMaterializedInventory(sources).isEmpty()) return Optional.empty();
        // Only independently qualified S3 source cohorts use the existing exact file/partition owners.
        if (sources.stream().anyMatch(source -> !"s3".equals(java.net.URI.create(source.location()).getScheme()))) {
            return Optional.empty();
        }
        var cohort = sources.stream().map(SourceVersion::from).toList();
        return compute ? servingPolicy.computeExportInventory(cohort) : servingPolicy.terminalExportInventory(cohort);
    }

    private static boolean singleMaterializedExport(Version version, List<SourceHoldStatus> members) {
        var definition = version.definition();
        return members.size() == 1 && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                && !definition.publicSourceVector() && !definition.privateSingletonQualification();
    }

    /** Scoped to the original Generation job and its terminal page claims. */
    @FunctionalInterface
    @org.pangrova.common.api.annotation.Internal
    public interface OrdinaryExportPlanner {
        DataSplit plan(CatalogDescriptor descriptor, ConnectorSession session, ReadCandidate candidate,
                ReadPlanningLimits limits);
    }

    @org.pangrova.common.api.annotation.Internal
    public List<DataSplit> prepareExportReadReceiptCandidates(GenerationJob job, List<ReadCandidate> candidates,
            NativeReadReceiptPorts authorities) {
        return prepareExportReadReceiptCandidates(job, candidates, authorities, Optional.empty());
    }

    @org.pangrova.common.api.annotation.Internal
    public List<DataSplit> prepareExportReadReceiptCandidates(GenerationJob job, List<ReadCandidate> candidates,
            NativeReadReceiptPorts authorities, OrdinaryExportPlanner ordinary) {
        return prepareExportReadReceiptCandidates(job, candidates, authorities, Optional.of(ordinary));
    }

    /** Recheck the original retained cohort after the durable claim, before selecting exact receipts. */
    private List<DataSplit> prepareExportReadReceiptCandidates(GenerationJob job, List<ReadCandidate> candidates,
            NativeReadReceiptPorts authorities, Optional<OrdinaryExportPlanner> ordinary) {
        var version = requireExportVersion(job);
        var key = version.definition().key();
        var stored = lifecycle.sourceHolds(key);
        if (!version.definition().retainedMaterializedVector(stored.size())
                && !(singleMaterializedExport(version, stored) && terminalExportInventory(job).isPresent())) {
            throw new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                    "Exact materialized receipt planning requires its original qualified sources");
        }
        var logical = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow();
        var members = DatasetRetainedSourceAuthority.validate(version, logical, stored);
        DatasetRetainedSourceAuthority.requirePinned(version, members);
        var snapshots = job.dependencySet().tabularInputs().orElseThrow().snapshots();
        if (!snapshots.equals(logical.sourceSnapshots())) {
            throw invalid("Retained export job differs from its original source version vector");
        }
        var selected = RetainedExportReadReceiptPlanner.prepare(version, members, candidates, authorities, retention, ordinary);
        // The existing current source and authority gates still own this job.
        requireExportVersion(job);
        return selected;
    }

    /** Completes actual generic publications independently of client polling. */
    public void reconcilePublications() {
        var now = clock.instant();
        for (Key key : lifecycle.publicationCandidates(32, now)) {
            try {
                refresh(requireVersion(key));
            } catch (RuntimeException failure) {
                // Current subject/policy/connector authority may have changed. Do not
                // fabricate a successful publication; preserve the immutable job for retirement.
                lifecycle.deferPublication(key, clock.instant().plusSeconds(RETRY_BACKOFF_SECONDS));
                LOG.warn("event=training_dataset_publication_retry dataset={} version={} reason={}",
                        key.id().datasetName(), key.version(), failure.getMessage());
            }
        }
    }

    /** Runs one bounded pass of exact source release and artifact retirement. */
    public void reconcileRetention() {
        retentionMaintenance.poll();
    }

    /** Supplies the maintenance owner whose result determines the next Coordinator wakeup. */
    public TrainingDatasetRetentionMaintenance retentionMaintenance() {
        return retentionMaintenance;
    }

    private void releaseSources(Version version,
            List<TrainingDatasetLifecycleStore.SourceReleaseClaim> claims) {
        for (var claim : claims) {
            try {
                var hold = claim.hold();
                DatasetRetainedSourceAuthority.requireOwner(version.definition(), hold);
                boolean confirmed = retention.release(version, claim);
                if (confirmed) {
                    lifecycle.acknowledgeSourceRelease(claim, clock.instant());
                }
            } catch (RuntimeException unknown) {
                // Each exact pending claim can be independently retried; one unavailable provider
                // does not acknowledge or starve the other source members.
                LOG.warn("event=dataset_member_retention_retry dataset={} version={}",
                        claim.key().id().datasetName(), claim.key().version(), unknown);
            }
        }
    }

    private static void requirePersistedDefinition(TrainingDatasetVersion candidate, Version version,
            TrainingDatasetDefinitionValidator.Definition definition) {
        if (!definition.sha256().equals(candidate.definitionSha256())
                || !definition.sourceSnapshots().equals(candidate.sourceSnapshots())
                || !version.definition().source().id().equals(definition.primary().name().toString())
                || !version.definition().source().snapshot().equals(definition.primary().snapshot())
                || version.definition().strategy() != definition.strategy()) {
            throw invalid("Persisted Training Dataset definition identity differs");
        }
    }

    private Version confirmPublicationHolds(Version version, CompiledVersion publication) {
        return confirmPublicationHolds(version, publication, () -> {});
    }

    private Version confirmPublicationHolds(Version version, CompiledVersion publication, Runnable checkOwner) {
        checkOwner.run();
        var key = version.definition().key();
        var intent = publication.intent();
        if (!publication.members().equals(lifecycle.sourceHolds(key).stream().map(SourceHoldStatus::hold).toList())) {
            throw invalid("Dataset selected source membership changed");
        }
        checkOwner.run();
        var reserved = lifecycle.reservePublication(key, intent, clock.instant());
        checkOwner.run();
        if (reserved.export().isPresent()) return reserved;
        for (int i = 0; i < publication.members().size(); i++) {
            checkOwner.run();
            var hold = publication.members().get(i);
            var context = publication.contexts().get(i);
            context.deployment().verifyCurrent();
            if (publication.originalOss().isEmpty() && ConnectorFormat.LANCE.formatName().equals(hold.source().format())
                    && hold.source().location().startsWith("s3://")) {
                var scan = exactScan(publication.relation(), context.selector());
                DatasetSelectedSourceEvidence.requireSelection(hold, scan,
                        publication.relation().requireSourceSchema(hold.source().id()));
                if (TrainingDatasetSourceRetention.ordinaryLance(hold, context, scan.readBinding().orElseThrow())) {
                    if (!(lifecycle instanceof OrdinaryLanceHolds owner)) {
                        throw invalid("Ordinary Lance requires atomic Dataset retention");
                    }
                    reserved = owner.confirmOrdinaryLanceHold(key, intent, hold, () -> {
                        checkOwner.run();
                        context.deployment().requireExpected(hold.catalogSha256()).verifyCurrent();
                    }, clock.instant());
                    checkOwner.run();
                    continue;
                }
                if (version.definition().strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
                    throw invalid("A direct-only Lance selection cannot acquire an export hold");
                }
            }
            reserved = lifecycle.confirmSourceHold(key, intent, hold,
                    member -> {
                        checkOwner.run();
                        if (publication.originalOss().isPresent()) {
                            retention.pinDeclaredPartition(publication.originalOss().orElseThrow(), member);
                        } else {
                            retention.pin(member, context);
                        }
                    }, clock.instant());
            checkOwner.run();
        }
        return reserved;
    }

    /** Reads only the bounded verified range; current owner, storage and source authority are not cached. */
    public PublishedPage publishedPage(Key key, QuerySession session, String manifestSha256,
            long start, long stop, long maxBytes, int maxObjects) {
        return publishedPage(key, session, manifestSha256, start, stop, maxBytes, maxObjects,
                MaterializedReadAdmission.ORDINARY);
    }

    /** Reuses the published object/index authority without granting a public materialized-vector capability. */
    PublishedPage publishedPage(Key key, QuerySession session, String manifestSha256,
            long start, long stop, long maxBytes, int maxObjects, MaterializedReadAdmission admission) {
        var description = describeVersion(key, session, admission);
        Version version = description.version();
        if (version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || version.state() != TrainingDatasetState.PUBLISHED
                    || !version.definition().retentionUntil().isAfter(clock.instant())
                || !Sha256Digests.equalSha256(version.published().orElseThrow().manifestSha256(), manifestSha256)) {
            throw invalid("Training Dataset requested manifest is not readable");
        }
        validateRetainedSource(version);
        var storage = storageAuthority.requireCurrent(version);
        var manifest = manifest(version);
        if (!Sha256Digests.equalSha256(manifest.manifestSha256(), manifestSha256)) {
            throw invalid("Training Dataset publication identity changed");
        }
        var page = lifecycle.indexedPage(key, manifest, version.intent().orElseThrow(),
                start, stop, maxBytes, maxObjects, clock.instant());
        page.ranges().forEach(range -> TrainingDatasetStorageAuthority.requireOutput(storage, range.output()));
        if (!version.definition().retentionUntil().isAfter(clock.instant())) {
            throw invalid("Training Dataset retention promise expired while planning its page");
        }
        var snapshots = description.sourceVersions().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                SourceVersion::sourceId, SourceVersion::snapshot));
        var inventory = version.definition().publicMaterializedVector(snapshots.size())
                ? servingPolicy.publicMaterializedInventory(description.sourceVersions()) : Optional.<String>empty();
        if (version.definition().publicMaterializedVector(snapshots.size()) && inventory.isEmpty()) {
            throw invalid("Public materialized Dataset requires its qualified release deployment");
        }
        var typed = manifest.dependencySet().tabularInputs().flatMap(inputs -> inputs.logicalTypesSha256())
                .isPresent() ? org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(version.definition(),
                        requireOwner(key, session).schemaJson(), snapshots, manifest.dependencySet()) : List
                        .<org.pangrova.protocol.v2.ResultColumnLogicalType>of();
        if (!typed.isEmpty()) {
            inventory = Optional.of(requireTypedVersionInventory(version, sources(lifecycle.sourceHolds(key))));
        }
        return new PublishedPage(version, manifest, page, snapshots, inventory, typed,
                typedOssWorkers(version, sources(lifecycle.sourceHolds(key))));
    }

    public record PublishedPage(Version version, GenerationManifest manifest,
                                TrainingDatasetLifecycleStore.IndexedPage page, Map<String, String> sourceSnapshots,
                                Optional<String> qualifiedNativeInventory,
                                List<org.pangrova.protocol.v2.ResultColumnLogicalType> logicalTypes,
                                java.util.Set<String> typedOssWorkers) {
        public PublishedPage(Version version, GenerationManifest manifest,
                TrainingDatasetLifecycleStore.IndexedPage page, Map<String, String> sourceSnapshots,
                Optional<String> qualifiedNativeInventory,
                List<org.pangrova.protocol.v2.ResultColumnLogicalType> logicalTypes) {
            this(version, manifest, page, sourceSnapshots, qualifiedNativeInventory, logicalTypes, java.util.Set.of());
        }

        public PublishedPage(Version version, GenerationManifest manifest,
                TrainingDatasetLifecycleStore.IndexedPage page, Map<String, String> sourceSnapshots,
                Optional<String> qualifiedNativeInventory) {
            this(version, manifest, page, sourceSnapshots, qualifiedNativeInventory, List.of());
        }

        public PublishedPage(Version version, GenerationManifest manifest,
                TrainingDatasetLifecycleStore.IndexedPage page, Map<String, String> sourceSnapshots) {
            this(version, manifest, page, sourceSnapshots, Optional.empty());
        }

        public PublishedPage {
            sourceSnapshots = Map.copyOf(sourceSnapshots);
            Objects.requireNonNull(qualifiedNativeInventory);
            logicalTypes = List.copyOf(logicalTypes);
            typedOssWorkers = java.util.Set.copyOf(typedOssWorkers);
        }

        @Override
        public java.util.Set<String> typedOssWorkers() { return java.util.Set.copyOf(typedOssWorkers); }

        @Override
        public List<org.pangrova.protocol.v2.ResultColumnLogicalType> logicalTypes() {
            return List.copyOf(logicalTypes);
        }
    }

    private Version refresh(Version version) {
        if (version.state() != TrainingDatasetState.PUBLISHING || version.export().isEmpty()) {
            return version;
        }
        var key = version.definition().key();
        var export = version.export().orElseThrow();
        var job = exports.jobs().findJob(key.id().tenantId(), export.jobId()).orElseThrow();
        if (job.state() == GenerationJobState.PUBLISHED) {
            var retained = validateRetainedSource(version);
            if (typedJob(job)) requireTypedVersionInventory(version, sources(retained));
            if (version.definition().publicMaterializedVector(retained.size())) {
                // Automatic reconciliation must still use the independently accepted release.
                // An unavailable release leaves the existing publication retry obligation intact.
                requirePublicMaterializedSources(sources(retained));
            }
            var storage = storageAuthority.requireCurrent(version);
            var manifest = manifest(version);
            return lifecycle.markPublished(key, manifest, version.intent().orElseThrow(),
                    output -> TrainingDatasetStorageAuthority.requireOutput(storage, output), clock.instant());
        }
        if (job.state() == GenerationJobState.FAILED || job.state() == GenerationJobState.CANCELLED) {
            return lifecycle.markFailed(key, job.jobId(), clock.instant());
        }
        return version;
    }

    private List<SourceHoldStatus> validateRetainedSource(Version version) {
        var key = version.definition().key();
        var stored = lifecycle.sourceHolds(key);
        if (version.definition().publicSnapshotVector()
                || version.definition().retainedMaterializedVector(stored.size())) {
            var logical = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow();
            var members = DatasetRetainedSourceAuthority.validate(version, logical, stored);
            DatasetRetainedSourceAuthority.requirePinned(version, members);
            members.forEach(member -> retention.validate(version, member, members.size()));
            return members;
        }
        DatasetRetainedSourceAuthority.requireSinglePinned(version, stored);
        retention.validate(version, stored.get(0));
        return stored;
    }

    private void requireSourceDeployment(Version version) {
        var source = TrainingDatasetSourceRetention.name(version.definition().source());
        // DEFINED versions have no deferred principal yet; only tenant admission is needed for this preflight.
        retention.requireDeployment(source, version.definition().key().id().tenantId(),
                version.definition().sourceCatalogSha256());
    }

    /** Server-authored ordinary snapshot read, not an ordered split/range cursor. */
    record SnapshotRead(Version version, QuerySession session, String sql, Intent intent, AuthorizedRelation relation,
            List<SourceHoldStatus> members, Consumer<DatasetSourceHold> validateOwner,
            TrainingDatasetVersion logical, Optional<DatasetDerivedMediaAuthority> derivedAuthority) {
        SnapshotRead(Version version, QuerySession session, String sql, Intent intent, AuthorizedRelation relation,
                List<SourceHoldStatus> members, Consumer<DatasetSourceHold> validateOwner,
                TrainingDatasetVersion logical) {
            this(version, session, sql, intent, relation, members, validateOwner, logical, Optional.empty());
        }

        SnapshotRead(Version version, QuerySession session, String sql, Intent intent, AuthorizedRelation relation,
                List<SourceHoldStatus> members, Consumer<DatasetSourceHold> validateOwner) {
            this(version, session, sql, intent, relation, members, validateOwner, null);
        }
    }

    record SnapshotEnrollment(Version version, Optional<DatasetDerivedMediaAuthority> ancestry) {}

    /** Obtain the one real ordinary SDK hold and original published authority, not a compiled data plan.
     * Source membership and statement dispatch remain unavailable until the actual read has been prepared. */
    Optional<SnapshotEnrollment> ordinarySnapshotEnrollment(Key key, QuerySession caller, String manifest) {
        var logical = requireOwner(key, caller);
        var version = requireVersion(key);
        var members = authorizePublicSources(version, logical, caller);
        if (members.size() != 1 || members.get(0).hold().ordinaryIceberg() == null) return Optional.empty();
        if (version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || version.state() != TrainingDatasetState.PUBLISHED || !version.definition().retentionUntil().isAfter(clock.instant())
                || version.readManifestSha256().filter(value -> Sha256Digests.equalSha256(value, manifest)).isEmpty()
                || !ConnectorFormat.ICEBERG.formatName().equals(members.get(0).hold().source().format())) {
            throw invalid("The original ordinary Dataset is not published and retained");
        }
        DatasetRetainedSourceAuthority.requireSinglePinned(version, members);
        return Optional.of(new SnapshotEnrollment(version,
                lifecycle.originalSnapshotAncestry(key, caller.userIdentity(), manifest, clock.instant())));
    }

    SnapshotRead snapshotRead(Key key, QuerySession caller, String manifestSha256) {
        var logical = requireOwner(key, caller);
        var version = requireVersion(key);
        boolean tensor = tensorDefinition(logical.definitionJson())
                && isPublicOssBlobPublication(version, lifecycle.sourceHolds(key));
        if (tensor) requirePublicOssTensor();
        return snapshotRead(key, caller, manifestSha256, false, tensor);
    }

    TrainingDatasetSourceRetention.RetainedBlobSource retainedBlobSource(Key key, QuerySession caller,
            String manifestSha256, String column, Optional<Consumer<SnapshotRead>> publicAdmission) {
        return selectRetainedBlobSource(key, caller, manifestSha256, column,
                publicAdmission.map(admit -> new PublicBlobAdmission(DatasetBlobStorage.S3, admit)));
    }

    private record PublicBlobAdmission(DatasetBlobStorage storage, Consumer<SnapshotRead> authorize) {}

    TrainingDatasetSourceRetention.RetainedBlobSource publicRetainedBlobSource(Key key, QuerySession caller,
            String manifestSha256, String column, DatasetBlobStorage storage, Consumer<SnapshotRead> authorize) {
        return selectRetainedBlobSource(key, caller, manifestSha256, column,
                Optional.of(new PublicBlobAdmission(Objects.requireNonNull(storage),
                        Objects.requireNonNull(authorize))));
    }

    private TrainingDatasetSourceRetention.RetainedBlobSource selectRetainedBlobSource(Key key, QuerySession caller,
            String manifestSha256, String column, Optional<PublicBlobAdmission> admission) {
        var read = admission.map(value -> value.storage() == DatasetBlobStorage.OSS
                ? publicOssBlobSnapshotRead(key, caller, manifestSha256)
                : snapshotRead(key, caller, manifestSha256))
                .orElseGet(() -> heldPhysicalSnapshotRead(key, caller, manifestSha256));
        if (read.derivedAuthority().isPresent()) {
            throw invalid("Ordinary paged derived authority does not qualify specialized Blob delivery");
        }
        admission.ifPresent(value -> value.authorize().accept(read));
        var hold = DatasetRetainedSourceAuthority.requireSinglePinned(read.version(), read.members());
        var source = TrainingDatasetSourceRetention.name(hold.source());
        DatasetBlobSourceAdmission.requireRawProjection(read.relation(), source, column);
        read.validateOwner().accept(hold);
        var storage = admission.map(PublicBlobAdmission::storage).orElse(DatasetBlobStorage.OSS);
        if (!storage.matches(hold.source().location())) {
            throw invalid("Dataset Blob provider differs from its authorized original source");
        }
        var retained = storage == DatasetBlobStorage.S3
                ? retention.publicBlobSource(read.version(), read.session(), hold)
                : retention.retainedBlobSource(read.version(), read.session(), hold);
        return retained.withOriginalHold(() -> {
            var current = requireVersion(key);
            if (current.state() != TrainingDatasetState.PUBLISHED
                    || current.readManifestSha256()
                            .filter(digest -> Sha256Digests.equalSha256(digest, manifestSha256)).isEmpty()) {
                throw invalid("Dataset Blob publication changed before result delivery");
            }
            read.validateOwner().accept(hold);
        });
    }

    /** Private physical read only; ordinary SQL and public physical eligibility are unchanged. */
    SnapshotRead heldPhysicalSnapshotRead(Key key, QuerySession caller, String manifestSha256) {
        return snapshotRead(key, caller, manifestSha256, true, true);
    }

    /** Public permits only the sealed OSS source reopen, never the private declared-partition entry. */
    SnapshotRead publicOssBlobSnapshotRead(Key key, QuerySession caller, String manifestSha256) {
        if (tensorDefinition(requireOwner(key, caller).definitionJson())
                && isPublicOssBlobPublication(requireVersion(key), lifecycle.sourceHolds(key))) {
            throw invalid("Public OSS tensor does not confer a Blob read capability");
        }
        return snapshotRead(key, caller, manifestSha256, false, true);
    }

    private SnapshotRead snapshotRead(Key key, QuerySession caller, String manifestSha256,
            boolean privatePhysical, boolean reopenHeldOss) {
        return snapshotRead(key, caller, manifestSha256, privatePhysical, reopenHeldOss, true);
    }

    /** Only the private supersedes audit lookup may inspect a previously withdrawn release. */
    private SnapshotRead snapshotRead(Key key, QuerySession caller, String manifestSha256,
            boolean privatePhysical, boolean reopenHeldOss, boolean deliveringData) {
        var candidate = requireOwner(key, caller);
        var version = requireVersion(key);
        if (privatePhysical && TrainingDatasetDefinitionValidator.isDeclaredPartition(candidate)) {
            return declaredPartitionSnapshotRead(key, caller, manifestSha256, candidate, version);
        }
        var members = authorizePublicSources(version, candidate, caller);
        if (version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || version.state() != TrainingDatasetState.PUBLISHED
                || !version.definition().retentionUntil().isAfter(clock.instant())
                || version.readManifestSha256()
                        .filter(value -> Sha256Digests.equalSha256(value, manifestSha256)).isEmpty()) {
            throw invalid("Dataset snapshot publication is not readable");
        }
        Optional<DatasetDerivedMediaAuthority> derivedAuthority = Optional.empty();
        if (deliveringData) {
            if (hasPagedDerivation(CanonicalJsonMapper.readValueUnchecked(candidate.definitionJson(),
                    com.fasterxml.jackson.databind.JsonNode.class))) {
                if (privatePhysical || reopenHeldOss) {
                    throw invalid("Ordinary paged derived authority does not qualify specialized physical delivery");
                }
                derivedAuthority = qualifyOrdinaryPagedDerivedRead(key, version, candidate, caller);
            } else {
                requireDerivedReadAvailable(key, manifestSha256, candidate);
            }
        }
        var source = version.definition().source();
        boolean heldOss = reopenHeldOss && members.size() == 1
                && ConnectorFormat.LANCE.formatName().equals(source.format())
                && source.location().startsWith("oss://");
        Consumer<DatasetSourceHold> validateOwner;
        if (heldOss) {
            DatasetRetainedSourceAuthority.requireSinglePinned(version, members);
            var original = members.get(0).hold();
            validateOwner = hold -> {
                if (!original.equals(hold)) throw invalid("Held OSS Dataset owner changed");
                retention.validateDeclaredHold(version, hold);
            };
            validateOwner.accept(original);
        } else {
            validateRetainedSource(version);
            validateOwner = retention.ownerValidator(version, members);
        }
        var compiled = compileVersion(candidate, version, members, caller,
                heldOss ? () -> validateOwner.accept(members.get(0).hold()) : () -> {}, heldOss);
        if (heldOss && tensorDefinition(candidate.definitionJson())) {
            var witness = declarePublicOssEnrollment(compiled.definition(), compiled.contexts().get(0),
                    members.get(0).hold().owner()).orElseThrow();
            if (!witness.member().equals(members.get(0).hold())) {
                throw invalid("Reopened OSS tensor source differs from its original held declaration");
            }
            requirePublicOssProjection(compiled.definition(), compiled.relation(), witness);
        }
        var intent = compiled.intent();
        String sourceIdentity = compiled.members().get(0).readIdentity();
        if (!version.intent().orElseThrow().equals(intent)
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(sourceIdentity)
                || !Sha256Digests.equalSha256(manifestSha256,
                        version.definition().publicSnapshotVector()
                                ? vectorFingerprint(version.definition(), candidate, intent, compiled.members())
                                : snapshotFingerprint(version.definition(), candidate, intent, sourceIdentity))) {
            throw invalid("Dataset snapshot manifest or policy identity changed");
        }
        if (deliveringData) {
            requireExactDerivedRead(key, manifestSha256, candidate, caller, derivedAuthority);
            requireNativeGeneratedReceipt(key, caller, compiled.definition(), compiled.relation(), compiled.contexts(),
                    () -> members.forEach(member -> validateOwner.accept(member.hold())));
        }
        var fence = DatasetRetainedSourceAuthority.pinnedFence(version, candidate, members, compiled.relation(),
                validateOwner);
        if (deliveringData) {
            requireExactDerivedRead(key, manifestSha256, candidate, caller, derivedAuthority);
        }
        return new SnapshotRead(version, compiled.selectedSession().withSnapshotReadFence(fence),
                compiled.definition().query(), intent, compiled.relation(), members, validateOwner, candidate,
                derivedAuthority);
    }

    private void requireExactDerivedRead(Key key, String manifest, TrainingDatasetVersion logical, QuerySession caller,
            Optional<DatasetDerivedMediaAuthority> expected) {
        if (expected.isEmpty()) {
            requireDerivedReadAvailable(key, manifest, logical);
        } else {
            mediaPublication().requireCurrentPublishedDerivedMediaAuthority(
                    key, caller.userIdentity(), expected.orElseThrow(), clock.instant());
        }
    }

    private SnapshotRead declaredPartitionSnapshotRead(Key key, QuerySession caller, String manifestSha256,
            TrainingDatasetVersion logical, Version version) {
        if (version.state() != TrainingDatasetState.PUBLISHED
                || !version.definition().retentionUntil().isAfter(clock.instant())
                || version.readManifestSha256().filter(value -> Sha256Digests.equalSha256(value, manifestSha256))
                        .isEmpty()) {
            throw invalid("Declared partition publication is not readable");
        }
        var compiled = compileDeclaredPartition(key, caller, logical, version);
        requireDeclaredPartitionPublication(logical, version, compiled);
        DatasetRetainedSourceAuthority.requireSinglePinned(version, compiled.members());
        var original = compiled.context().member();
        Consumer<DatasetSourceHold> validateOwner = hold -> {
            if (!original.equals(hold)) throw invalid("Declared partition owner changed");
            retention.validateDeclaredHold(version, hold);
        };
        retention.heldContext(compiled.session(), compiled.definition().primary(), original);
        var fence = DatasetRetainedSourceAuthority.pinnedFence(version, logical, compiled.members(),
                compiled.relation(), validateOwner);
        return new SnapshotRead(version, compiled.session().withSnapshotReadFence(fence),
                compiled.definition().query(), compiled.intent(), compiled.relation(), compiled.members(),
                validateOwner, logical);
    }

    /** Reopens the original sealed physical source member under the actual live Dataset read lease. */
    String requireOriginalHistoryManifest(ReadRequest lease, org.pangrova.protocol.v2.TaskRequest task) {
        var key = lease.key();
        var logical = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow();
        var version = requireVersion(key);
        var selector = DatasetRealtimeHistorySelector.fromDefinition(logical).orElseThrow(
                () -> invalid("Original read is not an immutable history Dataset"));
        var intent = version.intent().orElseThrow();
        if (version.state() != TrainingDatasetState.PUBLISHED || !logical.ownerPrincipal().equals(lease.principal())
                || !intent.principal().equals(lease.principal())
                || !version.definition().columns().equals(lease.columns())
                || !version.readManifestSha256().filter(value ->
                        Sha256Digests.equalSha256(value, lease.manifestSha256())).isPresent()
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(),
                        logical.normalizedPlanSha256())) {
            throw invalid("Original history task differs from the exact published Dataset read");
        }
        var members = lifecycle.sourceHolds(key);
        var hold = DatasetRetainedSourceAuthority.requireSinglePinned(version, members);
        selector.requireHold(hold);
        requireHistoryPublication(logical, version, intent, hold);
        var manifests = lifecycle.physicalManifests();
        var header = manifests.find(key, intent, clock.instant()).orElseThrow();
        if (!Sha256Digests.equalSha256(header.logicalManifestSha256(), lease.manifestSha256())
                || !Sha256Digests.equalSha256(header.storageScopeSha256(), selector.exactScopeSha256())
                || !java.security.MessageDigest.isEqual(task.getSourceManifestSha256().toByteArray(),
                        java.util.HexFormat.of().parseHex(header.planSha256()))) {
            throw invalid("Original history task differs from the sealed source manifest");
        }
        var verifier = new org.pangrova.ai.control.feature.DatasetPhysicalManifest.MemberVerifier(
                version, header.storageScopeSha256(), selector, hold);
        var original = verifier.enroll(task.getSplits(0));
        var page = manifests.pageContaining(key, intent, header.planSha256(), original.memberId(), clock.instant())
                .orElseThrow();
        var member = page.page().members().stream().filter(value ->
                Sha256Digests.equalSha256(value.memberId(), original.memberId())).findFirst().orElseThrow();
        if (!member.equals(original) || !verifier.verify(member).descriptor().equals(task.getSplits(0))) {
            throw invalid("Original history task differs from its retained immutable physical member");
        }
        org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec.requireImmutableRetention(
                task.getSplits(0).getFileDetail().getLanceRealtimeHistory(),
                version.definition().retentionUntil().toEpochMilli());
        lifecycle.requireHistoryHold(version, hold, clock.instant());
        return header.planSha256();
    }

    record RetainedHistoryRead(SnapshotRead read, RealtimeEventHistoryAuthority.Selection selection,
            DatasetRealtimeHistorySelector selector, org.pangrova.connector.api.session.ConnectorSession connector,
            org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {}

    private record AuthorizedHistoryRead(RetainedHistoryRead history,
            TrainingDatasetSourceRetention.SourceContext source) {}

    RetainedHistoryRead retainedHistoryRead(Key key, QuerySession caller, String manifestSha256) {
        return bindRetainedHistory(key, caller, manifestSha256).history();
    }

    /** Authorize even receipt replay, without resolving a Worker or issuing a connector call. */
    void preflightHistoryMerge(Key key, QuerySession caller, String manifestSha256) {
        var logical = requireOwner(key, caller);
        var version = requireVersion(key);
        var definition = validator.restoreRealtimeHistory(logical).definition();
        requirePersistedDefinition(logical, version, definition);
        authorizeHistoryMembers(version, logical, caller);
        authorizeTarget(key, caller);
        requireReadableHistory(version, manifestSha256);
        if (definition.primary().snapshotId() != 2) {
            throw invalid("Realtime maintenance requires the original initialized base");
        }
        requireMergeAccess(caller, definition.primary().name());
    }

    RetainedHistoryRead authorizeHistoryMerge(Key key, QuerySession caller, String manifestSha256) {
        var binding = bindRetainedHistory(key, caller, manifestSha256);
        var context = binding.source();
        requireMergeAccess(caller, context.selector().name());
        context.deployment().verifyCurrent();
        return binding.history();
    }

    private void requireMergeAccess(QuerySession caller,
            org.pangrova.connector.api.metadata.table.QualifiedTableName name) {
        access.checkRetainedEventHistory(caller.userIdentity(), caller.tenantId(),
                name.catalog(), name.schema(), name.table(), true);
    }

    private List<SourceHoldStatus> authorizeHistoryMembers(Version version, TrainingDatasetVersion logical,
            QuerySession caller) {
        return DatasetRetainedSourceAuthority.requireSelect(version, logical, lifecycle.sourceHolds(
                version.definition().key()), source -> authorizeHistorySource(caller, source));
    }

    private QuerySession historySourceSession(QuerySession session, TrainingDatasetDefinitionValidator.Definition definition) {
        if (definition.sources().size() != 1) throw invalid("Retained history requires one event source");
        return sourceSession(session, definition, source -> authorizeHistorySource(session, source));
    }

    private void requireReadableHistory(Version version, String manifestSha256) {
        if (version.state() != TrainingDatasetState.PUBLISHED || !version.definition().retentionUntil().isAfter(
                clock.instant()) || version.readManifestSha256().filter(value ->
                        Sha256Digests.equalSha256(value, manifestSha256)).isEmpty()) {
            throw invalid("Retained history publication is not readable");
        }
    }

    private AuthorizedHistoryRead bindRetainedHistory(Key key, QuerySession caller, String manifestSha256) {
        var logical = requireOwner(key, caller);
        var version = requireVersion(key);
        var compiled = compileRetainedHistory(key, caller, logical, version);
        requireReadableHistory(version, manifestSha256);
        var hold = compiled.context().hold();
        requireHistoryPublication(logical, version, compiled.intent(), hold);
        lifecycle.requireHistoryHold(version, hold, clock.instant());
        Consumer<DatasetSourceHold> ownerValidator = member ->
                lifecycle.requireHistoryHold(version, member, clock.instant());
        var fence = DatasetRetainedSourceAuthority.pinnedFence(version, logical, compiled.members(),
                compiled.relation(), ownerValidator);
        var read = new SnapshotRead(version, compiled.session().withSnapshotReadFence(fence),
                compiled.definition().query(), compiled.intent(), compiled.relation(), compiled.members(),
                ownerValidator, logical);
        var descriptor = compiled.context().context().deployment().descriptor();
        var history = new RetainedHistoryRead(read, compiled.context().restore(compiled.selector())
                .bind(historyDataset(key, Optional.of(manifestSha256))),
                compiled.selector(), compiled.context().context().connector(), descriptor,
                org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor));
        return new AuthorizedHistoryRead(history, compiled.context().context());
    }

    /**
     * Internal metadata preparation for an exact physical-locator Native page. Production callers must
     * still establish the ordinary Dataset read lease and exact Worker capability before dispatch.
     * This API does not activate a read, return a Flight endpoint or qualify additional storage formats.
     */
    @org.pangrova.common.api.annotation.Internal
    DatasetPhysicalManifestCursor qualificationManifest(Key key, String manifestSha256, QuerySession caller,
            Optional<String> expectedPlanSha256, Consumer<SnapshotRead> requireCohort, boolean privatePhysical) {
        try (var operation = caller.queryAuthority().orElseThrow().enterOperation()) {
            var read = snapshotRead(key, caller, manifestSha256, privatePhysical, privatePhysical);
            if (read.derivedAuthority().isPresent()) {
                throw invalid("Ordinary paged derived authority does not qualify physical manifest delivery");
            }
            requireCohort.accept(read);
            if (caller.queryAuthority().orElseThrow().isClosed()) {
                throw invalid("Dataset physical metadata query closed during compilation");
            }
            if (read.members().size() > 1) return vectorManifest(read, expectedPlanSha256);
            return switch (locatorDomain(read)) {
                case OBJECT_REVISION -> physicalManifest(read, expectedPlanSha256);
                case MANIFEST_PARTITION -> partitionManifest(read, expectedPlanSha256);
            };
        }
    }

    static ExactSourceLocatorKind locatorDomain(SnapshotRead read) {
        return org.pangrova.protocol.source.ExactSourceReadContract.locatorKind(
                read.version().definition().source().format());
    }

    /** The read service already owns the guarded compilation and its durable read lease. */
    DatasetPhysicalSplitManifest.StoredPlan physicalManifest(SnapshotRead read, Optional<String> expectedPlanSha256) {
        return physicalManifestPlanner.prepare(read, clock, expectedPlanSha256);
    }

    /** The private page dispatch already holds its admitted read operation and durable lease. */
    DatasetNativePartitionPlan.Stored partitionManifest(SnapshotRead read, Optional<String> expectedPlanSha256) {
        return partitionManifestPlanner.prepare(read, clock, expectedPlanSha256);
    }

    DatasetVectorPhysicalManifest.Stored vectorManifest(SnapshotRead read, Optional<String> expectedPlanSha256) {
        return vectorManifestPlanner.prepare(read, clock, expectedPlanSha256);
    }

    private static ConnectorReadSelection exactSelection(AuthorizedRelation relation, SourceSelector selector) {
        return exactScan(relation, selector).readBinding().orElseThrow();
    }

    private static SplitSourceDescriptor exactScan(AuthorizedRelation relation, SourceSelector selector) {
        var scans = relation.sources().stream()
                .filter(scan -> scan.qualifiedName().equals(selector.name().toString())).toList();
        if (scans.size() != 1) throw invalid("Dataset compilation differs from its exact source set");
        var scan = scans.get(0);
        var binding = scan.readBinding().orElseThrow(
                () -> invalid("Dataset snapshot has no exact connector read binding"));
        if (binding.snapshotId().isEmpty() || binding.snapshotId().orElseThrow() != selector.snapshotId()) {
            throw invalid("Dataset selected connector snapshot differs from its definition");
        }
        return scan;
    }

    private static String vectorFingerprint(Definition definition, TrainingDatasetVersion catalogVersion,
            Intent intent, List<DatasetSourceHold> members) {
        return TrainingDatasetLifecycleStore.publishedVectorManifest(definition, catalogVersion, intent,
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), members);
    }

    private static String snapshotFingerprint(Definition definition, TrainingDatasetVersion catalogVersion,
            Intent intent, String sourceReadIdentity) {
        return TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, catalogVersion, intent.principal(),
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), sourceReadIdentity);
    }

    private GenerationManifest manifest(Version version) {
        var export = version.export().orElseThrow();
        var manifest = exports.manifest().apply(version).orElseThrow(
                () -> invalid("Training Dataset durable export manifest is unavailable"));
        if (!manifest.jobId().equals(export.jobId())
                || !manifest.tenantId().equals(version.definition().key().id().tenantId())
                || !manifest.artifactId().equals(export.artifactId())
                || !manifest.generation().equals(export.generation())
                || !manifest.sourceSnapshot().equals(version.definition().source().snapshot())
                || !manifest.sourceId().equals(version.definition().source().id())) {
            throw invalid("Training Dataset durable export manifest identity differs");
        }
        return manifest;
    }

    private Version requireVersion(Key key) {
        return lifecycle.find(key).orElseThrow(() -> invalid("Training Dataset version does not exist"));
    }

    private TrainingDatasetVersion requireOwner(Key key, QuerySession session) {
        String principal = principal(session);
        if (!key.id().tenantId().equals(session.tenantId())) {
            throw denied();
        }
        var version = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow(
                () -> invalid("Training Dataset version does not exist"));
        if (!principal.equals(version.ownerPrincipal())) {
            throw denied();
        }
        return version;
    }

    private void authorizeTarget(Key key, QuerySession session) {
        var id = key.id();
        access.checkCanAlterTable(session.userIdentity(), id.catalogName(), id.schemaName(), id.datasetName());
    }

    private List<TrainingDatasetLifecycleStore.SourceHoldStatus> authorizePublicSources(Version version,
            TrainingDatasetVersion logical, QuerySession session) {
        if (DatasetTypedMaterializedQualification.inventory(logical).isPresent()) {
            throw invalid("Private typed Dataset qualification has no public publication or read route");
        }
        if (TrainingDatasetDefinitionValidator.isDeclaredPartition(logical)) {
            throw invalid("Declared partition has no ordinary Dataset publication or read route");
        }
        if (DatasetRealtimeHistorySelector.fromDefinition(logical).isPresent()) {
            throw invalid("Private retained event history has no ordinary Dataset publication or read route");
        }
        var members = authorizeSource(version, logical, session);
        authorizeTarget(version.definition().key(), session);
        if (version.definition().privateSingletonQualification()) {
            throw invalid("Private singleton Dataset qualification has no public publication or read route");
        }
        if (typedMaterialized(logical.schemaJson(), version.definition().strategy())) {
            requireTypedDefinitionInventory(logical.definitionJson(), sources(members), version.definition().key());
        }
        if (version.definition().publicMaterializedVector(members.size())) {
            requirePublicMaterializedSources(sources(members));
        } else if (members.size() > 1 && !version.definition().publicSnapshotVector()) {
            throw invalid("Multi-source Dataset reads are not yet qualified for this private definition");
        }
        return members;
    }

    private static boolean typedMaterialized(String schemaJson, TrainingDatasetReadStrategy strategy) {
        if (strategy != TrainingDatasetReadStrategy.MATERIALIZED) return false;
        var schema = CanonicalJsonMapper.readValueUnchecked(schemaJson, com.fasterxml.jackson.databind.JsonNode.class);
        for (var value : schema) {
            if (value.isTextual() && TrainingDatasetVectorProjection.declared(value.textValue())) return true;
        }
        return false;
    }

    private static boolean typedJob(GenerationJob job) {
        return job.dependencySet().tabularInputs().flatMap(inputs -> inputs.logicalTypesSha256()).isPresent();
    }

    private static void requireTypedCompilation(AuthorizedRelation compiled, int sourceCount, boolean physicalTyped,
            boolean qualifiedShuffle) {
        if (sourceCount == 2 && qualifiedShuffle) {
            DurableTabularExportPlanner.typedOutputColumns(compiled,
                    DurableTabularExportPlanner.trainingOutputSchema(compiled), false, true);
            return;
        }
        if (sourceCount != 1 || (!physicalTyped
                && !FeatureExportStageGraph.consumesGeneratedInputs(compiled.stageGraph()))) {
            throw invalid("Typed Dataset requires its original singleton generated input");
        }
        DurableTabularExportPlanner.typedOutputColumns(compiled,
                DurableTabularExportPlanner.trainingOutputSchema(compiled), true);
    }

    private String requireTypedVersionInventory(Version version, List<Source> sources) {
        var key = version.definition().key();
        var logical = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow(() ->
                invalid("Private typed qualification lost its original logical definition"));
        return requireTypedDefinitionInventory(logical.definitionJson(), sources, key);
    }

    private Optional<DatasetTypedMaterializedQualification.IndependentTarget> independentTarget(Version version) {
        var key = version.definition().key();
        return DatasetTypedMaterializedQualification.independentTarget(
                catalog.findTrainingDataset(key.id(), key.version()).orElseThrow());
    }

    private String requireTypedDefinitionInventory(String canonical, List<Source> sources, Key key) {
        var independent = DatasetTypedMaterializedQualification.independentTarget(canonical);
        if (independent.isPresent()) {
            String sourceScheme = independent.orElseThrow().ossSource() ? "oss" : "s3";
            if (sources.size() != 1 || !sourceScheme.equals(java.net.URI.create(sources.get(0).location()).getScheme())
                    || TrainingDatasetSourceRetention.name(sources.get(0)).catalog().equals(key.id().catalogName())
                    || !independent.orElseThrow().binding().equals(planner.exactTypedTarget(
                            key.id().catalogName(), key.id().tenantId(), independent.orElseThrow().oss()))) {
                throw invalid("Independent typed Dataset requires its exact enrolled target deployment");
            }
            var cohort = sources.stream().map(SourceVersion::from).toList();
            return (independent.orElseThrow().ossSource() ? servingPolicy.typedIcebergOssInventory(cohort)
                    : independent.orElseThrow().oss() ? servingPolicy.typedIndependentOssInventory(cohort)
                    : servingPolicy.typedIndependentS3Inventory(cohort))
                    .orElseThrow(() -> invalid("Independent typed Dataset requires its signed storage-pair release"));
        }
        var candidate = DatasetTypedMaterializedQualification.inventory(canonical);
        if (candidate.isEmpty()) return requireTypedMaterializedSources(sources);
        if (sources.size() != 1 || !"s3".equals(java.net.URI.create(sources.get(0).location()).getScheme())
                || !servingPolicy.matchesObservedTypedCandidate(candidate.orElseThrow(), sources.get(0).format())) {
            throw invalid("Private typed qualification differs from its observed exact original inventory");
        }
        return candidate.orElseThrow();
    }

    private java.util.Set<String> typedOssWorkers(Version version, List<Source> sources) {
        var target = independentTarget(version);
        if (target.filter(value -> value.oss() || value.ossSource()).isEmpty()) return java.util.Set.of();
        var cohort = sources.stream().map(SourceVersion::from).toList();
        var workers = target.orElseThrow().ossSource() ? servingPolicy.typedIcebergOssWorkers(cohort)
                : servingPolicy.typedIndependentOssWorkers(cohort);
        if (workers.isEmpty()) throw invalid("Typed OSS target lacks its signed Worker cohort");
        return workers;
    }

    /** Durable task placement uses the same immutable version and currently signed provider-pair owner. */
    public java.util.Set<String> typedOssWorkers(GenerationJob job) {
        if (!typedJob(job)) return java.util.Set.of();
        var version = requireExportVersion(job);
        return typedOssWorkers(version, sources(lifecycle.sourceHolds(version.definition().key())));
    }

    private String requireTypedMaterializedSources(List<Source> sources) {
        if (sources.isEmpty() || sources.size() > 2 || sources.stream().anyMatch(source ->
                !"s3".equals(java.net.URI.create(source.location()).getScheme()))) {
            throw invalid("Typed materialized Dataset requires its independently qualified exact S3 sources");
        }
        return servingPolicy.typedMaterializedInventory(sources.stream().map(SourceVersion::from).toList())
                .orElseThrow(() -> invalid("Typed materialized Dataset requires its independently qualified release"));
    }

    private static List<Source> sources(List<SourceHoldStatus> members) {
        return members.stream().map(member -> member.hold().source()).toList();
    }

    private Optional<String> publicMaterializedInventory(List<Source> sources) {
        if (sources.stream().anyMatch(source -> !"s3".equals(java.net.URI.create(source.location()).getScheme()))) {
            return Optional.empty();
        }
        return servingPolicy.publicMaterializedInventory(sources.stream().map(SourceVersion::from).toList());
    }

    private void requirePublicMaterializedSources(List<Source> sources) {
        if (publicMaterializedInventory(sources).isEmpty()) {
            throw invalid("Public materialized Dataset requires its qualified exact S3 release deployment");
        }
    }

    private List<TrainingDatasetLifecycleStore.SourceHoldStatus> authorizeSource(Version version,
            TrainingDatasetVersion logical, QuerySession session) {
        return DatasetRetainedSourceAuthority.requireSelect(version, logical, lifecycle.sourceHolds(
                version.definition().key()), source -> access.checkCanSelectFromTable(session.userIdentity(),
                        source.catalog(), source.schema(), source.table()));
    }

    private QuerySession sourceSession(QuerySession session, TrainingDatasetDefinitionValidator.Definition definition) {
        return sourceSession(session, definition, source -> access.checkCanSelectFromTable(
                session.userIdentity(), source.catalog(), source.schema(), source.table()));
    }

    private static QuerySession sourceSession(QuerySession session, TrainingDatasetDefinitionValidator.Definition definition,
            java.util.function.Consumer<org.pangrova.connector.api.metadata.table.QualifiedTableName> authorize) {
        var snapshots = new HashMap<String, Long>();
        for (var selector : definition.sources()) {
            var source = selector.name();
            authorize.accept(source);
            if (snapshots.putIfAbsent(selector.plannerKey(), selector.snapshotId()) != null) {
                throw invalid("Dataset source selectors collide in the authenticated planner");
            }
        }
        var primary = definition.primary().name();
        var properties = new HashMap<>(session.sessionProperties());
        properties.put("catalog", primary.catalog());
        properties.put("schema", primary.schema());
        return session.withSessionProperties(properties).withSourceSnapshots(Map.copyOf(snapshots));
    }

    /** Resolves a SQL dataset name in the authenticated tenant and session namespace. */
    public static Key key(Identifier name, long version, QuerySession session) {
        principal(session);
        var parts = name.parts();
        var catalog = session.sessionProperties().getOrDefault("catalog", "default");
        var schema = session.sessionProperties().getOrDefault("schema", "default");
        var id = switch (parts.size()) {
            case 3 -> new TrainingDatasetId(session.tenantId(), parts.get(0), parts.get(1), parts.get(2));
            case 2 -> new TrainingDatasetId(session.tenantId(), catalog, parts.get(0), parts.get(1));
            case 1 -> new TrainingDatasetId(session.tenantId(), catalog, schema, parts.get(0));
            default -> throw invalid("Training Dataset name must have one to three parts");
        };
        return new Key(id, version);
    }

    private static RetainedEventDataset historyDataset(Key key, Optional<String> manifest) {
        var id = key.id();
        return new RetainedEventDataset(id.tenantId(), id.catalogName(), id.schemaName(),
                id.datasetName(), key.version(), manifest);
    }

    private static String keyDigest(Key key) {
        var id = key.id();
        return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(
                List.of(id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), key.version())));
    }

    private static String principal(QuerySession session) {
        if (session == null || session.userIdentity() == null || session.userIdentity().principal() == null
                || session.userIdentity().principal().isBlank() || session.tenantId() == null
                || session.tenantId().isBlank()) {
            throw denied();
        }
        return session.userIdentity().principal();
    }

    private static PangrovaException denied() {
        return new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                "Training Dataset requires its authenticated owner");
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
