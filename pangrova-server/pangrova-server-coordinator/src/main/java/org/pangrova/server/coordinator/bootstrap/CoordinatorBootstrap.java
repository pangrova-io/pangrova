package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.protocol.task.admission.GeneratedInputWitnessTaskRole;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogBaselineInstaller;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;

import org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.protocol.catalog.IcebergEqualityReadQualification;
import org.pangrova.protocol.catalog.LanceOssBlobReadQualification;
import org.pangrova.server.bootstrap.MetaEnrollmentReadiness;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.protocol.transport.TransportServerLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import static org.pangrova.common.validation.Preconditions.checkNotNull;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

/**
 * Orchestrates the full Coordinator startup/shutdown sequence.
 * Delegates to sub-bootstraps: Observability → Metadata → Security → Modules → Query → HTTP → HA.
 * Shutdown runs in reverse order.
 */
public final class CoordinatorBootstrap {

    private final org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts
            nativeReadReceiptPorts =
            new org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts();

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorBootstrap.class);
    private static final java.time.Duration EXECUTION_OWNER_LEASE_TTL = java.time.Duration.ofSeconds(30);

    private final CoordinatorBootstrapConfig config;
    private final Path admissionStateDirectory;
    private final CoordinatorCompactionDeployment compactionDeployment;
    private final LanceRecordedCompactionDeployment.Startup lanceCompactionStartup;
    private final PaimonOriginalSdkWriteDeployment originalSdkWriteDeployment;
    private final IcebergOriginalSdkWriteDeployment originalIcebergWriteDeployment;
    private final CoordinatorQueryReleasePolicies releasePolicies;
    private CoordinatorOriginalResultRelease originalResultRelease;
    private CoordinatorOriginalAdaptiveRelease originalAdaptiveRelease;
    private volatile QueryBootstrap.PublicationServices publicationServices;
    private final org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorLifecycleAdmission lifecycle =
            new org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorLifecycleAdmission();
    private final CountDownLatch shutdownCompleted = new CountDownLatch(1);
    private final CoordinatorDataCatalog dataCatalog = new CoordinatorDataCatalog();

    private ProcessIncarnationStore processStore;
    private MetaExecutionAnchorStore metaExecutionAnchors;
    private MetaDeploymentSettings.CoordinatorIdentity metaDeployment;
    private MetaCatalogDeploymentProjection metaCatalogProjection;
    private ObjectLocation metaCatalogConfigLocation;
    private ObjectStoreAccessorProvider metaCatalogConfigAccessor;
    private ObjectLocation metaSourceFrameLocation;
    private ObjectStoreAccessorProvider metaSourceFrameAccessor;
    private MetaNativeSlotDeployment.Settings nativeSlotRole;
    void configureNativeSlots(MetaNativeSlotDeployment.Settings settings){
        if(!lifecycle.canConfigureStartup()||nativeSlotRole!=null || config.shuffleTlsConfig()==null
                ||config.internalAuthSecret()==null||config.internalAuthSecret().isBlank()
                ||(!settings.writer() && config.transport().fileCustodyPeerRoster().isEmpty()))throw new IllegalStateException("Native proof roles require explicit private mTLS provisioning");
        nativeSlotRole=java.util.Objects.requireNonNull(settings);
    }
    java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource.Verify> nativeSlotObserver(){
        return metaRuntime.nativeSlotObserver();
    }
    private ObjectLocation nativeProofReadLocation;
    private ObjectStoreAccessorProvider nativeProofReadAccessor;
    private MetaSqlSessionSettings metaSqlSessionSettings;
    private ObjectLocation metaQueryJournalLocation;
    private ObjectStoreAccessorProvider metaQueryJournalAccessor;
    private CoordinatorMetaRuntime metaRuntime;
    private SecretResolver secretResolver;
    private ObservabilityBootstrap observability;
    private MetadataBootstrap metadataBootstrap;
    private PluginConnectorHandleFactory connectorHandleFactory;
    private NativeDatasetControlBootstrap nativeDatasetControl;
    @javax.annotation.concurrent.GuardedBy("this")
    private IcebergEqualityReadQualification icebergEqualityRead;
    private org.pangrova.protocol.catalog.IcebergMixedReadQualification icebergMixedRead;
    private org.pangrova.protocol.catalog.ExternalLanceReadQualification externalLanceRead;

    synchronized void configureExternalLanceRead(org.pangrova.protocol.catalog.ExternalLanceReadQualification role) {
        if (!lifecycle.canConfigureStartup() || externalLanceRead != null || !config.role().isQuery()) {
            throw new IllegalStateException("External Lance requires its durable Coordinator at startup");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("External Lance requires authenticated private task custody");
        }
        config.requireAuthenticatedTenancy();
        nativeReadReceiptPorts.bindExternalLanceRead(java.util.Objects.requireNonNull(role));
        externalLanceRead = role;
    }
    private org.pangrova.protocol.catalog.ExternalPaimonReadQualification externalPaimonRead;

    synchronized void configureExternalPaimonRead(org.pangrova.protocol.catalog.ExternalPaimonReadQualification role) {
        if (!lifecycle.canConfigureStartup() || externalPaimonRead != null || !config.role().isQuery()) {
            throw new IllegalStateException("External Paimon requires its durable Coordinator at startup");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("External Paimon requires authenticated private task custody");
        }
        config.requireAuthenticatedTenancy();
        externalPaimonRead = java.util.Objects.requireNonNull(role);
    }
    private org.pangrova.protocol.catalog.LanceOssOverwriteQualification lanceOssOverwrite;
    private org.pangrova.protocol.catalog.LanceOssStableMutationQualification lanceOssStableMutation;
    private java.util.Optional<IcebergCompactionCatalogs> icebergCompactionCatalogs = java.util.Optional.empty();
    private org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease<
            org.pangrova.protocol.catalog.PaimonCatalogFormat> paimonFormatLease;
    private SecurityBootstrap security;
    private ModuleIntegrationBootstrap moduleBootstrap;
    private QueryBootstrap query;
    private IcebergCompactionObservation icebergCompactionObservation = IcebergCompactionObservation.none();
    private CoordinatorRetainedStageFileDeployment retainedStageFileRead;
    private CoordinatorNativeIndexRetirementDeployment nativeIndexRetirement;
    private MetaNativeIndexRetirementReconcile metaNativeRetirement;
    private CoordinatorNativeIndexOutputDeployment nativeIndexOutput;
    private volatile CoordinatorGeneratedAnnModelDeployment generatedAnnModel;
    private CoordinatorBlobExtentDeployment blobExtent;
    private volatile CoordinatorNativeIndexReadDeployment generatedAnnIndexReader;
    private IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;
    private CoordinatorGeneratedValuesReadDeployment generatedValuesRead;
    private CoordinatorGeneratedValuesOutputDeployment generatedValuesOutput;
    private HttpBootstrap http;
    private HighAvailabilityBootstrap ha;
    private org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection maintenanceLeaderElection;
    private MaintenanceLeadershipBootstrap maintenanceLeadership;
    private BranchTtlCleanupTask branchTtlCleanupTask;
    private org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority executionAuthority;

    /** Installs the process membership authority before startup. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void configureMetaDeployment(MetaDeploymentSettings.CoordinatorIdentity selected) {
        if (!lifecycle.canConfigureStartup() || metaDeployment != null) {
            throw new IllegalStateException("Coordinator Meta deployment must be configured once before startup");
        }
        var settings = java.util.Objects.requireNonNull(selected, "selected").deployment();
        if (!java.util.Arrays.equals(settings.scopeId(),
                "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
            throw new IllegalArgumentException("Meta hosts must configure the exact selected initial root route");
        }
        if (selected.catalogConfigProvider().isPresent() && config.role() != CoordinatorDeploymentRole.QUERY) {
            throw new IllegalArgumentException(
                    "CatalogConfigProvider requires a dedicated Meta QUERY process without JDBC metadata");
        }
        if (selected.semanticDefinitionProvider().isPresent() && config.role() != CoordinatorDeploymentRole.QUERY) {
            throw new IllegalArgumentException(
                    "SemanticDefinitionProvider requires a dedicated Meta QUERY process without JDBC metadata");
        }
        if (selected.qualityResultProvider().isPresent() && !config.role().isQuery()) {
            throw new IllegalArgumentException(
                    "QualityResultProvider requires a Meta query process without JDBC metadata");
        }
        if (config.role().isQuery()) {
            var training = new MetaTrainingDatasets(() -> metaRuntime,
                    () -> metaSourceFrameLocation == null || metaSourceFrameAccessor == null ? null
                            : new MetaSourceObjects(metaSourceFrameLocation, metaSourceFrameAccessor));
            var features = new MetaFeatureCatalog(() -> metaRuntime, training);
            dataCatalog.publish(new CoordinatorDataCatalog.Stores(features, features, training));
        }
        metaDeployment = selected;
        metaCatalogProjection = new MetaCatalogDeploymentProjection();
    }

    /** Installs the dedicated Meta SQL session role credentials; explicit Meta mode requires them. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void configureMetaSqlSession(MetaSqlSessionSettings settings) {
        if (!lifecycle.canConfigureStartup() || metaDeployment == null || metaSqlSessionSettings != null) {
            throw new IllegalStateException(
                    "Coordinator Meta SQL session credentials must be configured once before Meta startup");
        }
        metaSqlSessionSettings = java.util.Objects.requireNonNull(settings, "settings");
    }

    /** Selects parsed deployment routes. Provider ownership begins inside startup's rollback boundary. */
    synchronized void configureMetaObjectLocations(ObjectLocation journal,
            java.util.Optional<ObjectLocation> catalog, java.util.Optional<ObjectLocation> frames) {
        if (!lifecycle.canConfigureStartup() || metaDeployment == null || metaQueryJournalLocation != null
                || metaCatalogConfigLocation != null || metaSourceFrameLocation != null) {
            throw new IllegalStateException("Meta object routes must be selected once before startup");
        }
        java.util.Objects.requireNonNull(catalog, "catalog");
        java.util.Objects.requireNonNull(frames, "frames");
        if (metaDeployment.qualityResultProvider().isPresent() && config.role().isMaintenance() && catalog.isEmpty()) {
            throw new IllegalArgumentException(
                    "Scheduled Meta queries require the meta.catalog-config-provider.storage.* read route");
        }
        metaQueryJournalLocation = java.util.Objects.requireNonNull(journal, "journal");
        metaCatalogConfigLocation = catalog.orElse(null);
        metaSourceFrameLocation = frames.orElse(null);
    }

    /** Installs the sole configured exact versioned query journal provider route. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void configureMetaQueryJournalProvider(ObjectLocation location,
            ObjectStoreAccessorProvider accessorOwner) {
        if (!lifecycle.canConfigureStartup() || metaDeployment == null || metaQueryJournalLocation != null) {
            throw new IllegalStateException(
                    "Coordinator Meta query journal provider must be configured once before Meta startup");
        }
        java.util.Objects.requireNonNull(location, "location");
        java.util.Objects.requireNonNull(accessorOwner, "accessorOwner");
        if (accessorOwner.storageType() != location.profile().type()) {
            throw new IllegalArgumentException(
                    "Query journal accessor differs from its configured provider route");
        }
        metaQueryJournalLocation = location;
        metaQueryJournalAccessor = accessorOwner;
    }

    /** Installs the sole configured exact versioned catalog config provider route for verified baselines. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void configureMetaCatalogConfigProvider(ObjectLocation location,
            ObjectStoreAccessorProvider accessorOwner) {
        if (!lifecycle.canConfigureStartup() || metaDeployment == null || metaCatalogConfigLocation != null) {
            throw new IllegalStateException(
                    "Coordinator Meta catalog config provider must be configured once before Meta startup");
        }
        java.util.Objects.requireNonNull(location, "location");
        java.util.Objects.requireNonNull(accessorOwner, "accessorOwner");
        if (accessorOwner.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Catalog config accessor differs from its configured provider route");
        }
        metaCatalogConfigLocation = location;
        metaCatalogConfigAccessor = accessorOwner;
    }

    /** Installs the sole configured exact versioned original source frame provider route. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void configureMetaSourceFrameProvider(ObjectLocation location,
            ObjectStoreAccessorProvider accessorOwner) {
        if (!lifecycle.canConfigureStartup() || metaDeployment == null || metaSourceFrameLocation != null) {
            throw new IllegalStateException(
                    "Coordinator Meta source frame provider must be configured once before Meta startup");
        }
        java.util.Objects.requireNonNull(location, "location");
        java.util.Objects.requireNonNull(accessorOwner, "accessorOwner");
        if (accessorOwner.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Source frame accessor differs from its configured provider route");
        }
        metaSourceFrameLocation = location;
        metaSourceFrameAccessor = accessorOwner;
    }

    public void configureNativeProofReader(ObjectLocation location) {
        if (!lifecycle.canConfigureStartup() || nativeProofReadLocation != null) {
            throw new IllegalStateException("Configure the dedicated read-only native proof route once before startup");
        }
        nativeProofReadLocation = java.util.Objects.requireNonNull(location);
    }

    private MetaLancePublication.PrepareTransport nativePrepareTransport;

    /** Package-local embedding seam; never a runtime configuration or authorization override. */
    void configureNativePrepareTransport(MetaLancePublication.PrepareTransport transport) {
        if (!lifecycle.canConfigureStartup() || nativePrepareTransport != null) {
            throw new IllegalStateException("Original Native transport must be selected once before startup");
        }
        nativePrepareTransport = java.util.Objects.requireNonNull(transport);
    }

    /**
     * Installs the read-only original compaction observation of this process. The default reports nothing;
     * an observer never acquires authority and is selected once before startup.
     */
    synchronized void configureIcebergCompactionObservation(IcebergCompactionObservation observation) {
        var selected = java.util.Objects.requireNonNull(observation);
        if (query != null) {
            query.configureIcebergCompactionObservation(selected);
            return;
        }
        if (!lifecycle.canConfigureStartup() || icebergCompactionObservation.present()) {
            throw new IllegalStateException("Iceberg compaction observation must be selected once before startup");
        }
        icebergCompactionObservation = selected;
    }

    public CoordinatorBootstrap(CoordinatorBootstrapConfig config) {
        this(config, null);
    }

    /** Configures the durable local ownership domain for Coordinator-hosted statements. */
    public CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory) {
        this(config, admissionStateDirectory, null);
    }

    /** Embedding with an explicitly qualified stage transport and real Worker placement policy. */
    public CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment) {
        this(config, admissionStateDirectory, compactionDeployment, null, null, java.util.Optional.empty());
    }

    /** Independently qualified SYNC release on the same original, durable query host. */
    public CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment, PaimonOriginalSdkWriteDeployment ordinaryWrites,
            IcebergOriginalSdkWriteDeployment icebergWrites,
            java.util.Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites) {
        this(config, admissionStateDirectory, compactionDeployment, ordinaryWrites, icebergWrites,
                new CoordinatorQueryReleasePolicies(synchronousGeneratedWrites, java.util.Optional.empty()));
    }

    CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment, PaimonOriginalSdkWriteDeployment ordinaryWrites,
            IcebergOriginalSdkWriteDeployment icebergWrites, CoordinatorQueryReleasePolicies releasePolicies) {
        this(config, admissionStateDirectory, compactionDeployment, ordinaryWrites, icebergWrites, releasePolicies,
                null);
    }

    CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment, PaimonOriginalSdkWriteDeployment ordinaryWrites,
            IcebergOriginalSdkWriteDeployment icebergWrites, CoordinatorQueryReleasePolicies releasePolicies,
            LanceRecordedCompactionDeployment.Startup lanceCompactionStartup) {
        this.config = checkNotNull(config, "config must not be null");
        if (admissionStateDirectory != null && admissionStateDirectory.toString().isBlank()) {
            throw new IllegalArgumentException("Coordinator admission state directory must not be blank");
        }
        if (compactionDeployment != null && !config.role().isQuery()) {
            throw new IllegalArgumentException("Qualified compaction requires the Coordinator query owner");
        }
        this.admissionStateDirectory = admissionStateDirectory;
        this.compactionDeployment = compactionDeployment;
        if (lanceCompactionStartup != null
                && (compactionDeployment == null || compactionDeployment.lancePlanning().isPresent())) {
            throw new IllegalArgumentException("Lance COMPACT needs one unextended qualified Coordinator deployment");
        }
        this.lanceCompactionStartup = lanceCompactionStartup;
        this.originalSdkWriteDeployment = ordinaryWrites;
        this.originalIcebergWriteDeployment = icebergWrites;
        this.releasePolicies = java.util.Objects.requireNonNull(releasePolicies, "releasePolicies");
        releasePolicies.externalMetadata().requireDeployment(config);
        if (externalPaimonRead != null && !releasePolicies.externalMetadata().present()) {
            throw new IllegalStateException("External Paimon reads require their original registered format");
        }
        releasePolicies.exactStage().ifPresent(stage -> {
            stage.requireDeployment(config);
            if (stage.frozenRead().isPresent() && compactionDeployment == null) {
                throw new IllegalArgumentException("Frozen FILE read requires the existing qualified Worker listener");
            }
        });
        releasePolicies.selectedOssPartition().ifPresent(ignored -> requireSelectedOssDeployment(config));
        releasePolicies.paimonSnapshotHistory().ifPresent(ignored -> requirePaimonSnapshotHistoryDeployment(config));
        if (releasePolicies.retainedOssBlob().isPresent() || releasePolicies.scalarPublication().isPresent()
                || releasePolicies.scalarRead().isPresent() || releasePolicies.searchPublication().isPresent()
                || releasePolicies.searchRead().isPresent()) {
            requireSelectedOssDeployment(config);
            if (config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalArgumentException("Qualified Dataset Workers require the custody peer roster");
            }
        }
        if ((releasePolicies.synchronousGeneratedWrites().isPresent()
                || releasePolicies.datasetPhysicalServing().isPresent()
                || releasePolicies.retainedRealtimeHistory().isPresent()
                || releasePolicies.realtimeEvents().present()
                || releasePolicies.generatedSource().isPresent()
                || !releasePolicies.externalRegistrations().isEmpty()) && !config.role().isQuery()) {
            throw new IllegalArgumentException("Qualified query releases require the query owner");
        }
        if ((ordinaryWrites != null || icebergWrites != null) && !config.role().isQuery()) {
            throw new IllegalArgumentException("Original SDK writes require the Coordinator query owner");
        }
    }

    private static void requireSelectedOssDeployment(CoordinatorBootstrapConfig config) {
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException(
                    "Selected OSS Dataset reads require an authenticated durable query owner");
        }
        config.requireAuthenticatedTenancy();
    }

    private static void requirePaimonSnapshotHistoryDeployment(CoordinatorBootstrapConfig config) {
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("Paimon snapshot history requires authenticated durable query control");
        }
        config.requireAuthenticatedTenancy();
    }

    /** Capture the selected locations and credentials together before opening any providers. */
    private record MetaStartup(MetaSqlSessionSettings credentials, ObjectLocation journal,
            ObjectLocation catalog, ObjectLocation sourceFrames) {}

    /** Starts configured subsystems and rolls back all owned resources if any phase fails. */
    public void start() {
        IcebergEqualityReadQualification equalityRead;
        org.pangrova.protocol.catalog.IcebergMixedReadQualification mixedRead;
        MetaStartup meta;
        synchronized (this) {
            lifecycle.beginStart();
            meta = new MetaStartup(metaSqlSessionSettings, metaQueryJournalLocation,
                    metaCatalogConfigLocation, metaSourceFrameLocation);
            equalityRead = icebergEqualityRead;
            mixedRead = icebergMixedRead;
        }
        boolean succeeded = false;
        try {
            startOwned(equalityRead, mixedRead, meta);
            succeeded = true;
        } finally {
            lifecycle.endStart(succeeded);
        }
    }

    private void startOwned(IcebergEqualityReadQualification equalityRead,
            org.pangrova.protocol.catalog.IcebergMixedReadQualification mixedRead, MetaStartup meta) {
        try {
            // An embedded host can already own explicit providers when deployment validation begins.
            CoordinatorLeaseBootstrap.requireMeta(config, metaDeployment != null);
            config.requireAuthenticatedTenancy();
            requireMetaSqlSessionConfiguration(meta);
            requireMetaQueryHost();
            openMetaObjectProviders(meta);
            LOG.info("event=coordinator_bootstrap_start coordinatorId={} role={}",
                    config.coordinatorId(), config.role());
            initSecretResolver();
            observability = new ObservabilityBootstrap(config);
            observability.start();
            bindExecutionAuthority();
            var process = processStore.identity();
            lifecycle.awaitEnrollment(() -> awaitMetaEnrollment(metaDeployment, process));
            startRoleSubsystems(meta);
            LOG.info("event=coordinator_bootstrap_completed coordinatorId={} role={}",
                    config.coordinatorId(), config.role());
        } catch (RuntimeException | Error failure) {
            // Executor joins must complete before the process lock can be released.
            boolean interrupted = Thread.interrupted();
            try {
                closeResources(failure);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
            throw failure;
        }
    }

    static void awaitMetaEnrollment(MetaDeploymentSettings.CoordinatorIdentity selected,
            ProcessIncarnationStore.Identity process) {
        try {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted before Coordinator Meta enrollment");
            }
            MetaEnrollmentReadiness.await(selected.enrollmentReadyDirectory(), process, selected.leafSha256(),
                    java.time.Duration.ofMinutes(10));
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Coordinator stopped while confirming Meta enrollment");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Coordinator Meta enrollment interrupted", interrupted);
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Coordinator Meta enrollment synchronization failed", failure);
        }
    }

    private void requireMetaQueryHost() {
        // The combined host consumes versioned catalog objects under its own maintenance term.
        // Dedicated catalog and semantic publication identities remain QUERY-only.
        if (!config.role().isQuery()) {
            throw new IllegalStateException("Meta queries require a serving Coordinator");
        }
        if (releasePolicies.realtimeEvents().present() && !config.realtimeEventIoBudget().enabled()) {
            throw new IllegalStateException("Qualified realtime event roles require the event I/O budget");
        }
        if (releasePolicies.generatedSource().isPresent()) {
            throw new IllegalStateException("Qualified generated source requires the durable metadata owner");
        }
        if (config.role().isMaintenance() && config.governanceEnabled()
                && metaDeployment.qualityResultProvider().isEmpty()) {
            throw new IllegalStateException("Scheduled governance requires a dedicated QualityResultProvider");
        }
        if (config.indexingEnabled() && !config.role().isMaintenance()
                && generation().flatMap(GenerationServices::indexes).isEmpty()
                || (config.ddlLeaderRoutingEnabled() && !config.role().isMaintenance())) {
            throw new IllegalStateException(
                    "Meta query serving excludes dedicated control and storage jobs");
        }
        if (!config.tenantEnabled() || !config.securityEnabled() || config.securityConfig() == null
                || !config.securityConfig().authenticatesClients() || config.securityConfig().queryPeerKey() == null) {
            throw new IllegalStateException(
                    "Dedicated Meta queries require authentication, tenant isolation and signed peer routing");
        }
    }

    /** One publication composition for SQL, Dataset exports and index readers, selected before startup. */
    synchronized void configurePublications(
            java.util.function.Function<MetaCatalogDeploymentProjection, QueryBootstrap.PublicationServices> owner) {
        if (!lifecycle.canConfigureStartup() || publicationServices != null || metaCatalogProjection == null) {
            throw new IllegalStateException("Publication services require one selected Meta deployment");
        }
        var selected = java.util.Objects.requireNonNull(owner.apply(metaCatalogProjection), "publication services");
        selected.generation().ifPresent(generation -> {
            generation.catalogs().requireDeploymentOwner(metaCatalogProjection);
            if (generation.indexes().isPresent() != config.indexingEnabled()) {
                throw new IllegalArgumentException("Index stores must match the configured Generation owner");
            }
        });
        publicationServices = selected;
    }

    private java.util.Optional<GenerationServices> generation() {
        return java.util.Optional.ofNullable(publicationServices)
                .flatMap(QueryBootstrap.PublicationServices::generation);
    }

    private void startRoleSubsystems(MetaStartup meta) {
        security = SecurityBootstrap.meta(config, () -> metaRuntime,
                java.util.Optional.of(new MetaIcebergPlanningRead(metaCatalogProjection, secretResolver)),
                java.util.Optional.ofNullable(externalLanceRead)
                        .map(role -> new MetaExternalLanceRead(role, metaCatalogProjection)));
        security.start();
        validateInternalAuthSecret();
        startModules();
        startQueryAndHttp(meta);
        LOG.info("event=shuffle_mode_configured shuffleMode={}", config.shuffleMode());
    }

    private void startQueryAndHttp(MetaStartup meta) {
        metaRuntime = openMetaRuntime(meta);
        if(nativeSlotRole!=null)metaRuntime.installNativeSlots(nativeSlotRole,config.shuffleTlsConfig(),config.internalAuthSecret(),()->connectorHandleFactory);
        ha = new HighAvailabilityBootstrap(config, executionAuthority, metaRuntime, observability.metricsProvider());
        startCatalogs(meta);
        if (config.indexingEnabled() && config.role().isMaintenance()) {
            moduleBootstrap.startMetaScalar(config, metadataBootstrap.catalogRegistry(), metaCatalogProjection,
                    observability.metricsProvider());
            if(nativeIndexRetirement!=null&&nativeIndexRetirement.metaDelegate().isPresent()){
                metaNativeRetirement=new MetaNativeIndexRetirementReconcile(this::metaRuntime,moduleBootstrap::tableMaintenanceLease,nativeIndexRetirement,secretResolver);
            }
        }
        generation().ifPresent(generation -> {
            generation.indexes().ifPresent(stores -> startRoleIndexing(generation, stores));
        });
        query = buildQueryBootstrap();
        query.configureMetaWorkerRegistry(metaRuntime.workerRegistry());
        query.configureMetaCatalogAuthority(security.metaCatalogAuthority(), metaCatalogProjection,
                java.util.Optional.ofNullable(meta.sourceFrames())
                        .map(route -> new MetaSourceObjects(route, metaSourceFrameAccessor)));
        if (nativeProofReadLocation != null) {
            if (nativeProofReadAccessor == null) {
                nativeProofReadAccessor = ObjectStoreProviders.openExplicit(nativeProofReadLocation.profile());
            }
            query.configureNativeProofReader(new MetaIcebergNativeMembership(
                    nativeProofReadLocation, nativeProofReadAccessor, 64L * 1024 * 1024 * 1024));
        }
        query.configureCompactionCustody(admissionStateDirectory);
        var anchors = originalAnchors();
        if (!releasePolicies.externalRegistrations().isEmpty() || releasePolicies.externalMetadata().present()) {
            var registration = MetaExternalRegistrationTask.Deployment.enroll(
                    releasePolicies.externalRegistrations(), java.time.Duration.ofSeconds(config.queryTimeoutSeconds()),
                    externalRegistrationDependencies(), () -> query.workerManager().getActiveWorkers(),
                    () -> new NativeDatasetControlClient(config.internalAuthSecret()));
            if (releasePolicies.externalMetadata().present()) {
                registration = registration.withMetadata(observation -> externalMetadataControl(selected -> {
                    if (!selected.equals(observation.deployment())) throw MetaExternalMetadata.denied();
                    return observation;
                }));
            }
            query.configureExternalRegistrations(registration);
        }
        query.configureMetaSqlSessionStore(new MetaSqlSessionMembership(
                metaSqlSessionStore(metaRuntime, anchors::current),
                new MetaTenantMembership(metaRuntime.sourceCatalogAuthority(), metaRuntime::requireTenantReady)));
        var sharedJournal = metaQueryJournalPublisher(metaRuntime, meta.journal());
        query.configureMetaQueryJournal(new MetaQueryJournalLifecycle.Authority(
                sharedJournal, anchors::current,
                security.authenticationManager(),
                anchors::reserveCoordinatorStatement, anchors::recordCoordinatorExit));
        query.configureMetaTaskAuthority(metaRuntime::executionAuthorityEpoch,
                (tasks, writes) -> metaTaskSelectionEmitter(() -> metaRuntime, meta.sourceFrames(),
                        metaSourceFrameAccessor, tasks, writes, id -> query.queryManager().taskAdmissionState(id),
                        admissionStateDirectory, () -> maintenanceLeaderElection == null
                                ? java.util.OptionalLong.empty() : maintenanceLeaderElection.verifiedHeldEpoch(),
                        metaCatalogProjection, config.shuffleTlsConfig(), query::materializationPin));
        query.setNativeReadReceiptPorts(nativeReadReceiptPorts);
        if (nativeIndexOutput != null) query.configureNativeIndexOutput(nativeIndexOutput);
        if (generatedAnnIndexReader != null) query.configureNativeIndexReader(generatedAnnIndexReader);
        if (generatedAnnModel != null) {
            query.configureGeneratedAnn(this::requireGeneratedAnnQueryModel, this::measureGeneratedAnnModel);
        }
        var generatedOutput = snapshotGeneratedValuesOutput();
        if (generatedOutput != null) query.configureGeneratedValuesOutput(generatedOutput);
        var generatedRead = snapshotGeneratedValuesRead();
        if (generatedRead != null) query.configureGeneratedValuesRead(generatedRead.enrollment());
        var ossGeneratedSource = snapshotIcebergOssGeneratedSource();
        if (ossGeneratedSource != null) query.configureIcebergOssGeneratedSource(ossGeneratedSource);
        query.start(processStore.identity());
        var witnessRole = snapshotGeneratedInputWitnessRole();
        if (witnessRole != null) query.installGeneratedInputWitness(witnessRole);
        var originalRead = snapshotOriginalReadRelease();
        if (originalRead.result() != null) {
            query.installOrdinaryQueryContinuation(originalRead.result(), originalRead.compute());
        }
        if (retainedStageFileRead != null) {
            if (compactionDeployment == null) {
                throw new IllegalStateException("Retained FILE requires the existing authenticated stage listener");
            }
            query.installRetainedStageFileRead(retainedStageFileRead, nativeDatasetControl);
        }
        if (compactionDeployment != null) {
            query.prepareQualifiedCompactionRecovery();
        }
        java.util.function.Supplier<org.pangrova.coordinator.metadata.NativeDatasetControlClient> nativeControls =
                () -> new org.pangrova.coordinator.metadata.NativeDatasetControlClient(config.internalAuthSecret());
        metaRuntime.attachLancePublication(nativePrepareTransport == null
                ? new MetaLancePublication(metaRuntime, query.workerManager(), nativeControls)
                : new MetaLancePublication(metaRuntime, query.workerManager(), nativeControls, nativePrepareTransport));
        http = buildHttpBootstrap();
        int boundPort = http.bind();
        metaRuntime.attachWorkerManager(query.workerManager());
        metaRuntime.start(boundPort);
        // Resolve deployment bindings only after registration installs the verified roster.
        var installedCompaction = lanceCompactionStartup == null ? compactionDeployment
                : lanceCompactionStartup.activate(compactionDeployment, query, lanceCompactionCatalogs())
                        .withPaimonDynamicHash(compactionDeployment.paimonDynamicHash())
                        .withPaimonLookupMor(compactionDeployment.paimonLookupMor());
        ha.start(query);
        query.startCoordinationLoops();
        if (installedCompaction != null) {
            if (!installedCompaction.ordinaryIceberg().isEmpty()) {
                icebergCompactionCatalogs = java.util.Optional.of(IcebergCompactionCatalogs.managed(
                        installedCompaction.ordinaryIceberg(), metaCatalogProjection::getCatalogDescriptor,
                        connectorHandleFactory, secretResolver, query.compactionPages()));
            }
            var paimonTables = new MetaPaimonTables(security.metaCatalogAuthority(), metaCatalogProjection,
                    secretResolver, config.core().pluginDirectory());
            var paimon = new MetaPaimonCompactions(paimonTables, connectorHandleFactory, installedCompaction,
                    query.compactionPages());
            query.startQualifiedCompaction(installedCompaction, java.util.Optional.of(paimon),
                    icebergCompactionCatalogs, nativeDatasetControl);
        }
        boolean maintenance = config.role().isMaintenance();
        if (maintenance) {
            if (config.governanceEnabled()) {
                query.installMetaQualitySchedules(metaRuntime, verifiedQualityTerm(maintenanceLeaderElection));
            }
            if (config.streamingEnabled() && meta.sourceFrames() != null) {
                var cdc = new MetaScheduledCdc(metaRuntime, anchors,
                        sharedJournal, EXECUTION_OWNER_LEASE_TTL,
                        query.queryManager()::scheduledTenant, nativeDatasetControl);
                moduleBootstrap.installStreamDiscovery(metaRuntime, maintenanceLeaderElection::verifiedHeldEpoch,
                        new MetaSourceObjects(meta.sourceFrames(), metaSourceFrameAccessor), cdc, query);
            }
        }
        http.start();
        if (maintenance) {
            startMaintenanceLeadership();
            if (meta.sourceFrames() != null && metaSourceFrameAccessor != null) {
                query.startMetaMaterializationScheduler(maintenanceLeaderElection);
                query.startMetaGeneratedMaintenance(
                        () -> new MetaSourceObjects(meta.sourceFrames(), metaSourceFrameAccessor),
                        maintenanceLeaderElection);
            }
        }
    }

    private LanceRecordedCompactionDeployment.HostedCatalogs lanceCompactionCatalogs() {
        if (metadataBootstrap == null || connectorHandleFactory == null || nativeDatasetControl == null) {
            throw new IllegalStateException("Lance compaction requires the initialized serving catalog owner");
        }
        return new LanceRecordedCompactionDeployment.HostedCatalogs(metadataBootstrap.catalogRegistry(),
                connectorHandleFactory, secretResolver, descriptor -> nativeDatasetControl.meta()
                        .maintenance(descriptor, connectorHandleFactory, query.compactionStages()));
    }

    private QueryBootstrap buildQueryBootstrap() {
        releasePolicies.externalRegistrations().forEach(role ->
                role.requireDeployment(config, metaRuntime != null && metaExecutionAnchors != null));
        releasePolicies.externalMetadata().requireDurableOwner(
                metaRuntime != null && metaExecutionAnchors != null && metaCatalogProjection != null);
        if (releasePolicies.retainedRealtimeHistory().isPresent()) {
            config.requireAuthenticatedTenancy();
            if (metaRuntime == null || metaExecutionAnchors == null || metaSourceFrameLocation == null
                    || metaSourceFrameAccessor == null || ha.haService() == null
                    || config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalStateException("Retained event history requires its durable original mTLS read owner");
            }
        }
        var privatePaimonCreation = new MetaPaimonPrivateCreation();
        var paimonSourceAuthority = java.util.Optional
                .<org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority>of(
                        new MetaPaimonDatasets(metaRuntime, metaCatalogProjection, secretResolver,
                                config.core().pluginDirectory(), privatePaimonCreation));
        var result = new QueryBootstrap(config,
                observability.tracingProvider(), observability.metricsProvider(),
                security.accessControl(),
                metadataBootstrap, moduleBootstrap,
                java.util.Optional.ofNullable(publicationServices),
                config.shuffleMode() == org.pangrova.config.enums.ShuffleMode.REMOTE
                        ? java.util.Optional.of(originalAnchors()) : java.util.Optional.empty(),
                ha.haService(),
                secretResolver, dataCatalog.stores(), paimonSourceAuthority,
                releasePolicies, metaRuntime);
        result.configurePaimonPrivateCreation(privatePaimonCreation);
        result.configureIcebergCompactionObservation(icebergCompactionObservation);
        result.bindNativeCatalogs(nativeDatasetControl, connectorHandleFactory, () -> new MetaSourceObjects(
                java.util.Objects.requireNonNull(metaSourceFrameLocation,"Missing registered source frame policy"),
                java.util.Objects.requireNonNull(metaSourceFrameAccessor,"Missing registered source frame reader")));
        var blobRoles = snapshotBlobReadRoles();
        if (blobRoles.flight() != null) {
            if (dataCatalog.stores() == null || ha.haService() == null) {
                throw new IllegalStateException("Original Blob Flight requires the durable Dataset query owner");
            }
            result.configureBlobFlight(blobRoles.flight());
        }
        if (blobRoles.ossRest() != null) {
            if (dataCatalog.stores() == null || ha.haService() == null) {
                throw new IllegalStateException("Public OSS Blob requires the durable Dataset query owner");
            }
            result.configureOssBlobRest(blobRoles.ossRest());
        }
        if (blobRoles.ossFlight() != null) {
            result.configureOssBlobFlight(blobRoles.ossFlight());
        }
        var tensorRole = snapshotOssTensorRole();
        if (tensorRole != null) {
            if (dataCatalog.stores() == null || ha.haService() == null) {
                throw new IllegalStateException("Public OSS tensor requires the durable Dataset query owner");
            }
            result.configureOssTensor(tensorRole);
        }
        if (originalSdkWriteDeployment != null) {
            config.requireAuthenticatedTenancy();
            if (config.core().pluginDirectory().isEmpty() || config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalStateException("Original Paimon requires the private plugin and Worker enrollment");
            }
            result.setPaimonWriteDeployment(originalSdkWriteDeployment);
        }
        if (originalIcebergWriteDeployment != null) {
            config.requireAuthenticatedTenancy();
            if (config.core().pluginDirectory().isEmpty() || config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalStateException("Original Iceberg requires the private plugin and Worker enrollment");
            }
            result.setIcebergWriteDeployment(originalIcebergWriteDeployment);
        }
        return result;
    }

    org.pangrova.metadata.api.resolution.MetadataService restCatalog() {
        return metadataBootstrap == null ? null : metadataBootstrap.catalogMetadata();
    }

    private HttpBootstrap buildHttpBootstrap() {
        return new HttpBootstrap(config,
                observability.tracingProvider(), security.authenticationManager(),
                query.taskStatusReceiver(), query, query.workerManager(),
                moduleBootstrap.getCdcLifecycleManager(), this,
                new MetaWorkerCatalogLookup(metaRuntime, metaCatalogProjection,
                        java.util.Optional.ofNullable(originalSdkWriteDeployment),
                        java.util.stream.Stream.concat(
                                releasePolicies.externalRegistrations().stream()
                                        .map(role -> role.qualification().storage()),
                                java.util.Optional.ofNullable(externalLanceRead)
                                        .map(role -> org.pangrova.common.enums.StorageType.OSS).stream())
                                .collect(java.util.stream.Collectors.toUnmodifiableSet())));
    }

    org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource copySourceReadResource() {
        return query.copySourceReads().map(admissions ->
                new org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource(
                        admissions, ha.haService())).orElse(null);
    }

    /**
     * Files API tickets are issued only with durable metadata, an authorization provider, and
     * the shared secret that binds a descriptor to this cluster.
     */
    org.pangrova.server.coordinator.http.endpoint.file.FileSpaceFilesResource fileSpaceFilesResource() {
        var files = query.fileServices();
        if (files == null || query.accessControl() == null
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            return null;
        }
        var context = org.pangrova.file.access.FileSpaceAccessService.FileSpaceAccessContext.of(
                System.getProperty("pangrova.files.managed-storage-profile", ""),
                () -> getWorkerManager() == null ? java.util.List.of()
                        : getWorkerManager().getActiveWorkers().stream()
                                .map(worker -> "http://" + worker.host() + ":"
                                        + worker.httpPort())
                                .toList(),
                new org.pangrova.file.access.FileGrantAudit(query.auditEmitter()::emit),
                config.internalAuthSecret(),
                files.subjects());
        var access = new org.pangrova.file.access.FileSpaceAccessService(
                files.spaces(), files.profiles(), query.accessControl(), context);
        return new org.pangrova.server.coordinator.http.endpoint.file.FileSpaceFilesResource(
                access,
                new org.pangrova.file.access.FileUrlService(access,
                        org.pangrova.file.worker.WorkerFileClient.create(
                                config.internalAuthSecret())),
                new org.pangrova.server.coordinator.http.endpoint.file.StageFileUrlService(access));
    }

    org.pangrova.common.client.query.QueryOwnerEndpoint queryOwnerEndpoint(int httpPort) {
        return new org.pangrova.common.client.query.QueryOwnerEndpoint(config.coordinatorId(),
                ha.haService().getLocalIncarnation(), config.coordinatorTransportAdvertisedHost(), httpPort);
    }

    /** Stops admission and releases every owned subsystem in dependency order. */
    public void shutdown() {
        synchronized (this) {
            lifecycle.sealConfiguration();
        }
        lifecycle.close(() -> closeResources(null));
        shutdownCompleted.countDown();
    }

    /** Keeps the process entry point alive until owned resources finish shutdown. */
    public void awaitShutdown() throws InterruptedException {
        shutdownCompleted.await();
    }

    private void closeResources(Throwable primary) {
        try {
            if (processStore == null) closeOwnedResources();
            else processStore.closeAfterDrain(this::closeOwnedResources);
        } catch (RuntimeException | Error failure) {
            if (primary == null) throw failure;
            if (primary != failure) primary.addSuppressed(failure);
        }
    }

    private void closeOwnedResources() {
        if(metaNativeRetirement!=null)lifecycle.step("exact-native-index-retirement-drain",metaNativeRetirement::close);
        CoordinatorShutdownSequence.closeOwnedResources(lifecycle, new CoordinatorShutdownSequence.ShutdownOwners(
                query, ha, maintenanceLeadership, branchTtlCleanupTask,
                http, moduleBootstrap,
                nativeDatasetControl, metadataBootstrap, paimonFormatLease, connectorHandleFactory,
                executionAuthority, security, observability,
                metaRuntime, metaCatalogConfigAccessor, metaSourceFrameAccessor, metaQueryJournalAccessor,
                nativeProofReadAccessor));
    }

    private void initSecretResolver() {
        secretResolver = SecretResolverRegistry.discover(CoordinatorBootstrap.class.getClassLoader());
        LOG.info("event=phase_started phase=secret_resolver");
    }

    private void validateInternalAuthSecret() {
        if (config.securityEnabled()
                && config.securityConfig() != null
                && !config.securityConfig().bypassesAuthentication()) {
            String secret = config.internalAuthSecret();
            if (secret == null || secret.isBlank()) {
                throw new IllegalStateException(
                        "internalAuthSecret is required when security is enabled. "
                                + "Configure 'security.internalAuthSecret' in coordinator config.");
            }
        }
    }

    private ExternalLanceReleaseAuthority.Dependencies externalRegistrationDependencies() {
        return new ExternalLanceReleaseAuthority.Dependencies(
                id -> query.queryManager().getStateMachine(id),
                () -> query.queryDispatcher().workerSelector(),
                worker -> query.workerManager().getWorker(worker),
                (catalog, tenant) -> {
                    if (!lifecycle.isRunning() || !metaRuntime.registeredLeaseLive()
                            || !catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(tenant)
                            || metaCatalogProjection.getCatalogDescriptor(catalog.name())
                                    .filter(catalog::equals).isEmpty()) {
                        throw new SecurityException("External catalog deployment is no longer current");
                    }
                },
                original -> metaExecutionAnchors.current(original.executionId()).filter(
                        actual -> MetaExecutionGrants.sameGrant(original, actual)
                                && !actual.expiresAt().isBefore(original.expiresAt())).isPresent());
    }

    private ExternalTableMetadataControl externalMetadataControl(
            java.util.function.Function<org.pangrova.connector.api.metadata.SourceCatalogDeployment,
                    ExternalMetadataObservation> catalogs) {
        var owner = externalRegistrationDependencies();
        var checks = new ExternalRegistrationQuery.Dependencies(owner.queries(), owner.currentCatalog(),
                owner.currentExecution());
        var originalQueries = new ExternalRegistrationQuery(checks,
                java.time.Duration.ofSeconds(config.queryTimeoutSeconds()), java.time.Clock.systemUTC());
        var dependencies = new ExternalTableMetadataControl.Dependencies(
                () -> connectorHandleFactory, catalogs, secretResolver, originalQueries);
        var control = releasePolicies.externalMetadata().control(dependencies);
        if (externalPaimonRead != null) control.installPaimonRead(externalPaimonRead);
        return control;
    }

    private void startModules() {
        moduleBootstrap = new ModuleIntegrationBootstrap();
        moduleBootstrap.bindTableMaintenanceLease(MetaLeadershipLease.tables(this::metaAuthority));
        if (config.role().isMaintenance()) {
            var maintenanceLease = MetaLeadershipLease.maintenance(this::metaAuthority);
            maintenanceLeaderElection = org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection
                    .afterRegistration(maintenanceLease,
                            () -> MetaLeadershipLease.maintenanceHolder(metaRuntime.currentProcessFence()));
        }
        moduleBootstrap.startStreaming(config, () -> metaRuntime,
                () -> maintenanceLeaderElection == null
                        ? java.util.OptionalLong.empty() : maintenanceLeaderElection.verifiedHeldEpoch(),
                () -> metaSourceFrameLocation == null || metaSourceFrameAccessor == null ? null
                        : new MetaSourceObjects(metaSourceFrameLocation, metaSourceFrameAccessor));
        moduleBootstrap.startResilience(config);
        moduleBootstrap.startOperations(config);
    }

    private void startRoleIndexing(GenerationServices generation, IndexingBootstrap.Stores stores) {
        if (!config.role().isMaintenance()) {
            moduleBootstrap.startIndexQuery(stores.metadata(), observability.metricsProvider(), generation.jobs());
            if (moduleBootstrap.getIndexQueryBootstrap() == null) {
                throw new IllegalStateException("Selected index query authority did not start");
            }
            return;
        }
        var candidate = new IndexingBootstrap(config.baseIndexPath(), maintenanceLeaderElection,
                generation.jobs(), stores.router(), config.indexingConfig(), config.artifactPublicationSettings());
        moduleBootstrap.startIndexing(stores.metadata(), new MetaIndexBuildClaims(metaRuntime()), generation.catalogs(),
                observability.metricsProvider(), security.accessControl(), candidate, secretResolver);
        var indexing = moduleBootstrap.getIndexingBootstrap();
        if (indexing == null) {
            throw new IllegalStateException("configured durable indexing/publication failed to initialize");
        }
        indexing.wireExecutionAuthority(executionAuthority, new MetaGenerationJobs(() -> metaRuntime));
        if (nativeIndexOutput != null) {
            indexing.installNativeIndexOutput(nativeIndexOutput.proof(), nativeIndexOutput.geometry());
        }
        if (generatedAnnModel != null) {
            if (nativeIndexOutput == null || !config.role().isQuery()) {
                throw new IllegalStateException(
                        "Generated ANN requires a combined Coordinator and signed Native writer");
            }
            indexing.installGeneratedAnnInput(generation.publications(),
                    this::measureGeneratedAnnModel, java.util.Optional.ofNullable(snapshotGeneratedValuesRead())
                            .map(CoordinatorGeneratedValuesReadDeployment::enrollment));
        }

    }

    private void bindExecutionAuthority() {
        if (admissionStateDirectory == null || admissionStateDirectory.toString().isBlank()) {
            throw new IllegalStateException(
                    "Coordinator Meta membership requires coordinator.admission.state-directory");
        }
        processStore = ProcessIncarnationStore.open(admissionStateDirectory);
        processStore.claimAuthority("coordinator-statement");
        processStore.claimAuthority("coordinator-meta-membership");
        metaExecutionAnchors = new MetaExecutionAnchorStore(this::metaAuthority,
                CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS, processStore, id -> {
                    var manager = getQueryManager();
                    return manager == null ? null : manager.getStateMachine(id);
                });
        executionAuthority = new org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority(
                metaExecutionAnchors, config.coordinatorId(), processStore.identity().incarnationId(),
                EXECUTION_OWNER_LEASE_TTL);
    }

    /** Bind read approvals and original write registration to the same Coordinator task tracker. */
    static CoordinatorMetaTaskSelectionEmitter metaTaskSelectionEmitter(
            java.util.function.Supplier<CoordinatorMetaRuntime> runtime,
            ObjectLocation frameLocation, ObjectStoreAccessorProvider frameAccessor,
            org.pangrova.coordinator.task.CoordinatorTaskTracker taskTracker,
            org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker writeTracker,
            java.util.function.Function<String, org.pangrova.query.lifecycle.QueryStateMachine> states,
            Path admission) {
        return metaTaskSelectionEmitter(runtime, frameLocation, frameAccessor, taskTracker, writeTracker,
                states, admission, java.util.OptionalLong::empty, null, null, null);
    }

    private static CoordinatorMetaTaskSelectionEmitter metaTaskSelectionEmitter(
            java.util.function.Supplier<CoordinatorMetaRuntime> runtime,
            ObjectLocation frameLocation, ObjectStoreAccessorProvider frameAccessor,
            org.pangrova.coordinator.task.CoordinatorTaskTracker taskTracker,
            org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker writeTracker,
            java.util.function.Function<String, org.pangrova.query.lifecycle.QueryStateMachine> states,
            Path admission, java.util.function.Supplier<java.util.OptionalLong> maintenance,
            MetaCatalogDeploymentProjection catalogs, org.pangrova.coordinator.transport.ShuffleTlsConfig tls,
            java.util.function.BiFunction<org.pangrova.connector.api.query.ConnectorQueryAuthority,
                    org.pangrova.connector.api.metadata.SelectedTableRead,
                    org.pangrova.coordinator.materialization.MaterializationReadPins.Pin> materializationPins) {
        return new CoordinatorMetaTaskSelectionEmitter(runtime,
                new CoordinatorMetaOriginalSourceTaskRegistrar(frameLocation, frameAccessor, taskTracker, writeTracker),
                new CoordinatorReadTaskApproval(taskTracker, writeTracker, states, new CoordinatorReadTaskWindows(
                        new TaskWindowObjects(frameLocation, frameAccessor), admission, taskTracker),
                        maintenance, catalogs, tls, materializationPins));
    }

    private void requireMetaSqlSessionConfiguration(MetaStartup meta) {
        if (config.role().isMaintenance() && (meta.catalog() == null || meta.sourceFrames() == null)) {
            throw new IllegalStateException("Scheduled Meta queries require catalog and source frame storage routes");
        }
        if (meta.credentials() == null) {
            throw new IllegalStateException(
                    "Coordinator Meta mode requires explicit dedicated AuthenticationIssuer and "
                            + "QueryJournalProvider credentials (meta.client.authentication-issuer.*, "
                            + "meta.client.query-journal-provider.*)");
        }
        if (meta.journal() == null) {
            throw new IllegalStateException(
                    "Coordinator Meta mode requires meta.query-journal-provider.storage.* provider route");
        }
    }

    private void openMetaObjectProviders(MetaStartup meta) {
        if (metaDeployment.semanticDefinitionProvider().isPresent() && meta.sourceFrames() == null) {
            throw new IllegalStateException("SemanticDefinitionProvider requires an explicit source route");
        }
        if (metaDeployment.qualityResultProvider().isPresent() && meta.sourceFrames() == null) {
            throw new IllegalStateException("QualityResultProvider requires an explicit source route");
        }
        if (metaQueryJournalAccessor == null) {
            metaQueryJournalAccessor = ObjectStoreProviders.openExplicit(meta.journal().profile());
        }
        if (meta.catalog() != null && metaCatalogConfigAccessor == null) {
            metaCatalogConfigAccessor = ObjectStoreProviders.openExplicit(meta.catalog().profile());
        }
        if (meta.sourceFrames() != null && metaSourceFrameAccessor == null) {
            metaSourceFrameAccessor = ObjectStoreProviders.openExplicit(meta.sourceFrames().profile());
        }
    }

    private static MetaSqlSessionStore metaSqlSessionStore(CoordinatorMetaRuntime runtime,
            java.util.function.Function<String,
                    java.util.Optional<org.pangrova.execution.api.ownership.ExecutionAnchor>> anchors) {
        var issuer = runtime.sourceIssuerAuthority();
        var admission = new CoordinatorMetaSqlSessionAdmission(
                MetaQueryOwner.from(runtime), anchors,
                CoordinatorMetaSqlSessionAdmission.issuerClient(issuer));
        return new MetaSqlSessionStore(issuer, ignored -> java.util.Optional.empty(), admission);
    }

    private MetaQueryJournalPublisher metaQueryJournalPublisher(
            CoordinatorMetaRuntime runtime, ObjectLocation journal) {
        return new MetaQueryJournalPublisher(runtime, journal, metaQueryJournalAccessor);
    }

    private void startCatalogs(MetaStartup meta) {
        var owners = new MetaNativeDatasetAuthorities(metaRuntime, metaCatalogProjection,
                () -> maintenanceLeaderElection == null ? java.util.OptionalLong.empty()
                        : maintenanceLeaderElection.verifiedHeldEpoch(),
                security.metaCatalogAuthority(), () -> query.icebergServingReads(), config.core().pluginDirectory());
        nativeDatasetControl = new NativeDatasetControlBootstrap(config.internalAuthSecret(), () -> query,
                ha::haService, owners, secretResolver);
        releasePolicies.realtimeEvents().install(nativeDatasetControl);
        if (releasePolicies.retainedRealtimeHistory().isPresent()) {
            nativeReadReceiptPorts.bindRealtimeHistory(nativeDatasetControl::realtimeHistory);
        }
        var extent = snapshotBlobExtent();
        if (extent != null) nativeDatasetControl.installBlobExtent(extent);
        if (icebergEqualityRead != null) {
            nativeDatasetControl.installIcebergEqualityRead(icebergEqualityRead, nativeReadReceiptPorts);
        }
        if (icebergMixedRead != null) {
            nativeDatasetControl.installIcebergMixedRead(icebergMixedRead, nativeReadReceiptPorts);
        }
        releasePolicies.paimonSnapshotHistory().ifPresent(
                proof -> nativeDatasetControl.installPaimonSnapshotHistory(proof, nativeReadReceiptPorts));
        releasePolicies.paimonOssLogicalRead().ifPresent(
                proof -> nativeDatasetControl.installPaimonOssLogicalRead(proof, nativeReadReceiptPorts));
        releasePolicies.selectedOssPartition().ifPresent(nativeDatasetControl::installOriginalOssSelectedRead);

        var loader = getClass().getClassLoader();
        connectorHandleFactory = new PluginConnectorHandleFactory(loader, secretResolver,
                nativeDatasetControl::forCatalog, nativeDatasetControl::sourceForCatalog,
                config.core().pluginDirectory(), ignored -> java.util.Optional.empty(),
                ignored -> java.util.Optional.empty(), ignored -> java.util.Optional.empty(),
                owners::tables);
        metadataBootstrap = MetadataBootstrap.verified(metaCatalogProjection, connectorHandleFactory,
                new MetaTableMaintenanceStore(metaRuntime), generation().map(GenerationServices::catalogs),
                config.core().metadataCache().open(loader));
        var registry = metadataBootstrap.catalogRegistry();
        moduleBootstrap.setCatalogRegistry(registry);
        metaRuntime.configureCatalogBaselineInstaller(new MetaCatalogBaselineInstaller(
                metaCatalogProjection, registry, metadataBootstrap.metadataCache(),
                meta.catalog(), metaCatalogConfigAccessor));
    }

    private CoordinatorMetaRuntime openMetaRuntime(MetaStartup meta) {
        if (processStore == null) {
            throw new IllegalStateException("Coordinator Meta membership requires durable process identity");
        }
        return new CoordinatorMetaRuntime(metaDeployment, config.coordinatorId(),
                processStore.identity().incarnationId(), config.coordinatorTransportAdvertisedHost(),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment(
                        config.shuffleMode().name(),
                        config.shuffleMode() == org.pangrova.config.enums.ShuffleMode.REMOTE
                                ? config.featureFlags().shuffleProvider() : null),
                meta.credentials());
    }

    private MetaExecutionAnchorStore.Authority metaAuthority(
            org.pangrova.metastore.client.MetaCallDeadline workflow) {
        var runtime = metaRuntime;
        if (runtime == null) throw new IllegalStateException("Coordinator Meta runtime is not initialized");
        return runtime.executionAnchorAuthority(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS, workflow);
    }

    static java.util.function.Supplier<java.util.Optional<ScheduledQualityTerm>> scheduledQualityTerm(
            CoordinatorDeploymentRole role, org.pangrova.persistence.coordination.api.lease.DistributedLease lease,
            org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection election) {
        if (role != CoordinatorDeploymentRole.COMBINED || election == null
                || !(lease instanceof MetaLeadershipLease selected) || !selected.isMaintenance()) {
            return null;
        }
        return verifiedQualityTerm(election);
    }

    private static java.util.function.Supplier<java.util.Optional<ScheduledQualityTerm>> verifiedQualityTerm(
            org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection election) {
        java.util.Objects.requireNonNull(election, "maintenance election");
        return () -> {
            var epoch = election.verifiedHeldEpoch();
            return epoch.isEmpty() ? java.util.Optional.empty()
                    : java.util.Optional.of(new ScheduledQualityTerm(election.holderId(), epoch.orElseThrow()));
        };
    }

    private void startMaintenanceLeadership() {
        if (maintenanceLeaderElection == null) {
            throw new IllegalStateException(
                    "maintenance role requires an independent maintenance lease");
        }
        maintenanceLeadership = new MaintenanceLeadershipBootstrap(
                maintenanceLeaderElection, moduleBootstrap);
        maintenanceLeadership.start(config.governanceEnabled() || config.streamingEnabled()
                ? java.util.Optional.of(new MetaScheduledExecutionRecovery(this::metaAuthority))
                : java.util.Optional.empty());
    }

    private void startBranchCleanup() {
        if (metadataBootstrap == null) {
            LOG.info("event=phase_skipped phase=branch_ttl_cleanup reason=no_metadata");
            return;
        }
        try {
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogRegistry =
                    metadataBootstrap.catalogRegistry();
            branchTtlCleanupTask = new BranchTtlCleanupTask(catalogRegistry);
            LOG.info("event=phase_initialized phase=branch_ttl_cleanup state=leader_gated");
        } catch (Exception e) {
            LOG.warn("event=phase_failed phase=branch_ttl_cleanup error={}", e.getMessage(), e);
        }
    }

    // -- Accessors for testing and health checks --
    public boolean isStarted() { return lifecycle.isRunning(); }

    /** Submit on the running deployment's authenticated, exact-only preparation owner. */
    @org.pangrova.common.api.annotation.Internal
    public void submitExactStagePreparation(TrustedExactStageRelease owner, AuthenticationRequest authentication,
            StageImportRequest request) {
        var admission = exactStageAdmission(owner, authentication);
        admission.runtime().submitPrivateExact(admission.tenant(), admission.identity(), request);
    }

    /** Cancellation preserves the original durable drain and frozen-intent rules. */
    @org.pangrova.common.api.annotation.Internal
    public void cancelExactStagePreparation(TrustedExactStageRelease owner, AuthenticationRequest authentication,
            java.util.UUID importId) {
        var admission = exactStageAdmission(owner, authentication);
        admission.runtime().cancelPrivateExact(importId, admission.tenant(), admission.identity());
    }

    /** Private authenticated replay for one immutable never-selected Stage object; not an HTTP endpoint. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.Optional<org.pangrova.common.file.ExactObjectReclaimEvidence> retireDisplacedStageVersion(
            TrustedExactStageRelease owner, AuthenticationRequest authentication, java.util.UUID importId,
            java.util.UUID candidate) throws java.io.IOException {
        var admission = exactStageAdmission(owner, authentication);
        return admission.runtime().retireDisplaced(owner, importId, candidate, admission.tenant(),
                admission.identity());
    }

    private record StageAdmission(StageImportRuntime runtime, String tenant,
            org.pangrova.security.api.identity.UserIdentity identity) {}

    private StageAdmission exactStageAdmission(TrustedExactStageRelease owner, AuthenticationRequest authentication) {
        try (authentication) {
            if (!lifecycle.isRunning() || query == null) {
                throw new IllegalStateException("Exact FILE preparation requires a running query owner");
            }
            var runtime = query.exactStage(owner);
            var result = security.authenticationManager().authenticate(authentication);
            var identity = result.userIdentity();
            if (!result.success() || identity == null
                    || identity.principal() == null || identity.principal().isBlank()) {
                throw new AuthenticationRequiredException("Stage import requires an authenticated principal");
            }
            String tenant = requireActiveTenant(identity);
            return new StageAdmission(runtime, tenant, identity);
        }
    }
    String requireActiveTenant(org.pangrova.security.api.identity.UserIdentity identity) {
        return query.tenantResolver().requireActiveTenant(identity);
    }

    public int getHttpPort() { return http != null && http.httpServer() != null ? http.httpServer().getPort() : -1; }
    public QueryManager getQueryManager() { return query != null ? query.queryManager() : null; }
    public WorkerManager getWorkerManager() { return query != null ? query.workerManager() : null; }
    CoordinatorMetaRuntime metaRuntime() { return metaRuntime; }

    MetaCatalogDeploymentProjection originalCatalogs() {
        return java.util.Objects.requireNonNull(metaCatalogProjection, "Meta catalog deployment");
    }

    org.pangrova.security.authentication.AuthenticationManager originalAuthentication() {
        return java.util.Objects.requireNonNull(security.authenticationManager(), "Coordinator authentication");
    }

    MetaExecutionAnchorStore originalAnchors() {
        return java.util.Objects.requireNonNull(metaExecutionAnchors, "Meta execution authority");
    }

    int activeCatalogCount() {
        var runtime = metaRuntime;
        return runtime != null && runtime.readyLeaseLive() ? metaCatalogProjection.servingCount() : 0;
    }

    public TracingProvider getTracingProvider() {
        return observability != null ? observability.tracingProvider() : null;
    }
    public MetadataBootstrap getMetadataBootstrap() { return metadataBootstrap; }
    /** Internal embedding seam for explicit original-input qualification, not an HTTP endpoint. */
    org.pangrova.coordinator.query.execution.QueryDispatcher originalInputQualificationDispatcher() {
        return runningQuery().queryDispatcher();
    }

    QueryBootstrap runningQuery() {
        if (!lifecycle.isRunning() || query == null) {
            throw new IllegalStateException("Coordinator requires the running query owner");
        }
        return query;
    }
    /** Existing Native control owner for the internal retained-Blob qualification fixture. */
    org.pangrova.connector.api.metadata.NativeDatasetControlPlane originalInputQualificationStorage(
            org.pangrova.metadata.api.catalog.CatalogDescriptor catalog) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null) {
            throw new IllegalStateException("Original input qualification requires running Native control");
        }
        return nativeDatasetControl.forCatalog(catalog).orElseThrow();
    }

    org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource.Original indexSnapshotReferenceObserver() {
        if (security == null || metaCatalogProjection == null || secretResolver == null
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || !OrdinaryFileDeployment.readRoster(config.transport().fileCustodyPeerRoster().orElseThrow())
                        .indexReferenceObserver()) {
            throw new IllegalStateException("Independent original index reference observer is not enrolled");
        }
        return new MetaIndexSnapshotObserver(security.metaCatalogAuthority(), metaCatalogProjection, secretResolver);
    }

    void enrollDatasetWorkers(OrdinaryFileDeployment.Roster roster) {
        metaRuntime.lancePublication().enroll(roster);
        if (releasePolicies.paimonSnapshotHistory().isPresent()) {
            enrolledDatasetControl().enrollPaimonHistoryWorkers(roster);
        }
        releasePolicies.searchRead().ifPresent(proof ->
                enrolledDatasetControl().enrollSearchRead(proof, roster, nativeReadReceiptPorts));
        releasePolicies.searchPublication().ifPresent(pair -> enrolledDatasetControl().enrollSearch(pair, roster));
        releasePolicies.scalarRead().ifPresent(proof -> {
            var controls = enrolledDatasetControl();
            controls.enrollScalarRead(proof, roster, nativeReadReceiptPorts,
                    id -> query.queryManager().getStateMachine(id));
            security.metaCatalogAuthority().protectedLance().ifPresent(reader ->
                    reader.ordinary.bindOssReader(controls::currentOssScalarManifestReader));
        });
        releasePolicies.scalarPublication().ifPresent(pair -> enrolledDatasetControl().enrollScalarIndex(pair, roster));
        releasePolicies.retainedOssBlob().ifPresent(verified -> {
            String id = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.retainedBlobWorkerId(verified);
            enrolledDatasetControl().enrollRetainedOssBlob(verified, roster.requirePeer(id));
        });
    }

    /** Called only by the existing independent release owner after its actual Worker registration. */
    void installOriginalOssBlobReadRelease(
            org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.OriginalOssBlobReader qualification) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null) {
            throw new IllegalStateException("Original OSS read qualification requires running Native control");
        }
        nativeDatasetControl.installOriginalOssBlobRead(qualification);
    }

    /** Trusted host installs the independently verified release on its exact registered read process. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedOriginalOssBlobRead(TrustedReleaseEvidence.VerifiedRole verified, WorkerInfo worker) {
        // The existing installation re-resolves the registered process and its admitted inventory.
        installOriginalOssBlobReadRelease(verifiedOriginalOssBlobReader(verified, worker));
    }

    static org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification paimonSnapshotHistoryProof(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY) {
            throw new IllegalArgumentException("Expected independent Paimon snapshot history evidence");
        }
        return new org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification(
                acceptance.cohorts(), verified.observedArtifacts().inventorySha256());
    }

    private GeneratedInputWitnessTaskRole generatedInputWitnessRole;

    synchronized void configureGeneratedInputWitness(GeneratedInputWitnessTaskRole role) {
        if (generatedInputWitnessRole != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalStateException("Generated witness requires authenticated durable query ownership");
        }
        config.requireAuthenticatedTenancy();
        generatedInputWitnessRole = java.util.Objects.requireNonNull(role);
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole blobFlightRole;

    synchronized void configureBlobFlight(TrustedReleaseEvidence.VerifiedRole verified) {
        if (blobFlightRole != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalStateException("Original Blob Flight requires authenticated durable Dataset ownership");
        }
        config.requireAuthenticatedTenancy();
        blobFlightRole = new org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.blobFlightWorkerId(verified),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole ossBlobRestRole;

    synchronized void configureOssBlobRest(TrustedReleaseEvidence.VerifiedRole verified) {
        if (ossBlobRestRole != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()
                || verified.acceptance().role() != org.pangrova.server.bootstrap.enums.TrustedReleaseRole
                        .DATASET_PUBLIC_LANCE_OSS_BLOB_READ) {
            throw new IllegalStateException("Public OSS Blob requires independently authenticated ownership");
        }
        config.requireAuthenticatedTenancy();
        ossBlobRestRole = new org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole(
                org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchWorkerId(verified),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole ossBlobFlightRole;

    synchronized void configureOssBlobFlight(TrustedReleaseEvidence.VerifiedRole verified) {
        if (ossBlobRestRole == null || ossBlobFlightRole != null || !lifecycle.canConfigureStartup()
                || verified.acceptance().role() != org.pangrova.server.bootstrap.enums.TrustedReleaseRole
                        .DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT) {
            throw new IllegalStateException("Public OSS Blob Flight requires independent signed evidence");
        }
        var worker = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchWorkerId(verified);
        var acceptance = verified.acceptance().acceptanceSha256();
        var inventory = verified.observedArtifacts().inventorySha256();
        if (!ossBlobRestRole.workerId().equals(worker) || !ossBlobRestRole.nativeInventorySha256().equals(inventory)
                || ossBlobRestRole.acceptanceSha256().equals(acceptance)) {
            throw new IllegalArgumentException("OSS Blob Flight and REST must earn distinct evidence on one Worker");
        }
        ossBlobFlightRole = new org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole(
                worker, acceptance, inventory);
    }

    private org.pangrova.protocol.catalog.LanceOssTensorReadQualification ossTensorRole;

    synchronized void configureOssTensor(org.pangrova.protocol.catalog.LanceOssTensorReadQualification role) {
        if (ossTensorRole != null || !lifecycle.canConfigureStartup()
                || releasePolicies.selectedOssPartition().filter(role.selected()::equals).isEmpty()) {
            throw new IllegalStateException("Public OSS tensor requires the same installed original selected proof");
        }
        requireSelectedOssDeployment(config);
        if (config.transport().fileCustodyPeerRoster().isEmpty()) {
            throw new IllegalStateException("Public OSS tensor requires the original custody peer roster");
        }
        ossTensorRole = java.util.Objects.requireNonNull(role);
    }

    private synchronized org.pangrova.protocol.catalog.LanceOssTensorReadQualification snapshotOssTensorRole() {
        return ossTensorRole;
    }

    private synchronized GeneratedInputWitnessTaskRole
            snapshotGeneratedInputWitnessRole() {
        return generatedInputWitnessRole;
    }

    private record BlobReadRoles(org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole flight,
            org.pangrova.coordinator.feature.TrainingDatasetReadService.OssBlobRestRole ossRest,
            org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole ossFlight) {}

    private synchronized BlobReadRoles snapshotBlobReadRoles() {
        return new BlobReadRoles(blobFlightRole, ossBlobRestRole, ossBlobFlightRole);
    }

    private record OriginalReadRelease(CoordinatorOriginalResultRelease result,
            java.util.Optional<CoordinatorOriginalAdaptiveRelease> compute) { }

    private synchronized OriginalReadRelease snapshotOriginalReadRelease() {
        return new OriginalReadRelease(originalResultRelease, java.util.Optional.ofNullable(originalAdaptiveRelease));
    }

    synchronized void configureOriginalAdaptiveContinuation(CoordinatorOriginalAdaptiveRelease release) {
        if (originalAdaptiveRelease != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Original compute qualification must be installed once before startup");
        }
        if (!java.util.Objects.requireNonNull(release).output().equals(originalResultRelease)) {
            throw new IllegalArgumentException("Original compute qualification requires the installed result role");
        }
        originalAdaptiveRelease = release;
    }

    synchronized void configureOriginalResultContinuation(CoordinatorOriginalResultRelease release) {
        if (originalResultRelease != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Original result qualification must be installed once before startup");
        }
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleMode() != org.pangrova.config.enums.ShuffleMode.REMOTE
                || config.shuffleTlsConfig() == null
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("Original result recovery requires authenticated Remote SQL");
        }
        config.requireAuthenticatedTenancy();
        String provider = java.util.Objects.requireNonNull(release).providerId();
        if (!provider.equals(config.featureFlags().shuffleProvider())) {
            throw new IllegalArgumentException("Original result qualification does not match the Shuffle provider");
        }
        originalResultRelease = release;
    }

    synchronized void configureRetainedStageFileRead(CoordinatorRetainedStageFileDeployment installed) {
        if (retainedStageFileRead != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Retained FILE read must be configured once before startup");
        }
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("Retained FILE requires authenticated durable query control");
        }
        config.requireAuthenticatedTenancy();
        retainedStageFileRead = java.util.Objects.requireNonNull(installed);
    }

    /** Receives only the already verified signed profile from the packaged startup owner. */
    synchronized void configureIcebergEqualityRead(IcebergEqualityReadQualification qualification) {
        if (icebergEqualityRead != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Iceberg equality release must be configured once before startup");
        }
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("Iceberg equality READ requires authenticated durable query control");
        }
        config.requireAuthenticatedTenancy();
        icebergEqualityRead = java.util.Objects.requireNonNull(qualification);
    }

    synchronized void configureIcebergMixedRead(
            org.pangrova.protocol.catalog.IcebergMixedReadQualification qualification) {
        if (icebergMixedRead != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Iceberg mixed release must be configured once before startup");
        }
        if (!config.role().isQuery() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("Iceberg mixed READ requires authenticated durable query control");
        }
        config.requireAuthenticatedTenancy();
        icebergMixedRead = java.util.Objects.requireNonNull(qualification);
    }

    synchronized void configureLanceOssStableMutation(TrustedReleaseEvidence.VerifiedRole verified) {
        if (lanceOssStableMutation != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Lance OSS stable mutation must be configured once before startup");
        }
        if (verified.acceptance().role() != TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION
                || config.transport().fileCustodyPeerRoster().isEmpty()) {
            throw new IllegalArgumentException("Lance OSS stable mutation requires signed write and task custody");
        }
        requireSelectedOssDeployment(config);
        lanceOssStableMutation = new org.pangrova.protocol.catalog.LanceOssStableMutationQualification(
                verified.acceptance().cohorts(), verified.observedArtifacts().inventorySha256());
    }

    synchronized void configureLanceOssOverwrite(TrustedReleaseEvidence.VerifiedRole verified) {
        if (lanceOssOverwrite != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Lance OSS overwrite release must be configured once before startup");
        }
        if (verified.acceptance().role()
                != org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE
                || config.transport().fileCustodyPeerRoster().isEmpty()) {
            throw new IllegalArgumentException("Lance OSS overwrite requires signed write and task custody evidence");
        }
        requireSelectedOssDeployment(config);
        lanceOssOverwrite = new org.pangrova.protocol.catalog.LanceOssOverwriteQualification(
                verified.acceptance().cohorts(), verified.observedArtifacts().inventorySha256());
    }

    /** Independent verified Paimon OSS authority; default startup never supplies this read role. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedPaimonOssLogicalRead(TrustedReleaseEvidence.VerifiedRole verified) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null
                || verified.acceptance().role() != TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ) {
            throw new IllegalStateException("Paimon OSS logical read requires the verified original Coordinator role");
        }
        nativeDatasetControl.installPaimonOssLogicalRead(paimonOssLogicalReadProof(verified), nativeReadReceiptPorts);
    }

    static org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification paimonOssLogicalReadProof(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ) {
            throw new IllegalArgumentException("Expected independent Paimon OSS logical read acceptance");
        }
        return new org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification(
                acceptance.cohorts(), acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    /** Supplies the independently verified original Dataset read, not an OSS or Blob feature flag. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedOriginalOssSelectedRead(TrustedReleaseEvidence.VerifiedRole verified) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null) {
            throw new IllegalStateException("Original OSS Dataset read qualification requires running Native control");
        }
        nativeDatasetControl.installOriginalOssSelectedRead(lanceOssSelectedPartitionProof(verified));
    }

    /** Convert signed evidence only in the role that owns the selected-partition protocol. */
    static org.pangrova.protocol.catalog.LanceOssSelectedReadQualification lanceOssSelectedPartitionProof(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ) {
            throw new IllegalArgumentException("Expected independent Lance OSS selected partition acceptance");
        }
        return new org.pangrova.protocol.catalog.LanceOssSelectedReadQualification(
                acceptance.cohorts(), acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    private synchronized IcebergOssGeneratedSourceQualification snapshotIcebergOssGeneratedSource() {
        return icebergOssGeneratedSource;
    }

    private synchronized CoordinatorBlobExtentDeployment snapshotBlobExtent() {
        return blobExtent;
    }

    private synchronized CoordinatorGeneratedValuesReadDeployment snapshotGeneratedValuesRead() {
        return generatedValuesRead;
    }

    private synchronized CoordinatorGeneratedValuesOutputDeployment snapshotGeneratedValuesOutput() {
        return generatedValuesOutput;
    }

    /** Independent signed generated storage before any original durable query owner can start. */
    synchronized void configureGeneratedValuesOutput(CoordinatorGeneratedValuesOutputDeployment installed) {
        if (generatedValuesOutput != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.indexingEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || !installed.geometry().root().equals(config.baseIndexPath())) {
            throw new IllegalStateException("Generated values output requires exact authenticated durable query root");
        }
        config.requireAuthenticatedTenancy();
        generatedValuesOutput = java.util.Objects.requireNonNull(installed);
    }

    /** Install the exact writer beside the original producer and durable dispatch owner. */
    private void requireGeneratedAnnQueryModel(String principal,
            org.pangrova.generation.api.publication.GenerationManifest index,
            org.pangrova.generation.api.job.GenerationDispatchSpec indexDispatch,
            org.pangrova.generation.api.job.GenerationDispatchSpec inputDispatch, String deployment) {
        new MetaGenerationReaderAuthority(metaRuntime).requireCurrent(principal, index, indexDispatch, inputDispatch);
        var reader = generatedAnnIndexReader;
        var writer = nativeIndexOutput;
        var workers = getWorkerManager();
        if (reader == null || writer == null || workers == null || !reader.geometry().tenant().equals(index.tenantId())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(reader.proof().observedArtifacts()
                        .inventorySha256(), writer.proof().observedArtifacts().inventorySha256())
                || workers.getActiveWorkers().stream().noneMatch(worker -> reader.workerId().equals(worker.workerId())
                        && reader.executionIdentity().equals(worker.workerExecutionIdentity())
                        && worker.copyTaskTlsPort() > 0
                        && org.pangrova.common.crypto.Sha256Digests.matchesSha256(
                                worker.capabilityInventory().toByteArray(),
                                reader.proof().observedArtifacts().inventorySha256()))) {
            throw new IllegalStateException("Generated ANN query needs its original independent Native index reader");
        }
        var identity = index.dependencySet().nativeGeneratedVectorIdentity(index.sourceId(), index.sourceSnapshot())
                .orElseThrow();
        var input = identity.publication();
        var table = inputDispatch.authorizationScope().definitionSnapshot().orElseThrow().declaration().table();
        var graph = indexDispatch.stageGraph();
        var models = graph.modelSnapshots();
        var outputs = org.pangrova.generation.execution.template.GenerationStageTemplateCodec
                .read(graph.requireStage(0), models).operatorBindings().stream()
                .filter(org.pangrova.protocol.v2.OperatorBinding::hasOutputArtifact).toList();
        if (models.size() != 1 || outputs.size() != 1) {
            throw new IllegalStateException("Generated ANN query has no exact original model or Native build");
        }
        var measured = measureGeneratedAnnModel(
                new org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver.Measurement(
                        index.tenantId(), table.catalog(), deployment, index.sourceId(), index.sourceSnapshot(),
                        input.targetColumn(), input.artifactId(), input.generation(), input.manifestSha256(),
                        models.get(0), org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver
                                .requireOriginalRemoteInput(inputDispatch, indexDispatch, index.sourceId(),
                                        index.sourceSnapshot(), input)), outputs.get(0).getCapability());
        if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(input.modelArtifactSha256(), measured)) {
            throw new IllegalStateException("Generated ANN query model changed after original publication");
        }
    }

    synchronized void configureBlobExtent(CoordinatorBlobExtentDeployment installed) {
        if (blobExtent != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Original Blob extent release must be installed before startup");
        }
        blobExtent = java.util.Objects.requireNonNull(installed);
    }

    synchronized void configureGeneratedAnnModel(CoordinatorGeneratedAnnModelDeployment installed) {
        if (generatedAnnModel != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Generated ANN measurement must be installed before startup");
        }
        generatedAnnModel = java.util.Objects.requireNonNull(installed);
    }

    private String measureGeneratedAnnModel(
            org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver.Measurement request,
            org.pangrova.protocol.v2.CapabilityRef build) {
        var writer = nativeIndexOutput;
        var workerManager = getWorkerManager();
        if (writer == null || workerManager == null || !writer.geometry().tenant().equals(request.tenant())) {
            throw new IllegalStateException("Generated ANN requires the original signed registered Native writer");
        }
        var remoteDeployment = request.remoteInput().isPresent() ? snapshotGeneratedValuesRead() : null;
        var remoteReader = remoteDeployment == null ? null : remoteDeployment.enrollment();
        var writers = workerManager.getActiveWorkers().stream().filter(worker -> writer.enrolledWriters().stream()
                .anyMatch(entry -> entry.workerId().equals(worker.workerId())
                        && entry.executionIdentity().equals(worker.workerExecutionIdentity())))
                .filter(worker -> request.remoteInput().map(input -> remoteReader != null
                        && remoteReader.supportsDurableTemplate(request.tenant(), input, worker))
                        .orElse(true)).toList();
        var model = request.model();
        var scope = new org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement.Scope(request.tenant(),
                request.catalog(), request.catalogDeploymentSha256(), request.source(), request.snapshot(),
                request.target(), request.artifact(), request.generation(), request.manifestSha256(),
                model.logicalName(), model.incarnation(), model.configurationVersion(), model.deploymentVersion(),
                model.signature());
        return generatedAnnModel.require(scope, build, writers).loadedModelArtifactSha256();
    }

    synchronized void configureNativeIndexOutput(CoordinatorNativeIndexOutputDeployment installed) {
        if (nativeIndexOutput != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Native index output must be configured once before startup");
        }
        if (!config.indexingEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Native index output requires durable authenticated indexing");
        }
        config.requireAuthenticatedTenancy();
        nativeIndexOutput = java.util.Objects.requireNonNull(installed);
    }

    synchronized void configureIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.indexingEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Generated OSS source requires authenticated durable indexing");
        }
        config.requireAuthenticatedTenancy();
        IcebergOssGeneratedSourceQualification.requireLogicalReadAllowance(
                config.trainingDatasetSourceReadBytesPerTask());
        icebergOssGeneratedSource = java.util.Objects.requireNonNull(installed);
    }

    /** Independent generated ordinary reader for both original query and durable artifact dispatch. */
    synchronized void configureGeneratedValuesRead(CoordinatorGeneratedValuesReadDeployment installed) {
        if (generatedValuesRead != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Generated values read requires authenticated query startup");
        }
        config.requireAuthenticatedTenancy();
        var candidate = java.util.Objects.requireNonNull(installed);
        nativeReadReceiptPorts.bindPrivateGeneratedValuesRead(candidate.enrollment());
        generatedValuesRead = candidate;
    }

    /** Bind exact Native index serving before the scheduler can admit live work. */
    synchronized void configureNativeIndexRead(CoordinatorNativeIndexReadDeployment installed) {
        if (!lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Native index read placement requires authenticated query startup");
        }
        config.requireAuthenticatedTenancy();
        nativeReadReceiptPorts.bindPrivateNativeIndexRead(installed);
        generatedAnnIndexReader = installed;
    }

    /** Configure the single exact index retirement path before the maintenance scheduler can start. */
    synchronized void configureNativeIndexRetirement(CoordinatorNativeIndexRetirementDeployment installed) {
        if (nativeIndexRetirement != null || !lifecycle.canConfigureStartup()) {
            throw new IllegalStateException("Native index retirement must be configured once before startup");
        }
        if (!config.role().isMaintenance() || !config.indexingEnabled()
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Native index retirement requires authenticated durable maintenance");
        }
        config.requireAuthenticatedTenancy();
        nativeIndexRetirement = java.util.Objects.requireNonNull(installed);
    }

    /** Installs the independent signed roles using the original live registration and private query pin owner. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedOfficialIndexRoles(TrustedOfficialIndexCoordinatorRelease release) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null) {
            throw new IllegalStateException("Official index qualification requires running Native control");
        }
        nativeDatasetControl.installOfficialIndex(release, nativeReadReceiptPorts);
    }

    /** Trusted installation for the original independently qualified S3 B-tree Worker pair. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedScalarIndexRoles(TrustedScalarIndexCoordinatorRelease release) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalStateException("Scalar index qualification requires running authenticated Native control");
        }
        config.requireAuthenticatedTenancy();
        nativeDatasetControl.installScalarIndex(java.util.Objects.requireNonNull(release));
    }

    /** Installs the separate exact S3 B-tree selected-read role under original retained-query ownership. */
    @org.pangrova.common.api.annotation.Internal
    public void installVerifiedScalarIndexSelectedRead(TrustedScalarIndexCoordinatorRelease.SelectedRead release) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalStateException("Scalar index read qualification requires authenticated Native control");
        }
        config.requireAuthenticatedTenancy();
        nativeDatasetControl.installScalarIndexSelectedRead(java.util.Objects.requireNonNull(release),
                nativeReadReceiptPorts);
    }

    /** Starts a protected ranked query for the installed private read role, not for protocol callers. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.query.api.submission.QuerySubmissionResult>
            submitOfficialRankedRead(TrustedOfficialRankedRead request,
                    org.pangrova.query.api.session.QuerySession caller) {
        if (!isStarted() || query == null || nativeDatasetControl == null
                || !nativeDatasetControl.officialIndexSelectedReadInstalled()) {
            throw new IllegalStateException("Independent official index selected read is unavailable");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalStateException("Official index selected read requires authenticated tenancy and mTLS");
        }
        config.requireAuthenticatedTenancy();
        return query.submitOfficialRankedRead(request, caller);
    }

    /** Admits only a typed private FILE query under the separately configured launch and its actual user. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<byte[]> submitRetainedStageFile(
            TrustedRetainedStageFileRequest request, org.pangrova.query.api.session.QuerySession caller) {
        if (!isStarted() || retainedStageFileRead == null || query == null || nativeDatasetControl == null
                || caller.userIdentity() == null || !request.snapshot().tenant().equals(caller.tenantId())) {
            throw new IllegalStateException("Retained FILE query or authenticated caller is unavailable");
        }
        config.requireAuthenticatedTenancy();
        return query.submitRetainedStageFile(request, caller, nativeDatasetControl);
    }

    /** Submit one authorized held FILE as a managed Blob through the normal query and write journal. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.query.api.submission.QuerySubmissionResult>
            submitRetainedStageFileInsert(String queryId, String sql, AuthenticationRequest authentication,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName target,
                    org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits,
                    org.pangrova.connector.api.metadata.table.QualifiedTableName source, long version,
                    String membershipId, String field, org.pangrova.filesystem.api.blob.ExactManagedFileReference file,
                    String destinationColumn) {
        try (authentication) {
            if (!isStarted() || retainedStageFileRead == null || query == null || nativeDatasetControl == null
                    || !java.util.UUID.fromString(queryId).toString().equals(queryId)
                    || target.equals(source) || limits.maximumRows() != 1) {
                throw new IllegalStateException("Retained FILE INSERT requires its separate target and original owner");
            }
            config.requireAuthenticatedTenancy();
            var authenticated = security.authenticationManager().authenticateForeground(authentication);
            var result = authenticated.result();
            var identity = result.userIdentity();
            if (!result.success() || identity == null || authenticated.proof().isEmpty()
                    || identity.principal() == null || identity.principal().isBlank()) {
                throw new AuthenticationRequiredException("Retained FILE requires an authenticated principal");
            }
            String tenant = requireActiveTenant(identity);
            if (!file.object().tenantScope().equals(org.pangrova.common.crypto.Sha256Digests
                    .sha256Hex(tenant))) {
                throw new AuthorizationDeniedException("Retained FILE belongs to another tenant");
            }
            var caller = new org.pangrova.query.api.session.QuerySession(queryId,
                    java.util.Map.of("catalog", target.catalog(), "schema", target.schema()), identity,
                    tenant, java.util.Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new org.pangrova.query.api.session.QuerySession.SourceSelection(
                            java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var selected = new TrustedRetainedFileInsertSource(
                    source, version, membershipId, field, file, destinationColumn);
            var proof = authenticated.proof().orElseThrow();
            return query.submitRetainedStageFileInsert(queryId, sql, caller, target, limits, selected,
                    nativeDatasetControl, queryOwnerEndpoint(getHttpPort()), proof);
        }
    }

    /** Trusted in-process entry for an independently installed original format publication role. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.connector.api.metadata.SourceSnapshot>
            publishOfficialIndex(org.pangrova.coordinator.indexing.ddl.OfficialIndexPublicationExecutor.Request request,
                    org.pangrova.query.api.session.QuerySession caller) {
        if (!isStarted() || query == null || nativeDatasetControl == null
                || !nativeDatasetControl.officialIndexPublicationInstalled()) {
            throw new IllegalStateException("Independent official index publication is unavailable");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalStateException("Official index publication requires authenticated tenancy and mTLS");
        }
        config.requireAuthenticatedTenancy();
        return query.publishOfficialIndex(request, caller);
    }

    /** Trusted in-process B-tree submission, available only with the separately installed original pair. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.concurrent.CompletionStage<org.pangrova.connector.api.metadata.SourceSnapshot>
            publishScalarIndex(
                    org.pangrova.coordinator.indexing.ddl.OfficialIndexPublicationExecutor.ScalarRequest request,
                    org.pangrova.query.api.session.QuerySession caller) {
        if (!isStarted() || query == null || nativeDatasetControl == null
                || !nativeDatasetControl.scalarIndexPublicationInstalled()) {
            throw new IllegalStateException("Independent scalar index publication is unavailable");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalStateException("Scalar index publication requires authenticated tenancy and mTLS");
        }
        config.requireAuthenticatedTenancy();
        return query.publishScalarIndex(request, caller);
    }

    static WorkerNativeDatasetControl.OriginalOssBlobReader verifiedOriginalOssBlobReader(
            TrustedReleaseEvidence.VerifiedRole verified, WorkerInfo worker) {
        var acceptance = verified.acceptance();
        String id = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.retainedBlobWorkerId(verified);
        if (!id.equals(worker.workerId())) {
            throw new IllegalArgumentException("Retained OSS Blob read belongs to another Worker");
        }
        return new WorkerNativeDatasetControl.OriginalOssBlobReader(worker,
                new LanceOssBlobReadQualification(acceptance.acceptanceSha256(),
                        verified.observedArtifacts().inventorySha256()));
    }

    java.util.Optional<org.pangrova.coordinator.generation.GenerationMultipartEndpoint> generationMultipart() {
        return java.util.Optional.ofNullable(query).map(QueryBootstrap::generationMultipart);
    }

    java.util.Optional<org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource.HistoryProof>
            historyProof() {
        return query.historyProof((id, peer, digest) -> {
            metaRuntime.requireLive();
            enrolledDatasetControl().confirmHistory(id, peer, digest);
            metaRuntime.requireLive();
        });
    }

    java.util.Optional<org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange> datasetFileExchange() {
        return java.util.Optional.of(ordinaryFileExchange());
    }

    NativeDatasetControlBootstrap enrolledDatasetControl() {
        var control = nativeDatasetControl;
        if (control == null) {
            throw new IllegalStateException("Independent native dataset control has not been enrolled");
        }
        return control;
    }

    org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange ordinaryFileExchange() {
        if (metaRuntime == null || metaCatalogProjection == null || query == null || query.taskTracker() == null
                || query.writeCommitTracker() == null) {
            throw new IllegalStateException("Ordinary file custody requires the original query and catalog owners");
        }
        var owners = enrolledDatasetControl().meta();
        var eventAuthority = config.realtimeEventIoBudget().enabled() ? owners.events() : null;
        var events = eventAuthority == null ? null
                : new org.pangrova.coordinator.query.task.write.RealtimeEventCustodyExchange(
                        query.taskTracker()::getTaskRequest, eventAuthority, eventAuthority::retainAcknowledgement);
        var blobReads = snapshotBlobReadRoles();
        var slots = owners.files();
        var files = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange.OrdinaryFiles(
                slots::open, slots::retain, metaRuntime.lancePublication(), (owner, candidate) -> {
                    var source = owner.original().publication().reservation().base();
                    var catalog = metaCatalogProjection.requireLancePublication(
                            owner.deployment(), source.key().tenant());
                    new org.pangrova.coordinator.metadata.OrdinaryPublicationStorage(secretResolver)
                            .transfer(catalog, owner, candidate);
                });
        var exchange = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                query.taskTracker()::getTaskRequest, query.writeCommitTracker(),
                java.util.Optional.empty(), files, events,
                config.realtimeEventIoBudget().enabled()
                        ? (id, peer, command) -> enrolledDatasetControl()
                                .requireRealtimeEventProof(id, peer, command) : null,
                new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange.IndependentReadProofs(
                        blobReads.flight() == null && blobReads.ossFlight() == null
                                ? null : query::proveOriginalRetainedBlobResult,
                        snapshotGeneratedInputWitnessRole() == null ? null : query::proveGeneratedInputWitness),
                proof -> enrolledDatasetControl().requireJointOfficialIndexReceipt(proof));
        exchange.installScalarProof(enrolledDatasetControl()::requireScalarProof);
        return exchange;
    }

    java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange>
            originalPaimonReadExchange() {
        if (originalSdkWriteDeployment == null) return java.util.Optional.empty();
        return java.util.Optional.of(MetaPaimonInsert.readExchange(query.taskTracker(), query.writeCommitTracker()));
    }

    java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange>
            originalIcebergReadExchange() {
        if (originalIcebergWriteDeployment == null) return java.util.Optional.empty();
        var tracker = query.taskTracker();
        return java.util.Optional.of(MetaManagedInsert.readExchange(tracker, query.writeCommitTracker()));
    }

    java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource
            .OriginalRead> externalIcebergProof() {
        final org.pangrova.protocol.catalog.IcebergMixedReadQualification installed;
        synchronized (this) {
            installed = icebergMixedRead;
        }
        boolean iceberg = installed != null && installed.hasExternalCohorts();
        if (!iceberg && externalPaimonRead == null) return java.util.Optional.empty();
        if (iceberg && releasePolicies.externalMetadata().readPlanning().isEmpty()) {
            throw new IllegalStateException("External Iceberg reads require signed frozen planning");
        }
        var verifier = query.externalIcebergVerifier(installed, context -> externalMetadataControl(deployment ->
                MetaExternalMetadata.issued(new CoordinatorMetaCatalogAuthority(metaRuntime), metaCatalogProjection,
                        deployment, context.getTenantId(), context.getPrincipal())),
                java.util.Optional.ofNullable(externalPaimonRead));
        return java.util.Optional.of(verifier::requireOriginal);
    }

    QueryBootstrap.DatasetQualificationServices datasetQualificationServices() {
        return query.datasetQualificationServices();
    }

    /** Explicit private embedding access; ordinary startup carries no retained history release. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedHistoryAccess>
            retainedRealtimeHistory() {
        return !isStarted() || query == null ? java.util.Optional.empty() : query.retainedRealtimeHistory();
    }
    /** Explicit private enrollment access from the existing signed selected-OSS role. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.RetainedPartitionEnrollment>
            retainedSelectedOssDataset() {
        return !isStarted() || query == null ? java.util.Optional.empty() : query.retainedSelectedOssDataset();
    }

    TransportServerLifecycle getCoordinatorTransportServer() {
        return query != null ? query.coordinatorTransportServer() : null;
    }
    public CircuitBreakerPolicy getCircuitBreaker() { return query != null ? query.circuitBreaker() : null; }
    public org.pangrova.server.coordinator.recovery.RecoveryPlaybook getRecoveryPlaybook() {
        return moduleBootstrap != null ? moduleBootstrap.getRecoveryPlaybook() : null;
    }
}
