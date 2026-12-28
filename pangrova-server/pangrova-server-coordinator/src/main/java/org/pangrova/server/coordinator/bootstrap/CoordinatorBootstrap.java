package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.workflow.postgresql.security.PostgresTableReadPolicyAuthority;
import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.protocol.task.admission.GeneratedInputWitnessTaskRole;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogBaselineInstaller;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.persistence.table.api.provider.TableStoreFactory;
import org.pangrova.persistence.table.api.provider.TableStores;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;

import org.pangrova.coordinator.ai.branch.BranchTtlCleanupTask;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.common.exception.BootstrapFailedException;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.query.postgresql.coordination.JdbcCoordinatorWorkRecovery;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.catalog.federation.PluginFederationHandleFactory;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.protocol.catalog.IcebergEqualityReadQualification;
import org.pangrova.protocol.catalog.LanceOssBlobReadQualification;
import org.pangrova.server.bootstrap.MetaEnrollmentReadiness;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.invalidation.PostgresInvalidationPoller;
import org.pangrova.persistence.jdbc.datasource.PooledDataSourceFactory;
import org.pangrova.persistence.streaming.postgresql.JdbcRunningStreamFeed;
import org.pangrova.streaming.api.checkpoint.RunningStreamFeed;
import org.pangrova.persistence.jdbc.migration.SchemaMigrationRunner;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.protocol.transport.TransportServerLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import static org.pangrova.common.validation.Preconditions.checkNotNull;
import org.pangrova.persistence.catalog.postgresql.projection.PostgresTableProjectionRepository;
import org.pangrova.persistence.workflow.postgresql.projection.PostgresMetadataProjectionTransactions;
import org.pangrova.persistence.catalog.postgresql.synchronization.PostgresMetadataSyncRepository;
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
    private PaimonOriginalSdkWriteRuntime originalPaimonRuntime;
    private final IcebergOriginalSdkWriteDeployment originalIcebergWriteDeployment;
    private final CoordinatorQueryReleasePolicies releasePolicies;
    private CoordinatorOriginalResultRelease originalResultRelease;
    private CoordinatorOriginalAdaptiveRelease originalAdaptiveRelease;
    private IcebergOriginalSdkWriteRuntime originalIcebergRuntime;
    private CoordinatorJdbcStores jdbcStores;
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
        if (!lifecycle.canConfigureStartup() || externalLanceRead != null || !config.role().isQuery()
                || !config.metadataEnabled()) {
            throw new IllegalStateException("External Lance requires its durable Coordinator at startup");
        }
        if (!config.tenantEnabled() || config.shuffleTlsConfig() == null
                || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException("External Lance requires authenticated private task custody");
        }
        config.requireAuthenticatedTenancy();
        externalLanceRead = java.util.Objects.requireNonNull(role);
    }
    private org.pangrova.protocol.catalog.ExternalPaimonReadQualification externalPaimonRead;

    synchronized void configureExternalPaimonRead(org.pangrova.protocol.catalog.ExternalPaimonReadQualification role) {
        if (!lifecycle.canConfigureStartup() || externalPaimonRead != null || !config.role().isQuery()
                || !config.metadataEnabled()) {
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
    private java.util.Optional<PaimonAuthoritativeCatalogFactory> paimonCatalogFactory = java.util.Optional.empty();
    private DataSource metadataDataSource;
    private org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry coordinatorRegistry;
    private org.pangrova.persistence.coordination.api.lease.DistributedLease distributedLease;
    private org.pangrova.persistence.coordination.api.provider.CoordinationProvider coordinationProvider;
    private SecurityBootstrap security;
    private ModuleIntegrationBootstrap moduleBootstrap;
    private StreamingBootstrap streamingBootstrap;
    private JournaledCdcRuntime cdcRuntime;
    private QueryBootstrap query;
    private CoordinatorRetainedStageFileDeployment retainedStageFileRead;
    private CoordinatorNativeIndexRetirementDeployment nativeIndexRetirement;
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

    /** Installs the one selected Meta deployment before startup; absence keeps legacy membership. */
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
        if (selected.catalogConfigProvider().isPresent() && (config.role() != CoordinatorDeploymentRole.QUERY
                || config.metadataEnabled() || config.metadataJdbcConfig() != null)) {
            throw new IllegalArgumentException(
                    "CatalogConfigProvider requires a dedicated Meta QUERY process without JDBC metadata");
        }
        if (selected.semanticDefinitionProvider().isPresent() && (config.role() != CoordinatorDeploymentRole.QUERY
                || config.metadataEnabled() || config.metadataJdbcConfig() != null)) {
            throw new IllegalArgumentException(
                    "SemanticDefinitionProvider requires a dedicated Meta QUERY process without JDBC metadata");
        }
        if (selected.qualityResultProvider().isPresent() && (!config.role().isQuery()
                || config.metadataEnabled() || config.metadataJdbcConfig() != null)) {
            throw new IllegalArgumentException(
                    "QualityResultProvider requires a Meta query process without JDBC metadata");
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

    /** Trusted metadata-owner factory only; no public SQL or Worker admission is installed. */
    @org.pangrova.common.api.annotation.Internal
    public java.util.Optional<PaimonAuthoritativeCatalogFactory> paimonCatalogFactory() {
        return lifecycle.isRunning() ? paimonCatalogFactory : java.util.Optional.empty();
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
        this(config, admissionStateDirectory, compactionDeployment, null);
    }

    /** Trusted query host with an independent, explicitly qualified original SDK deployment role. */
    public CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment, PaimonOriginalSdkWriteDeployment ordinaryWrites) {
        this(config, admissionStateDirectory, compactionDeployment, ordinaryWrites, null);
    }

    /** The separately qualified original write roles coexist on the same installed query host. */
    public CoordinatorBootstrap(CoordinatorBootstrapConfig config, Path admissionStateDirectory,
            CoordinatorCompactionDeployment compactionDeployment, PaimonOriginalSdkWriteDeployment ordinaryWrites,
            IcebergOriginalSdkWriteDeployment icebergWrites) {
        this(config, admissionStateDirectory, compactionDeployment, ordinaryWrites, icebergWrites,
                java.util.Optional.empty());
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
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalArgumentException(
                    "Selected OSS Dataset reads require an authenticated durable query owner");
        }
        config.requireAuthenticatedTenancy();
    }

    private static void requirePaimonSnapshotHistoryDeployment(CoordinatorBootstrapConfig config) {
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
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
            config.requireAuthenticatedTenancy();
            requireMetaSqlSessionConfiguration(meta);
            requireDedicatedMetaQuery();
            openMetaObjectProviders(meta);
            LOG.info("event=coordinator_bootstrap_start coordinatorId={} role={}",
                    config.coordinatorId(), config.role());
            initSecretResolver();
            observability = new ObservabilityBootstrap(config);
            observability.start();
            startMetadata(equalityRead, mixedRead);
            bindExecutionAuthority();
            if (metaDeployment != null) {
                var process = processStore.identity();
                lifecycle.awaitEnrollment(() -> awaitMetaEnrollment(metaDeployment, process));
            }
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

    private boolean dedicatedMetaQuery() {
        return metaDeployment != null && !config.metadataEnabled();
    }

    private void requireDedicatedMetaQuery() {
        if (!dedicatedMetaQuery()) return;
        if (System.getProperty("pangrova.coordination.lease.backend") != null) {
            throw new IllegalStateException("A dedicated Meta query process cannot select a control lease backend");
        }
        if (config.role() == CoordinatorDeploymentRole.COMBINED && metaDeployment.qualityResultProvider().isEmpty()) {
            throw new IllegalStateException("A combined Meta query host requires a dedicated QualityResultProvider");
        }
        if (!config.role().isQuery() || config.metadataJdbcConfig() != null
                || config.governanceEnabled() || config.indexingEnabled() || config.streamingEnabled()
                || config.ddlLeaderRoutingEnabled() || config.embeddingEnabled()) {
            throw new IllegalStateException(
                    "Meta query serving without JDBC excludes separate control, governance and storage jobs");
        }
        if (!config.tenantEnabled() || !config.securityEnabled() || config.securityConfig() == null
                || !config.securityConfig().authenticatesClients() || config.securityConfig().queryPeerKey() == null) {
            throw new IllegalStateException(
                    "Dedicated Meta queries require authentication, tenant isolation and signed peer routing");
        }
    }

    private void startRoleSubsystems(MetaStartup meta) {
        security = dedicatedMetaQuery() ? SecurityBootstrap.meta(config, () -> metaRuntime)
                : new SecurityBootstrap(config, metadataDataSource,
                    source -> new PostgresTableReadPolicyAuthority(
                            source,
                            metadataBootstrap.catalogRegistry()::requireLocalDeployment,
                            metadataBootstrap.catalogRegistry()::requireRetainedMetadataPolicyTarget,
                            new org.pangrova.metadata.security.MetadataTableControlPolicyProjections(),
                            org.pangrova.security.rowfilter.RowLevelSecurityFilter::renderPolicies,
                            org.pangrova.security.mask.ColumnMaskingProcessor::renderMasks));
        security.start();
        validateInternalAuthSecret();
        startModules();
        if (config.role().isMaintenance()) {
            if (metaDeployment != null && !config.role().isQuery()) {
                metaRuntime = openMetaRuntime(meta);
                metaRuntime.start(config.httpPort());
            }
            startStreamingBootstrap();
            startBranchCleanup();
            moduleBootstrap.setStreamingBootstrap(streamingBootstrap);
            moduleBootstrap.setBranchTtlCleanupTask(branchTtlCleanupTask);
            // In qualified combined deployments, the automatic scheduler must not run a
            // coordinator-local compaction before the shared Worker owner is installed.
            if (compactionDeployment == null && (metaDeployment == null || !config.role().isQuery())) {
                startMaintenanceLeadership();
            }
        }
        if (config.role().isQuery()) {
            startQueryAndHttp(meta);
            LOG.info("event=shuffle_mode_configured shuffleMode={}", config.shuffleMode());
        }
    }

    private void startQueryAndHttp(MetaStartup meta) {
        if (metaDeployment != null && metaRuntime == null) {
            metaRuntime = openMetaRuntime(meta);
        }
        // Meta mode owns Coordinator membership; legacy PostgreSQL registry registration is not installed.
        boolean externalQueryOwner = dedicatedMetaQuery();
        ha = new HighAvailabilityBootstrap(config,
                externalQueryOwner ? java.util.Optional.empty() : java.util.Optional.of(ensureDistributedLease()),
                metaDeployment == null ? java.util.Optional.of(coordinatorRegistry) : java.util.Optional.empty(),
                metadataDataSource, executionAuthority, jdbcStores == null ? null : jdbcStores.models(),
                metadataBootstrap == null ? null : metadataBootstrap.catalogRegistry(),
                observability.metricsProvider());
        if (metaRuntime != null && !externalQueryOwner && config.ddlLeaderRoutingEnabled()) {
            ha.haService().setExternalLeaderLookup(metaRuntime::readLeaderEndpoint);
        }
        query = buildQueryBootstrap();
        if (metaRuntime != null) {
            query.configureMetaWorkerRegistry(metaRuntime.workerRegistry());
            query.configureMetaCatalogAuthority(dedicatedMetaQuery() ? security.metaCatalogAuthority()
                    : new CoordinatorMetaCatalogAuthority(metaRuntime), metaCatalogProjection,
                    java.util.Optional.ofNullable(meta.sourceFrames())
                            .map(route -> new MetaSourceObjects(route, metaSourceFrameAccessor)));
            var anchors = java.util.Objects.requireNonNull(metaExecutionAnchors, "Meta execution authority");
            query.configureMetaSqlSessionStore(new MetaSqlSessionMembership(
                    metaSqlSessionStore(metaRuntime, anchors::current),
                    new MetaTenantMembership(metaRuntime.sourceCatalogAuthority(), metaRuntime::requireTenantReady)));
            query.configureMetaQueryJournal(new MetaQueryJournalLifecycle.Authority(
                    metaQueryJournalPublisher(metaRuntime, meta.journal()), anchors::current,
                    security.authenticationManager(),
                    anchors::reserveCoordinatorStatement, anchors::recordCoordinatorExit));
            query.configureMetaTaskAuthority(metaRuntime::executionAuthorityEpoch,
                    (tasks, writes) -> metaTaskSelectionEmitter(() -> metaRuntime, meta.sourceFrames(),
                            metaSourceFrameAccessor, tasks, writes, id -> query.queryManager().getStateMachine(id),
                            admissionStateDirectory));
        }
        query.setNativeReadReceiptPorts(nativeReadReceiptPorts);
        if (nativeIndexOutput != null) query.configureNativeIndexOutput(nativeIndexOutput);
        if (generatedAnnModel != null) query.configureGeneratedAnnRead(this::requireGeneratedAnnQueryModel);
        var generatedOutput = snapshotGeneratedValuesOutput();
        if (generatedOutput != null) query.configureGeneratedValuesOutput(generatedOutput);
        var generatedRead = snapshotGeneratedValuesRead();
        if (generatedRead != null) query.configureGeneratedValuesRead(generatedRead.enrollment());
        var ossGeneratedSource = snapshotIcebergOssGeneratedSource();
        if (ossGeneratedSource != null) query.configureIcebergOssGeneratedSource(ossGeneratedSource);
        query.start(processStore == null ? null : processStore.identity());
        var witnessRole = snapshotGeneratedInputWitnessRole();
        if (witnessRole != null) query.installGeneratedInputWitness(witnessRole);
        var originalRead = snapshotOriginalReadRelease();
        if (originalRead.result() != null) {
            query.installOrdinaryQueryContinuation(originalRead.result(), originalRead.compute());
        }
        var installedCompaction = lanceCompactionStartup == null ? compactionDeployment
                : lanceCompactionStartup.activate(compactionDeployment, query, lanceCompactionCatalogs())
                        .withPaimonDynamicHash(compactionDeployment.paimonDynamicHash())
                        .withPaimonLookupMor(compactionDeployment.paimonLookupMor());
        if (retainedStageFileRead != null) {
            if (installedCompaction == null) {
                throw new IllegalStateException("Retained FILE requires the existing authenticated stage listener");
            }
            query.installRetainedStageFileRead(retainedStageFileRead, nativeDatasetControl);
        }
        if (installedCompaction != null) {
            query.prepareQualifiedCompactionRecovery(installedCompaction, paimonCatalogFactory);
        }
        http = buildHttpBootstrap();
        int boundPort = http.bind();
        if (metaRuntime != null) {
            metaRuntime.attachWorkerManager(query.workerManager());
            metaRuntime.start(boundPort);
        }
        ha.start(query, boundPort);
        var invalidationPoller = moduleBootstrap.catalogMaintenance().getInvalidationPoller();
        if (invalidationPoller != null) {
            invalidationPoller.start();
        }
        query.startCoordinationLoops();
        if (installedCompaction != null) {
            query.startQualifiedCompaction(installedCompaction, paimonCatalogFactory, icebergCompactionCatalogs,
                    nativeDatasetControl);
        }
        boolean scheduledQuality = dedicatedMetaQuery() && config.role().isMaintenance();
        if (scheduledQuality) {
            query.installMetaQualitySchedules(metaRuntime, verifiedQualityTerm(maintenanceLeaderElection));
        } else if (config.role().isMaintenance() && (installedCompaction != null || metaRuntime != null)) {
            startMaintenanceLeadership();
        }
        startCdcWorkerRuntime();
        http.start();
        ha.startJournalRecovery();
        if (scheduledQuality) startMaintenanceLeadership();
    }

    private LanceRecordedCompactionDeployment.HostedCatalogs lanceCompactionCatalogs() {
        if (metadataBootstrap == null || connectorHandleFactory == null || nativeDatasetControl == null) {
            throw new IllegalStateException("Lance compaction requires the initialized serving catalog owner");
        }
        return new LanceRecordedCompactionDeployment.HostedCatalogs(metadataBootstrap.catalogRegistry(),
                connectorHandleFactory, secretResolver, nativeDatasetControl::sourceForCatalog);
    }

    private void startCdcWorkerRuntime() {
        if (streamingBootstrap == null) {
            return;
        }
        var workers = query.cdcWorkerDispatch(ha.haService(),
                java.util.Optional.ofNullable(originalIcebergRuntime));
        cdcRuntime = new JournaledCdcRuntime(streamingBootstrap, metadataBootstrap.catalogRegistry(),
                query.writeCommitJournal(),
                query.queryDispatcher().writeAuthorityResolver(),
                executionAuthority, workers, null, maintenanceLeadership, cdcStreamFeed());
        streamingBootstrap.attachJournaledRuntime(cdcRuntime);
        LOG.info("event=cdc_worker_runtime_started");
    }

    private void startLocalCdcRuntime() {
        var catalogs = metadataBootstrap.catalogRegistry();
        var journal = WriteCommitComponentFactory.createJournal(metadataDataSource);
        var quarantine = WriteCommitComponentFactory.createQuarantineStore(metadataDataSource);
        var recovery = WriteCommitComponentFactory.createRecoveryService(journal, catalogs, quarantine);
        var resolver = GeneratedValueMaterializationCoordinator.writeAuthoritySupplier(
                catalogs, metadataDataSource, null, jdbcStores.models(),
                        new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                        AuthorizationTransactionGate::lockPublication,
                        CoordinatorTableWriteAuthority.create());
        cdcRuntime = new JournaledCdcRuntime(streamingBootstrap, catalogs, journal, resolver,
                executionAuthority, null, new LocalCdcBatchExecutor(journal, executionAuthority, recovery, quarantine,
                        streamingBootstrap.converterRegistry()),
                maintenanceLeadership, cdcStreamFeed());
        streamingBootstrap.attachJournaledRuntime(cdcRuntime);
        LOG.info("event=cdc_local_journaled_runtime_started");
    }

    private RunningStreamFeed cdcStreamFeed() {
        var jdbc = config.metadataJdbcConfig();
        return new JdbcRunningStreamFeed(jdbc.jdbcUrl(), jdbc.username(), jdbc.password());
    }

    private boolean hasDurableExternalRegistrationOwner() {
        return metadataDataSource != null && ha != null && ha.haService() != null;
    }

    private QueryBootstrap buildQueryBootstrap() {
        releasePolicies.externalRegistrations().forEach(role ->
                role.requireDeployment(config, hasDurableExternalRegistrationOwner()));
        releasePolicies.externalMetadata().requireDurableOwner(hasDurableExternalRegistrationOwner());
        if (releasePolicies.retainedRealtimeHistory().isPresent()) {
            config.requireAuthenticatedTenancy();
            if (metadataDataSource == null || ha.haService() == null
                    || config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalStateException("Retained event history requires its durable original mTLS read owner");
            }
        }
        // Keep JDBC-backed format classes out of the dedicated QUERY runtime, including method handles.
        java.util.Optional<org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority>
                paimonSourceAuthority = paimonCatalogFactory.isEmpty() ? java.util.Optional.empty()
                        : paimonCatalogFactory.map(PaimonAuthoritativeCatalogFactory::datasetSourceAuthority);
        var result = new QueryBootstrap(config,
                observability.tracingProvider(), observability.metricsProvider(),
                security.accessControl(),
                metadataBootstrap, moduleBootstrap, metadataDataSource, streamingBootstrap,
                ha.haService(),
                secretResolver, dataCatalog.stores(), jdbcStores, paimonSourceAuthority,
                releasePolicies, metaRuntime);
        var blobRoles = snapshotBlobReadRoles();
        if (blobRoles.flight() != null) {
            if (metadataDataSource == null || ha.haService() == null) {
                throw new IllegalStateException("Original Blob Flight requires the durable Dataset query owner");
            }
            result.configureBlobFlight(blobRoles.flight());
        }
        if (blobRoles.ossRest() != null) {
            if (metadataDataSource == null || ha.haService() == null) {
                throw new IllegalStateException("Public OSS Blob requires the durable Dataset query owner");
            }
            result.configureOssBlobRest(blobRoles.ossRest());
        }
        if (blobRoles.ossFlight() != null) {
            result.configureOssBlobFlight(blobRoles.ossFlight());
        }
        var tensorRole = snapshotOssTensorRole();
        if (tensorRole != null) {
            if (metadataDataSource == null || ha.haService() == null) {
                throw new IllegalStateException("Public OSS tensor requires the durable Dataset query owner");
            }
            result.configureOssTensor(tensorRole);
        }
        var originalRoles = new java.util.ArrayList<
                org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime>();
        if (originalSdkWriteDeployment != null) {
            config.requireAuthenticatedTenancy();
            if (metadataDataSource == null || ha.haService() == null || paimonCatalogFactory.isEmpty()
                    || config.transport().fileCustodyPeerRoster().isEmpty()) {
                throw new IllegalStateException("Original SDK writes require their durable original host");
            }
            originalPaimonRuntime = originalSdkWriteDeployment.openRuntime(
                    paimonCatalogFactory.orElseThrow(), metadataDataSource,
                    ha.haService()::currentDurableExecutionAnchor);
            originalRoles.add(originalPaimonRuntime);
        }
        if (originalIcebergWriteDeployment != null) {
            config.requireAuthenticatedTenancy();
            if (metadataDataSource == null || ha.haService() == null || config.core().pluginDirectory().isEmpty()
                    || config.transport().fileCustodyPeerRoster().isEmpty() || connectorHandleFactory == null) {
                throw new IllegalStateException("Original Iceberg requires its durable private query host");
            }
            originalIcebergRuntime = originalIcebergWriteDeployment.openRuntime(
                    connectorHandleFactory, secretResolver, jdbcStores.models(), metadataDataSource,
                    metadataBootstrap.catalogRegistry()::getCatalogDescriptor,
                    ha.haService()::currentDurableExecutionAnchor);
            originalRoles.add(originalIcebergRuntime);
        }
        if (!originalRoles.isEmpty()) {
            result.setOriginalSdkWrites(java.util.Optional.of(
                    new org.pangrova.coordinator.query.task.write.CompositeOriginalSdkWriteRuntime(originalRoles)));
        }
        return result;
    }

    private HttpBootstrap buildHttpBootstrap() {
        return new HttpBootstrap(config,
                observability.tracingProvider(), security.authenticationManager(),
                query.taskStatusReceiver(), query, query.workerManager(),
                moduleBootstrap.getCdcLifecycleManager(), this,
                dedicatedMetaQuery() ? new MetaWorkerCatalogLookup(metaRuntime, metaCatalogProjection)
                        : metadataBootstrap != null ? metadataBootstrap.metadataService() : null);
    }

    org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource copySourceReadResource() {
        var accessControl = query.accessControl();
        if (metadataDataSource == null || accessControl == null || ha == null) {
            return null;
        }
        return new org.pangrova.server.coordinator.http.endpoint.copy.CopySourceReadResource(
                CoordinatorJdbcStores.copySourceReads(metadataDataSource, accessControl),
                ha.haService());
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

    /** Current HA epoch published through Worker registration and heartbeat acknowledgements. */
    long currentCoordinatorEpoch() {
        if (ha == null) {
            throw new IllegalStateException("Coordinator HA service is not initialized");
        }
        long epoch = ha.haService().getCurrentEpoch();
        if (epoch <= 0) {
            throw new IllegalStateException("Coordinator HA epoch is not initialized: " + epoch);
        }
        return epoch;
    }

    org.pangrova.common.client.query.QueryOwnerEndpoint queryOwnerEndpoint(int httpPort) {
        return new org.pangrova.common.client.query.QueryOwnerEndpoint(config.coordinatorId(),
                ha.haService().getLocalIncarnation(), config.coordinatorTransportAdvertisedHost(), httpPort);
    }

    /** Stops admission and releases every owned subsystem in dependency order. */
    public void shutdown() {
        synchronized (this) {
            if (metaDeployment != null) lifecycle.sealConfiguration();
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
        CoordinatorShutdownSequence.closeOwnedResources(lifecycle, new CoordinatorShutdownSequence.ShutdownOwners(
                query, ha, maintenanceLeadership, branchTtlCleanupTask, cdcRuntime,
                http, moduleBootstrap,
                nativeDatasetControl, metadataBootstrap, paimonFormatLease, connectorHandleFactory,
                executionAuthority, metadataDataSource, security, observability, coordinationProvider,
                metaRuntime, metaCatalogConfigAccessor, metaSourceFrameAccessor, metaQueryJournalAccessor));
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

    private ExternalRegistrationQuery.Dependencies externalRegistrationQueryDependencies() {
        return new ExternalRegistrationQuery.Dependencies(
                executionId -> requireExternalRegistrationQuery().queryManager().getStateMachine(executionId),
                this::requireExternalRegistrationCatalog,
                anchor -> ha.haService().validateDurableExecutionToken(anchor.executionId(), anchor.fencingToken()));
    }

    private ExternalLanceReleaseAuthority.Dependencies externalRegistrationDependencies() {
        var original = externalRegistrationQueryDependencies();
        return new ExternalLanceReleaseAuthority.Dependencies(original.queries(),
                () -> requireExternalRegistrationQuery().queryDispatcher().workerSelector(),
                workerId -> requireExternalRegistrationQuery().workerManager().getWorker(workerId),
                original.currentCatalog(), original.currentExecution());
    }

    private void requireExternalRegistrationCatalog(org.pangrova.metadata.api.catalog.CatalogDescriptor catalog,
            String tenant) {
        requireExternalRegistrationQuery();
        var current = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(
                metadataBootstrap.catalogRegistry(), catalog.name(), tenant);
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(catalog);
        current.requireExpected(org.pangrova.common.crypto.Sha256Digests.sha256Hex(binding.toByteArray()));
    }

    private QueryBootstrap requireExternalRegistrationQuery() {
        if (!lifecycle.isRunning() || query == null || metadataBootstrap == null
                || !hasDurableExternalRegistrationOwner()) {
            throw new IllegalStateException("External registration requires its running original query owner");
        }
        return query;
    }

    private java.util.Optional<ExternalTableMetadataControl> externalMetadataControl() {
        var roles = releasePolicies.externalMetadata();
        var originalQueries = new ExternalRegistrationQuery(externalRegistrationQueryDependencies(),
                java.time.Duration.ofSeconds(config.queryTimeoutSeconds()), java.time.Clock.systemUTC());
        var dependencies = new ExternalTableMetadataControl.Dependencies(
                () -> connectorHandleFactory, nativeDatasetControl::catalogAuthority, secretResolver, originalQueries);
        var control = roles.control(dependencies);
        if (externalLanceRead != null) control.installLanceRead(externalLanceRead);
        if (externalPaimonRead != null) control.installPaimonRead(externalPaimonRead);
        return java.util.Optional.of(control);
    }

    /** Explicitly selected Meta-managed Iceberg catalog authority; external SDK catalogs stay external. */
    private java.util.Optional<org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority>
            managedIcebergCatalogAuthority(org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor) {
        if (metaRuntime == null || !MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new CoordinatorMetaIcebergCatalogAuthority(metaRuntime, descriptor));
    }

    private void startMetadata(IcebergEqualityReadQualification equalityRead,
            org.pangrova.protocol.catalog.IcebergMixedReadQualification mixedRead) {
        if (!config.metadataEnabled()) {
            if (releasePolicies.realtimeEvents().present() || !releasePolicies.externalRegistrations().isEmpty()) {
                throw new IllegalStateException("Qualified realtime event roles require the durable metadata owner");
            }
            if (releasePolicies.generatedSource().isPresent()) {
                throw new IllegalStateException("Qualified generated source requires the durable metadata owner");
            }
            LOG.info("event=phase_skipped phase=metadata reason=not_configured");
            return;
        }
        try {
            CoordinatorBootstrapConfig.MetadataJdbcConfig jdbc = config.metadataJdbcConfig();
            if (jdbc == null) {
                throw new IllegalStateException("metadataEnabled=true but metadataJdbcConfig is null");
            }
            metadataDataSource = PooledDataSourceFactory.create(jdbc.jdbcUrl(), jdbc.username(), jdbc.password());
            CoordinatorLeaseBootstrap.forMetadata(metadataDataSource, config.role(), metaDeployment != null,
                    config.streamingEnabled()).ifPresent(provider -> {
                        coordinationProvider = provider;
                        distributedLease = java.util.Objects.requireNonNull(provider.lease(), "coordination lease");
                    });
            SchemaMigrationRunner.migrate(metadataDataSource);
            if (metaDeployment == null) {
                coordinatorRegistry = java.util.Objects.requireNonNull(coordinationProvider.registry(),
                        "coordinator registry");
            }
            jdbcStores = new CoordinatorJdbcStores(metadataDataSource);
            dataCatalog.publish(jdbcStores.dataCatalog());
            var jdbcDeployments = metaDeployment == null
                    ? new PostgresCatalogDeploymentRepository(metadataDataSource) : null;
            CatalogDeploymentRepository deployments = jdbcDeployments != null
                    ? jdbcDeployments : java.util.Objects.requireNonNull(metaCatalogProjection,
                            "Meta catalog deployment projection must be configured");
            var tables = new PostgresTableProjectionRepository(metadataDataSource);
            var projections = new PostgresMetadataProjectionTransactions(metadataDataSource);
            ClassLoader cl = getClass().getClassLoader();
            var tableStores = loadTableStores(cl, metadataDataSource);
            var dynamicHashPlacement = new PaimonDynamicHashPlacement(compactionDeployment == null
                    ? java.util.List.of() : compactionDeployment.paimonDynamicHash()).catalogPolicy();
            var lookupMorPlacement = new PaimonLookupMorPlacement(compactionDeployment == null
                    ? java.util.List.of() : compactionDeployment.paimonLookupMor()).catalogPolicy();
            nativeDatasetControl = new NativeDatasetControlBootstrap(config.internalAuthSecret(),
                    () -> query, () -> ha == null ? null : ha.haService(), metadataDataSource,
                    jdbcStores.models(), secretResolver,
                    new PaimonMowPlacement(compactionDeployment == null ? java.util.List.of()
                            : compactionDeployment.paimonMow()).catalogPolicy(), dynamicHashPlacement,
                    lookupMorPlacement);
            var extent = snapshotBlobExtent();
            if (extent != null) nativeDatasetControl.installBlobExtent(extent);
            if (equalityRead != null) {
                nativeDatasetControl.installIcebergEqualityRead(equalityRead, nativeReadReceiptPorts);
            }
            if (externalLanceRead != null) nativeReadReceiptPorts.bindExternalLanceRead(externalLanceRead);
            if (externalPaimonRead != null) nativeReadReceiptPorts.bindExternalPaimonRead(externalPaimonRead);
            if (mixedRead != null) {
                nativeDatasetControl.installIcebergMixedRead(mixedRead, nativeReadReceiptPorts);
            }
            if (lanceOssStableMutation != null) {
                nativeDatasetControl.installOriginalOssStableMutation(lanceOssStableMutation);
                nativeReadReceiptPorts.bindPrivateOssStableMutation(lanceOssStableMutation,
                        releasePolicies.selectedOssPartition().orElseThrow());
            }
            if (lanceOssOverwrite != null) {
                nativeDatasetControl.installOriginalOssOverwrite(lanceOssOverwrite);
                nativeReadReceiptPorts.bindPrivateOssOverwrite(lanceOssOverwrite);
            }
            releasePolicies.realtimeEvents().install(nativeDatasetControl);
            releasePolicies.generatedSource().ifPresent(role -> role.install(nativeDatasetControl));
            releasePolicies.selectedOssPartition().ifPresent(nativeDatasetControl::installOriginalOssSelectedRead);
            releasePolicies.paimonOssLogicalRead().ifPresent(proof ->
                    nativeDatasetControl.installPaimonOssLogicalRead(proof, nativeReadReceiptPorts));
            releasePolicies.paimonSnapshotHistory().ifPresent(proof ->
                    nativeDatasetControl.installPaimonSnapshotHistory(proof, nativeReadReceiptPorts));
            releasePolicies.externalRegistrations().forEach(role -> role.install(nativeDatasetControl,
                    java.time.Duration.ofSeconds(config.queryTimeoutSeconds()), externalRegistrationDependencies(),
                    java.time.Clock.systemUTC()));
            nativeReadReceiptPorts.bind(nativeDatasetControl::receiptPortForCatalog);
            var externalMetadata = externalMetadataControl();
            connectorHandleFactory = new PluginConnectorHandleFactory(
                    cl, secretResolver, nativeDatasetControl::forCatalog, nativeDatasetControl::sourceForCatalog,
                    config.core().pluginDirectory(),
                    catalog -> externalMetadata.flatMap(role -> role.forCatalog(catalog)),
                    catalog -> externalMetadata.flatMap(role -> role.forReadDiscovery(catalog)),
                    catalog -> externalMetadata.flatMap(role -> role.forLanceRead(catalog)),
                    this::managedIcebergCatalogAuthority);
            externalMetadata.ifPresent(ExternalTableMetadataControl::requireInstalledArtifacts);
            if (compactionDeployment != null && !compactionDeployment.ordinaryIceberg().isEmpty()) {
                icebergCompactionCatalogs = java.util.Optional.of(new IcebergCompactionCatalogs(
                        compactionDeployment.ordinaryIceberg(), deployments::getCatalogDescriptor,
                        connectorHandleFactory, secretResolver,
                        nativeDatasetControl::qualifiedIcebergAuthority,
                        deployment -> nativeDatasetControl.catalogAuthority(deployment)::openIcebergCompactionStage));
            }
            paimonFormatLease = originalSdkWriteDeployment == null
                    ? connectorHandleFactory.acquireRequiredServiceIfInstalled(ConnectorFormat.PAIMON.connectorId(),
                            org.pangrova.protocol.catalog.PaimonCatalogFormat.class).orElse(null)
                    : originalSdkWriteDeployment.acquireFormat(connectorHandleFactory);
            paimonCatalogFactory = PaimonAuthoritativeCatalogFactory.create(metadataDataSource, secretResolver,
                    jdbcStores.models(), java.util.Optional.ofNullable(paimonFormatLease).map(
                            org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease::scopedService),
                    tableStores.control(), new PaimonMowPlacement(compactionDeployment == null ? java.util.List.of()
                            : compactionDeployment.paimonMow()).catalogPolicy(), dynamicHashPlacement,
                    lookupMorPlacement);
            if (jdbcDeployments != null) {
                jdbc.catalogSeedDirectory().ifPresent(directory ->
                        StartupCatalogs.install(directory, jdbcDeployments, connectorHandleFactory));
            } else if (jdbc.catalogSeedDirectory().isPresent()) {
                throw new IllegalStateException(
                        "Meta catalog membership refuses a PostgreSQL catalog seed directory; "
                                + "use the verified Meta baseline");
            }
            var cache = jdbc.cache().open(cl);
            try {
                var federationFactory = new PluginFederationHandleFactory(cl, secretResolver, cache);
                metadataBootstrap = MetadataBootstrap.initialize(
                        tableStores, deployments, tables, projections,
                                new PostgresMetadataSyncRepository(metadataDataSource),
                        PaimonAuthoritativeCatalogFactory.withPrivateMetadata(
                                connectorHandleFactory, paimonCatalogFactory),
                        federationFactory,
                        new JdbcMaterializationRepository(metadataDataSource),
                        new JdbcMaterializationCatalog(metadataDataSource), cache);
            } catch (RuntimeException | Error failure) {
                try {
                    cache.close();
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
            LOG.info("event=phase_started phase=metadata");
        } catch (RuntimeException e) {
            throw new BootstrapFailedException("Metadata", e);
        }
    }

    private void startModules() {
        moduleBootstrap = new ModuleIntegrationBootstrap();
        org.pangrova.persistence.coordination.api.lease.DistributedLease maintenanceLease = null;
        if (config.role().isMaintenance()) {
            if (metaDeployment != null) {
                maintenanceLease = new MetaMaintenanceLease(this::metaAuthority);
                maintenanceLeaderElection = org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection
                        .afterRegistration(maintenanceLease,
                                () -> MetaMaintenanceLease.holder(metaRuntime.currentProcessFence()));
            } else {
                maintenanceLease = ensureDistributedLease();
                String processOwner = config.coordinatorId() + "/" + java.util.UUID.randomUUID();
                maintenanceLeaderElection = new org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection(
                        maintenanceLease, processOwner);
            }
        }
        if (distributedLease != null) {
            moduleBootstrap.setDistributedLease(distributedLease);
        }
        if (metadataBootstrap != null) {
            moduleBootstrap.setCatalogRegistry(metadataBootstrap.catalogRegistry());
            moduleBootstrap.catalogMaintenance().setMetadataSyncDeps(
                    metadataBootstrap.syncService(), metadataBootstrap.catalogRegistry());
        }
        if (config.governanceEnabled()) {
            var metadata = java.util.Objects.requireNonNull(metadataBootstrap, "metadataBootstrap");
            var election = maintenanceLeaderElection;
            moduleBootstrap.startGovernance(config, metadataDataSource, metadata.columnTagEvents(),
                    scheduledQualityTerm(config.role(), maintenanceLease, election));
            metadata.replayColumnTags();
        }
        moduleBootstrap.startResilience(config);
        if (!dedicatedMetaQuery()) moduleBootstrap.startTenant(config, metadataDataSource);
        moduleBootstrap.startOperations(config);
        startRoleIndexing();
        if (metadataBootstrap != null) {
            moduleBootstrap.catalogMaintenance().setVersionObserver(metadataBootstrap.versionObserver());
        }
        if (metadataDataSource != null && metadataBootstrap != null) {
            // The Meta catalog installer is the sole deployment owner. Database projection events
            // still invalidate cached tables, but their IDs have no relation to Meta progress.
            var invalidationPoller = metaDeployment != null
                    ? PostgresInvalidationPoller.projectionReader(metadataDataSource, metadataBootstrap.metadataCache())
                    : CoordinatorInvalidationProgress.createPoller(metadataDataSource,
                            metadataBootstrap.metadataCache(),
                            coordinatorRegistry, config.role(), config.coordinatorId(),
                            executionAuthority.incarnation(), this::reconcileCatalog);
            moduleBootstrap.catalogMaintenance().setInvalidationPoller(invalidationPoller);
            invalidationPoller.validateSchema();
            if (!config.role().isQuery()) {
                invalidationPoller.start();
            }
        }
    }

    private void reconcileCatalog(String catalog) {
        var report = metadataBootstrap.catalogRegistry().reconcileCatalog(catalog);
        if (!report.loadFailed().isEmpty()) {
            // Leave the entry unacknowledged until every local handle has loaded.
            throw new IllegalStateException("Catalog '" + catalog
                    + "' failed to load on invalidation; the poller must retry");
        }
    }

    private void startRoleIndexing() {
        if (config.role().isMaintenance()) {
            moduleBootstrap.startStreaming(config, metadataDataSource,
                    metadataBootstrap != null ? metadataBootstrap.catalogRegistry() : null);
            startMaintenanceIndexing();
        } else if (config.role().isQuery() && config.indexingEnabled() && metadataBootstrap != null) {
            startIndexQuery();
        }
    }

    private void startMaintenanceIndexing() {
        if (!config.indexingEnabled() || metadataBootstrap == null) return;
        startIndexing();
        var indexing = moduleBootstrap.getIndexingBootstrap();
        if (indexing == null) {
            throw new IllegalStateException("configured durable indexing/publication failed to initialize");
        }
        indexing.wireExecutionAuthority(executionAuthority);
        if (nativeIndexOutput != null) {
            indexing.installNativeIndexOutput(nativeIndexOutput.proof(), nativeIndexOutput.geometry());
        }
        if (generatedAnnModel != null) {
            if (nativeIndexOutput == null || !config.role().isQuery()) {
                throw new IllegalStateException(
                        "Generated ANN requires a combined Coordinator and signed Native writer");
            }
            indexing.installGeneratedAnnInput(jdbcStores.generations().generatedPublications(metadataDataSource),
                    this::measureGeneratedAnnModel, java.util.Optional.ofNullable(snapshotGeneratedValuesRead())
                            .map(CoordinatorGeneratedValuesReadDeployment::enrollment));
        }
        if (nativeIndexRetirement != null) {
            indexing.installNativeIndexRetirement(nativeIndexRetirement.proof(), nativeIndexRetirement.geometry(),
                    nativeIndexRetirement.credentialRef(),
                    reference -> nativeIndexRetirement.resolveCredential(reference, secretResolver));
        }
    }

    private void bindExecutionAuthority() {
        boolean metaMode = metaDeployment != null;
        if (metaMode && (admissionStateDirectory == null || admissionStateDirectory.toString().isBlank())) {
            throw new IllegalStateException(
                    "Coordinator Meta membership requires coordinator.admission.state-directory");
        }
        if (metadataDataSource == null) {
            if (config.role().isMaintenance() && config.indexingEnabled()) {
                throw new IllegalStateException(
                        "maintenance artifact publication requires its durable execution backend");
            }
            if (!metaMode) return;
        }
        String incarnation;
        if (metaMode || config.role().isQuery() && admissionStateDirectory != null) {
            processStore = ProcessIncarnationStore.open(admissionStateDirectory);
            if (config.role().isQuery()) processStore.claimAuthority("coordinator-statement");
            if (metaMode) {
                processStore.claimAuthority("coordinator-meta-membership");
            } else {
                JdbcCoordinatorWorkRecovery.publishRetired(metadataDataSource, processStore);
            }
            incarnation = processStore.identity().incarnationId();
        } else {
            incarnation = java.util.UUID.randomUUID().toString();
        }
        org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore executionAnchors;
        if (metaMode) {
            metaExecutionAnchors = new MetaExecutionAnchorStore(this::metaAuthority,
                    CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS, processStore.identity());
            executionAnchors = metaExecutionAnchors;
        } else {
            executionAnchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(
                    metadataDataSource);
        }
        executionAuthority = new org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority(
                executionAnchors, config.coordinatorId(), incarnation, EXECUTION_OWNER_LEASE_TTL);
    }

    /** Bind read approvals and original write registration to the same Coordinator task tracker. */
    static CoordinatorMetaTaskSelectionEmitter metaTaskSelectionEmitter(
            java.util.function.Supplier<CoordinatorMetaRuntime> runtime,
            ObjectLocation frameLocation, ObjectStoreAccessorProvider frameAccessor,
            org.pangrova.coordinator.task.CoordinatorTaskTracker taskTracker,
            org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker writeTracker,
            java.util.function.Function<String, org.pangrova.query.lifecycle.QueryStateMachine> states,
            Path admission) {
        return new CoordinatorMetaTaskSelectionEmitter(runtime,
                new CoordinatorMetaOriginalSourceTaskRegistrar(frameLocation, frameAccessor, taskTracker, writeTracker),
                new CoordinatorReadTaskApproval(taskTracker, states, new CoordinatorReadTaskWindows(
                        new TaskWindowObjects(frameLocation, frameAccessor), admission, taskTracker)));
    }

    private void requireMetaSqlSessionConfiguration(MetaStartup meta) {
        if (metaDeployment == null) {
            return;
        }
        if (dedicatedMetaQuery() && config.role().isMaintenance()
                && metaDeployment.qualityResultProvider().isPresent()
                && (meta.catalog() == null || meta.sourceFrames() == null)) {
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
        if (metaDeployment == null) return;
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

    private CoordinatorMetaRuntime openMetaRuntime(MetaStartup meta) {
        if (metaDeployment == null) {
            return null;
        }
        requireMetaSqlSessionConfiguration(meta);
        if (processStore == null) {
            throw new IllegalStateException("Coordinator Meta membership requires durable process identity");
        }
        var runtime = new CoordinatorMetaRuntime(metaDeployment, config.coordinatorId(),
                processStore.identity().incarnationId(), config.coordinatorTransportAdvertisedHost(),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment(
                        config.shuffleMode().name(),
                        config.shuffleMode() == org.pangrova.config.enums.ShuffleMode.REMOTE
                                ? config.featureFlags().shuffleProvider() : null),
                meta.credentials());
        if (metadataBootstrap != null) {
            runtime.configureCatalogBaselineInstaller(new MetaCatalogBaselineInstaller(
                    java.util.Objects.requireNonNull(metaCatalogProjection, "Meta catalog projection"),
                    metadataBootstrap.catalogRegistry(), metadataBootstrap.metadataCache(),
                    meta.catalog(), metaCatalogConfigAccessor));
        } else if (dedicatedMetaQuery()) {
            runtime.configureCatalogBaselineInstaller(MetaCatalogBaselineInstaller.forProjection(
                    metaCatalogProjection, meta.catalog(), metaCatalogConfigAccessor));
        }
        return runtime;
    }

    private void startIndexing() {
        try {
            org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore indexMetadataStore =
                    new org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore(metadataDataSource,
                            CoordinatorTableWriteAuthority.create()::requireCurrent);
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogRegistry =
                    metadataBootstrap.catalogRegistry();
            org.pangrova.observability.api.metrics.MetricsProvider metricsProvider =
                    observability != null ? observability.metricsProvider() : null;
            org.pangrova.security.api.authorization.AccessControl accessControl =
                    security != null ? security.accessControl() : null;
            var indexing = new IndexingBootstrap(config.baseIndexPath(), maintenanceLeaderElection,
                    jdbcStores.generations().builds(metadataDataSource),
                    IndexingBootstrap.publicationRouter(jdbcStores.generations().indexPublications(metadataDataSource),
                            jdbcStores.generations().generatedPublications(metadataDataSource),
                            jdbcStores.generations().tabularPublications(metadataDataSource)),
                    config.indexingConfig(), config.artifactPublicationSettings());
            moduleBootstrap.startIndexing(indexMetadataStore, new JdbcIndexBuildClaimRepository(metadataDataSource),
                    catalogRegistry, metricsProvider, accessControl, indexing, secretResolver);
            LOG.info("event=phase_started phase=indexing");
        } catch (Exception e) {
            LOG.warn("event=phase_failed phase=indexing error={}", e.getMessage(), e);
        }
    }

    private void startIndexQuery() {
        try {
            org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore indexMetadataStore =
                    new org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore(metadataDataSource,
                            CoordinatorTableWriteAuthority.create()::requireCurrent);
            org.pangrova.observability.api.metrics.MetricsProvider metricsProvider =
                    observability != null ? observability.metricsProvider() : null;
            moduleBootstrap.startIndexQuery(indexMetadataStore, metricsProvider,
                    jdbcStores.generations().builds(metadataDataSource));
            LOG.info("event=phase_started phase=index_query");
        } catch (Exception e) {
            LOG.warn("event=phase_failed phase=index_query error={}", e.getMessage(), e);
        }
    }

    private void startStreamingBootstrap() {
        if (!config.streamingEnabled() || metadataDataSource == null) {
            LOG.info("event=phase_skipped phase=streaming_bootstrap reason={}",
                    !config.streamingEnabled() ? "not_enabled" : "no_datasource");
            return;
        }
        try {
            streamingBootstrap = new StreamingBootstrap(metadataDataSource, config.realtimeEventIoBudget());
            LOG.info("event=phase_started phase=streaming_bootstrap");
        } catch (Exception e) {
            LOG.warn("event=phase_failed phase=streaming_bootstrap error={}", e.getMessage(), e);
        }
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
                || !(lease instanceof MetaMaintenanceLease
                || lease instanceof org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease)) {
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
        if (!config.role().isQuery() && streamingBootstrap != null) {
            startLocalCdcRuntime();
        }
        maintenanceLeadership.start(metaRuntime == null ? java.util.Optional.empty()
                : java.util.Optional.of(new MetaScheduledQualityRecovery(this::metaAuthority)));
    }

    org.pangrova.persistence.coordination.api.lease.DistributedLease ensureDistributedLease() {
        if (distributedLease != null) {
            return distributedLease;
        }
        if (metadataDataSource != null) {
            throw new IllegalStateException("No control lease was selected for this metadata role");
        }
        if (System.getProperty("pangrova.coordination.lease.backend") != null) {
            throw new IllegalStateException("The explicitly configured coordination lease backend requires "
                    + "metadataEnabled=true and a metadata JDBC data source");
        }
        if (!config.transport().isLoopbackAdvertisedHost()) {
            throw new IllegalStateException(
                    "A distributed lease backend is required for a non-loopback coordinator "
                            + "(advertisedHost="
                            + config.coordinatorTransportAdvertisedHost() + ")");
        }
        distributedLease = new org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease();
        if (coordinatorRegistry == null) {
            coordinatorRegistry = new org.pangrova.persistence.coordination.memory.membership
                    .InMemoryCoordinatorRegistry();
        }
        LOG.warn("event=distributed_lease_fallback type=InMemory reason=single_node_loopback "
                + "coordinatorRegistry=InMemory");
        return distributedLease;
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

    org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry coordinatorRegistry() {
        return coordinatorRegistry;
    }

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
            var tenant = query.tenantResolver().resolve(identity).filter(ResolvedTenantContext::isActive)
                    .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
            return new StageAdmission(runtime, tenant.tenantId(), identity);
        }
    }
    public int getHttpPort() { return http != null && http.httpServer() != null ? http.httpServer().getPort() : -1; }
    public QueryManager getQueryManager() { return query != null ? query.queryManager() : null; }
    public WorkerManager getWorkerManager() { return query != null ? query.workerManager() : null; }
    CoordinatorMetaRuntime metaRuntime() { return metaRuntime; }

    /** Requires the live Meta hard lease when Meta mode is installed; legacy mode is unchanged. */
    @org.pangrova.common.api.annotation.Internal
    public void requireMetaLive() {
        CoordinatorMetaRuntime runtime = metaRuntime;
        if (runtime != null) {
            runtime.requireLive();
        }
    }
    public TracingProvider getTracingProvider() {
        return observability != null ? observability.tracingProvider() : null;
    }
    public MetadataBootstrap getMetadataBootstrap() { return metadataBootstrap; }
    /** Internal embedding seam for explicit original-input qualification, not an HTTP endpoint. */
    org.pangrova.coordinator.query.execution.QueryDispatcher originalInputQualificationDispatcher() {
        if (!lifecycle.isRunning() || query == null) {
            throw new IllegalStateException("Original input qualification requires the running query owner");
        }
        return query.queryDispatcher();
    }
    /** Existing Native control owner for the internal retained-Blob qualification fixture. */
    org.pangrova.connector.api.metadata.NativeDatasetControlPlane originalInputQualificationStorage(
            org.pangrova.metadata.api.catalog.CatalogDescriptor catalog) {
        if (!lifecycle.isRunning() || nativeDatasetControl == null) {
            throw new IllegalStateException("Original input qualification requires running Native control");
        }
        return nativeDatasetControl.forCatalog(catalog).orElseThrow();
    }

    void enrollDatasetWorkers(OrdinaryFileDeployment.Roster roster) {
        if (releasePolicies.paimonSnapshotHistory().isPresent()) {
            nativeDatasetControl.enrollPaimonHistoryWorkers(roster);
        }
        releasePolicies.searchRead().ifPresent(proof ->
                nativeDatasetControl.enrollSearchRead(proof, roster, nativeReadReceiptPorts));
        releasePolicies.searchPublication().ifPresent(pair -> nativeDatasetControl.enrollSearch(pair, roster));
        releasePolicies.scalarRead().ifPresent(proof ->
                nativeDatasetControl.enrollScalarRead(proof, roster, nativeReadReceiptPorts));
        releasePolicies.scalarPublication().ifPresent(pair -> nativeDatasetControl.enrollScalarIndex(pair, roster));
        releasePolicies.retainedOssBlob().ifPresent(verified -> {
            String id = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.retainedBlobWorkerId(verified);
            nativeDatasetControl.enrollRetainedOssBlob(verified, roster.requirePeer(id));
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
                || !config.metadataEnabled() || config.transport().fileCustodyPeerRoster().isEmpty()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalStateException("Generated witness requires authenticated durable query ownership");
        }
        config.requireAuthenticatedTenancy();
        generatedInputWitnessRole = java.util.Objects.requireNonNull(role);
    }

    private org.pangrova.coordinator.feature.TrainingDatasetReadService.BlobFlightRole blobFlightRole;

    synchronized void configureBlobFlight(TrustedReleaseEvidence.VerifiedRole verified) {
        if (blobFlightRole != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.metadataEnabled() || config.transport().fileCustodyPeerRoster().isEmpty()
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
                || !config.metadataEnabled() || config.transport().fileCustodyPeerRoster().isEmpty()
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
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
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
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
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
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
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
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.tenantEnabled()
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
                || !config.metadataEnabled() || !config.indexingEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null || !installed.geometry().root().equals(config.baseIndexPath())) {
            throw new IllegalStateException("Generated values output requires exact authenticated durable query root");
        }
        config.requireAuthenticatedTenancy();
        generatedValuesOutput = java.util.Objects.requireNonNull(installed);
    }

    /** Install the exact writer beside the original producer and durable dispatch owner. */
    private void requireGeneratedAnnQueryModel(org.pangrova.generation.api.publication.GenerationManifest index,
            org.pangrova.generation.api.job.GenerationDispatchSpec indexDispatch,
            org.pangrova.generation.api.job.GenerationDispatchSpec inputDispatch, String deployment) {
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
        if (!config.metadataEnabled() || !config.indexingEnabled() || !config.tenantEnabled()
                || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Native index output requires durable authenticated indexing");
        }
        config.requireAuthenticatedTenancy();
        nativeIndexOutput = java.util.Objects.requireNonNull(installed);
    }

    synchronized void configureIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        if (icebergOssGeneratedSource != null || !lifecycle.canConfigureStartup() || !config.role().isQuery()
                || !config.metadataEnabled() || !config.indexingEnabled() || !config.tenantEnabled()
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
                || !config.metadataEnabled() || !config.tenantEnabled() || config.shuffleTlsConfig() == null) {
            throw new IllegalArgumentException("Generated values read requires authenticated query startup");
        }
        config.requireAuthenticatedTenancy();
        var candidate = java.util.Objects.requireNonNull(installed);
        nativeReadReceiptPorts.bindPrivateGeneratedValuesRead(candidate.enrollment());
        generatedValuesRead = candidate;
    }

    /** Bind exact Native index serving before the scheduler can admit live work. */
    synchronized void configureNativeIndexRead(CoordinatorNativeIndexReadDeployment installed) {
        if (!lifecycle.canConfigureStartup() || !config.role().isQuery() || !config.metadataEnabled()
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
        if (!config.role().isMaintenance() || !config.metadataEnabled() || !config.indexingEnabled()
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
            var result = security.authenticationManager().authenticate(authentication);
            var identity = result.userIdentity();
            if (!result.success() || identity == null
                    || identity.principal() == null || identity.principal().isBlank()) {
                throw new AuthenticationRequiredException("Retained FILE requires an authenticated principal");
            }
            var tenant = query.tenantResolver().resolve(identity).filter(ResolvedTenantContext::isActive)
                    .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
            if (!file.object().tenantScope().equals(org.pangrova.common.crypto.Sha256Digests
                    .sha256Hex(tenant.tenantId()))) {
                throw new AuthorizationDeniedException("Retained FILE belongs to another tenant");
            }
            var caller = new org.pangrova.query.api.session.QuerySession(queryId,
                    java.util.Map.of("catalog", target.catalog(), "schema", target.schema()), identity,
                    tenant.tenantId(), java.util.Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new org.pangrova.query.api.session.QuerySession.SourceSelection(
                            java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var selected = new TrustedRetainedFileInsertSource(
                    source, version, membershipId, field, file, destinationColumn);
            return query.submitRetainedStageFileInsert(
                    queryId, sql, caller, target, limits, selected, nativeDatasetControl);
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

    org.pangrova.coordinator.generation.GenerationMultipartEndpoint generationMultipart() {
        return query.generationMultipart();
    }

    org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange ordinaryFileExchange() {
        if (nativeDatasetControl == null || query == null || query.taskTracker() == null
                || query.writeCommitTracker() == null) {
            throw new IllegalStateException("Ordinary file custody requires the original query and catalog owners");
        }
        var eventAuthority = new org.pangrova.persistence.catalog.postgresql.source.JdbcRealtimeEventStageAuthority(
                metadataDataSource);
        var events = config.realtimeEventIoBudget().enabled()
                ? new org.pangrova.coordinator.query.task.write.RealtimeEventCustodyExchange(
                        query.taskTracker()::getTaskRequest, eventAuthority, eventAuthority::retainAcknowledgement)
                : null;
        var blobReads = snapshotBlobReadRoles();
        return new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                query.taskTracker()::getTaskRequest, query.writeCommitTracker(),
                nativeDatasetControl::catalogAuthority, (owner, candidate) -> {
                    var source = owner.original().publication().reservation().base();
                    var catalog = metadataBootstrap.catalogRegistry().requireVisibleDescriptor(
                            owner.deployment().catalog(), source.key().tenant());
                    new org.pangrova.coordinator.metadata.OrdinaryPublicationStorage(secretResolver)
                            .transfer(catalog, owner, candidate);
                }, new org.pangrova.persistence.catalog.postgresql.source.JdbcLanceOrdinaryAcknowledgements(
                        metadataDataSource)::retain, events,
                        config.realtimeEventIoBudget().enabled()
                                ? nativeDatasetControl::requireRealtimeEventProof : null,
                        new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange.IndependentReadProofs(
                                query::proveOriginalHistoryRead,
                                blobReads.flight() == null && blobReads.ossFlight() == null
                                        ? null : query::proveOriginalRetainedBlobResult,
                                snapshotGeneratedInputWitnessRole() == null ? null : query::proveGeneratedInputWitness),
                        nativeDatasetControl::requireJointOfficialIndexReceipt);
    }

    java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange>
            originalPaimonReadExchange() {
        if (originalPaimonRuntime == null) return java.util.Optional.empty();
        var tracker = query.taskTracker();
        return java.util.Optional.of(originalSdkWriteDeployment.readExchange(originalPaimonRuntime,
                tracker::getTaskRequest, tracker::getWorkerForTask));
    }

    java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange>
            originalIcebergReadExchange() {
        if (originalIcebergRuntime == null) return java.util.Optional.empty();
        var tracker = query.taskTracker();
        return java.util.Optional.of(originalIcebergRuntime.readExchange(
                tracker::getTaskRequest, tracker::getWorkerForTask));
    }

    java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource
            .OriginalRead> externalIcebergProof() {
        final org.pangrova.protocol.catalog.IcebergMixedReadQualification installed;
        synchronized (this) {
            installed = icebergMixedRead;
        }
        boolean iceberg = installed != null && installed.hasExternalCohorts();
        if (!iceberg && externalPaimonRead == null && externalLanceRead == null) return java.util.Optional.empty();
        if (iceberg && releasePolicies.externalMetadata().readPlanning().isEmpty()) {
            throw new IllegalStateException("External Iceberg reads require signed frozen planning");
        }
        var verifier = query.externalIcebergVerifier(installed, externalMetadataControl().orElseThrow());
        return java.util.Optional.of(verifier::requireOriginal);
    }

    DataSource metadataDataSource() { return metadataDataSource; }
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
    static TableStores loadTableStores(ClassLoader loader, DataSource source) {
        var factories = new java.util.HashMap<String, TableStoreFactory>();
        for (var factory : java.util.ServiceLoader.load(TableStoreFactory.class, loader)) {
            String id = factory.identifier();
            if (factory.apiVersion() != TableStoreFactory.API_VERSION) {
                throw new IllegalStateException("Incompatible table storage provider: " + id);
            }
            if (id == null || id.isBlank() || factories.putIfAbsent(id, factory) != null) {
                throw new IllegalStateException("Blank or duplicate table storage provider: " + id);
            }
        }
        var factory = factories.get("postgresql");
        if (factory == null) throw new IllegalStateException("Missing PostgreSQL table storage provider");
        return factory.create(java.util.Optional.of(source));
    }

}
