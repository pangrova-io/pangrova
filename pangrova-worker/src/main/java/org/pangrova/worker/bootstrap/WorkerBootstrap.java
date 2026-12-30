package org.pangrova.worker.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.security.api.audit.AuditEventWriter;
import java.util.concurrent.CountDownLatch;

import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.bootstrap.phase.NativeFunctionBootstrap;
import org.pangrova.worker.bootstrap.phase.NativeRuntimeBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerHeartbeatBootstrap;
import org.pangrova.worker.cache.NativeCacheConfig;
import org.pangrova.worker.bootstrap.phase.WorkerHttpBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerTelemetryInitializer;
import org.pangrova.worker.bootstrap.phase.WorkerResourceBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerTaskBootstrap;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.task.TaskManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Orchestrates the full Worker startup/shutdown sequence. Delegates to sub-bootstraps:
 * Observability → Resource → NativeRuntime → Task → CDC → Transport → HTTP → Heartbeat. Shutdown
 * runs in reverse order.
 */
public final class WorkerBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerBootstrap.class);

    private final WorkerBootstrapConfig config;
    private final AuditEventWriter fileAudit;
    private final WorkerBootstrapLifecycle lifecycle = new WorkerBootstrapLifecycle();
    private final AtomicBoolean started = lifecycle.readyFlag();
    private final CountDownLatch shutdownCompleted = new CountDownLatch(1);
    private final WorkerTelemetryInitializer observability = new WorkerTelemetryInitializer();
    private final WorkerComponentRefs refs = new WorkerComponentRefs();
    private java.util.function.Function<org.pangrova.common.lifecycle.ProcessIncarnationStore,
            org.pangrova.worker.bootstrap.membership.WorkerMembership> metaMembershipFactory;

    public WorkerBootstrap(WorkerBootstrapConfig config, AuditEventWriter fileAudit) {
        this.fileAudit = checkNotNull(fileAudit, "fileAudit");
        this.config = checkNotNull(config, "config must not be null");
    }

    /** Installs the production Worker-local connector plugin runtime. */
    public void installProductionCatalogRuntime() {
        installProductionCatalogRuntime(java.util.Optional.empty(), java.util.Optional.empty());
    }

    /** Hard Meta membership installed after the real local process identity exists. */
    @org.pangrova.common.api.annotation.Internal
    public void configureMetaMembership(
            java.util.function.Function<org.pangrova.common.lifecycle.ProcessIncarnationStore,
                    org.pangrova.worker.bootstrap.membership.WorkerMembership> factory) {
        lifecycle.beginConfiguration();
        try {
            if (metaMembershipFactory != null || refs.metaMembership() != null) {
                throw new IllegalStateException("Worker Meta membership already configured");
            }
            metaMembershipFactory = checkNotNull(factory, "meta membership factory");
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit independent Paimon role for the same registered private task channel. */
    public void installQualifiedPaimonCatalogRuntime(
            WorkerCatalogRuntime.OriginalPaimonRole role) {
        installProductionCatalogRuntime(java.util.Optional.of(role), java.util.Optional.empty());
    }

    /** Both independent roles use the existing registered private task channel. */
    public void installQualifiedOriginalSdkCatalogRuntime(
            java.util.Optional<WorkerCatalogRuntime.OriginalPaimonRole> paimon,
            java.util.Optional<WorkerCatalogRuntime.OriginalIcebergRole> iceberg) {
        installProductionCatalogRuntime(paimon, iceberg);
    }

    private void installProductionCatalogRuntime(java.util.Optional<WorkerCatalogRuntime.OriginalPaimonRole> paimon,
            java.util.Optional<WorkerCatalogRuntime.OriginalIcebergRole> iceberg) {
        lifecycle.beginConfiguration();
        try {
            requireUninstalledCatalog();
            var loader = Thread.currentThread().getContextClassLoader();
            boolean tls = config.transportSecurityConfig().fileCustodyTlsPort() != 0;
            if (paimon.isPresent() || iceberg.isPresent()) {
                if (!tls || config.pluginDirectory().isEmpty()) {
                    throw new IllegalStateException(
                            "Original SDK roles require registered mTLS and private plugins");
                }
                refs.setCatalogResourceResolver(WorkerCatalogRuntime.discoverQualifiedSdkRoles(
                        config.coordinatorUrl(), config.internalAuthSecret(), loader,
                        config.pluginDirectory().orElseThrow(), paimon, iceberg));
            } else {
                refs.setCatalogResourceResolver(WorkerCatalogRuntime.discover(
                        config.coordinatorUrl(), config.internalAuthSecret(), loader, config.pluginDirectory(), tls));
            }
        } finally {
            lifecycle.configured();
        }
    }

    /** The private preparation role can only be installed before registration on the original COPY listener. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedExactStagePreparation(ExactStagePreparationQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException("Exact FILE preparation requires authenticated COPY mTLS");
            }
            refs.installExactStagePreparation(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Retains independent frozen FILE read release evidence before Worker registration. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedFrozenStageRead(
            org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment deployment) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException("Frozen FILE read requires authenticated COPY mTLS");
            }
            refs.installFrozenStageRead(deployment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Retained FILE query release is absent by default and only installed on private COPY mTLS. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedRetainedStageFileRead(
            org.pangrova.worker.bootstrap.ownership.WorkerRetainedStageFileDeployment deployment) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException("Retained FILE requires authenticated COPY mTLS");
            }
            refs.installRetainedStageFileRead(deployment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit trusted release installation; normal Worker startup keeps this read owner absent. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedRealtimeHistoryRead(
            org.pangrova.worker.dataset.NativeRealtimeHistoryControl.Qualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0) {
                throw new IllegalStateException("Retained event history requires its original registered mTLS owner");
            }
            refs.setRealtimeHistoryQualification(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** The trusted signed cohort is independent of the REST window and ordinary Dataset reads. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedRetainedBlobFlight(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            if (!config.workerId().equals(enrollment.workerId())
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException("Retained Blob Flight requires its enrolled authenticated read owner");
            }
            refs.setRetainedBlobEnrollment(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independently signed extent control; the existing provider Flight role remains separate. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedBlobExtent(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                throw new IllegalStateException("Original extent requires its authenticated Worker control owner");
            }
            refs.setRetainedBlobExtentEnrollment(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit independent readonly release injection; never inferred from active storage or write authority. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedOriginalOssBlobRead(String enrolledWorkerId,
            org.pangrova.protocol.catalog.LanceOssBlobReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime)) {
                throw new IllegalStateException("Retained OSS Blob read requires the original catalog and mTLS");
            }
            if (!config.workerId().equals(enrolledWorkerId)) {
                throw new IllegalArgumentException("Retained OSS Blob read belongs to another Worker");
            }
            refs.installOriginalOssBlobReadQualification(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** The selected-partition proof alone never admits a stable mutation task. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedOriginalOssMutation(
            org.pangrova.protocol.catalog.LanceOssStableMutationQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            refs.installOriginalOssMutationQualification(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit original OSS Dataset read, independently signed and never inferred from Blob or write roles. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedOriginalOssSelectedRead(
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime)) {
                throw new IllegalStateException("Retained OSS Dataset read requires the original catalog and mTLS");
            }
            refs.installOriginalOssSelectedQualification(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independent local generated source cannot activate another read/write role. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification role) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            ((WorkerCatalogRuntime) refs.catalogResourceResolver()).installIcebergOssGeneratedSource(role);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independent public ordered typed OSS artifact role, not the private qualification toggle. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedTypedOssTarget(org.pangrova.worker.catalog.TypedOssTargetRole role) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            ((WorkerCatalogRuntime) refs.catalogResourceResolver()).installTypedOssTarget(role);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independent public tensor qualification cannot replace the original selected owner. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedOriginalOssTensorRead(
            org.pangrova.protocol.catalog.LanceOssTensorReadQualification role) {
        lifecycle.beginConfiguration();
        try {
            refs.installOriginalOssTensorQualification(role);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs a separate verified history role, without admitting plain Paimon reads or extra storage. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedPaimonSnapshotHistory(
            org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Paimon snapshot history requires registered catalog control and mTLS");
            }
            refs.installPaimonSnapshotHistory(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independently accepted original Paimon OSS logical owner; storage configuration is not qualification. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedPaimonOssLogicalRead(
            org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Paimon OSS logical read requires the original catalog and mTLS");
            }
            refs.installPaimonOssLogicalRead(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Trusted Worker host only; independently verified generated-value output role. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedGeneratedValuesWrite(WorkerComponentRefs.GeneratedValuesWriteEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            refs.installGeneratedValuesWrite(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Trusted host only; no independent registration can be created by a task. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedNativeIndexWrite(WorkerComponentRefs.NativeIndexWriteEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            refs.installNativeIndexWrite(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Independent original generated reader role; no index or write authorization. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedGeneratedValuesRead(WorkerComponentRefs.GeneratedValuesReadEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            refs.installGeneratedValuesRead(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Separate trusted read enrollment; it does not accept a writer's release evidence. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedNativeIndexRead(WorkerComponentRefs.NativeIndexReadEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            requireNativeIndexHost();
            refs.installNativeIndexRead(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Install only the independent signed remote private generated witness role. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedGeneratedInputWitnessVersioned(
            WorkerComponentRefs.GeneratedInputWitnessVersionedEnrollment enrollment) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0) {
                throw new IllegalStateException("Generated witness role requires original registered mTLS");
            }
            refs.installGeneratedInputWitnessVersioned(enrollment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Install only the independent signed local generated read role and the registered mTLS transport. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedGeneratedInputWitness(
            GeneratedInputWitnessReadRole role) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0) {
                throw new IllegalStateException("Generated witness role requires original registered mTLS");
            }
            refs.installGeneratedInputWitness(role);
        } finally {
            lifecycle.configured();
        }
    }

    private void requireNativeIndexHost() {
        if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
            throw new IllegalStateException("Native index role requires registered catalog control and mTLS");
        }
    }

    /** Installs the independently accepted Iceberg equality profile on the original packaged Worker. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedIcebergEqualityRead(
            org.pangrova.protocol.catalog.IcebergEqualityReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Iceberg equality READ requires registered catalog control and mTLS");
            }
            refs.installIcebergEqualityRead(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs only independently accepted external read evidence on the original packaged Worker. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedExternalLanceRead(
            org.pangrova.protocol.catalog.ExternalLanceReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("external Lance READ requires registered catalog control and mTLS");
            }
            refs.installExternalLanceRead(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs only independently accepted external read evidence on the original packaged Worker. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedExternalPaimonRead(
            org.pangrova.protocol.catalog.ExternalPaimonReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("external Paimon READ requires registered catalog control and mTLS");
            }
            refs.installExternalPaimonRead(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs only independently accepted mixed-read evidence on the original packaged Worker. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedIcebergMixedRead(
            org.pangrova.protocol.catalog.IcebergMixedReadQualification qualification) {
        lifecycle.beginConfiguration();
        try {
            if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Iceberg mixed READ requires registered catalog control and mTLS");
            }
            refs.installIcebergMixedRead(qualification);
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit independent original official index role injection; no inventory alone authorizes it. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedOfficialIndex(String enrolledWorkerId,
            java.util.List<org.pangrova.protocol.catalog.LanceOfficialIndexQualification> roles) {
        lifecycle.beginConfiguration();
        try {
            if (!config.workerId().equals(enrolledWorkerId)
                    || config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime)) {
                throw new IllegalStateException("Official index roles require the original registered mTLS catalog");
            }
            refs.installOfficialIndexQualifications(roles);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs the independently accepted scalar publication role before the Worker registers. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedScalarIndex(String enrolledWorkerId,
            org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification role) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Scalar index roles require the original registered mTLS catalog");
            }
            if (!config.workerId().equals(enrolledWorkerId)) {
                throw new IllegalArgumentException("Scalar index role belongs to another Worker");
            }
            refs.installScalarIndexQualification(role);
        } finally {
            lifecycle.configured();
        }
    }

    /** Explicit independently accepted scalar selected-read role, distinct from build and observe. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedScalarIndexRead(String enrolledWorkerId,
            org.pangrova.protocol.catalog.LanceScalarIndexReadQualification role) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().fileCustodyTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Scalar index read requires the original registered mTLS catalog");
            }
            if (!config.workerId().equals(enrolledWorkerId)) {
                throw new IllegalArgumentException("Scalar read role belongs to another Worker");
            }
            refs.installScalarReadQualification(role);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs one authenticated original maintenance role before the Worker can register. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedLanceFinalization(
            org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment deployment) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Lance finalization requires the original private Worker deployment");
            }
            refs.installLanceFinalization(deployment);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs the independent authenticated planning role before Worker registration. */
    @org.pangrova.common.api.annotation.Internal
    public void installQualifiedLanceRecordedPlanning(
            org.pangrova.worker.bootstrap.ownership.WorkerLanceRecordedPlanningDeployment deployment) {
        lifecycle.beginConfiguration();
        try {
            if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                    || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
                throw new IllegalStateException("Lance planning requires the original private Worker deployment");
            }
            refs.installLanceRecordedPlanning(deployment);
        } finally {
            lifecycle.configured();
        }
    }

    /**
     * Publishes the real local process identity before verified startup roles are installed.
     * No listeners, registration, or execution are started by this operation.
     */
    @org.pangrova.common.api.annotation.Internal
    public org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity prepareLocalAdmissionIdentity() {
        lifecycle.beginConfiguration();
        try {
            return ensureAdmissionIncarnation().identity();
        } finally {
            lifecycle.configured();
        }
    }

    private org.pangrova.common.lifecycle.ProcessIncarnationStore ensureAdmissionIncarnation() {
        if (refs.admissionIncarnation() == null) {
            refs.setAdmissionIncarnation(org.pangrova.common.lifecycle.ProcessIncarnationStore.open(
                    java.nio.file.Path.of(config.admissionStateDirectory())));
        }
        return refs.admissionIncarnation();
    }

    /** Executes the ordered startup sequence. */
    public void start() {
        lifecycle.beginStart();
        try {
            LOG.info("event=worker_bootstrap_start workerId={}", config.workerId());
            startPhases();
            lifecycle.started();
        } catch (RuntimeException | Error startupFailure) {
            rollbackStartup(startupFailure);
            throw startupFailure;
        }
    }

    private void startPhases() {
        if (metaMembershipFactory == null) {
            throw new IllegalStateException("Worker startup requires MetaServer membership");
        }
        var membership = metaMembershipFactory.apply(ensureAdmissionIncarnation());
        refs.setMetaMembership(checkNotNull(membership, "MetaServer membership"));
        observability.initialize(config);
        NativeCacheConfig nativeCacheConfig = buildNativeCacheConfig(config.cacheConfig());
        // Create the node pool before installing the Native callback, so every
        // subsequent Native allocation is charged to the same node cap as
        // transport buffers and the Flight service lease.
        WorkerResourceBootstrap.startResources(config, refs);
        NativeRuntimeBootstrap.initialize(config, refs, nativeCacheConfig);
        WorkerResourceBootstrap.startShuffleServiceLease(config, refs);
        var functionConfig = config.nativeFunctionConfigWithStorage();
        NativeFunctionBootstrap.initialize(refs, functionConfig);
        // Capability admission is sampled only after every JVM callback has
        // been installed successfully. A Worker must never advertise a
        // governed relation whose callback registration failed or was disabled.
        loadNativeCapabilities(refs, functionConfig);
        refs.realtimeHistoryQualification().ifPresent(qualification ->
                qualification.requireInventory(refs.nativeCapabilityInventory()));
        refs.retainedBlobEnrollment().ifPresent(role ->
                role.requireInventory(config.workerId(), refs.nativeCapabilityInventory()));
        refs.retainedBlobExtentEnrollment().ifPresent(role -> role.requireInventory(refs.nativeCapabilityInventory()));
        if (refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs) {
            var spool = config.resourceConfig().spillDirectory();
            if (spool != null && !spool.isBlank()) {
                catalogs.installManagedInsertSpool(java.nio.file.Path.of(spool.trim()).toAbsolutePath());
            }
            catalogs.requireSdkWriteInventory(refs.nativeCapabilityInventory());
            catalogs.requireTypedOssTargetInventory(config.workerId(), refs.nativeCapabilityInventory());
            catalogs.requireIcebergOssGeneratedSourceInventory(config.workerId(), refs.nativeCapabilityInventory());
        }
        refs.requireOfficialIndexInventory();
        WorkerResourceBootstrap.startNativeMetrics(refs, observability);
        refs.setWorkerMetrics(WorkerResourceBootstrap.startWorkerMetrics(refs, observability));
        WorkerTaskBootstrap.startTaskManager(config, refs, observability);
        WorkerHttpBootstrap.startHttp(config, refs, observability, started, fileAudit);
        WorkerHeartbeatBootstrap.register(config, refs);
        WorkerHeartbeatBootstrap.startHeartbeat(config, refs);
        LOG.info("event=worker_bootstrap_completed workerId={}", config.workerId());
    }

    private void rollbackStartup(Throwable startupFailure) {
        boolean success = false;
        try {
            new WorkerBootstrapCleanup(refs).close(config, observability);
            success = true;
        } catch (RuntimeException | Error cleanupFailure) {
            if (startupFailure != cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
        } finally {
            completeCleanup(success);
        }
    }

    /** Executes the ordered shutdown sequence (reverse of startup). */
    public void shutdown() {
        shutdown(false);
    }

    private void shutdown(boolean processExit) {
        if (!lifecycle.beginShutdown(refs)) {
            // Startup rollback may already have drained the runtime before the process hook runs.
            if (processExit && refs.nativeAllocationListener() != null) {
                NativeRuntime.finalizeNativeProcess();
            }
            return;
        }
        boolean success = false;
        try {
            LOG.info("event=worker_shutdown_start workerId={}", config.workerId());
            var cleanup = new WorkerBootstrapCleanup(refs);
            if (processExit) {
                cleanup.closeForProcessExit(config, observability);
            } else {
                cleanup.close(config, observability);
            }
            success = true;
            LOG.info("event=worker_shutdown_completed workerId={}", config.workerId());
        } finally {
            completeCleanup(success);
        }
    }

    /** Drains this Worker and finalizes Native resources at process exit. */
    public void shutdownForProcessExit() {
        shutdown(true);
    }

    private void completeCleanup(boolean success) {
        lifecycle.cleaned(success);
        if (success) {
            shutdownCompleted.countDown();
        }
    }

    /** Keeps the process entry point alive until owned resources finish shutdown. */
    public void awaitShutdown() throws InterruptedException {
        shutdownCompleted.await();
    }

    /** Loads and fail-closed validates native capabilities via the JNI channel. */
    private static void loadNativeCapabilities(
            WorkerComponentRefs refs, NativeFunctionConfig functionConfig) {
        if (!refs.nativeAvailable()) {
            LOG.info("event=phase_skipped phase=native_capabilities reason=native_unavailable");
            return;
        }
        try {
            NativeCapabilityAdvertisement.Advertisement advertisement =
                    NativeCapabilityAdvertisement.load(functionConfig);
            refs.setNativeCapabilityInventory(advertisement.encodedInventory());
            LOG.info(
                    "event=native_capabilities_loaded genericCount={} modelCount={} engineVersion={}",
                    advertisement.inventory().getCapabilitiesCount(),
                    advertisement.inventory().getModelsCount(),
                    advertisement.engineVersion());
        } catch (Exception e) {
            LOG.error("event=native_capabilities_load_failed error={}", e.getMessage(), e);
            throw new IllegalStateException(
                    "Native capability negotiation failed; Worker cannot become ready", e);
        }
    }

    /**
     * Converts the bootstrap {@link WorkerBootstrapConfig.CacheConfig} into the native-layer {@link
     * NativeCacheConfig} passed across the JNI boundary.
     */
    private static NativeCacheConfig buildNativeCacheConfig(WorkerBootstrapConfig.CacheConfig cc) {
        if (cc == null || !cc.enabled()) {
            return NativeCacheConfig.DISABLED;
        }
        return new NativeCacheConfig(
                true,
                cc.memoryCacheBytes(),
                cc.ssdCachePath(),
                cc.ssdCacheBytes(),
                cc.ssdShards(),
                cc.checkpointIntervalBytes(),
                cc.artifactCachePath(),
                cc.artifactCacheBytes(),
                cc.artifactTenantBytes(),
                cc.artifactIndexMemoryBytes());
    }

    // -- Public accessors --

    public boolean isStarted() {
        return started.get();
    }

    public int getHttpPort() {
        return refs.httpServer() != null ? refs.httpServer().getPort() : -1;
    }

    public int getTransportPort() {
        return refs.resultServerPort();
    }

    /** The server-side authenticated exact SDK verifier is injected before task startup. */
    public void installMaterializationEmptyVerifier(org.pangrova.worker.task.admission.MaterializationEmptyVerifier verifier){
        if(started.get()||refs.taskManager()!=null||!(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime))
            throw new IllegalStateException("Original empty materialization verifier must precede Worker startup");
        refs.installMaterializationEmptyVerifier(verifier);
    }

    /** Install the separate original proof provider before Worker readiness and Native task creation. */
    public void installMaterializationReadRole(
            org.pangrova.worker.task.admission.MaterializationReadVerifier verifier, AutoCloseable provider) {
        if (started.get() || refs.taskManager() != null
                || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime)) {
            throw new IllegalStateException("Original materialization read role must precede Worker startup");
        }
        refs.installMaterializationReadRole(new WorkerComponentRefs.MaterializationReadRole(verifier, provider));
    }

    /** Worker-local catalog resolver installed before task startup. */
    public org.pangrova.worker.catalog.CatalogResourceResolver catalogResourceResolver() {
        return refs.catalogResourceResolver();
    }

    public TaskManager getTaskManager() {
        return refs.taskManager();
    }

    public NodeMemoryPool getNodeMemoryPool() {
        return refs.nodeMemoryPool();
    }

    /**
     * Injects an externally-created CDC consumer for lifecycle management. Uses AutoCloseable to
     * avoid coupling pangrova-worker to pangrova-streaming.
     */
    public void setCdcConsumer(AutoCloseable consumer) {
        lifecycle.beginConfiguration();
        try {
            if (refs.cdcConsumer() != null) {
                throw new IllegalStateException("Worker CDC consumer already installed");
            }
            refs.setCdcConsumer(consumer);
        } finally {
            lifecycle.configured();
        }
    }

    /** Installs a Worker-JVM execution backend before task manager startup. Task kinds must not overlap. */
    public void registerWorkerExecutedTaskBackend(
            org.pangrova.worker.execution.WorkerExecutedTaskBackend backend) {
        lifecycle.beginConfiguration();
        try {
            refs.addWorkerExecutedTaskBackend(checkNotNull(backend, "backend must not be null"));
        } finally {
            lifecycle.configured();
        }
    }

    /**
     * Installs explicitly trusted, deployment-qualified compaction resources into the existing
     * Worker task owner before startup. No ordinary connector discovery activates this capability.
     * The Native rewrite role transfers output through the deployment's own object-store accessors,
     * so the factory is supplied rather than defaulted; a backend without it cannot stage bytes.
     */
    public void installCompactionResources(
            java.util.Collection<? extends org.pangrova.protocol.maintenance.CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity, Runnable closeDeployment,
            java.util.function.Supplier<org.pangrova.worker.file.ObjectStoreAccessorFactory> objectStores) {
        var backend = new org.pangrova.worker.maintenance.WorkerCompactionTaskBackend(
                providers, maxConcurrent, queueCapacity, closeDeployment,
                refs::memoryArbitrator, refs::nodeMemoryPool,
                () -> config.resourceConfig().spillDirectory(), objectStores);
        try {
            registerWorkerExecutedTaskBackend(backend);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, backend::close);
            throw failure;
        }
    }

    /**
     * Injects a catalog resource resolver for the native write path. Must be called before {@link
     * #start()} if write tasks are expected. The resolver is used to construct a {@link
     * org.pangrova.worker.write.NativeWriteExecutor} that the native engine calls back into for
     * write operations.
     */
    public void setCatalogResourceResolver(
            org.pangrova.worker.catalog.CatalogResourceResolver catalogResourceResolver) {
        lifecycle.beginConfiguration();
        try {
            requireUninstalledCatalog();
            refs.setCatalogResourceResolver(catalogResourceResolver);
        } finally {
            lifecycle.configured();
        }
    }

    private void requireUninstalledCatalog() {
        if (refs.catalogResourceResolver() != null) {
            throw new IllegalStateException("Worker catalog runtime already installed");
        }
    }
}
