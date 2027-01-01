package org.pangrova.worker.bootstrap.phase;

import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.worker.copy.StagePreparationHost;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.enums.ClusterNodeType;

import java.net.InetAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import org.pangrova.security.api.audit.AuditEventWriter;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicBoolean;

import org.pangrova.common.exception.BootstrapFailedException;
import org.pangrova.common.lifecycle.HealthCheckEndpoint;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedBlobStorageFactory;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.exchange.ExchangeTransport;
import org.pangrova.worker.PangrovaWorker;
import org.pangrova.worker.WorkerComponents;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.copy.CopyStageLeases;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.file.FileSpaceFileResource;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.lifecycle.WorkerShutdownSequence;
import org.pangrova.worker.bootstrap.lifecycle.WorkerHealthConditions;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.http.WorkerHttpServer.WorkerHttpConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages Worker HTTP server lifecycle: Jetty startup, JAX-RS resource registration, health
 * endpoint, and tracing filter.
 */
public final class WorkerHttpBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerHttpBootstrap.class);

    /**
     * Bind addresses that must never be advertised to remote peers: a wildcard tells the OS "listen
     * on every interface" but is not routable, so a peer that dials it cannot reach this worker.
     */
    private static final java.util.Set<String> WILDCARD_ADDRESSES =
            java.util.Set.of("0.0.0.0", "::", "[::]", "::0", "0:0:0:0:0:0:0:0", "*");

    private WorkerHttpBootstrap() {}

    /** Creates and starts the Worker HTTP server with task/exchange JAX-RS resources. */
    public static void startHttp(
            WorkerBootstrapConfig config,
            WorkerComponentRefs refs,
            WorkerTelemetryInitializer observability,
            AtomicBoolean started, AuditEventWriter fileAudit) {
        try {
            int resultPort = refs.resultServerPort();
            String workerHost = resolveAdvertisedHost(config);
            String resultProtocol =
                    config.transportSecurityConfig().enabled()
                            ? org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS.value()
                            : org.pangrova.common.client.enums.ResultProtocol.GRPC.value();
            WorkerHttpConfig httpConfig =
                    new WorkerHttpConfig(
                            config.httpPort(),
                            workerHost,
                            resultPort,
                            config.internalAuthSecret(),
                            resultProtocol,
                            copyTaskTls(config.transportSecurityConfig()));
            HealthCheckEndpoint healthEndpoint = buildHealthEndpoint(started, refs);
            ExchangeTransport<TaskAttemptId, ExchangeInputBinding> exchangeTransport = refs.exchangeTransport();
            NativeDatasetControlService control = null;
            CopyStageLeases stageLeases = null;
            FileSpaceFileResource fileSpace = null;
            WorkerHttpServer server;
            var controlPort = new java.util.concurrent.atomic.AtomicInteger();
            try {
                control = datasetControl(config, workerHost, controlPort::get, refs);
                stageLeases = copyStageLeases(config, refs);
                fileSpace = buildFileSpaceResource(config, fileAudit);
                server = new WorkerHttpServer(
                            httpConfig,
                            refs.taskManager(),
                            exchangeTransport,
                            healthEndpoint,
                            control,
                            new org.pangrova.worker.result.ResultReadTickets(
                                    refs.shuffleHmacCurrentKey()),
                            stageLeases,
                            fileSpace,
                            reclusterResource(refs),
                            refs.requireMetaMembership());
            } catch (RuntimeException | Error failure) {
                closeAfterFailure(failure, fileSpace, stageLeases, control);
                throw failure;
            }
            // Once constructed, the server owns the endpoint resources even on an installation failure.
            try {
                refs.lanceFinalization().ifPresent(role ->
                        server.installOriginalLanceFinalization(role.endpoint(refs, config.workerId())));
                refs.lanceRecordedPlanning().ifPresent(role ->
                        server.installOriginalLancePlanning(role.endpoint(refs)));
                refs.frozenStageRead().ifPresent(role -> role.install(server, refs));
                refs.retainedStageFileRead().ifPresent(role -> role.install(server, refs));
            } catch (RuntimeException | Error failure) {
                try {
                    server.stop();
                } catch (Exception | Error cleanup) {
                    if (failure != cleanup) failure.addSuppressed(cleanup);
                }
                throw failure;
            }
            server.start();
            controlPort.set(server.getPort());
            refs.setHttpServer(server);
            refs.setWorker(new PangrovaWorker(new WorkerComponents(refs.taskManager())));
            LOG.info(
                    "event=phase_started phase=HTTP port={} workerHost={}",
                    server.getPort(),
                    workerHost);
        } catch (Exception e) {
            throw new BootstrapFailedException("HTTP", e);
        }
    }

    private static org.pangrova.worker.http.endpoint.ReclusterStageResource reclusterResource(
            WorkerComponentRefs refs) {
        return refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs
                ? new org.pangrova.worker.http.endpoint.ReclusterStageResource(catalogs) : null;
    }

    /**
     * The public file plane is served only when descriptors can be authenticated; without the
     * shared secret there is no way to tell a coordinator-issued descriptor from a forged one.
     */
    private static FileSpaceFileResource buildFileSpaceResource(
            WorkerBootstrapConfig config, AuditEventWriter fileAudit) {
        String secret = config.internalAuthSecret();
        if (secret == null || secret.isBlank()) {
            LOG.warn("event=file_space_disabled reason=internal_auth_secret_missing");
            return null;
        }
        var accessors = org.pangrova.worker.file.ObjectStoreAccessorFactory.discover();
        try {
            return new FileSpaceFileResource(accessors, secret, fileAudit);
        } catch (RuntimeException | Error failure) {
            closeAfterFailure(failure, accessors);
            throw failure;
        }
    }

    static CopyStageLeases copyStageLeases(WorkerBootstrapConfig config, WorkerComponentRefs refs) {
        var exact = refs.exactStagePreparation();
        if (exact.isEmpty()) {
            // The private task listener also hosts the original Lance planner and finalizer.
            // An installed maintenance role does not authorize COPY or imply a FILE store.
            if (!config.fileStorageConfig().hasStorageSettings()
                    && (refs.lanceFinalization().isPresent() || refs.lanceRecordedPlanning().isPresent())) {
                return null;
            }
            return copyStageLeases(config, ServiceLoader.load(BlobStorageFactory.class,
                    WorkerHttpBootstrap.class.getClassLoader()));
        }
        ExactStagePreparationQualification role = exact.orElseThrow();
        if (config.transportSecurityConfig().copyTaskTlsPort() == 0
                || !role.matchesInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()))) {
            throw new IllegalStateException("Exact FILE preparation requires the accepted registered Worker");
        }
        var admissions = new org.pangrova.worker.copy.CopySourceReadClient(
                config.coordinatorUrl(), config.internalAuthSecret());
        var leases = StagePreparationHost.openExact(config.fileStorageConfig(), admissions);
        try {
            var capability = leases.stagePreparationCapability().orElseThrow();
            if (!capability.matches(StagePublicationMode.EXACT_VERSIONED, role.backendSha256())
                    || leases.supportsNativeInputs()) {
                throw new IllegalStateException("Exact FILE preparation differs from the accepted destination");
            }
            return leases;
        } catch (RuntimeException | Error failure) {
            closeAfterFailure(failure, leases);
            throw failure;
        }
    }

    static CopyStageLeases copyStageLeases(WorkerBootstrapConfig config, Iterable<BlobStorageFactory> factories) {
        if (config.transportSecurityConfig().copyTaskTlsPort() == 0) return null;
        var file = config.fileStorageConfig();
        String stagingRoot = file.stagingRoot().orElseThrow(() ->
                new IllegalArgumentException("COPY stage listener requires a staging root"));
        var storage = copyStorage(file.providerProperties(), factories);
        try {
            var admissions = new org.pangrova.worker.copy.CopySourceReadClient(
                    config.coordinatorUrl(), config.internalAuthSecret());
            var command = new org.pangrova.worker.copy.CopySourceStagingCommand(admissions,
                    storage, Path.of(stagingRoot).resolve("copy-source"), 1024L * 1024 * 1024);
            var capabilityReference = file.capabilitySecretReference();
            if (capabilityReference.isEmpty()) {
                return new CopyStageLeases(command, storage);
            }
            var secrets = org.pangrova.security.secret.resolution.SecretResolverRegistry.discover(
                    WorkerHttpBootstrap.class.getClassLoader());
            byte[] key = org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner.decodeBase64Secret(
                    secrets.resolve(capabilityReference.orElseThrow()));
            org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner signer;
            try {
                signer = new org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner(key);
            } finally {
                java.util.Arrays.fill(key, (byte) 0);
            }
            try {
                var mimeTypes = file.stageImportMimeTypes();
                long maxFileBytes = file.stageImportMaxBytes();
                var stage = new org.pangrova.worker.copy.StageImportSourceCommand(admissions, command, storage,
                        signer, Path.of(stagingRoot).resolve("stage-import"), maxFileBytes, mimeTypes);
                return new CopyStageLeases(command, stage, () -> {
                    stage.close();
                    storage.close();
                });
            } catch (RuntimeException | Error failure) {
                closeAfterFailure(failure, signer);
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            closeAfterFailure(failure, storage);
            throw failure;
        }
    }

    static ManagedBlobStorage copyStorage(Map<String, String> configuration, Iterable<BlobStorageFactory> factories) {
        var factory = BlobStorageFactory.select(configuration, factories);
        if (!(factory instanceof ManagedBlobStorageFactory managed)) {
            throw new IllegalArgumentException("FILE backend does not support managed COPY staging: "
                    + factory.providerId());
        }
        return Objects.requireNonNull(managed.createForCopy(configuration), "COPY storage factory returned null");
    }

    static void closeAfterFailure(Throwable failure, AutoCloseable... resources) {
        for (var resource : resources) {
            if (resource == null) continue;
            try {
                resource.close();
            } catch (Exception | Error cleanup) {
                if (failure != cleanup) failure.addSuppressed(cleanup);
            }
        }
    }

    /** Flight TLS remains independent of the explicitly enabled private COPY listener. */
    static WorkerHttpServer.CopyTaskTls copyTaskTls(
            WorkerBootstrapConfig.TransportSecurityConfig security) {
        if (security.copyTaskTlsPort() == 0) return null;
        return new WorkerHttpServer.CopyTaskTls(
                java.nio.file.Path.of(security.certificateChainPath()),
                java.nio.file.Path.of(security.privateKeyPath()),
                java.nio.file.Path.of(security.rootCaPath()),
                security.copyTaskTlsPort());
    }

    private static NativeDatasetControlService datasetControl(WorkerBootstrapConfig config, String host,
            java.util.function.IntSupplier boundPort, WorkerComponentRefs refs) {
        if (!(refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs)) {
            return null;
        }
        var memory = refs.nativeAllocationListener();
        var transport = refs.ordinaryPublicationTransport();
        if (transport.isEmpty()) {
            return installExtentRead(new NativeDatasetControlService(refs.taskManager(), catalogs, memory), refs);
        }
        if (!refs.nativeAvailable() || memory == null) {
            throw new IllegalStateException("Enrolled ordinary publication requires its real Native memory owner");
        }
        var ordinary = new OrdinaryPublicationControl(config.workerId(),
                refs.taskManager().workerExecutionIdentity().toProto(),
                () -> registeredControlEndpoint(host, boundPort.getAsInt()),
                transport.orElseThrow(), OrdinaryPublicationControl::nativeCandidate, memory);
        var realtime = refs.realtimeEventProof().map(proof ->
                new org.pangrova.worker.dataset.NativeRealtimeEventControl(config.workerId(), refs.taskManager(),
                        catalogs, memory, proof)).orElse(null);
        org.pangrova.worker.dataset.NativeRealtimeHistoryControl history = null;
        org.pangrova.worker.dataset.NativeScalarIndexControl scalarIndex = null;
        org.pangrova.worker.dataset.NativeScalarIndexReadControl scalarRead = null;
        org.pangrova.worker.dataset.NativeOfficialIndexControl officialIndex = null;
        org.pangrova.worker.dataset.NativeOfficialIndexReadControl officialRead = null;
        try {
            if (refs.scalarIndexQualification().isPresent()) {
                var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                        refs.nativeCapabilityInventory());
                scalarIndex = new org.pangrova.worker.dataset.NativeScalarIndexControl(config.workerId(),
                        refs.taskManager(), catalogs, memory, refs.scalarIndexProof().orElseThrow(),
                        refs.scalarIndexQualification().orElseThrow(), actual);
            }
            if (refs.scalarReadQualification().isPresent()) {
                var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                        refs.nativeCapabilityInventory());
                scalarRead = new org.pangrova.worker.dataset.NativeScalarIndexReadControl(config.workerId(),
                        refs.taskManager(), catalogs, memory, refs.scalarIndexProof(),
                        refs.scalarReadQualification().orElseThrow(), actual);
            }
            var build = refs.officialIndexQualification(
                    LanceIndexQualificationRole.BUILD);
            var observe = refs.officialIndexQualification(
                    LanceIndexQualificationRole.INDEPENDENT_OBSERVE);
            var read = refs.officialIndexQualification(
                    LanceIndexQualificationRole.SELECTED_READ);
            if (build.isPresent() || observe.isPresent() || read.isPresent()) {
                var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                        refs.nativeCapabilityInventory());
                if (build.isPresent() || observe.isPresent()) {
                    officialIndex = new org.pangrova.worker.dataset.NativeOfficialIndexControl(config.workerId(),
                            refs.taskManager(), catalogs, memory, refs.officialIndexProof().orElseThrow(),
                            build, observe, actual);
                }
                if (read.isPresent()) {
                    officialRead = new org.pangrova.worker.dataset.NativeOfficialIndexReadControl(config.workerId(),
                            refs.taskManager(), catalogs, memory, read.orElseThrow(), actual);
                }
            }
            if (refs.realtimeHistoryQualification().isPresent()) {
                var qualification = refs.realtimeHistoryQualification().orElseThrow();
                var stores = org.pangrova.worker.file.ObjectStoreAccessorFactory.discover();
                try {
                    history = new org.pangrova.worker.dataset.NativeRealtimeHistoryControl(config.workerId(),
                            refs.taskManager(), catalogs, memory, stores, qualification::supports,
                            refs.realtimeEventProof().orElseThrow(() -> new IllegalStateException(
                                    "Retained event history requires the registered Worker proof transport")));
                } catch (RuntimeException | Error failure) {
                    closeAfterFailure(failure, stores);
                    throw failure;
                }
            }
            // A Worker cannot authorize a release: original Coordinator proof is required for every READ.
            var ossBlobRead = refs.originalOssBlobReadQualification().map(qualification ->
                    new org.pangrova.worker.dataset.NativeOssBlobReadControl(config.workerId(), refs.taskManager(),
                            qualification, org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                                    refs.nativeCapabilityInventory()))).orElse(null);
            var scalarSchema = refs.scalarIndexQualification().filter(role ->
                    role.provider() == org.pangrova.common.enums.StorageType.OSS
                    && role.role() == LanceIndexQualificationRole.INDEPENDENT_OBSERVE);
            var scalarReader = refs.scalarReadQualification().filter(role ->
                    role.profile() == org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE);
            var selectedOss = refs.originalOssSelectedQualification().isPresent() || scalarSchema.isPresent()
                    || scalarReader.isPresent()
                    ? new org.pangrova.worker.dataset.NativeLanceOssSelectedPlanningControl(
                            config.workerId(), refs.taskManager(), refs.originalOssSelectedQualification(),
                            org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                                    refs.nativeCapabilityInventory()),
                            refs.originalOssMutationQualification(), scalarSchema, refs.scalarIndexProof(),
                            scalarReader) : null;
            return installExtentRead(new NativeDatasetControlService(refs.taskManager(), catalogs, memory, ordinary,
                    scalarIndex, scalarRead,
                    realtime, officialIndex, officialRead, ossBlobRead, history, selectedOss), refs);
        } catch (RuntimeException | Error failure) {
            closeAfterFailure(failure, history, officialRead, officialIndex, scalarRead, scalarIndex,
                    realtime, ordinary);
            throw failure;
        }
    }

    private static NativeDatasetControlService installExtentRead(NativeDatasetControlService control,
            WorkerComponentRefs refs) {
        refs.retainedBlobExtentEnrollment().ifPresent(control::installQualifiedExtentRead);
        if (refs.metaMembership() != null) {
            control.installProtectedManifestVerifier(refs.metaMembership()::verifyProtectedManifest);
            control.installOrdinaryScalarManifestVerifier(refs.metaMembership()::verifyOrdinaryScalarManifest);
            control.installQualityManifestVerifier(refs.metaMembership()::verifyQualityManifest);
            control.installBlobReadWitness(refs.metaMembership()::advanceOriginalBlobReadControl);
        }
        return control;
    }

    /** Uses the actual started port and the same advertised host sent by the heartbeat registration. */
    private static java.net.URI registeredControlEndpoint(String host, int port) {
        if (port <= 0) throw new IllegalStateException("No live Worker HTTP endpoint");
        try {
            return new java.net.URI("http", null, host, port, "/v1/native-dataset/control", null, null);
        } catch (java.net.URISyntaxException invalid) {
            throw new IllegalStateException("Invalid registered Worker HTTP endpoint", invalid);
        }
    }

    /**
     * Resolves the address this worker advertises to the coordinator and to remote peers
     * (shuffle/result fetching).
     *
     * <p>Priority: {@code worker.advertised-host} → {@code worker.host} when it is a concrete
     * (non-wildcard) address → {@code InetAddress.getLocalHost().getHostName()} → {@code
     * "localhost"}.</p>
     *
     * <p>{@code worker.host} is a bind address whose default is {@code 0.0.0.0}; it is deliberately
     * skipped when it is a wildcard, because advertising a wildcard leaves peers with an address
     * they cannot dial.</p>
     */
    static String resolveAdvertisedHost(WorkerBootstrapConfig config) {
        String advertised = config.advertisedHost();
        if (advertised != null && !advertised.isBlank()) {
            LOG.info(
                    "event=worker_advertised_host_resolved source=config host={}",
                    advertised.trim());
            return advertised.trim();
        }
        String bindHost = config.httpHost();
        if (bindHost != null && !bindHost.isBlank() && !isWildcardAddress(bindHost)) {
            LOG.info(
                    "event=worker_advertised_host_resolved source=bind_host host={}",
                    bindHost.trim());
            return bindHost.trim();
        }
        try {
            String hostname = InetAddress.getLocalHost().getHostName();
            LOG.info(
                    "event=worker_advertised_host_resolved source=InetAddress host={} "
                            + "detail=set_worker.advertised-host_explicitly_behind_NAT",
                    hostname);
            return hostname;
        } catch (Exception e) {
            LOG.warn(
                    "event=worker_advertised_host_resolve_failed error={} fallback=localhost",
                    e.getMessage());
            return "localhost";
        }
    }

    /** Returns true when {@code host} is a wildcard bind address that must not be advertised. */
    static boolean isWildcardAddress(String host) {
        return host != null && WILDCARD_ADDRESSES.contains(host.trim());
    }

    /** Stops the Worker HTTP server (delegated to WorkerShutdownSequence). */
    public static void stopHttp(WorkerComponentRefs refs) {
        WorkerShutdownSequence.stopHttp(refs.httpServer());
    }

    static HealthCheckEndpoint buildHealthEndpoint(
            AtomicBoolean started, WorkerComponentRefs refs) {
        return new HealthCheckEndpoint(
                ClusterNodeType.WORKER, new WorkerHealthConditions(started, refs));
    }
}
