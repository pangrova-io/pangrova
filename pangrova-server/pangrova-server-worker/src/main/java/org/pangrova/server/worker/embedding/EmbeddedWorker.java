package org.pangrova.server.worker.embedding;

import org.pangrova.config.ConfigValidator;
import org.pangrova.server.worker.bootstrap.WorkerConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.worker.bootstrap.TrustedFrozenStageReadWorkerRelease;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

/**
 * Public entry point for running a Worker inside another JVM process.
 *
 * <p>Owns worker configuration translation, validation, startup and shutdown so
 * embedders such as the standalone distribution do not depend on internals of
 * {@code org.pangrova.worker.bootstrap}.</p>
 */
public final class EmbeddedWorker implements AutoCloseable {

    private static final int MAX_PORT = 65535;

    private final WorkerBootstrapConfig config;
    private final WorkerBootstrap bootstrap;

    private EmbeddedWorker(WorkerBootstrapConfig config, WorkerBootstrap bootstrap) {
        this.config = config;
        this.bootstrap = bootstrap;
    }

    /**
     * Validates worker options and starts a worker that talks to the coordinator
     * listening on {@code coordinatorHttpPort} when no explicit URL is configured.
     */
    public static EmbeddedWorker start(PangrovaConfiguration configuration, int coordinatorHttpPort) {
        return start(configuration, coordinatorHttpPort, java.util.Optional.empty(), java.util.Optional.empty());
    }

    /** Existing startup flow, with the separately verified Paimon role supplied only by its trusted host. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedPaimonWrites(PangrovaConfiguration configuration,
            int coordinatorHttpPort, org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole role) {
        return start(configuration, coordinatorHttpPort, java.util.Optional.of(role), java.util.Optional.empty());
    }

    /** Starts the existing Worker with independent SDK roles supplied by its trusted host. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedOriginalSdkWrites(PangrovaConfiguration configuration,
            int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg) {
        return start(configuration, coordinatorHttpPort, originalPaimon, originalIceberg);
    }

    private static EmbeddedWorker start(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                java.util.Optional.empty());
    }

    /** Explicit, already verified read-only event-history evidence; no ordinary startup enrollment. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, java.util.Optional.empty());
    }

    /** Starts the original Worker using independent, already verified read-only acceptance statements. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance,
                org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease.unavailable());
    }

    /** Starts the original Worker with separate independently signed index roles, never by default. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease officialIndex) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, java.util.Optional.empty());
    }

    /** Existing embedding path for independently verified Paimon OSS logical reads. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance,
                java.util.Optional.empty());
    }

    /** The trusted deployment owner may install a separately accepted exact-only FILE preparation host. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> exactStageAcceptance) {
        return startQualifiedRelease(configuration, coordinatorHttpPort, originalPaimon, originalIceberg,
                realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance,
                exactStageAcceptance, java.util.Optional.empty());
    }

    /** Trusted exact preparation and readback can share this one Worker without enabling either by default. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedWorker startQualifiedRelease(PangrovaConfiguration configuration, int coordinatorHttpPort,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> ossBlobReadAcceptance,
            org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease officialIndex,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> paimonOssLogicalReadAcceptance,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> exactStageAcceptance,
            java.util.Optional<TrustedFrozenStageReadWorkerRelease.Enrollment> frozenStageRead) {
        frozenStageRead.ifPresent(read -> {
            if (exactStageAcceptance.filter(read.preparation()::equals).isEmpty()) {
                throw new IllegalArgumentException("Frozen FILE Worker must install its original preparation role");
            }
        });
        validator().validate(configuration);
        WorkerBootstrapConfig config = buildConfig(configuration, coordinatorHttpPort);
        WorkerBootstrap bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
        try {
            org.pangrova.server.worker.bootstrap.PangrovaWorkerMain.installConfiguredRoles(
                    configuration, bootstrap, originalPaimon, originalIceberg,
                    realtimeHistoryAcceptance, ossBlobReadAcceptance, officialIndex, paimonOssLogicalReadAcceptance,
                    exactStageAcceptance);
            frozenStageRead.ifPresent(read -> read.install(bootstrap));
            bootstrap.start();
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, bootstrap::shutdown);
            throw failure;
        }
        return new EmbeddedWorker(config, bootstrap);
    }

    /** Starts a worker from an already-built bootstrap configuration. */
    public static EmbeddedWorker start(WorkerBootstrapConfig config) {
        WorkerBootstrap bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
        bootstrap.installProductionCatalogRuntime();
        bootstrap.start();
        return new EmbeddedWorker(config, bootstrap);
    }

    /** Validator for worker-side configuration in embedded/standalone mode. */
    public static ConfigValidator validator() {
        return new ConfigValidator()
                .require(WorkerOptions.WORKER_ID)
                .intRange(WorkerOptions.WORKER_PORT, 1, MAX_PORT)
                .intRange(WorkerOptions.TRANSPORT_PORT, 0, MAX_PORT)
                .positiveLong(WorkerOptions.MEMORY_BUDGET_BYTES);
    }

    /**
     * Builds a {@link WorkerBootstrapConfig} from a unified configuration,
     * deriving the coordinator URL from the local coordinator port when absent.
     */
    public static WorkerBootstrapConfig buildConfig(PangrovaConfiguration config, int coordinatorPort) {
        String coordinatorUrl = config.getString(WorkerOptions.COORDINATOR_URL);
        if (coordinatorUrl == null || coordinatorUrl.isBlank()) {
            coordinatorUrl = "http://localhost:" + coordinatorPort;
        }
        return WorkerConfiguration.from(config, coordinatorUrl);
    }

    public String workerId() {
        return config.workerId();
    }

    /** Actual bound HTTP port, or {@code -1} when the server is not listening. */
    public int httpPort() {
        return bootstrap.getHttpPort();
    }

    public int transportPort() {
        return bootstrap.getTransportPort();
    }

    public boolean isStarted() {
        return bootstrap.isStarted();
    }

    @Override
    public void close() {
        bootstrap.shutdown();
    }

    /** Closes the Worker and finalizes Native resources when its host process exits. */
    public void closeForProcessExit() {
        bootstrap.shutdownForProcessExit();
    }
}
