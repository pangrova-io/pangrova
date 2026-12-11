package org.pangrova.server.worker.bootstrap;

import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.worker.dataset.NativeRealtimeHistoryControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Process entry point for the Pangrova Worker.
 *
 * <p>Loads configuration through the {@link PangrovaConfiguration} pipeline:</p>
 * <ol>
 *   <li>{@code --config path/to/file.yml} CLI arg → YAML file merged with classpath defaults</li>
 *   <li>{@code PANGROVA_*} environment variable overrides</li>
 *   <li>Classpath default {@code worker.yml}</li>
 *   <li>{@link org.pangrova.config.ConfigOption#defaultValue()} fallback</li>
 * </ol>
 *
 * <p>If no {@code --config} argument is provided, defaults are used.</p>
 */
public final class PangrovaWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaWorkerMain.class);
    private static final String CLASSPATH_DEFAULT = "worker.yml";

    private PangrovaWorkerMain() {}

    /** Worker process entry point. */
    public static void main(String[] args) {
        try {
            PangrovaConfiguration pangrovaConfig = ServerConfigurationLoader.load(args, CLASSPATH_DEFAULT);
            WorkerBootstrapConfig config = buildBootstrapConfig(pangrovaConfig);
            validateProductionConfig(config);
            WorkerBootstrap bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
            try {
                installConfiguredRoles(pangrovaConfig, bootstrap, java.util.Optional.empty());
                Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdownForProcessExit, "worker-shutdown"));
                bootstrap.start();
            } catch (RuntimeException | Error failure) {
                org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, bootstrap::shutdown);
                throw failure;
            }
            LOG.info("event=worker_process_started workerId={}", config.workerId());
            try {
                bootstrap.awaitShutdown();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                bootstrap.shutdown();
            }
        } catch (Exception e) {
            LOG.error("event=worker_startup_failed error={}", e.getMessage(), e);
            System.exit(1);
        }
    }

    /** The standard role composition also accepts an independently verified Paimon Worker role. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, java.util.Optional.empty());
    }

    /** Trusted composition supplies each original SDK role independently; ordinary startup supplies neither. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg) {
        installConfiguredRoles(configuration, bootstrap, originalPaimon, originalIceberg, java.util.Optional.empty());
    }

    /** The independently accepted read-only history role uses the original registered Worker owner. */
    @org.pangrova.common.api.annotation.Internal
    public static void installConfiguredRoles(PangrovaConfiguration configuration, WorkerBootstrap bootstrap,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalPaimonRole> originalPaimon,
            java.util.Optional<org.pangrova.worker.catalog.WorkerCatalogRuntime.OriginalIcebergRole> originalIceberg,
            java.util.Optional<TrustedReleaseEvidence.VerifiedRole> realtimeHistoryAcceptance) {
        var realtimeHistory = realtimeHistoryAcceptance.map(PangrovaWorkerMain::realtimeHistoryQualification);
        if (originalPaimon.isPresent() || originalIceberg.isPresent()) {
            bootstrap.installQualifiedOriginalSdkCatalogRuntime(originalPaimon, originalIceberg);
        } else {
            bootstrap.installProductionCatalogRuntime();
        }
        WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap);
        CdcWorkerRuntimeBootstrap.install(configuration, bootstrap);
        realtimeHistory.ifPresent(bootstrap::installQualifiedRealtimeHistoryRead);
    }

    static NativeRealtimeHistoryControl.Qualification realtimeHistoryQualification(
            TrustedReleaseEvidence.VerifiedRole verified) {
        var acceptance = verified.acceptance();
        if (acceptance.role() != TrustedReleaseEvidence.Role.REALTIME_HISTORY_READ
                || !acceptance.cohorts().equals(java.util.Set.of("S3"))) {
            throw new IllegalArgumentException("Expected independent original S3 history-read acceptance");
        }
        // The existing Worker owner checks the actual advertised inventory before it can admit work.
        return new NativeRealtimeHistoryControl.Qualification(
                acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }

    static void validateProductionConfig(WorkerBootstrapConfig config) {
        if (config.coordinatorUrl() == null || config.coordinatorUrl().isBlank()) {
            throw new IllegalStateException("Production Worker requires worker.coordinator-url");
        }
        String secret = config.internalAuthSecret();
        if (secret == null || secret.getBytes(java.nio.charset.StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException(
                    "Production Worker requires an internal auth secret of at least 32 bytes");
        }
    }

    static WorkerBootstrapConfig buildBootstrapConfig(PangrovaConfiguration config) {
        return WorkerConfiguration.from(config, config.getString(WorkerOptions.COORDINATOR_URL));
    }
}
