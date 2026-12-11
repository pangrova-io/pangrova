package org.pangrova.server.coordinator.embedding;

import org.pangrova.config.ConfigValidator;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

/**
 * Public entry point for running a Coordinator inside another JVM process.
 *
 * <p>Owns the full coordinator lifecycle (configuration, validation, startup and
 * shutdown) so embedders such as the standalone distribution do not depend on
 * internals of {@code org.pangrova.server.coordinator.bootstrap}.</p>
 */
public final class EmbeddedCoordinator implements AutoCloseable {

    private final CoordinatorBootstrapConfig config;
    private final CoordinatorBootstrap bootstrap;

    private EmbeddedCoordinator(CoordinatorBootstrapConfig config, CoordinatorBootstrap bootstrap) {
        this.config = config;
        this.bootstrap = bootstrap;
    }

    /** Validates {@code configuration} and starts a coordinator. */
    public static EmbeddedCoordinator start(PangrovaConfiguration configuration) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        return start(config, PangrovaCoordinatorMain.configuredBootstrap(configuration, config));
    }

    /**
     * Trusted deployment entry for a qualified Worker compaction stage channel and placement policy.
     * The supplied transport has its own authentication and shutdown ownership.
     */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedCompaction(PangrovaConfiguration configuration,
            org.pangrova.server.coordinator.bootstrap.CoordinatorCompactionDeployment deployment) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        return start(config, PangrovaCoordinatorMain.qualifiedBootstrap(configuration, config, deployment));
    }

    /** Trusted embedding supplies its already verified role object, not an implicit data-source setting. */
    @org.pangrova.common.api.annotation.Internal
    public static EmbeddedCoordinator startQualifiedPaimonWrites(PangrovaConfiguration configuration,
            org.pangrova.server.coordinator.bootstrap.PaimonOriginalSdkWriteDeployment role) {
        validator().validate(configuration);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
        return start(config, PangrovaCoordinatorMain.configuredBootstrap(configuration, config,
                java.util.Optional.of(role)));
    }

    /** Starts a coordinator from an already-built bootstrap configuration. */
    public static EmbeddedCoordinator start(CoordinatorBootstrapConfig config) {
        return start(config, new CoordinatorBootstrap(config));
    }

    private static EmbeddedCoordinator start(CoordinatorBootstrapConfig config, CoordinatorBootstrap bootstrap) {
        bootstrap.start();
        return new EmbeddedCoordinator(config, bootstrap);
    }

    /** Configuration validator for coordinator options. */
    public static ConfigValidator validator() {
        return PangrovaCoordinatorMain.coordinatorValidator();
    }

    public String coordinatorId() {
        return config.coordinatorId();
    }

    /** Actual bound HTTP port, or {@code -1} when the server is not listening. */
    public int httpPort() {
        return bootstrap.getHttpPort();
    }

    public boolean isStarted() {
        return bootstrap.isStarted();
    }

    @Override
    public void close() {
        bootstrap.shutdown();
    }
}
