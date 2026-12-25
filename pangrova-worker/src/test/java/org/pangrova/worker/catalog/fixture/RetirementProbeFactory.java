package org.pangrova.worker.catalog.fixture;

import org.pangrova.common.client.query.PublicQuerySettingSchema;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.StandardWatchEventKinds;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.pangrova.connector.api.constants.ConnectorFactoryContract;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.session.ConnectorSession;

/** Trusted ordinary test plugin, installed in a real isolated directory rather than the host classpath. */
public sealed class RetirementProbeFactory implements ConnectorFactory
        permits RetirementProbeFactory.Routed {
    public static final String PROVIDER = "retirement-probe";

    @Override public String getName() { return PROVIDER; }
    @Override
    public java.util.Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
            PublicQuerySettingSchema.CatalogResourceBounds bounds) {
        return java.util.Map.of();
    }

    @Override public int apiVersion() { return ConnectorFactoryContract.CURRENT_API_VERSION; }
    @Override public Set<ConnectorRole> roles() { return Set.of(ConnectorRole.WORKER); }
    @Override public ConnectorStorageContract storageContract() { return ConnectorStorageContract.unscoped(PROVIDER); }
    @Override public void validateConfiguration(Map<String, String> config) {}

    @Override
    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
        requireOwnContext();
        var connector = new ProbeConnector(catalogName, Path.of(config.get("events")),
                Integer.parseInt(config.get("shutdown-failures")), config.get("shutdown-pause"));
        connector.event("created");
        return connector;
    }

    /** Declares the existing Lance storage matrix without using an actual SDK or contacting object storage. */
    public static final class Routed extends RetirementProbeFactory {
        public static final String ROUTED_PROVIDER = "lance";
        public static final ConnectorStorageContract STORAGE = new ConnectorStorageContract(ROUTED_PROVIDER, 1, Map.of(
                org.pangrova.connector.api.enums.WarehouseRoute.S3,
                org.pangrova.connector.api.enums.RoutePolicy.REQUIRE_STANDARD_BINDING,
                org.pangrova.connector.api.enums.WarehouseRoute.OSS,
                org.pangrova.connector.api.enums.RoutePolicy.REQUIRE_STANDARD_BINDING,
                org.pangrova.connector.api.enums.WarehouseRoute.OTHER,
                org.pangrova.connector.api.enums.RoutePolicy.REQUIRE_STANDARD_BINDING));

        @Override public String getName() { return ROUTED_PROVIDER; }
        @Override public ConnectorStorageContract storageContract() { return STORAGE; }

        @Override public void validateConfiguration(Map<String, String> config) {
            requireOwnContext();
            try {
                Files.writeString(Path.of(config.get("events")), "validated:" + config.get("warehouse") + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    private static void requireOwnContext() {
        if (Thread.currentThread().getContextClassLoader() != RetirementProbeFactory.class.getClassLoader()) {
            throw new IllegalStateException("Plugin lifecycle did not enter its own loader");
        }
    }

    public static final class ProbeConnector implements Connector {
        private final String catalog;
        private final Path events;
        private final int failures;
        private final String pause;
        private int attempts;

        ProbeConnector(String catalog, Path events, int failures, String pause) {
            this.catalog = catalog;
            this.events = events;
            this.failures = failures;
            this.pause = pause;
        }

        @Override public ConnectorMetadata getMetadata(ConnectorSession session) {
            throw new UnsupportedOperationException("Catalog lifecycle fixture");
        }

        @Override public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException("Catalog lifecycle fixture");
        }

        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException("Catalog lifecycle fixture");
        }

        @Override
        public void shutdown() {
            requireOwnContext();
            int attempt = ++attempts;
            event("shutdown-" + attempt);
            if (attempt == 1 && pause != null) waitForResume(Path.of(pause));
            if (failures == -1 && attempt == 1) throw new LinkageError("Fixture connector shutdown linkage failure");
            if (attempt <= failures) throw new IllegalStateException("Transient catalog shutdown failure");
            event("closed");
        }

        private static void waitForResume(Path pause) {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            try (var watch = FileSystems.getDefault().newWatchService()) {
                pause.getParent().register(watch, StandardWatchEventKinds.ENTRY_CREATE);
                while (!Files.exists(pause)) {
                    long remaining = deadline - System.nanoTime();
                    var changed = remaining > 0 ? watch.poll(remaining, TimeUnit.NANOSECONDS) : null;
                    if (changed == null) {
                        throw new IllegalStateException("Catalog test shutdown timed out");
                    }
                    changed.pollEvents();
                    changed.reset();
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Catalog test shutdown interrupted", interrupted);
            }
        }

        private void event(String state) {
            try {
                Files.writeString(events, catalog + ":" + state + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }
}
