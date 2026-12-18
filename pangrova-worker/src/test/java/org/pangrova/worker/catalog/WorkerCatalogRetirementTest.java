package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.worker.catalog.fixture.RetirementProbeFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class WorkerCatalogRetirementTest {
    private static final String TENANT = "tenant-test";
    private static final String PROVIDER = RetirementProbeFactory.PROVIDER;
    private static final String SECRET = "catalog-retirement-test";

    @TempDir Path root;

    @Test
    void onDemandRetrySettlesTheOriginalIdleOwnerBeforeOpeningAnotherCatalog() throws Exception {
        try (var fixture = new Fixture(root, 2, false)) {
            var idle = acquire(fixture, "a");
            fixture.registry.releaseCatalog(idle);
            var active = acquire(fixture, "b");
            try {
                var first = fixture.registry.acquireCatalog(fixture.binding("c"), TENANT);
                try {
                    assertThatThrownBy(() -> WorkerCatalogRegistry.awaitCatalog(first))
                            .hasMessage("Transient catalog shutdown failure");
                } finally {
                    fixture.registry.releaseCatalog(first);
                }
                assertThat(fixture.events()).containsExactly("a:created", "b:created", "a:shutdown-1");
                assertThat(fixture.registry.size()).isEqualTo(1);

                // At most one joined retry per admission; a failed retry cannot allocate C.
                assertThatThrownBy(() -> fixture.registry.acquireCatalog(fixture.binding("c"), TENANT))
                        .hasMessage("Transient catalog shutdown failure");
                assertThat(fixture.events()).containsExactly("a:created", "b:created",
                        "a:shutdown-1", "a:shutdown-2");
                var repeated = acquire(fixture, "b");
                try {
                    assertThat(repeated).isSameAs(active);
                } finally {
                    fixture.registry.releaseCatalog(repeated);
                }
                var admitted = acquire(fixture, "c");
                try {
                    assertThat(fixture.registry.size()).isEqualTo(2);
                    assertThat(fixture.events()).containsExactly("a:created", "b:created",
                            "a:shutdown-1", "a:shutdown-2", "a:shutdown-3", "a:closed", "c:created");
                } finally {
                    fixture.registry.releaseCatalog(admitted);
                }
            } finally {
                fixture.registry.releaseCatalog(active);
            }
        }
        assertThat(Files.readAllLines(root.resolve("events.txt"))).contains("b:closed", "c:closed");
    }

    @Test
    void anInFlightIdleRetirementHasOneOwnerWithoutBlockingExistingCatalogLease() throws Exception {
        try (var fixture = new Fixture(root, 0, true)) {
            fixture.registry.releaseCatalog(acquire(fixture, "a"));
            var active = acquire(fixture, "b");
            var executor = Executors.newSingleThreadExecutor();
            try {
                var opening = executor.submit(() -> acquire(fixture, "c"));
                await().atMost(Duration.ofSeconds(5)).until(() -> fixture.events().contains("a:shutdown-1"));
                assertThatThrownBy(() -> fixture.registry.acquireCatalog(fixture.binding("d"), TENANT))
                        .hasMessageContaining("shutdown requires retry");
                var repeated = acquire(fixture, "b");
                try {
                    assertThat(repeated).isSameAs(active);
                } finally {
                    fixture.registry.releaseCatalog(repeated);
                }
                fixture.resume();
                fixture.registry.releaseCatalog(opening.get(10, TimeUnit.SECONDS));
                assertThat(fixture.events()).containsExactly("a:created", "b:created",
                        "a:shutdown-1", "a:closed", "c:created");
            } finally {
                fixture.resume();
                executor.shutdown();
                assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                fixture.registry.releaseCatalog(active);
            }
        }
    }

    @Test
    void linkageFailureKeepsTheRetiringOwnerRetryableUntilItsOriginalDrainCompletes() throws Exception {
        try (var fixture = new Fixture(root, -1, false)) {
            var first = acquire(fixture, "a");
            var active = acquire(fixture, "b");
            try {
                try {
                    assertThatThrownBy(() -> fixture.registry.acquireCatalog(fixture.binding("c"), TENANT))
                            .hasMessageContaining("active task leases");
                    assertThat(fixture.events()).containsExactly("a:created", "b:created");
                } finally {
                    fixture.registry.releaseCatalog(first);
                }

                var blocked = fixture.registry.acquireCatalog(fixture.binding("c"), TENANT);
                try {
                    assertThatThrownBy(() -> WorkerCatalogRegistry.awaitCatalog(blocked))
                            .isInstanceOf(LinkageError.class).hasMessage("Fixture connector shutdown linkage failure");
                } finally {
                    fixture.registry.releaseCatalog(blocked);
                }
                assertThat(fixture.events()).containsExactly("a:created", "b:created", "a:shutdown-1");

                var repeated = acquire(fixture, "b");
                try {
                    assertThat(repeated).isSameAs(active);
                } finally {
                    fixture.registry.releaseCatalog(repeated);
                }
                fixture.registry.releaseCatalog(acquire(fixture, "c"));
                assertThat(fixture.events()).containsExactly("a:created", "b:created",
                        "a:shutdown-1", "a:shutdown-2", "a:closed", "c:created");
            } finally {
                fixture.registry.releaseCatalog(active);
            }
        }
    }

    @Test
    void frozenScanValidationPrecedesFactoryAndLeavesOrdinaryOutputIndependent() throws Exception {
        try (var fixture = new Fixture(root, 0, false, true)) {
            var unqualified = fixture.registry.acquireCatalog(fixture.binding("b"), TENANT);
            try {
                assertThatThrownBy(() -> WorkerCatalogRegistry.awaitCatalog(unqualified))
                        .hasMessageContaining("Native OSS storage execution is not qualified");
            } finally {
                fixture.registry.releaseCatalog(unqualified);
            }
            var malformed = fixture.registry.acquireCatalog(fixture.binding("c"), TENANT);
            try {
                assertThatThrownBy(() -> WorkerCatalogRegistry.awaitCatalog(malformed))
                        .hasMessageContaining("native.storage.s3.secret-key");
            } finally {
                fixture.registry.releaseCatalog(malformed);
            }
            assertThat(Files.notExists(root.resolve("events.txt"))).isTrue();

            var s3 = acquire(fixture, "a");
            try {
                var binding = WorkerCatalogRegistry.awaitCatalog(s3).storage();
                assertThat(binding.hasS3()).isTrue();
                assertThat(binding.getCatalog()).isEqualTo(fixture.binding("a"));
                assertThat(binding.getTenantId()).isEqualTo(TENANT);
            } finally {
                fixture.registry.releaseCatalog(s3);
            }
            var output = fixture.registry.acquireCatalog(fixture.binding("b"), TENANT, true);
            try {
                var runtime = WorkerCatalogRegistry.awaitCatalog(output);
                assertThat(runtime.storage()).isNull();
                assertThat(runtime.ordinaryFile()).isNotNull();
            } finally {
                fixture.registry.releaseCatalog(output);
            }
            assertThat(fixture.events()).containsExactly("validated:s3://bucket/warehouse", "a:created",
                    "validated:oss://bucket/warehouse", "b:created");
        }
        assertThat(Files.readAllLines(root.resolve("events.txt"))).contains("a:closed", "b:closed");
    }

    private static WorkerCatalogRegistry.CatalogEntry acquire(Fixture fixture, String catalog) {
        var entry = fixture.registry.acquireCatalog(fixture.binding(catalog), TENANT);
        try {
            assertThat(WorkerCatalogRegistry.awaitCatalog(entry).connector()).isNotNull();
            return entry;
        } catch (RuntimeException | Error failure) {
            fixture.registry.releaseCatalog(entry);
            throw failure;
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final Path events;
        private final Path resume;
        private final HttpServer coordinator;
        private final Map<String, CatalogDeploymentResponse> deployments;
        private final ConnectorPluginInventory plugins;
        private final WorkerCatalogRegistry registry;

        Fixture(Path root, int failures, boolean pause) throws IOException {
            this(root, failures, pause, false);
        }

        Fixture(Path root, int failures, boolean pause, boolean routed) throws IOException {
            events = root.resolve("events.txt");
            resume = root.resolve("resume");
            var candidates = new HashMap<String, CatalogDeploymentResponse>();
            for (String name : List.of("a", "b", "c", "d")) {
                var config = new HashMap<>(Map.of("events", events.toString(),
                        "shutdown-failures", name.equals("a") ? Integer.toString(failures) : "0"));
                if (pause && name.equals("a")) config.put("shutdown-pause", resume.toString());
                if (routed) configureRoute(name, config);
                var contract = routed ? RetirementProbeFactory.Routed.STORAGE
                        : ConnectorStorageContract.unscoped(PROVIDER);
                candidates.put(name, new CatalogDeploymentResponse(name, contract.provider(), name + "-incarnation",
                        1, config, Set.of(TENANT), contract));
            }
            deployments = Map.copyOf(candidates);
            var mapper = JsonMapperFactory.create();
            coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            coordinator.createContext("/v1/internal/catalog-deployments/", exchange -> {
                try (exchange) {
                    var path = exchange.getRequestURI().getPath();
                    var deployment = deployments.get(path.substring(path.lastIndexOf('/') + 1));
                    if (deployment == null || !("Bearer " + SECRET).equals(
                            exchange.getRequestHeaders().getFirst("Authorization"))) {
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    byte[] body = mapper.writeValueAsBytes(deployment);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            });
            coordinator.start();
            ConnectorPluginInventory opened = null;
            try {
                Path pluginRoot = installPlugin(root, routed);
                var parent = routed ? routedTestParent() : RetirementProbeFactory.class.getClassLoader();
                opened = ConnectorPluginInventory.open(parent, ConnectorRole.WORKER, Optional.of(pluginRoot),
                        ConnectorServiceContracts.INSTANCE);
                registry = new WorkerCatalogRegistry(new CatalogDeploymentClient(
                        "http://127.0.0.1:" + coordinator.getAddress().getPort(), SECRET), opened,
                        reference -> { throw new IllegalStateException("Unexpected secret reference"); }, 2);
                plugins = opened;
            } catch (IOException | RuntimeException | Error failure) {
                coordinator.stop(0);
                if (opened != null) {
                    try {
                        opened.close();
                    } catch (RuntimeException | Error cleanup) {
                        if (failure != cleanup) failure.addSuppressed(cleanup);
                    }
                }
                throw failure;
            }
        }

        CatalogExecutionBinding binding(String name) {
            var deployment = deployments.get(name);
            return CatalogExecutionBinding.newBuilder().setCatalogName(name)
                    .setConnectorProvider(deployment.connectorProvider())
                    .setCatalogIncarnationId(deployment.catalogIncarnationId()).setCatalogRevision(1)
                    .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(deployment)).build();
        }

        List<String> events() throws IOException {
            return Files.readAllLines(events);
        }

        void resume() throws IOException {
            Files.writeString(resume, "resume");
        }

        @Override
        public void close() {
            try {
                registry.close();
                plugins.close();
            } finally {
                coordinator.stop(0);
            }
        }

        private static void configureRoute(String name, Map<String, String> config) {
            boolean oss = name.equals("b");
            String provider = oss ? "oss" : "s3";
            String prefix = "native.storage." + provider + ".";
            config.put("warehouse", provider + "://bucket/warehouse");
            config.put(prefix + "endpoint", oss ? "https://oss-cn-hangzhou.invalid" : "https://s3.invalid");
            config.put(prefix + "region", oss ? "cn-hangzhou" : "test-region");
            config.put(prefix + "path-style-access", Boolean.toString(!oss));
            config.put(prefix + "tls-enabled", "true");
            config.put(prefix + "access-key", "fixture-access");
            if (!name.equals("c")) config.put(prefix + "secret-key", "fixture-secret");
            if (oss) config.put(prefix + "sse-type", "AES256");
        }

        private static ClassLoader routedTestParent() {
            // The fixture substitutes the Lance factory but keeps all API classes in the real parent.
            return new ClassLoader(RetirementProbeFactory.class.getClassLoader()) {
                @Override
                public java.util.Enumeration<java.net.URL> getResources(String name) throws IOException {
                    if (name.equals("META-INF/services/" + ConnectorFactory.class.getName())) {
                        return java.util.Collections.emptyEnumeration();
                    }
                    return super.getResources(name);
                }
            };
        }

        private static Path installPlugin(Path root, boolean routed) throws IOException {
            Path pluginRoot = root.resolve("plugins");
            Path installation = Files.createDirectories(pluginRoot.resolve("retirement"));
            try (var jar = new JarOutputStream(Files.newOutputStream(installation.resolve("retirement-probe.jar")))) {
                jar.putNextEntry(new JarEntry("META-INF/services/" + ConnectorFactory.class.getName()));
                var provider = routed ? RetirementProbeFactory.Routed.class : RetirementProbeFactory.class;
                jar.write(provider.getName().getBytes(StandardCharsets.UTF_8));
                jar.closeEntry();
                writeClass(jar, RetirementProbeFactory.class);
                writeClass(jar, RetirementProbeFactory.Routed.class);
                writeClass(jar, RetirementProbeFactory.ProbeConnector.class);
            }
            return pluginRoot;
        }

        private static void writeClass(JarOutputStream jar, Class<?> type) throws IOException {
            String name = type.getName().replace('.', '/') + ".class";
            jar.putNextEntry(new JarEntry(name));
            try (var input = java.util.Objects.requireNonNull(type.getClassLoader().getResourceAsStream(name))) {
                input.transferTo(jar);
            }
            jar.closeEntry();
        }
    }
}
