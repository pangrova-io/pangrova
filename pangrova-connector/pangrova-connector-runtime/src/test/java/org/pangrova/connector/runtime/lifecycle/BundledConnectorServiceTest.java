package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.exception.ConfigurationException;
import org.pangrova.connector.api.constants.ConnectorFactoryContract;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BundledConnectorServiceTest {
    @TempDir Path root;

    @Test
    void resolvesPrivateServiceFromTheAdmittedBundledArtifactOnly() throws Exception {
        Path jar = writeJar(root.resolve("bundled.jar"), true);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE)) {
            var factory = plugins.registry().require("bundled-test");
            var service = plugins.bundledService("bundled-test", Runnable.class).orElseThrow();
            assertThat(factory.getClass().getClassLoader()).isSameAs(loader);
            assertThat(service.getClass().getClassLoader()).isSameAs(loader);
            assertThat(service.getClass().getProtectionDomain().getCodeSource().getLocation())
                    .isEqualTo(factory.getClass().getProtectionDomain().getCodeSource().getLocation());
            service.run();
            try (var worker = ConnectorPluginInventory.open(loader, ConnectorRole.WORKER, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE)) {
                assertThat(worker.bundledService("bundled-test", Runnable.class)).isEmpty();
            }
        }
    }

    @Test
    void bundledServiceLeasesPinTheRoleUntilEveryJoinedDrainCompletes() throws Exception {
        Path jar = writeJar(root.resolve("leased.jar"), true);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE);
                var first = plugins.acquireService("bundled-test", Runnable.class).orElseThrow();
                var second = plugins.acquireBundledService("bundled-test", Runnable.class).orElseThrow()) {
            ClassLoader host = Thread.currentThread().getContextClassLoader();
            first.call(service -> {
                assertThat(service.getClass().getClassLoader()).isSameAs(loader);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader);
                service.run();
                return null;
            });
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            assertThatThrownBy(plugins::close).hasMessageContaining("undrained bundled services: 2");
            assertThatThrownBy(plugins::registry).hasMessageContaining("closed");
            first.close();
            assertThatThrownBy(plugins::close).hasMessageContaining("undrained bundled services: 1");
            assertThatThrownBy(() -> second.closeAfter(() -> {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader);
                throw new IllegalStateException("Physical drain pending");
            })).hasMessage("Physical drain pending");
            assertThatThrownBy(plugins::close).hasMessageContaining("undrained bundled services: 1");
            second.closeAfter(() -> assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader));
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            plugins.close();
            plugins.close();
        }
    }

    @Test
    void bundledJoinedCallCannotBeCountedAsReleasedWhileItsOwnerIsRunning() throws Exception {
        Path jar = writeJar(root.resolve("call.jar"), true);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE);
                var lease = plugins.acquireService("bundled-test", Runnable.class).orElseThrow()) {
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var work = executor.submit(() -> lease.call(service -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader);
                    entered.countDown();
                    try {
                        assertThat(release.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    service.run();
                    return Boolean.TRUE;
                }));
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(plugins::close).hasMessageContaining("undrained bundled services: 1");
                assertThatThrownBy(lease::close).hasMessageContaining("active calls");
                release.countDown();
                assertThat(work.get(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                lease.close();
                plugins.close();
            } finally {
                release.countDown();
                executor.shutdown();
                assertThat(executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void bundledFormatLeaseOwnsNestedColumnarSinkUntilItsActualDrain() throws Exception {
        Path jar = writeJar(root.resolve("page-sink.jar"), true);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE);
                var lease = plugins.acquireBundledService("bundled-test", Runnable.class).orElseThrow()) {
            var host = Thread.currentThread().getContextClassLoader();
            var hostContext = ConnectorServiceLease.captureHostContext();
            var provider = lease.call(service -> {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader);
                assertThat(hostContext.call(() -> Thread.currentThread().getContextClassLoader())).isSameAs(host);
                return lease.scopePageSinkProvider((ConnectorPageSinkProvider) service);
            });
            var sink = provider.createPageSink(null, null, null);
            assertThat(sink).isInstanceOf(ColumnarPageSink.class);
            ((ColumnarPageSink) sink).appendColumnarBatch(null);
            sink.appendPage(null);
            assertThat(sink.finishWithMetadata()).containsExactly(2);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            assertThatThrownBy(lease::close).hasMessageContaining("1 resources");
            assertThatThrownBy(sink::close).hasMessage("fixture physical drain failed");
            assertThatThrownBy(plugins::close).hasMessageContaining("undrained bundled services: 1");
            assertThatThrownBy(lease::close).hasMessageContaining("1 resources");
            sink.close();
            sink.close();
            lease.close();
            plugins.close();
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
        }
    }

    @Test
    void selectedServiceInterfaceCarriesCheckedExceptionsAndJoinedOwnerContext() throws Exception {
        Path jar = writeJar(root.resolve("scoped-contract.jar"), true);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE);
                var lease = plugins.acquireBundledService("bundled-test", java.util.concurrent.Callable.class)
                        .orElseThrow()) {
            var host = Thread.currentThread().getContextClassLoader();
            var selected = lease.scopedService();
            assertThat(lease.scopedService()).isSameAs(selected);
            assertThatThrownBy(selected::call).isInstanceOf(IOException.class).hasMessage("fixture checked failure");
            assertThat(selected.call()).isEqualTo("plugin-owned");
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            lease.close();
            assertThatThrownBy(selected::call).hasMessageContaining("shutting down or closed");
            plugins.close();
        }
    }

    @Test
    void ordinaryIsolatedConnectorDoesNotInstallPrivateBundledService() throws Exception {
        writeJar(Files.createDirectory(root.resolve("isolated")).resolve("connector.jar"), true);
        try (var plugins = ConnectorPluginInventory.open(getClass().getClassLoader(),
                ConnectorRole.COORDINATOR, Optional.of(root), TestConnectorServiceDiscovery.INSTANCE)) {
            assertThat(plugins.registry().names()).contains("bundled-test");
            assertThat(plugins.bundledService("bundled-test", Runnable.class)).isEmpty();
            assertThat(plugins.acquireBundledService("bundled-test", Runnable.class)).isEmpty();
            // The general service lease still supports an independently installed ordinary plugin.
            try (var lease = plugins.acquireService("bundled-test", Runnable.class).orElseThrow()) {
                var provider = lease.call(service -> lease.scopePageSinkProvider((ConnectorPageSinkProvider) service));
                var sink = provider.createPageSink(null, null, null);
                assertThat(sink).isInstanceOf(ColumnarPageSink.class);
                ((ColumnarPageSink) sink).appendColumnarBatch(null);
                assertThat(sink.finishWithMetadata()).containsExactly(1);
                assertThatThrownBy(sink::close).hasMessage("fixture physical drain failed");
                sink.close();
            }
        }
    }

    @Test
    void installedBundledFactoryRequiresItsServiceDeclaration() throws Exception {
        Path jar = writeJar(root.resolve("incomplete.jar"), false);
        try (var loader = bundledLoader(jar);
                var plugins = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(),
                        TestConnectorServiceDiscovery.INSTANCE)) {
            assertThatThrownBy(() -> plugins.bundledService("bundled-test", Runnable.class))
                    .isInstanceOf(ConfigurationException.class).hasMessageContaining("Expected one bundled");
            assertThatThrownBy(() -> plugins.acquireBundledService("bundled-test", Runnable.class))
                    .isInstanceOf(ConfigurationException.class).hasMessageContaining("Expected one bundled");
        }
    }

    private URLClassLoader bundledLoader(Path jar) throws IOException {
        return new URLClassLoader(new URL[] {jar.toUri().toURL()}, getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (!name.equals(Factory.class.getName()) && !name.equals(Service.class.getName())
                        && !name.equals(Sink.class.getName())) {
                    return super.loadClass(name, resolve);
                }
                synchronized (getClassLoadingLock(name)) {
                    Class<?> loaded = findLoadedClass(name);
                    if (loaded == null) loaded = findClass(name);
                    if (resolve) resolveClass(loaded);
                    return loaded;
                }
            }
        };
    }

    private Path writeJar(Path path, boolean service) throws IOException {
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            writeDeclaration(jar, ConnectorFactory.class, Factory.class);
            writeClass(jar, Factory.class);
            if (service) {
                writeDeclaration(jar, Runnable.class, Service.class);
                writeDeclaration(jar, java.util.concurrent.Callable.class, Service.class);
                writeClass(jar, Service.class);
                writeClass(jar, Sink.class);
            }
        }
        return path;
    }

    private static void writeDeclaration(JarOutputStream jar, Class<?> type, Class<?> provider) throws IOException {
        jar.putNextEntry(new JarEntry("META-INF/services/" + type.getName()));
        jar.write((provider.getName() + "\n").getBytes(StandardCharsets.UTF_8));
        jar.closeEntry();
    }

    private static void writeClass(JarOutputStream jar, Class<?> type) throws IOException {
        String name = type.getName().replace('.', '/') + ".class";
        jar.putNextEntry(new JarEntry(name));
        try (var bytes = java.util.Objects.requireNonNull(type.getClassLoader().getResourceAsStream(name))) {
            bytes.transferTo(jar);
        }
        jar.closeEntry();
    }

    public static final class Factory implements ConnectorFactory {
        @Override
        public java.util.Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
                PublicQuerySettingSchema.CatalogResourceBounds bounds) {
            return java.util.Map.of();
        }

        @Override public int apiVersion() { return ConnectorFactoryContract.CURRENT_API_VERSION; }
        @Override public String getName() { return "bundled-test"; }
        @Override public Set<ConnectorRole> roles() { return Set.of(ConnectorRole.COORDINATOR); }
        @Override public ConnectorStorageContract storageContract() {
            return ConnectorStorageContract.unscoped(getName());
        }
        @Override public void validateConfiguration(Map<String, String> config) {}
        @Override public Connector create(String catalog, Map<String, String> config, ConnectorContext context) {
            throw new UnsupportedOperationException("discovery fixture");
        }
    }

    public static final class Service implements Runnable, ConnectorPageSinkProvider,
            java.util.concurrent.Callable<String> {
        private boolean firstCall = true;

        @Override public void run() {}

        @Override public String call() throws IOException {
            if (Thread.currentThread().getContextClassLoader() != getClass().getClassLoader()) {
                throw new IllegalStateException("Service missing its original context");
            }
            if (firstCall) {
                firstCall = false;
                throw new IOException("fixture checked failure");
            }
            return "plugin-owned";
        }

        @Override public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction,
                ConnectorSession session, ConnectorOutputTableHandle handle) {
            if (Thread.currentThread().getContextClassLoader() != getClass().getClassLoader()) {
                throw new IllegalStateException("Provider missing its original context");
            }
            return new Sink();
        }
    }

    public static final class Sink implements ColumnarPageSink {
        private int batches;
        private boolean closeFailed;

        private void requireContext() {
            if (Thread.currentThread().getContextClassLoader() != getClass().getClassLoader()) {
                throw new IllegalStateException("Sink missing its original context");
            }
        }
        @Override public void appendPage(Page page) {
            requireContext();
            batches++;
        }

        @Override public void appendColumnarBatch(ReadableBatch batch) {
            requireContext();
            batches++;
        }

        @Override public byte[] finishWithMetadata() {
            requireContext();
            return new byte[]{(byte) batches};
        }
        @Override public void abort() { requireContext(); }
        @Override public void close() {
            requireContext();
            if (!closeFailed) {
                closeFailed = true;
                throw new IllegalStateException("fixture physical drain failed");
            }
        }
    }
}
