package org.pangrova.connector.runtime.lifecycle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.exception.ConfigurationException;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.plugin.ConnectorStorageContract;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorPluginInventoryTest {
    @TempDir Path root;
    private final ClassLoader parent = getClass().getClassLoader();

    @Test
    void externalFactoryExecutesWithItsOwnResourcesAndRestoresTheCallingThread() throws Exception {
        writePluginJar("external", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var factory = plugins.registry().require("test-plugin");
            assertThat(plugins.registry().storageContract("test-plugin"))
                    .isEqualTo(ConnectorStorageContract.unscoped("test-plugin"));
            factory.validateConfiguration(Map.of());
            assertThatThrownBy(() -> factory.create("catalog", Map.of(), null))
                    .isInstanceOf(IllegalArgumentException.class).hasMessage("plugin-local-catalog");
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        }
        try (var worker = open(ConnectorRole.WORKER)) {
            assertThat(worker.registry().names()).doesNotContain("test-plugin");
        }
    }

    @Test
    void runtimeSpiAndDeferredServicesRetainTheOriginalCatalogOwner() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var factory = plugins.registry().require("test-plugin");
            var connector = factory.create("runtime", Map.of(), null);
            try {
                var metadata = connector.getMetadata(null);
                assertThat(connector.getMetadata(null)).isSameAs(metadata);
                assertThat(metadata).isInstanceOf(CopyFilePublicationMetadata.class);
                assertThat(metadata.listSchemaNames(null)).containsExactly("schema");

                var discovery = metadata.discoverRead(null, new SchemaTableName("schema", "table"));
                assertThat(discovery.metadata()).isSameAs(metadata);
                assertThat(discovery.referenceSnapshot().apply("BRANCH", "main")).hasValue(17);
                var read = discovery.binder().bind(null, discovery.handle(), identity ->
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller));
                assertThat(read.handle()).isSameAs(discovery.handle());

                var manager = connector.getSplitManager();
                var splits = manager.getBoundSplits(null, null, metadata, read, null, null, null);
                assertThat(splits.getNextBatch(1)).isEmpty();
                assertThat(splits.isFinished()).isTrue();
                splits.close();

                var evaluator = metadata.getNativeIndexEvaluator().orElseThrow();
                assertThat(evaluator.evaluate("file", List.of(), List.of())).isEqualTo(IndexEvalResult.UNKNOWN);
                try (var accessor = metadata.getFileSystemAccessor().orElseThrow()) {
                    assertThat(accessor.exists("file")).isTrue();
                    assertThatThrownBy(() -> accessor.exists("unavailable"))
                            .isInstanceOf(IOException.class).hasMessage("fixture IO failure");
                    try (var input = accessor.openInputStream("file")) {
                        assertThat(input.available()).isEqualTo(1);
                        assertThat(input.readAllBytes()).containsExactly(2);
                    }
                    try (var output = accessor.openOutputStream("new-file")) {
                        output.write(new byte[] {3});
                        output.flush();
                    }
                }

                var source = connector.getPageSourceProvider().createPageSource(
                        null, null, null, discovery.handle(), List.of(), null);
                assertThat(source.isFinished()).isTrue();
                source.close();

                try (var sink = connector.getPageSinkProvider().createPageSink(null, null, null)) {
                    assertThat(sink.finishWithMetadata()).containsExactly(1);
                }
                assertThat(connector.healthCheck().errorMessage()).isEmpty();
                assertThatThrownBy(() -> metadata.getTableMetadata(null, null))
                        .isInstanceOf(IllegalArgumentException.class).hasMessage("plugin metadata failure");
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
            } finally {
                connector.shutdown();
            }
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        }
    }

    @Test
    void shutdownReleasesJarResourcesAndClosesAdmission() throws Exception {
        writePluginJar("external", true);
        var plugins = open(ConnectorRole.COORDINATOR);
        var factory = plugins.registry().require("test-plugin");
        factory.validateConfiguration(Map.of());
        plugins.close();
        plugins.close();
        assertThatThrownBy(plugins::registry).hasMessageContaining("closed");
        assertThatThrownBy(() -> factory.validateConfiguration(Map.of())).hasMessageContaining("plugin resource");
    }

    @Test
    void duplicateNamesAbortStartupAndARepairedDirectoryCanOpen() throws Exception {
        writePluginJar("a", true);
        var other = writePluginJar("b", true);
        var loaders = new java.util.ArrayList<org.pangrova.connector.runtime.classloader.PluginClassLoader>();
        var isolation = new org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory();
        assertThatThrownBy(() -> ConnectorPluginInventory.open(parent, ConnectorRole.COORDINATOR, Optional.of(root),
                (name, urls, host) -> {
                    var loader = isolation.createClassLoader(name, urls, host);
                    loaders.add(loader);
                    return loader;
                })).isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Duplicate ConnectorFactory");
        assertThat(loaders).hasSize(2).allSatisfy(loader ->
                assertThat(loader.getResource("plugin-test-resource")).isNull());
        Files.delete(other);
        Files.delete(other.getParent());
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            plugins.registry().require("test-plugin").validateConfiguration(Map.of());
        }
    }

    @Test
    void rejectsParentFactoryAccidentallyListedByPlugin() throws Exception {
        writePluginJar("descriptor-only", false);
        assertThatThrownBy(() -> open(ConnectorRole.COORDINATOR)).isInstanceOf(java.util.ServiceConfigurationError.class)
                .hasMessageContaining(TestConnectorFactory.class.getName());
    }

    @Test
    void missingConfiguredRootAndEmptyPluginFailWhileEmptyRootCanOpen() throws Exception {
        try (var plugins = open(ConnectorRole.WORKER)) {
            assertThat(plugins.registry().names()).isEmpty();
        }
        assertThatThrownBy(() -> ConnectorPluginInventory.open(parent, ConnectorRole.WORKER,
                Optional.of(root.resolve("missing")))).isInstanceOf(ConfigurationException.class);
        Files.createDirectory(root.resolve("missing-provider"));
        assertThatThrownBy(() -> open(ConnectorRole.COORDINATOR)).hasMessageContaining("No connector factory");
    }

    private ConnectorPluginInventory open(ConnectorRole role) {
        return ConnectorPluginInventory.open(parent, role, Optional.of(root));
    }

    private Path writePluginJar(String directory, boolean includeFactory) throws IOException {
        Path path = Files.createDirectory(root.resolve(directory)).resolve("connector.jar");
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            jar.putNextEntry(new JarEntry("META-INF/services/" + ConnectorFactory.class.getName()));
            jar.write((TestConnectorFactory.class.getName() + "\n").getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
            jar.putNextEntry(new JarEntry("plugin-test-resource"));
            jar.write(1);
            jar.closeEntry();
            if (includeFactory) {
                writeClass(jar, TestConnectorFactory.class);
                writeClass(jar, RuntimeConnectorFixture.class);
            }
        }
        return path;
    }

    private void writeClass(JarOutputStream jar, Class<?> type) throws IOException {
        String name = type.getName().replace('.', '/') + ".class";
        jar.putNextEntry(new JarEntry(name));
        try (var bytes = java.util.Objects.requireNonNull(parent.getResourceAsStream(name))) {
            bytes.transferTo(jar);
        }
        jar.closeEntry();
        for (Class<?> child : type.getDeclaredClasses()) {
            writeClass(jar, child);
        }
    }
}
