package org.pangrova.connector.runtime.classloader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

class WriteCommitContractClassLoaderTest {
    @TempDir Path root;

    @Test
    void isolatedPluginUsesHostCommitContractEvenWhenItsJarContainsACopy() throws Exception {
        var parent = getClass().getClassLoader();
        var types = List.of(WriteCommitFingerprint.class, WriteCommitFingerprint.Intent.class);
        Path jar = root.resolve("commit-contract.jar");
        try (var output = new JarOutputStream(Files.newOutputStream(jar))) {
            for (Class<?> type : types) {
                String resource = type.getName().replace('.', '/') + ".class";
                output.putNextEntry(new JarEntry(resource));
                try (var source = Objects.requireNonNull(parent.getResourceAsStream(resource))) {
                    source.transferTo(output);
                }
                output.closeEntry();
            }
        }
        try (var loader = new PluginClassLoader("commit-contract", new URL[] {jar.toUri().toURL()},
                parent, SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            for (Class<?> type : types) {
                assertThat(loader.loadClass(type.getName())).isSameAs(type);
            }
        }
    }
}
