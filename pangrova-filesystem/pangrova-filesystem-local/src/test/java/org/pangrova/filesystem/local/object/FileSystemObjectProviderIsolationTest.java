package org.pangrova.filesystem.local.object;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.blob.BlobStorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileSystemObjectProviderIsolationTest {
    @TempDir Path directory;

    @Test
    void allFilesystemTypesLoadWithOnlyTheirTwoContractsAndCommon() throws Exception {
        var unavailable = List.of("software.amazon.awssdk.services.s3.S3Client",
                "com.aliyun.sdk.service.oss2.OSSClient", "org.postgresql.Driver",
                "org.pangrova.worker.file.ObjectStoreAccessorFactory",
                "org.pangrova.file.access.FileSpaceAccessService",
                "org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider");
        for (String name : unavailable) {
            assertThatThrownBy(() -> Class.forName(name)).isInstanceOf(ClassNotFoundException.class);
        }
        URL provider = LocalObjectStoreAccessorProvider.class.getProtectionDomain().getCodeSource().getLocation();
        URL file = ObjectStoreAccessorProvider.class.getProtectionDomain().getCodeSource().getLocation();
        URL storage = BlobStorage.class.getProtectionDomain().getCodeSource().getLocation();
        URL common = Experimental.class.getProtectionDomain().getCodeSource().getLocation();
        Path classes = Path.of(provider.toURI());
        try (var loader = new URLClassLoader(new URL[]{provider, file, storage, common},
                ClassLoader.getPlatformClassLoader());
                var files = Files.walk(classes.resolve("org/pangrova/filesystem/local"))) {
            var names = files.filter(path -> path.toString().endsWith(".class"))
                    .filter(path -> !path.getFileName().toString().equals("package-info.class"))
                    .map(path -> classes.relativize(path).toString().replace(java.io.File.separatorChar, '.')
                            .replaceFirst("\\.class$", "")).toList();
            assertThat(names).isNotEmpty();
            for (String name : names) {
                Class<?> type = loader.loadClass(name);
                assertThat(type.getClassLoader()).isSameAs(loader);
                type.getDeclaredMethods();
                type.getDeclaredConstructors();
                type.getRecordComponents();
            }
            for (String name : unavailable) {
                assertThatThrownBy(() -> loader.loadClass(name)).isInstanceOf(ClassNotFoundException.class);
            }
        }
    }

    @Test
    void sharedFilesystemContractUsesInstalledProcessProviderWithoutPluginCopies() throws Exception {
        ClassLoader host = ObjectStoreProviders.class.getClassLoader();
        try (var isolated = new URLClassLoader(new URL[0], host)) {
            assertThat(isolated.loadClass(ObjectStoreProviders.class.getName())).isSameAs(ObjectStoreProviders.class);
            assertThat(isolated.loadClass(ObjectStoreAccessorProvider.class.getName()))
                    .isSameAs(ObjectStoreAccessorProvider.class);
            try (var provider = ObjectStoreProviders.open(StorageType.LOCAL)) {
                assertThat(provider.getClass()).isEqualTo(LocalObjectStoreAccessorProvider.class);
                var profile = new StorageProfile("local", StorageType.LOCAL, directory.toString(),
                        "", "", "", Map.of(), Map.of());
                assertThat(provider.accessor(profile).storageType()).isEqualTo(StorageType.LOCAL);
            }
        }
    }

    @Test
    void cachedAndNewProfilesCannotReopenAClosedProviderAndOtherBackendsAreRejected() {
        var provider = new LocalObjectStoreAccessorProvider();
        var local = new StorageProfile("local", StorageType.LOCAL, directory.toString(), "", "", "",
                Map.of(), Map.of());
        assertThat(provider.accessor(local)).isSameAs(provider.accessor(local));
        var cloud = new StorageProfile("s3", StorageType.S3, "bucket", "", "", "", Map.of(), Map.of());
        assertThatThrownBy(() -> provider.accessor(cloud)).hasMessageContaining("cannot serve");
        provider.close();
        provider.close();
        assertThatThrownBy(() -> provider.accessor(local)).hasMessageContaining("closed");
        assertThatThrownBy(() -> provider.accessor(cloud)).hasMessageContaining("closed");
    }
}
