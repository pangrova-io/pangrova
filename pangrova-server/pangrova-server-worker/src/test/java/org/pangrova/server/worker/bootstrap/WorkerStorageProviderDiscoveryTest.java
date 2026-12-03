package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerStorageProviderDiscoveryTest {

    @Test
    void roleDiscoversFilesystemProvidersThroughTheirTypedContracts() throws Exception {
        for (String backend : List.of("s3", "oss", "local")) {
            var factory = BlobStorageFactory.select(Map.of("file.storage-backend", backend),
                    ServiceLoader.load(BlobStorageFactory.class));
            assertThat(factory.providerId()).isEqualTo(backend);
        }

        var installed = new ArrayList<String>();
        for (var provider : ServiceLoader.load(ObjectStoreAccessorProvider.class)) {
            try (provider) {
                installed.add(provider.storageType().name());
            }
        }
        assertThat(installed).contains("S3", "OSS", "LOCAL").doesNotHaveDuplicates();
    }
}
