package org.pangrova.worker.bootstrap.phase;

import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.config.file.FileStorageConfig;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ServiceLoader;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.local.blob.LocalBlobStorageFactory;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link WorkerHttpBootstrap#resolveAdvertisedHost}: the address handed to
 * the coordinator and to remote peers must be routable, so {@code worker.host}
 * (a bind address defaulting to the wildcard {@code 0.0.0.0}) must never leak into
 * it (R7.3).
 */
class WorkerHttpBootstrapTest {

    @Test
    void flightTlsWithoutCopyPortDoesNotCreatePrivateListener() {
        var flightOnly = new WorkerBootstrapConfig.TransportSecurityConfig(
                true, "/cert.pem", "/key.pem", "/ca.pem", "worker-1");
        assertThat(WorkerHttpBootstrap.copyTaskTls(flightOnly)).isNull();
        var withCopy = new WorkerBootstrapConfig.TransportSecurityConfig(
                true, "/cert.pem", "/key.pem", "/ca.pem", "worker-1", 8443);
        assertThat(WorkerHttpBootstrap.copyTaskTls(withCopy).port()).isEqualTo(8443);
    }

    @Test
    void copyRequiresAnInstalledAdmissionAwareStorageFactory() throws Exception {
        var factories = ServiceLoader.load(BlobStorageFactory.class);
        assertThatThrownBy(() -> WorkerHttpBootstrap.copyStorage(Map.of("file.storage-backend", "local"), factories))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not support managed COPY");
        assertThatThrownBy(() -> WorkerHttpBootstrap.copyStorage(Map.of("file.storage-backend", "missing"), factories))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unsupported FILE storage backend");
        assertThatThrownBy(() -> WorkerHttpBootstrap.copyStorage(Map.of(
                "file.storage-backend", "s3", "file.storage.s3.bucket", "managed-staging",
                "file.storage.s3.region", "us-east-1", "file.storage.s3.sse", "AES256"), factories))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("file.storage.s3.endpoint");
        try (var storage = WorkerHttpBootstrap.copyStorage(Map.of(
                "file.storage-backend", "s3", "file.storage.s3.bucket", "managed-staging",
                "file.storage.s3.region", "us-east-1", "file.storage.s3.sse", "AES256",
                "file.storage.s3.endpoint", "https://files.example.test"), factories)) {
            assertThat(storage.rootUri()).startsWith("s3://managed-staging/");
            assertThat(storage.backendIdentitySha256()).matches("[a-f0-9]{64}");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"oss", "s3"})
    void exactPreparationRegistersOnlyTheOriginalInstalledDestination(
            String provider, @TempDir Path staging) throws Exception {
        var properties = new java.util.HashMap<String, String>();
        properties.put("file.storage-backend", provider);
        properties.put("file.storage-staging-root", staging.toString());
        properties.put("file.stage-import.max-bytes", "1048576");
        properties.put("file.stage-import.allowed-mime-types", "image/png");
        String prefix = "file.storage." + provider + ".";
        properties.put(prefix + "bucket", "managed-files");
        properties.put(prefix + "prefix", "managed/files");
        properties.put(prefix + "sse", "AES256");
        if ("s3".equals(provider)) {
            properties.put(prefix + "region", "us-east-1");
            properties.put(prefix + "expected-bucket-owner", "123456789012");
        } else {
            properties.put(prefix + "region", "cn-hangzhou");
            properties.put(prefix + "endpoint", "https://files.example.test");
            properties.put(prefix + "path-style-access", "true");
        }
        var files = new FileStorageConfig(properties);
        var destination = BlobStorageFactory.requireExactManagedLocation(files.providerProperties(),
                ServiceLoader.load(BlobStorageFactory.class));
        var defaults = WorkerBootstrapConfig.withDefaults("file-worker");
        var tls = new WorkerBootstrapConfig.TransportSecurityConfig(
                true, "/cert.pem", "/key.pem", "/ca.pem", "file-worker", 8443);
        var configured = new WorkerBootstrapConfig(defaults.workerId(), 0, 0, "https://coordinator.example.test",
                defaults.heartbeatIntervalMs(), false, null, defaults.resourceConfig(),
                defaults.resultRetentionSeconds(), false, defaults.registrationRetryConfig(), "localhost", "fixture",
                defaults.shuffleMode(), defaults.cacheConfig(), "localhost", "localhost",
                NativeFunctionConfig.DISABLED, tls, defaults.admissionStateDirectory(), files);
        var refs = new WorkerComponentRefs();
        assertThat(refs.exactStagePreparation()).isEmpty();
        var inventory = ActualNativeCatalogue.inventory();
        refs.setNativeCapabilityInventory(CapabilityInventoryCodec.encode(inventory));
        refs.installExactStagePreparation(new ExactStagePreparationQualification(destination.revisionScopeSha256(),
                Sha256Digests.sha256Hex("fixture"), Sha256Digests.sha256Hex(inventory.toByteArray())));
        var leases = WorkerHttpBootstrap.copyStageLeases(configured, refs);
        try (leases) {
            var capability = leases.stagePreparationCapability().orElseThrow();
            assertThat(capability.matches(StagePublicationMode.EXACT_VERSIONED,
                    destination.revisionScopeSha256())).isTrue();
            assertThat(capability.maxSourceBytes()).isEqualTo(1048576);
            assertThat(capability.allowedMimeTypes()).containsExactly("image/png");
            assertThat(leases.supportsNativeInputs()).isFalse();
        }
        assertThat(leases.stagePreparationCapability()).isEmpty();
    }

    @Test
    void dedicatedLanceControlListenerDoesNotAuthorizeCopyOrSelectFileStorage() {
        var defaults = WorkerBootstrapConfig.withDefaults("maintenance-worker");
        var tls = new WorkerBootstrapConfig.TransportSecurityConfig(
                true, "/cert.pem", "/key.pem", "/ca.pem", "maintenance-worker", 8443);
        var configured = new WorkerBootstrapConfig(defaults.workerId(), 0, 0, "http://127.0.0.1:1",
                defaults.heartbeatIntervalMs(), false, null, defaults.resourceConfig(),
                defaults.resultRetentionSeconds(), false, defaults.registrationRetryConfig(), "localhost", "fixture",
                defaults.shuffleMode(), defaults.cacheConfig(), "localhost", "localhost",
                NativeFunctionConfig.DISABLED, tls, defaults.admissionStateDirectory(),
                FileStorageConfig.from(org.pangrova.config.PangrovaConfiguration.fromYaml(
                        Map.of("worker.file.storage-backend", "", "worker.file.storage-staging-root", ""))));
        var refs = new WorkerComponentRefs();
        assertThatThrownBy(() -> WorkerHttpBootstrap.copyStageLeases(configured, refs))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("requires a staging root");
        var role = new org.pangrova.protocol.catalog.LanceFinalizationQualification(
                org.pangrova.protocol.catalog.enums.LanceFinalizationRole.OBSERVER,
                "a".repeat(64), "b".repeat(64), org.pangrova.common.enums.StorageType.S3, false);
        refs.installLanceFinalization(new org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment(
                role, (certificate, command) -> { throw new AssertionError("Unexpected execution"); },
                1, java.util.Optional.empty()));
        assertThat(WorkerHttpBootstrap.copyStageLeases(configured, refs)).isNull();
        assertThat(WorkerHttpBootstrap.copyTaskTls(tls)).isNotNull();
    }

    @Test
    void privateCopyHostUsesSharedStorageEvenWhenAiPluginIsDisabled() {
        var defaults = WorkerBootstrapConfig.withDefaults("file-worker");
        var files = new FileStorageConfig(Map.of("file.storage-backend", "local",
                "file.storage-staging-root", "/fixture/staging", "file.storage.local.root", "/fixture/root"));
        var tls = new WorkerBootstrapConfig.TransportSecurityConfig(
                true, "/cert.pem", "/key.pem", "/ca.pem", "file-worker", 8443);
        var configured = new WorkerBootstrapConfig(defaults.workerId(), 0, 0, "http://127.0.0.1:1",
                defaults.heartbeatIntervalMs(), false, null, defaults.resourceConfig(),
                defaults.resultRetentionSeconds(), false, defaults.registrationRetryConfig(), "localhost", "fixture",
                defaults.shuffleMode(), defaults.cacheConfig(), "localhost", "localhost",
                NativeFunctionConfig.DISABLED, tls, defaults.admissionStateDirectory(), files);
        assertThat(configured.nativeFunctionConfig().configForPlugin("ai-inference")).isEmpty();
        assertThat(configured.nativeFunctionConfigWithStorage().configForPlugin("ai-inference")).isEmpty();
        // The actual installed LOCAL factory is selected from shared storage, then the existing
        // governed COPY eligibility rejects it (there is still no public managed LOCAL route).
        assertThatThrownBy(() -> WorkerHttpBootstrap.copyStageLeases(configured, List.of(new LocalBlobStorageFactory())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not support managed COPY");
    }

    @Test
    void programmaticWorkerCannotConfigureStorageThroughNativeFunctionPolicy() {
        var defaults = WorkerBootstrapConfig.withDefaults("file-worker");
        var storage = new FileStorageConfig(Map.of("file.storage-backend", "local"));
        var functions = new NativeFunctionConfig(true, Map.of("ai-inference",
                Map.of("file.storage-backend", "oss")));
        assertThatThrownBy(() -> new WorkerBootstrapConfig(defaults.workerId(), 0, 0, null,
                defaults.heartbeatIntervalMs(), false, null, defaults.resourceConfig(),
                defaults.resultRetentionSeconds(), false, defaults.registrationRetryConfig(), null, null,
                defaults.shuffleMode(), defaults.cacheConfig(), null, null, functions,
                defaults.transportSecurityConfig(), defaults.admissionStateDirectory(), storage))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("shared FileStorageConfig");
    }

    @Test
    void sharedStorageProjectionSelectsRealLocalProviderWithoutAiPolicy(@TempDir Path folder) throws Exception {
        Path root = Files.createDirectory(folder.resolve("root"));
        Path staging = Files.createDirectory(folder.resolve("staging"));
        byte[] content = {1, 2, 3, 4};
        Path draft = Files.write(staging.resolve("draft"), content);
        var files = new FileStorageConfig(Map.of("file.storage-backend", "local",
                "file.storage-staging-root", staging.toString(), "file.storage.local.root", root.toString(),
                "file.stage-import.max-bytes", "123456789"));
        var selected = BlobStorageFactory.select(files.providerProperties(), List.of(new LocalBlobStorageFactory()));
        var id = new BlobObjectId(Sha256Digests.sha256Hex("fixture"), Sha256Digests.sha256Hex(content), content.length);
        try (var storage = selected.create(files.providerProperties())) {
            storage.publish(id, draft);
            try (var reader = storage.open(id)) {
                assertThat(reader.readAllBytes()).containsExactly(content);
            }
        }
        assertThat(files.stageImportMaxBytes()).isEqualTo(123456789);
        assertThat(files.providerProperties()).doesNotContainKey("file.stage-import.max-bytes");
    }

    @Test
    void partialEndpointStartupPreservesPrimaryFailureAndReleasesEarlierOwners() {
        var failure = new IllegalArgumentException("file-space provider discovery");
        var cleanup = new IOException("close copy staging");
        var closed = new ArrayList<String>();
        WorkerHttpBootstrap.closeAfterFailure(failure, null,
                () -> {
                    closed.add("copy");
                    throw cleanup;
                }, () -> closed.add("dataset"));
        assertThat(closed).containsExactly("copy", "dataset");
        assertThat(failure.getSuppressed()).containsExactly(cleanup);
    }

    private static WorkerBootstrapConfig config(String httpHost, String advertisedHost) {
        return new WorkerBootstrapConfig(
                "w-1", 0, 0, null,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, null,
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS,
                false, null, httpHost, null, null, null, advertisedHost,
                null,
                null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());
    }

    @Test
    void prefersAdvertisedHostOverBindHost() {
        String host = WorkerHttpBootstrap.resolveAdvertisedHost(
                config("0.0.0.0", "worker-3.internal.example.com"));

        assertThat(host).isEqualTo("worker-3.internal.example.com");
    }

    @Test
    void trimsAdvertisedHost() {
        assertThat(WorkerHttpBootstrap.resolveAdvertisedHost(config(null, "  worker-3  ")))
                .isEqualTo("worker-3");
    }

    @Test
    void fallsBackToBindHostWhenItIsConcrete() {
        String host = WorkerHttpBootstrap.resolveAdvertisedHost(
                config("my-custom-host.example.com", null));

        assertThat(host).isEqualTo("my-custom-host.example.com");
    }

    /**
     * Regression guard: advertising the wildcard bind address leaves peers with an
     * address they cannot dial back.
     */
    @ParameterizedTest
    @ValueSource(strings = {"0.0.0.0", "::", "[::]", "::0", "0:0:0:0:0:0:0:0", "*", " 0.0.0.0 "})
    void neverAdvertisesWildcardBindAddress(String wildcard) {
        String host = WorkerHttpBootstrap.resolveAdvertisedHost(config(wildcard, null));

        assertThat(host).isNotBlank();
        assertThat(WorkerHttpBootstrap.isWildcardAddress(host)).isFalse();
    }

    @Test
    void blankAdvertisedHostFallsThroughToBindHost() {
        assertThat(WorkerHttpBootstrap.resolveAdvertisedHost(config("10.0.0.7", "   ")))
                .isEqualTo("10.0.0.7");
    }

    @Test
    void fallsBackToLocalHostnameWhenNothingConfigured() {
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-2");

        String host = WorkerHttpBootstrap.resolveAdvertisedHost(config);

        // Either the detected InetAddress hostname or the "localhost" fallback.
        assertThat(host).isNotNull().isNotBlank();
    }

    @Test
    void fallsBackToLocalHostnameWhenBindHostBlank() {
        String host = WorkerHttpBootstrap.resolveAdvertisedHost(config("   ", null));

        assertThat(host).isNotBlank();
    }

    @Test
    void isWildcardAddressRejectsConcreteAddresses() {
        assertThat(WorkerHttpBootstrap.isWildcardAddress("127.0.0.1")).isFalse();
        assertThat(WorkerHttpBootstrap.isWildcardAddress("localhost")).isFalse();
        assertThat(WorkerHttpBootstrap.isWildcardAddress("10.0.0.1")).isFalse();
        assertThat(WorkerHttpBootstrap.isWildcardAddress(null)).isFalse();
    }
}
