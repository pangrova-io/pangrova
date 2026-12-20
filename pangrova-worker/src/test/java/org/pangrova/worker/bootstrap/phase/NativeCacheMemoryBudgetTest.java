package org.pangrova.worker.bootstrap.phase;

import org.pangrova.config.file.FileStorageConfig;

import static org.assertj.core.api.Assertions.assertThat;

import org.pangrova.protocol.v2.RuntimeInitConfig;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.cache.NativeCacheConfig;
import org.junit.jupiter.api.Test;

/**
 * Validates cache memory budget wiring: NativeCacheConfig fields are
 * propagated to the canonical RuntimeInitConfig proto via buildNativeInitConfigBytes.
 */
class NativeCacheMemoryBudgetTest {

    @Test
    void nativeInitializationRequiresTheWorkerBudgetOwners() {
        var config = WorkerBootstrapConfig.withDefaults("isolated-budget");
        var refs = new org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs();
        org.assertj.core.api.Assertions.assertThatNullPointerException()
                .isThrownBy(() -> NativeRuntimeBootstrap.initialize(config, refs))
                .withMessage("Worker memory arbitrator");
        refs.setMemoryArbitrator(new org.pangrova.worker.resource.memory.MemoryArbitrator(1024, 0));
        org.assertj.core.api.Assertions.assertThatNullPointerException()
                .isThrownBy(() -> NativeRuntimeBootstrap.initialize(config, refs))
                .withMessage("Worker node memory pool");
        assertThat(refs.nativeAvailable()).isFalse();
    }

    @Test
    void cacheEnabledFlagIsPropagatedToProto() throws Exception {
        NativeCacheConfig cacheConfig = new NativeCacheConfig(
                true,
                4L * 1024 * 1024 * 1024,
                "/mnt/nvme0/cache",
                100L * 1024 * 1024 * 1024,
                8,
                0,
                "/mnt/nvme0/artifacts",
                200L * 1024 * 1024 * 1024,
                16L * 1024 * 1024 * 1024,
                3L * 1024 * 1024 * 1024);

        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-cache");
        byte[] bytes = NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, cacheConfig);
        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(bytes);

        assertThat(parsed.getCacheEnabled()).isTrue();
        assertThat(parsed.getRamCacheBytes()).isEqualTo(4L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdCacheBytes()).isEqualTo(100L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdCachePath()).isEqualTo("/mnt/nvme0/cache");
        assertThat(parsed.getArtifactCachePath()).isEqualTo("/mnt/nvme0/artifacts");
        assertThat(parsed.getArtifactCacheBytes()).isEqualTo(200L * 1024 * 1024 * 1024);
        assertThat(parsed.getArtifactTenantBytes()).isEqualTo(16L * 1024 * 1024 * 1024);
        assertThat(parsed.getArtifactIndexMemoryBytes()).isEqualTo(3L * 1024 * 1024 * 1024);
    }

    @Test
    void tenantCapacityCannotExceedTheArtifactDiskBudget() {
        for (long invalid : new long[]{-1, 65}) {
            org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                    new WorkerBootstrapConfig.CacheConfig(true, 128, "/ssd", 128, 1, 0, "/disk", 64, invalid, 64))
                    .withMessageContaining("artifactTenantBytes");
            org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                    new NativeCacheConfig(true, 128, "/ssd", 128, 1, 0, "/disk", 64, invalid, 64))
                    .withMessageContaining("artifactTenantBytes");
        }
    }

    @Test
    void pageCacheCannotRoundPastItsOwnerOrLoseCheckpoints() {
        long minimum = 128L << 20;
        for (String path : new String[]{"", "relative", "/tmp/..", "/dev/null"}) {
            org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                    new NativeCacheConfig(true, 128, path, minimum, 2, 0, "/disk", 64, 0, 64));
        }
        for (long invalid : new long[]{-1, minimum - 1, minimum + 1, Long.MAX_VALUE}) {
            org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                    new WorkerBootstrapConfig.CacheConfig(true, 128, "/ssd", invalid, 2, 0, "/disk", 64, 0, 64));
            org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                    new NativeCacheConfig(true, 128, "/ssd", invalid, 2, 0, "/disk", 64, 0, 64));
        }
        org.assertj.core.api.Assertions.assertThatIllegalArgumentException().isThrownBy(() ->
                new NativeCacheConfig(true, 128, "/ssd", minimum, 2, 1, "/disk", 64, 0, 64));
        NativeCacheConfig.validateSsd("", 0, 2, 0);
        NativeCacheConfig.validateSsd("/ssd", minimum, 2, 2);
    }

    @Test
    void disabledCacheIsReflectedInProto() throws Exception {
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-disabled");
        byte[] bytes = NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, NativeCacheConfig.DISABLED);
        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(bytes);

        assertThat(parsed.getCacheEnabled()).isFalse();
        assertThat(parsed.getRamCacheBytes()).isZero();
        assertThat(parsed.getSsdCacheBytes()).isZero();
    }

    @Test
    void defaultConfigPropagatesExpectedValues() throws Exception {
        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-defaults");
        byte[] bytes = NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, NativeCacheConfig.DEFAULT);
        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(bytes);

        assertThat(parsed.getCacheEnabled()).isTrue();
        assertThat(parsed.getRamCacheBytes()).isEqualTo(8L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdCacheBytes()).isEqualTo(100L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdCachePath()).isEqualTo("/mnt/nvme0/native-cache");
        // Task 158: ssdShards is now propagated (was silently dropped)
        assertThat(parsed.getSsdShards()).isEqualTo(8);
        // Task 157: checkpointIntervalBytes enables SSD warm restart
        assertThat(parsed.getCheckpointIntervalBytes())
                .isEqualTo(NativeCacheConfig.DEFAULT_CHECKPOINT_INTERVAL_BYTES);
        assertThat(parsed.getArtifactCachePath())
                .isEqualTo("/mnt/nvme0/pangrova-artifacts");
        assertThat(parsed.getArtifactCacheBytes())
                .isEqualTo(100L * 1024 * 1024 * 1024);
        assertThat(parsed.getArtifactIndexMemoryBytes())
                .isEqualTo(2L * 1024 * 1024 * 1024);
    }

    @Test
    void customRamCacheBytesConsistentThroughProto() throws Exception {
        NativeCacheConfig cacheConfig = new NativeCacheConfig(
                true, 2L * 1024 * 1024 * 1024, "/mnt/nvme0/cache",
                50L * 1024 * 1024 * 1024, 4, 0,
                "/mnt/nvme0/artifacts", 50L * 1024 * 1024 * 1024,
                0, 512L * 1024 * 1024);

        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-custom");
        byte[] bytes = NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, cacheConfig);
        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(bytes);

        assertThat(parsed.getRamCacheBytes()).isEqualTo(2L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdCacheBytes()).isEqualTo(50L * 1024 * 1024 * 1024);
        assertThat(parsed.getSsdShards()).isEqualTo(4);
        assertThat(parsed.getCheckpointIntervalBytes()).isZero();
    }

    @Test
    void ssdShardsAndCheckpointIntervalPropagatedToProto() throws Exception {
        NativeCacheConfig cacheConfig = new NativeCacheConfig(
                true,
                4L * 1024 * 1024 * 1024,
                "/mnt/nvme0/cache",
                100L * 1024 * 1024 * 1024,
                16,
                2L * 1024 * 1024 * 1024,
                "/mnt/nvme0/artifacts",
                100L * 1024 * 1024 * 1024,
                0, 2L * 1024 * 1024 * 1024);

        WorkerBootstrapConfig config = WorkerBootstrapConfig.withDefaults("w-shards");
        byte[] bytes = NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, cacheConfig);
        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(bytes);

        assertThat(parsed.getSsdShards()).isEqualTo(16);
        assertThat(parsed.getCheckpointIntervalBytes()).isEqualTo(2L * 1024 * 1024 * 1024);
    }

    /**
     * Regression guard: the spill fields were absent from the proto, so the native
     * side could never learn the configured directory and engine-level spill was
     * silently inert.
     */
    @Test
    void spillDirectoryPropagatedAndEnablesSpill() throws Exception {
        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "w-spill", 0, 0, null,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, resourceConfigWithSpillDir("/mnt/nvme0/spill"),
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS,
                false, null, null, null,
                null, null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());

        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(
                NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, NativeCacheConfig.DISABLED));

        assertThat(parsed.getSpillDirectory()).isEqualTo("/mnt/nvme0/spill");
        assertThat(parsed.getSpillEnabled()).isTrue();
    }

    @Test
    void explicitlyEmptySpillDirectoryDisablesSpill() throws Exception {
        // Defaults now enable spill; only an explicit opt-out may disable it.
        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "w-no-spill", 0, 0, null,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, resourceConfigWithSpillDir(""),
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS,
                false, null, null, null,
                null, null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());

        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(
                NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, NativeCacheConfig.DISABLED));

        assertThat(parsed.getSpillDirectory()).isEmpty();
        assertThat(parsed.getSpillEnabled()).isFalse();
    }

    @Test
    void blankSpillDirectoryLeavesSpillDisabled() throws Exception {
        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "w-blank-spill", 0, 0, null,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, resourceConfigWithSpillDir("   "),
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS,
                false, null, null, null,
                null, null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());

        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(
                NativeRuntimeBootstrap.buildNativeInitConfigBytes(config, NativeCacheConfig.DISABLED));

        assertThat(parsed.getSpillDirectory()).isEmpty();
        assertThat(parsed.getSpillEnabled()).isFalse();
    }

    @Test
    void transportSecurityPropagatesThroughCanonicalV2RuntimeConfig() throws Exception {
        WorkerBootstrapConfig defaults = WorkerBootstrapConfig.withDefaults("w-tls");
        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                defaults.workerId(), defaults.httpPort(), defaults.transportPort(),
                defaults.coordinatorUrl(), defaults.heartbeatIntervalMs(),
                defaults.observabilityEnabled(), defaults.observabilityBootstrapConfig(),
                defaults.resourceConfig(), defaults.resultRetentionSeconds(),
                defaults.cdcEnabled(), defaults.registrationRetryConfig(),
                defaults.httpHost(), defaults.internalAuthSecret(), defaults.shuffleMode(),
                defaults.cacheConfig(), defaults.advertisedHost(), defaults.shuffleAdvertisedHost(),
                defaults.nativeFunctionConfig(),
                new WorkerBootstrapConfig.TransportSecurityConfig(
                        true, "/secrets/worker.crt", "/secrets/worker.key",
                        "/secrets/ca.crt", "worker-1.internal"), org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                        defaults.fileStorageConfig());

        RuntimeInitConfig parsed = RuntimeInitConfig.parseFrom(
                NativeRuntimeBootstrap.buildNativeInitConfigBytes(
                        config, NativeCacheConfig.DISABLED));

        assertThat(parsed.getTransportSecurity().getTlsEnabled()).isTrue();
        assertThat(parsed.getTransportSecurity().getCertificateChainPath())
                .isEqualTo("/secrets/worker.crt");
        assertThat(parsed.getTransportSecurity().getPrivateKeyPath())
                .isEqualTo("/secrets/worker.key");
        assertThat(parsed.getTransportSecurity().getRootCaPath())
                .isEqualTo("/secrets/ca.crt");
        assertThat(parsed.getTransportSecurity().getTlsIdentity())
                .isEqualTo("worker-1.internal");
    }

    private static WorkerBootstrapConfig.ResourceConfig resourceConfigWithSpillDir(String spillDir) {
        WorkerBootstrapConfig.ResourceConfig defaults = WorkerBootstrapConfig.ResourceConfig.defaults();
        return new WorkerBootstrapConfig.ResourceConfig(
                defaults.memoryBudgetBytes(), defaults.systemReservedBytes(),
                defaults.queryThreads(), defaults.ioThreads(), defaults.schedulerThreads(),
                spillDir, defaults.nodeMemoryBytes(),
                defaults.pressureThresholdLow(), defaults.pressureThresholdMedium(),
                defaults.pressureThresholdHigh(), defaults.pressureThresholdCritical(),
                defaults.shuffleRetentionBytes(), defaults.shuffleTransitBytes(),
                defaults.shuffleSpillBytes(), defaults.shuffleSpillFiles(), spillDir, defaults.shuffleChannelLimits());
    }
}
