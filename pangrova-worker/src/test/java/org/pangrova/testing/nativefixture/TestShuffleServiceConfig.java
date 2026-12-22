package org.pangrova.testing.nativefixture;

import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

import java.io.IOException;
import java.nio.file.Files;

/** Explicit, isolated spill directory for tests that start a Native Worker. */
public final class TestShuffleServiceConfig {

    private TestShuffleServiceConfig() {}

    public static String admissionDirectory() {
        try {
            return Files.createTempDirectory("pangrova-test-admission-").toString();
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    public static WorkerBootstrapConfig.ResourceConfig resources(
            WorkerBootstrapConfig.ResourceConfig original) {
        return resources(original, original.spillDirectory());
    }

    private static WorkerBootstrapConfig.ResourceConfig resources(
            WorkerBootstrapConfig.ResourceConfig original, String engineSpill) {
        final String spillDirectory;
        try {
            var path = Files.createTempDirectory("pangrova-test-native-shuffle-");
            path.toFile().deleteOnExit();
            spillDirectory = path.toAbsolutePath().toString();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot create isolated Native shuffle spill directory", e);
        }
        return new WorkerBootstrapConfig.ResourceConfig(
                original.memoryBudgetBytes(), original.systemReservedBytes(),
                original.queryThreads(), original.ioThreads(), original.schedulerThreads(),
                engineSpill, original.nodeMemoryBytes(),
                original.pressureThresholdLow(), original.pressureThresholdMedium(),
                original.pressureThresholdHigh(), original.pressureThresholdCritical(),
                original.shuffleRetentionBytes(), original.shuffleTransitBytes(),
                original.shuffleSpillBytes(), original.shuffleSpillFiles(), spillDirectory, original.shuffleChannelLimits());
    }

    public static WorkerBootstrapConfig config(WorkerBootstrapConfig original) {
        return config(original, original.resourceConfig().spillDirectory());
    }

    static WorkerBootstrapConfig config(WorkerBootstrapConfig original, String engineSpill) {
        return new WorkerBootstrapConfig(
                original.workerId(), original.httpPort(), original.transportPort(),
                original.coordinatorUrl(), original.heartbeatIntervalMs(),
                original.observabilityEnabled(), original.observabilityBootstrapConfig(),
                resources(original.resourceConfig(), engineSpill), original.resultRetentionSeconds(),
                original.cdcEnabled(), original.registrationRetryConfig(), original.httpHost(),
                original.internalAuthSecret(), original.shuffleMode(), original.cacheConfig(),
                original.advertisedHost(), original.shuffleAdvertisedHost(),
                original.nativeFunctionConfig(),
                original.transportSecurityConfig(), org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                original.fileStorageConfig());
    }
}
