package org.pangrova.coordinator.testinfra;

import org.pangrova.testing.nativefixture.NativeWorkerMembership;
import org.pangrova.config.file.FileStorageConfig;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Proves this component fixture starts the packaged Native runtime and releases registration. */
class NativeWorkerLifecycleFixtureTest {
    @TempDir
    Path shuffleDirectory;

    @Test
    @Tag("native-required")
    void startsNativeWithExplicitBudgetAndDeregistersOnShutdown() throws Exception {
        var membership = new NativeWorkerMembership();
        var config = config(NativeWorkerMembership.UNUSED_REPORTER_URL);
        var worker = NativeWorkerLifecycleFixture.create(config, shuffleDirectory, membership);
        try {
            worker.start();
            assertThat(worker.isStarted()).isTrue();
            assertThat(worker.getTransportPort()).isPositive();
            assertThat(worker.getTaskManager()).isNotNull();
            var registered = membership.activeRegistration().orElseThrow();
            assertThat(registered.workerId()).isEqualTo(config.workerId());
            assertThat(registered.workerExecutionIdentity()).isEqualTo(worker.getTaskManager().workerExecutionIdentity());
            assertThat(registered.httpPort()).isEqualTo(worker.getHttpPort());
            assertThat(registered.resultServerPort()).isEqualTo(worker.getTransportPort());
        } finally {
            worker.shutdown();
        }
        assertThat(worker.isStarted()).isFalse();
        assertThat(membership.activeRegistration()).isEmpty();
        assertThat(membership.retiredAndClosed()).isTrue();
    }

    @Test
    void rejectsMissingConfigurationOrSpillDirectoryBeforeStartup() {
        var config = config("http://localhost:1");
        assertThatThrownBy(() -> NativeWorkerLifecycleFixture.create(null, shuffleDirectory))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> NativeWorkerLifecycleFixture.create(config, null))
                .isInstanceOf(NullPointerException.class);
    }

    private static WorkerBootstrapConfig config(String coordinatorUrl) {
        return new WorkerBootstrapConfig("native-lifecycle", 0, 0, coordinatorUrl,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS, false, null, null, 0, false,
                new WorkerBootstrapConfig.RegistrationRetryConfig(1, 1, 1),
                null, null, null, null, null, null, null, null,
                org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());
    }
}
