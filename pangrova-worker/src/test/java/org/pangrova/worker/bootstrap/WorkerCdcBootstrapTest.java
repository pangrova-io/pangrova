package org.pangrova.worker.bootstrap;

import org.pangrova.testing.nativefixture.NativeWorkerMembership;
import org.pangrova.config.file.FileStorageConfig;

import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Verifies CDC consumer lifecycle wiring in WorkerBootstrap.
 * Uses a real AutoCloseable implementation — no mocks.
 */
@Tag("native-required")
class WorkerCdcBootstrapTest {

    private final NativeWorkerMembership membership = new NativeWorkerMembership();
    private WorkerBootstrap bootstrap;

    @AfterEach
    void tearDown() {
        if (bootstrap != null) {
            bootstrap.shutdown();
            bootstrap = null;
        }
    }

    @Test
    void cdcConsumerClosedOnShutdown() {
        AtomicBoolean closed = new AtomicBoolean(false);
        bootstrap = createCdcEnabledBootstrap();
        bootstrap.setCdcConsumer(() -> closed.set(true));
        bootstrap.start();

        assertThat(bootstrap.isStarted()).isTrue();
        bootstrap.shutdown();
        bootstrap = null;

        assertThat(closed.get()).isTrue();
    }

    @Test
    void cdcDisabledSkipsConsumerLifecycle() {
        AtomicBoolean closed = new AtomicBoolean(false);
        bootstrap = createCdcDisabledBootstrap();
        bootstrap.setCdcConsumer(() -> closed.set(true));
        bootstrap.start();

        bootstrap.shutdown();
        bootstrap = null;

        // Consumer still closed during shutdown cleanup
        assertThat(closed.get()).isTrue();
    }

    @Test
    void cdcEnabledWithoutConsumerStartsSafely() {
        bootstrap = createCdcEnabledBootstrap();
        // No setCdcConsumer call
        assertThatCode(() -> bootstrap.start()).doesNotThrowAnyException();
        assertThat(membership.activeRegistration().orElseThrow().cdcIngestSupported()).isFalse();
    }

    @Test
    void registersTheInstalledBackendAndClosesItOnceAfterTransfer() {
        var closes = new AtomicInteger();
        bootstrap = createCdcEnabledBootstrap();
        bootstrap.registerWorkerExecutedTaskBackend(
                new WorkerBootstrapPrestartOwnershipTest.CloseOnlyBackend(closes::incrementAndGet));

        bootstrap.start();
        assertThat(membership.activeRegistration().orElseThrow().cdcIngestSupported()).isTrue();

        bootstrap.shutdown();
        assertThat(closes).hasValue(1);
    }

    private WorkerBootstrap createCdcEnabledBootstrap() {
        return TestWorkerBootstrap.withMembership(membership, buildConfig(true));
    }

    private WorkerBootstrap createCdcDisabledBootstrap() {
        return TestWorkerBootstrap.withMembership(membership, buildConfig(false));
    }

    private static WorkerBootstrapConfig buildConfig(boolean cdcEnabled) {
        return new WorkerBootstrapConfig(
                "cdc-test-worker", 0, 0, NativeWorkerMembership.UNUSED_REPORTER_URL,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, null, 0, cdcEnabled,
                new WorkerBootstrapConfig.RegistrationRetryConfig(1, 1, 1), null, null,
                null, null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());
    }
}
