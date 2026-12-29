package org.pangrova.worker.bootstrap;

import org.pangrova.testing.nativefixture.NativeWorkerMembership;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.phase.WorkerHeartbeatBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerTelemetryInitializer;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Hard membership, local drain ordering and isolated Native process shutdown. */
class WorkerMetaMembershipLifecycleTest {
    @Test
    void startupWithoutMetaFailsBeforeRegisteringOrStartingListeners() {
        var worker = new WorkerBootstrap(WorkerBootstrapConfig.withDefaults("missing-meta"), event -> {});
        assertThatThrownBy(worker::start).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires MetaServer membership");
        assertThat(worker.isStarted()).isFalse();
        assertThat(worker.getHttpPort()).isEqualTo(-1);
        worker.shutdown();
    }

    @Test
    void metaMembershipOwnsRegistrationRenewalDrainAndUnregister() {
        var refs = new WorkerComponentRefs();
        var membership = new TestWorkerBootstrap.Membership();
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            refs.setMetaMembership(membership);
            refs.setTaskManager(tasks);
            refs.setNativeCapabilityInventory(CapabilityInventoryCodec.encode(
                    ActualNativeCatalogue.inventory()));
            var config = WorkerBootstrapConfig.withDefaults("meta-worker");

            WorkerHeartbeatBootstrap.register(config, refs);
            assertThat(membership.events).containsExactly("register");
            assertThat(membership.predecessor).isEmpty();
            assertThat(membership.request.workerExecutionIdentity())
                    .isEqualTo(tasks.workerExecutionIdentity());
            assertThat(refs.requireMetaMembership()).isSameAs(membership);

            WorkerHeartbeatBootstrap.startHeartbeat(config, refs);
            assertThat(membership.events).containsExactly("register", "startRenewal");
            membership.fence.run();
            assertThat(membership.events).containsExactly("register", "startRenewal", "fence");

            var retirement = new org.pangrova.worker.bootstrap.lifecycle.WorkerCleanupSteps();
            WorkerHeartbeatBootstrap.beginDrain(refs, retirement);
            retirement.requireSuccess();
            WorkerHeartbeatBootstrap.deregister(refs, config.workerId());
            assertThat(membership.events)
                    .containsExactly("register", "startRenewal", "fence", "beginDrain", "unregisterAfterDrain");
            assertThat(refs.softTelemetrySender()).isNotNull();
            WorkerHeartbeatBootstrap.stopHeartbeat(refs);
            assertThat(refs.softTelemetrySender()).isNull();
            assertThat(refs.softTelemetryExecutor()).isNull();
        }
    }

    @Test
    void cleanupDrainsBeforeUnregisteringAndClosesMetaMembershipLast() {
        var refs = new WorkerComponentRefs();
        var membership = new TestWorkerBootstrap.Membership();
        refs.setMetaMembership(membership);
        var config = WorkerBootstrapConfig.withDefaults("meta-cleanup");
        refs.addWorkerExecutedTaskBackend(
                new WorkerBootstrapPrestartOwnershipTest.CloseOnlyBackend(membership::recordTaskClosed));

        new WorkerBootstrapCleanup(refs).close(config, new WorkerTelemetryInitializer());

        assertThat(membership.events).containsExactly(
                "beginDrain", "taskClosed", "unregisterAfterDrain", "close");
        assertThat(refs.metaMembership()).isNull();
    }

    @Test
    void repeatedShutdownDoesNotReplayRetiredMetaMembership() {
        var refs = new WorkerComponentRefs();
        var membership = new TestWorkerBootstrap.Membership();
        refs.setMetaMembership(membership);
        var config = WorkerBootstrapConfig.withDefaults("meta-cleanup-retry");
        var cleanup = new WorkerBootstrapCleanup(refs);

        cleanup.close(config, new WorkerTelemetryInitializer());
        cleanup.close(config, new WorkerTelemetryInitializer());

        assertThat(membership.events).containsExactly(
                "beginDrain", "unregisterAfterDrain", "close");
    }

    @Test
    void processExitPreservesUnresolvedDrainAndFailureOfALocalOwner() {
        var refs = new WorkerComponentRefs();
        var membership = new TestWorkerBootstrap.Membership();
        membership.pending = true;
        refs.setMetaMembership(membership);
        var local = new IllegalStateException("backend still owns work");
        var backend = new WorkerBootstrapPrestartOwnershipTest.CloseOnlyBackend(() -> {
            throw local;
        });
        refs.addWorkerExecutedTaskBackend(backend);
        var cleanup = new WorkerBootstrapCleanup(refs);

        assertThatThrownBy(() -> cleanup.closeForProcessExit(
                WorkerBootstrapConfig.withDefaults("meta-pending"), new WorkerTelemetryInitializer()))
                .isSameAs(membership.drainFailure).hasSuppressedException(local);
        assertThat(refs.workerExecutedTaskBackends()).containsExactly(backend);
        assertThat(refs.metaMembership()).isSameAs(membership);
        assertThat(membership.events).containsExactly("beginDrain");
    }

    @Test
    void processExitRetainsMembershipWhenUnregisterIsUnresolved() {
        var refs = new WorkerComponentRefs();
        var membership = new TestWorkerBootstrap.Membership();
        membership.retirementPending = true;
        refs.setMetaMembership(membership);
        var cleanup = new WorkerBootstrapCleanup(refs);

        assertThatThrownBy(() -> cleanup.closeForProcessExit(
                WorkerBootstrapConfig.withDefaults("meta-pending"), new WorkerTelemetryInitializer()))
                .isSameAs(membership.drainFailure);
        assertThat(refs.metaMembership()).isSameAs(membership);
        assertThat(membership.events).containsExactly("beginDrain", "unregisterAfterDrain");
    }

    @Test
    @Tag("native-required")
    void unresolvedRegistrationDoesNotStrandNativeOnProcessExit(@TempDir Path dir) throws Exception {
        Path log = dir.resolve("worker.log");
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/java.util=ALL-UNNAMED",
                "-Djava.io.tmpdir=" + dir, "-cp", cp, UnresolvedRegistration.class.getName())
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(child.waitFor(90, TimeUnit.SECONDS)).isTrue();
            String output = Files.readString(log);
            assertThat(child.exitValue()).withFailMessage(() -> output).isZero();
            assertThat(output).contains("event=native_engine_lifecycle_shutdown")
                    .doesNotContain("finalizeS3FileSystem() was not called", "SIGSEGV");
        } finally {
            if (child.isAlive()) child.destroyForcibly().waitFor();
        }
    }

    public static final class UnresolvedRegistration {
        private UnresolvedRegistration() {}

        public static void main(String[] args) throws Exception {
            verifyExit(NativeWorkerMembership.UNUSED_REPORTER_URL);
        }

        private static void verifyExit(String coordinatorUrl) {
            var membership = new TestWorkerBootstrap.Membership();
            membership.pending = true;
            var worker = TestWorkerBootstrap.withMembership(membership, new WorkerBootstrapConfig(
                    "meta-pending", 0, 0, coordinatorUrl, WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                    false, null, null, 0, false, null, null, null, null, null, null, null, null, null,
                    org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                    org.pangrova.config.file.FileStorageConfig.unconfigured()));
            assertThatThrownBy(worker::start).isSameAs(membership.registrationFailure)
                    .hasSuppressedException(membership.drainFailure);
            assertThatThrownBy(worker::shutdownForProcessExit).isSameAs(membership.drainFailure);
            assertThat(membership.events).containsExactly("register", "beginDrain", "beginDrain");
            assertThat(org.pangrova.worker.jni.NativeRuntime.isInitialized()).isFalse();
        }
    }
}
