package org.pangrova.worker.bootstrap;

import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.phase.WorkerHeartbeatBootstrap;
import org.pangrova.worker.bootstrap.phase.WorkerTelemetryInitializer;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.admission.TaskAdmissionProof;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Hard membership, local drain ordering and isolated Native process shutdown. */
class WorkerMetaMembershipLifecycleTest {
    @Test
    void metaMembershipOwnsRegistrationRenewalDrainAndUnregister() {
        var refs = new WorkerComponentRefs();
        var membership = new RecordingMembership();
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            refs.setMetaMembership(membership);
            refs.setTaskAdmissionAuthority(membership);
            refs.setTaskManager(tasks);
            refs.setNativeCapabilityInventory(CapabilityInventoryCodec.encode(
                    ActualNativeCatalogue.inventory()));
            var config = WorkerBootstrapConfig.withDefaults("meta-worker");

            WorkerHeartbeatBootstrap.register(config, refs);
            assertThat(membership.events).containsExactly("register");
            assertThat(membership.predecessor).isEmpty();
            assertThat(membership.request.workerExecutionIdentity())
                    .isEqualTo(tasks.workerExecutionIdentity());
            assertThat(refs.registrationClient()).isNull();
            assertThat(refs.taskAdmissionAuthority()).isSameAs(membership);

            WorkerHeartbeatBootstrap.startHeartbeat(config, refs);
            assertThat(membership.events).containsExactly("register", "startRenewal");
            assertThat(refs.heartbeatExecutor()).isNull();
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
        var membership = new RecordingMembership();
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
        var membership = new RecordingMembership();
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
        var membership = new RecordingMembership();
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
        var membership = new RecordingMembership();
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
            try (var coordinator = StubCoordinatorServer.start()) {
                verifyExit(coordinator.baseUrl());
            }
        }

        private static void verifyExit(String coordinatorUrl) {
            var membership = new RecordingMembership();
            membership.pending = true;
            var worker = TestWorkerBootstrap.create(new WorkerBootstrapConfig(
                    "meta-pending", 0, 0, coordinatorUrl, WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                    false, null, null, 0, false, null, null, null, null, null, null, null, null, null,
                    org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                    org.pangrova.config.file.FileStorageConfig.unconfigured()));
            worker.configureMetaMembership(incarnation -> membership);
            assertThatThrownBy(worker::start).isSameAs(membership.registrationFailure)
                    .hasSuppressedException(membership.drainFailure);
            assertThatThrownBy(worker::shutdownForProcessExit).isSameAs(membership.drainFailure);
            assertThat(membership.events).containsExactly("register", "beginDrain", "beginDrain");
            assertThat(org.pangrova.worker.jni.NativeRuntime.isInitialized()).isFalse();
        }
    }

    private static final class RecordingMembership implements WorkerMembership {
        private boolean pending;
        private boolean retirementPending;
        private final IllegalStateException registrationFailure = new IllegalStateException("Unknown registration");
        private final IllegalStateException drainFailure = new IllegalStateException("Unresolved membership");
        private final List<String> events = new ArrayList<>();
        private Runnable fence;
        private WorkerRegistrationRequest request;
        private Optional<WorkerProcessFence> predecessor;

        private void recordTaskClosed() {
            events.add("taskClosed");
        }

        @Override
        public void register(WorkerRegistrationRequest original, Optional<WorkerProcessFence> prior) {
            request = original;
            predecessor = prior;
            events.add("register");
            if (pending) throw registrationFailure;
        }

        @Override
        public void startRenewal(Runnable permanentFence) {
            fence = () -> {
                events.add("fence");
                permanentFence.run();
            };
            events.add("startRenewal");
        }

        @Override
        public boolean admissionOpen() {
            return true;
        }

        @Override
        public Optional<WorkerLease> sampleLease() {
            return admissionOpen() ? Optional.ofNullable(currentReadyLease()) : Optional.empty();
        }

        @Override
        public WorkerLease currentReadyLease() {
            throw new IllegalStateException("not ready in lifecycle fixture");
        }

        @Override
        public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
            events.add("reportSoftTelemetry");
            return ReportWorkerSoftTelemetryRequest.newBuilder()
                    .setExpected(expected.getFence()).setSample(sample).build();
        }

        @Override
        public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
            events.add("verify");
            return new TaskAdmissionProof(1L, Instant.now().plusSeconds(30));
        }

        @Override
        public void requireLive() {
            assertThat(request).isNotNull();
        }

        @Override
        public void beginDrain() {
            events.add("beginDrain");
            if (pending) throw drainFailure;
        }

        @Override
        public void unregisterAfterDrain() {
            events.add("unregisterAfterDrain");
            if (retirementPending) throw drainFailure;
        }

        @Override
        public void close() {
            events.add("close");
        }
    }
}
