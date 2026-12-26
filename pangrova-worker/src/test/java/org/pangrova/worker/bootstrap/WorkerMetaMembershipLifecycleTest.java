package org.pangrova.worker.bootstrap;

import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Meta hard membership replaces HTTP registration and heartbeat without loading Native. */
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

            WorkerHeartbeatBootstrap.beginDrain(refs);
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

    private static final class RecordingMembership implements WorkerMembership {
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
        public WorkerLease currentReadyLease() {
            throw new IllegalStateException("not ready in lifecycle fixture");
        }

        @Override
        public void reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
            events.add("reportSoftTelemetry");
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
        }

        @Override
        public void unregisterAfterDrain() {
            events.add("unregisterAfterDrain");
        }

        @Override
        public void close() {
            events.add("close");
        }
    }
}
