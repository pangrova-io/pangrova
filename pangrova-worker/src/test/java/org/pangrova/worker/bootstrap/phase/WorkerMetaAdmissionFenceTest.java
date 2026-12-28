package org.pangrova.worker.bootstrap.phase;

import org.junit.jupiter.api.Test;
import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.enums.ControlEpochFenceReason;
import org.pangrova.worker.exception.ControlEpochFenceException;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Meta admission keeps the legacy epoch fence armed without requiring HTTP registration. */
class WorkerMetaAdmissionFenceTest {

    @Test
    void metaAdmissionFenceUsesHardMembershipWithoutHttpRegistration() {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var refs = new WorkerComponentRefs();
            var membership = new MetaAuthorityStub();
            refs.setMetaMembership(membership);
            refs.setTaskAdmissionAuthority(membership);
            refs.setTaskManager(tasks);
            refs.setNativeCapabilityInventory(CapabilityInventoryCodec.encode(
                    ActualNativeCatalogue.inventory()));
            var config = configWithCoordinatorUrl("http://coordinator.invalid:8080");

            WorkerTaskBootstrap.configureAdmissionFence(config, refs, tasks);

            assertThat(tasks.metaTaskAdmissionConfigured()).isTrue();
            assertThatThrownBy(() -> tasks.verifyControlEpochForAdmission(1L))
                    .isInstanceOf(ControlEpochFenceException.class)
                    .extracting(error -> ((ControlEpochFenceException) error).reason())
                    .isEqualTo(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY);
            WorkerHeartbeatBootstrap.register(config, refs);
            assertThat(membership.events).containsExactly("register");
            assertThat(refs.registrationClient()).isNull();
            assertThat(refs.taskAdmissionAuthority()).isSameAs(membership);
        }
    }

    @Test
    void legacyCoordinatorModeStillRequiresTheControlEpochHandshake() {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var refs = new WorkerComponentRefs();
            WorkerTaskBootstrap.configureAdmissionFence(
                    configWithCoordinatorUrl("http://coordinator.invalid:8080"), refs, tasks);
            assertThat(tasks.metaTaskAdmissionConfigured()).isFalse();
            assertThatThrownBy(() -> tasks.verifyControlEpochForAdmission(1L))
                    .isInstanceOf(ControlEpochFenceException.class)
                    .extracting(error -> ((ControlEpochFenceException) error).reason())
                    .isEqualTo(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY);
            tasks.observeControlEpoch(1L);
            tasks.verifyControlEpochForAdmission(1L);
        }
    }

    private static WorkerBootstrapConfig configWithCoordinatorUrl(String coordinatorUrl) {
        return new WorkerBootstrapConfig(
                "meta-worker", 0, 0, coordinatorUrl,
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS, false, null,
                WorkerBootstrapConfig.ResourceConfig.defaults(),
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS, false, null, null, null,
                ShuffleMode.NATIVE, null, null, null, NativeFunctionConfig.DEFAULT,
                WorkerBootstrapConfig.TransportSecurityConfig.disabled(), "data/worker-admission",
                FileStorageConfig.unconfigured());
    }

    private static final class MetaAuthorityStub implements WorkerMembership {
        private final List<String> events = new ArrayList<>();

        @Override
        public void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
            events.add("register");
        }

        @Override
        public void startRenewal(Runnable permanentFence) {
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
            throw new IllegalStateException("not ready in admission fence fixture");
        }

        @Override
        public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
            events.add("reportSoftTelemetry");
            return ReportWorkerSoftTelemetryRequest.newBuilder()
                    .setExpected(expected.getFence()).setSample(sample).build();
        }

        @Override
        public void requireLive() {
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

        @Override
        public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
            events.add("verify");
            return new TaskAdmissionProof(1L, Instant.now().plusSeconds(30));
        }
    }
}
