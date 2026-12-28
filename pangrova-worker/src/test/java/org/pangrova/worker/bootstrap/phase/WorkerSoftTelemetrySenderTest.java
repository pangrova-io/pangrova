package org.pangrova.worker.bootstrap.phase;

import org.junit.jupiter.api.Test;
import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Bounded Worker soft telemetry sender lifecycle, exact fence and advisory failure behavior. */
class WorkerSoftTelemetrySenderTest {

    @Test
    void senderBindsExactReadyFenceMonotonicSequenceAndIgnoresAdvisoryFailures() throws Exception {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var refs = new WorkerComponentRefs();
            refs.setTaskManager(tasks);
            var membership = new RecordingMembership();
            membership.ready = readyLease();
            ScheduledExecutorService executor =
                    org.pangrova.common.concurrency.ManagedExecutorFactory
                            .newSingleThreadScheduledExecutor("test-soft-telemetry");
            try {
                var sender = new WorkerSoftTelemetrySender(config("sender-lifecycle", 10),
                        refs, membership, executor);
                sender.start();
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.successes.get()).isPositive());
                membership.failReports = true;
                int beforeFailure = membership.failures.get();
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.failures.get()).isGreaterThan(beforeFailure));
                assertThat(membership.open).isTrue();
                assertThat(membership.beginDrainCalls).isZero();
                membership.failReports = false;
                int beforeRecovery = membership.successes.get();
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.successes.get()).isGreaterThan(beforeRecovery));
                sender.close();
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(membership.sent).isNotEmpty();
            for (var call : membership.sent) {
                assertThat(call.expected().getFence()).isEqualTo(membership.ready.getFence());
                assertThat(call.sample().getSampleSequence()).isPositive();
            }
            synchronized (membership.sent) {
                for (int i = 1; i < membership.sent.size(); i++) {
                    assertThat(membership.sent.get(i).sample().getSampleSequence())
                            .isGreaterThan(membership.sent.get(i - 1).sample().getSampleSequence());
                }
            }
        }
    }

    @Test
    void senderSkipsClosedAdmissionAndAbsentReadyLeaseWithoutReporting() throws Exception {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var refs = new WorkerComponentRefs();
            refs.setTaskManager(tasks);
            var membership = new RecordingMembership();
            membership.open = false;
            ScheduledExecutorService executor =
                    org.pangrova.common.concurrency.ManagedExecutorFactory
                            .newSingleThreadScheduledExecutor("test-soft-skip");
            try {
                var sender = new WorkerSoftTelemetrySender(config("sender-skip", 10), refs, membership, executor);
                sender.start();
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.admissionSkips.get()).isPositive());
                membership.open = true;
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.readySkips.get()).isPositive());
                assertThat(membership.successes.get()).isZero();
                assertThat(membership.failures.get()).isZero();
                sender.close();
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(membership.sent).isEmpty();
        }
    }

    @Test
    void metaHeartbeatBootstrapSchedulesSoftTelemetryAndCleanupStopsIt() throws Exception {
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var refs = new WorkerComponentRefs();
            refs.setTaskManager(tasks);
            var membership = new RecordingMembership();
            membership.ready = readyLease();
            refs.setMetaMembership(membership);
            refs.setTaskAdmissionAuthority(membership);
            var config = config("sender-bootstrap", 10);
            WorkerHeartbeatBootstrap.startHeartbeat(config, refs);
            try {
                assertThat(membership.renewalStarted).isTrue();
                assertThat(refs.heartbeatSender()).isNull();
                assertThat(refs.heartbeatExecutor()).isNull();
                assertThat(refs.registrationClient()).isNull();
                assertThat(refs.softTelemetrySender()).isNotNull();
                assertThat(refs.softTelemetryExecutor()).isNotNull();
                await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                        assertThat(membership.successes.get()).isPositive());
            } finally {
                WorkerHeartbeatBootstrap.stopHeartbeat(refs);
            }
            assertThat(refs.softTelemetrySender()).isNull();
            assertThat(refs.softTelemetryExecutor()).isNull();
            int afterStop = membership.successes.get();
            assertThat(membership.successes.get()).isEqualTo(afterStop);
        }
    }

    private static WorkerBootstrapConfig config(String workerId, long intervalMs) {
        return new WorkerBootstrapConfig(
                workerId, 0, 0, null, intervalMs, false, null,
                null, 300, false, null, null, null, ShuffleMode.NATIVE,
                null, null, null, NativeFunctionConfig.DEFAULT,
                WorkerBootstrapConfig.TransportSecurityConfig.disabled(),
                "data/worker-admission", FileStorageConfig.unconfigured());
    }

    private static WorkerLease readyLease() {
        var identity = WorkerProcessIdentity.newBuilder().setWorkerId("worker-a")
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002").build();
        var fence = WorkerProcessFence.newBuilder().setIdentity(identity)
                .setGeneration(1).setFencingToken(1).build();
        Instant expiry = Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MICROS);
        return WorkerLease.newBuilder().setFence(fence).setRevision(4).setRegistrationRevision(4)
                .setRegistrationRecordSha256(com.google.protobuf.ByteString.copyFrom(new byte[32]))
                .setLifecycle(WorkerLifecycle.WORKER_READY)
                .setCommittedExpiresAt(org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                        .setEpochSecond(expiry.getEpochSecond()).setNano(expiry.getNano()).build())
                .build();
    }

    private record ReportCall(WorkerLease expected, WorkerSoftTelemetry sample) {}

    private static final class RecordingMembership implements WorkerMembership {
        volatile boolean open = true;
        volatile WorkerLease ready;
        volatile boolean failReports;
        boolean renewalStarted;
        int beginDrainCalls;
        final AtomicInteger successes = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();
        final AtomicInteger admissionSkips = new AtomicInteger();
        final AtomicInteger readySkips = new AtomicInteger();
        final List<ReportCall> sent = new ArrayList<>();

        @Override
        public void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
        }

        @Override
        public void startRenewal(Runnable permanentFence) {
            renewalStarted = true;
        }

        @Override
        public boolean admissionOpen() {
            if (!open) admissionSkips.incrementAndGet();
            return open;
        }

        @Override
        public Optional<WorkerLease> sampleLease() {
            return admissionOpen() ? Optional.ofNullable(currentReadyLease()) : Optional.empty();
        }

        @Override
        public WorkerLease currentReadyLease() {
            WorkerLease current = ready;
            if (current == null) {
                readySkips.incrementAndGet();
                throw new IllegalStateException("no current Ready lease");
            }
            return current;
        }

        @Override
        public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
            if (failReports) {
                failures.incrementAndGet();
                throw new io.grpc.StatusRuntimeException(io.grpc.Status.UNAVAILABLE);
            }
            synchronized (sent) {
                sent.add(new ReportCall(expected, sample));
            }
            successes.incrementAndGet();
            return ReportWorkerSoftTelemetryRequest.newBuilder()
                    .setExpected(expected.getFence()).setSample(sample).build();
        }

        @Override
        public void requireLive() {
        }

        @Override
        public void beginDrain() {
            beginDrainCalls++;
        }

        @Override
        public void unregisterAfterDrain() {
        }

        @Override
        public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
            throw new IllegalStateException("unused");
        }

        @Override
        public void close() {
        }
    }
}
