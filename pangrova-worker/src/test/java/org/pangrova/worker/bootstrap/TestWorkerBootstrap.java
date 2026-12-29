package org.pangrova.worker.bootstrap;

import org.pangrova.testing.nativefixture.NativeWorkerMembership;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.task.admission.TaskAdmissionProof;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

import org.pangrova.testing.nativefixture.TestShuffleServiceConfig;
import org.pangrova.worker.write.TestCatalogResourceResolver;

/** Native bootstrap lifecycle fixture; it must never accept actual catalog work. */
public final class TestWorkerBootstrap {
    private TestWorkerBootstrap() {}

    public static WorkerBootstrap create(WorkerBootstrapConfig config) {
        return withMembership(new NativeWorkerMembership(), config);
    }

    static WorkerBootstrap withMembership(NativeWorkerMembership membership, WorkerBootstrapConfig config) {
        WorkerBootstrap worker = createWorker(config);
        membership.install(worker);
        return worker;
    }

    static WorkerBootstrap withMembership(Membership membership, WorkerBootstrapConfig config) {
        WorkerBootstrap worker = createWorker(config);
        worker.configureMetaMembership(incarnation -> membership);
        return worker;
    }

    private static WorkerBootstrap createWorker(WorkerBootstrapConfig config) {
        WorkerBootstrap worker = new WorkerBootstrap(TestShuffleServiceConfig.config(config), event -> {});
        worker.setCatalogResourceResolver(new TestCatalogResourceResolver((taskId) -> {
            throw new AssertionError("bootstrap lifecycle fixture must not resolve catalog tasks");
        }));
        return worker;
    }

    public static final class Membership implements WorkerMembership {
        boolean registrationRejected;
        boolean pending;
        boolean retirementPending;
        final IllegalStateException registrationFailure = new IllegalStateException("Unknown registration");
        final IllegalStateException drainFailure = new IllegalStateException("Unresolved membership");
        final List<String> events = new ArrayList<>();
        Runnable fence;
        WorkerRegistrationRequest request;
        Optional<WorkerProcessFence> predecessor;

        public WorkerRegistrationRequest request() {
            return request;
        }

        void recordTaskClosed() {
            events.add("taskClosed");
        }

        @Override
        public void register(WorkerRegistrationRequest original, Optional<WorkerProcessFence> prior) {
            request = original;
            predecessor = prior;
            events.add("register");
            if (pending || registrationRejected) throw registrationFailure;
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
            return Optional.empty();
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
            throw new AssertionError("Lifecycle tests cannot authorize tasks");
        }

        @Override
        public void requireLive() {
            if (request == null) throw new AssertionError("Missing registration");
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
