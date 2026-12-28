package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Worker control plane only. The registry test inventory and addresses do not represent a running Native executor. */
public final class LiveWorkerMembership {
    private static final String ID = "worker-alpha";
    private WorkerExecutionIdentity identity;

    public WorkerExecutionIdentity identity() { return identity; }

    public AutoCloseable register(Path directory, MetaRoute root, MetaRoute registry, MetaClientConfig tls,
            String certificate, ByteString fixture, Consumer<WorkerProcessIdentity> enroll) throws Exception {
        var settings = new MetaDeploymentSettings(tls.hostname(), tls.port(), tls.tlsServerName(),
                root.clusterIncarnation(), root.groupId(),
                root.scopeId(), root.ownerEpoch(), root.directoryRevision(), root.authorityEpoch(),
                tls.rootCa(), tls.certificateChain(), tls.privateKey(), tls.peerCertificateSha256());
        var selected = new MetaDeploymentSettings.WorkerIdentity(settings, certificate);
        var ledger = directory.resolve("worker-admission");
        var process = ProcessIncarnationStore.open(ledger);
        var local = process.identity();
        identity = new WorkerExecutionIdentity(local.ownershipDomainId(), local.incarnationId());
        var actor = WorkerProcessIdentity.newBuilder().setWorkerId(ID)
                .setAdmissionDomainId(local.ownershipDomainId()).setIncarnationId(local.incarnationId()).build();
        boolean started = false;
        Runnable cleanup = () -> {};
        try {
            assertThrows(IllegalStateException.class, () -> ProcessIncarnationStore.open(ledger));
            enroll.accept(actor);
            var worker = new WorkerMetaMembership(selected, process);
            cleanup = () -> {
                worker.beginDrain();
                worker.unregisterAfterDrain();
                worker.close();
            };
            var fenced = new AtomicBoolean();
            assertFalse(worker.admissionOpen());
            assertThrows(IllegalStateException.class, worker::currentReadyLease);
            var request = new WorkerRegistrationRequest(ID, ID + ".worker.example", 8090, 8091, 0,
                    CanonicalProtocolIdentity.PROTOCOL_MAJOR, null, null, "NATIVE",
                    Base64.getEncoder().encodeToString(fixture.toByteArray()), identity);
            worker.register(request, Optional.empty());
            var original = worker.currentReadyLease();
            assertEquals(actor, original.getFence().getIdentity());
            assertEquals(original, observe(tls, registry, original, WorkerLifecycle.WORKER_READY));
            requireUnselectedTaskDenied(worker);
            worker.startRenewal(() -> fenced.set(true));
            // Admission is deliberately suspended while the automatic renewal is in flight.
            var renewed = await().pollDelay(WorkerMetaMembership.RENEWAL).atMost(Duration.ofSeconds(23))
                    .until(() -> observe(tls, registry, original, WorkerLifecycle.WORKER_READY),
                            current -> current.getRevision() > original.getRevision());
            await().atMost(WorkerMetaMembership.CALL_CAP).until(worker::admissionOpen);
            assertEquals(renewed, worker.currentReadyLease());
            assertEquals(original.getFence(), renewed.getFence());
            assertTrue(MetaWireCodec.decodeInstant(renewed.getCommittedExpiresAt())
                    .isAfter(MetaWireCodec.decodeInstant(original.getCommittedExpiresAt())));
            assertFalse(fenced.get());
            System.out.println("PASS WorkerMetaMembership and Rust agreed on the original and renewed Ready lease");
            started = true;
            return () -> {
                AutoCloseable release = () -> process.closeAfterDrain(worker::close);
                try (release) {
                    await().atMost(WorkerMetaMembership.CALL_CAP).until(worker::admissionOpen);
                    worker.requireLive();
                    assertFalse(fenced.get());
                    worker.beginDrain();
                    assertFalse(worker.admissionOpen());
                    assertThrows(IllegalStateException.class, worker::currentReadyLease);
                    var draining = observe(tls, registry, original, WorkerLifecycle.WORKER_DRAINING);
                    assertTrue(draining.getRevision() > renewed.getRevision());
                    worker.unregisterAfterDrain();
                    var retired = observe(tls, registry, original, WorkerLifecycle.WORKER_RETIRED);
                    assertTrue(retired.getRevision() > draining.getRevision());
                    assertFalse(worker.admissionOpen());
                    System.out.println("PASS same Worker fenced new admissions and retired with the original fence");
                }
            };
        } finally {
            if (!started) process.closeAfterDrain(cleanup);
        }
    }

    private void requireUnselectedTaskDenied(WorkerMetaMembership worker) {
        var task = CanonicalTaskRequestTestFixture.builder(
                "unselected-task", "unselected-execution", 0, 0, TaskKind.TASK_KIND_READ, new byte[]{1, 2})
                .setDeadlineEpochMs(Instant.now().plusSeconds(20).toEpochMilli());
        task.getAttemptBuilder().setWorkerExecutionIdentity(identity.toProto());
        var seal = CanonicalTaskAdmissionSeals.create(task.build());
        CanonicalTaskAdmissionSeals.validate(seal, task.getAttempt().getTaskId());
        var denied = assertThrows(TaskAdmissionAuthorityException.class, () -> worker.verify(seal));
        assertEquals(TaskAdmissionAuthorityReason.DENIED, denied.reason());
        var status = assertInstanceOf(StatusRuntimeException.class, denied.getCause()).getStatus();
        assertEquals(Status.Code.PERMISSION_DENIED, status.getCode());
        // Only the remote denial carries this description. A local identity rejection must fail the check.
        assertEquals("No current original Worker task observation", status.getDescription());
        worker.requireLive();
        System.out.println("PASS Rust denied an unselected task on the exact Ready Worker");
    }

    private static WorkerLease observe(MetaClientConfig tls, MetaRoute route, WorkerLease original,
            WorkerLifecycle expected) {
        try (var observer = new MetaClient(tls)) {
            var found = observer.getWorker(route, GetWorkerRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(route)).setWorkerId(ID)
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(
                            Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS)))
                    .build());
            assertTrue(found.hasObservation() && found.getObservation().hasMember(), found.getResultCase()::name);
            var row = found.getObservation().getMember();
            var lease = row.getLease();
            assertEquals(original.getFence().getIdentity(), row.getRegistration().getIdentity());
            assertEquals(original.getFence(), lease.getFence());
            assertEquals(original.getRegistrationRevision(), lease.getRegistrationRevision());
            assertEquals(original.getRegistrationRecordSha256(), lease.getRegistrationRecordSha256());
            assertEquals(expected, lease.getLifecycle());
            return lease;
        }
    }
}
