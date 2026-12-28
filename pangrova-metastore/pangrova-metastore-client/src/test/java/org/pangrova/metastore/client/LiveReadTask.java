package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.TableFreeReadTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TraceContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.file.Files;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A real Worker reads the sealed table-free task while its original query acceptance is open. */
record LiveReadTask(MetaRoute root, MetaRoute execution, WorkerLease lease, WorkerExecutionAuthorityClient worker,
        WorkerExecutionAuthorityClient other, WorkerLease beta, Runnable revoke,
        X509Certificate leaf, PrivateKey key) {
    private static final Duration LIMIT = Duration.ofSeconds(4);
    // Canonical output of the Planner for SELECT 1. Retain a fixed vector independent of the Worker parser.
    private static final ByteString PLAN = ByteString.copyFrom(HexFormat.of().parseHex(
            "1a30122e0a240a220a020a0012120a0645585052243012080a042a02100218022a0812060a040a022801"
                    + "1206455850522430321210332a0e50616e67726f76612f302e312e3052020801"));

    static LiveReadTask create(MetaRoute root, MetaRoute registry, MetaRoute execution, WorkerMembershipSession alpha,
            MetaClient worker, MetaClient other, WorkerLease beta, Runnable revoke,
            MetaClientConfig coordinator) throws Exception {
        try (var stream = Files.newInputStream(coordinator.certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(stream);
            var pem = Files.readString(coordinator.privateKey()).replace("-----BEGIN PRIVATE KEY-----", "")
                    .replace("-----END PRIVATE KEY-----", "");
            var key = KeyFactory.getInstance("RSA").generatePrivate(
                    new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(pem)));
            return new LiveReadTask(root, execution, alpha.current().orElseThrow(),
                    worker.workerExecutionAuthority(root, registry), other.workerExecutionAuthority(root, registry),
                    beta, revoke, leaf, key);
        }
    }

    record Active(WorkerExecutionAuthorityClient worker, WorkerLease lease, TaskAdmissionSealRequest seal,
            ByteString approval) {
        void requireDenied() {
            assertTrue(Instant.now().isBefore(Instant.ofEpochMilli(seal.getDeadlineEpochMs())));
            var failure = assertThrows(StatusRuntimeException.class, () -> worker.read(seal, lease, LIMIT, approval));
            assertEquals(Status.Code.PERMISSION_DENIED, failure.getStatus().getCode());
        }
    }

    Active approval(EventFields fields, Instant end, boolean forBeta) {
        return forBeta ? approval(fields, end, other, beta) : approval(fields, end, worker, lease);
    }

    private Active approval(EventFields fields, Instant end, WorkerExecutionAuthorityClient worker, WorkerLease lease) {
        var seal = seal(fields, end, lease);
        var approval = ReadTaskApproval.sign(com.google.protobuf.ByteString.EMPTY, MetaWireCodec.encodeRoute(root),
                seal, fields.subject().tenant(), fields.subject().principal(),
                fields.acceptanceSha256(), lease.getFence().getIdentity().getWorkerId(),
                fields.owner().enrollmentRevision(), end, leaf, key);
        return new Active(worker, lease, seal, approval);
    }

    void verifyOpen(MetaRoute source, EventFields fields, Instant end, Active active) {
        var seal = active.seal();
        var approval = active.approval();
        var subject = fields.subject();
        String workerId = lease.getFence().getIdentity().getWorkerId();
        var observed = worker.read(seal, lease, LIMIT, approval);
        assertEquals(source, observed.sourceRoute());
        assertEquals(execution, observed.executionRoute());
        assertEquals(execution.authorityEpoch(), observed.originalControlEpoch());
        assertFalse(observed.expiresAt().isAfter(end));
        observed.requireFresh();
        new Active(other, lease, seal, approval).requireDenied();
        new Active(worker, lease, seal, ByteString.EMPTY).requireDenied();
        var bytes = approval.toByteArray();
        bytes[bytes.length - 1] ^= 1;
        new Active(worker, lease, seal, ByteString.copyFrom(bytes)).requireDenied();
        var changed = seal.toBuilder().setDeadlineEpochMs(seal.getDeadlineEpochMs() - 1).build();
        new Active(worker, lease, changed, approval).requireDenied();
        // The enrolled signer may shorten approval, but cannot replace the roster seal.
        var signedChange = ReadTaskApproval.sign(com.google.protobuf.ByteString.EMPTY, MetaWireCodec.encodeRoute(root),
                changed, subject.tenant(), subject.principal(),
                fields.acceptanceSha256(), workerId, fields.owner().enrollmentRevision(),
                Instant.ofEpochMilli(changed.getDeadlineEpochMs()), leaf, key);
        new Active(worker, lease, changed, signedChange).requireDenied();
        var wrongEvent = ReadTaskApproval.sign(com.google.protobuf.ByteString.EMPTY, MetaWireCodec.encodeRoute(root),
                seal, subject.tenant(), subject.principal(),
                "22".repeat(32), workerId, fields.owner().enrollmentRevision(), end, leaf, key);
        new Active(worker, lease, seal, wrongEvent).requireDenied();
        requireExpired(fields, active);
        approval(fields, end, other, beta).requireDenied();
        worker.read(seal, lease, LIMIT, approval).requireFresh();
    }

    void verifyRevocation(EventFields fields, Instant deadline, Active second) {
        other.read(second.seal(), beta, LIMIT, second.approval()).requireFresh();
        approval(fields, deadline, worker, lease).requireDenied();
        revoke.run();
        second.requireDenied();
    }

    private void requireExpired(EventFields fields, Active active) {
        var expiry = Instant.now().plusMillis(500);
        var shortProof = ReadTaskApproval.sign(com.google.protobuf.ByteString.EMPTY, MetaWireCodec.encodeRoute(root),
                active.seal(), fields.subject().tenant(),
                fields.subject().principal(), fields.acceptanceSha256(), lease.getFence().getIdentity().getWorkerId(),
                fields.owner().enrollmentRevision(), expiry, leaf, key);
        var proof = worker.read(active.seal(), lease, LIMIT, shortProof);
        proof.requireFresh();
        assertEquals(Instant.ofEpochMilli(expiry.toEpochMilli()), proof.expiresAt());
        long remaining = Duration.between(Instant.now(), expiry).toNanos();
        if (remaining > 0) {
            try {
                assertFalse(new CountDownLatch(1).await(remaining, TimeUnit.NANOSECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while observing actual approval expiry", interrupted);
            }
        }
        assertFalse(Instant.now().isBefore(proof.expiresAt()));
        new Active(worker, lease, active.seal(), shortProof).requireDenied();
        worker.read(active.seal(), lease, LIMIT, active.approval()).requireFresh();
    }

    private TaskAdmissionSealRequest seal(EventFields fields, Instant end, WorkerLease lease) {
        var owner = fields.owner().anchor();
        String task = UUID.randomUUID().toString();
        var identity = lease.getFence().getIdentity();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(task)
                .setControlEpoch(execution.authorityEpoch()).setFencingToken(4_294_967_297L).setPlanEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(identity.getAdmissionDomainId()).setIncarnationId(identity.getIncarnationId()));
        String policy = "5a".repeat(32);
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_READ).setSecurity(SecurityContext.newBuilder()
                        .setTenantId(fields.subject().tenant()).setPrincipal(fields.subject().principal())
                        .setPolicyContextHash(policy))
                .setSubstraitPlan(PLAN).setSubstraitPlanChecksum(ProtocolChecksums.sha256(PLAN))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(task + ":grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setShuffleBufferBytes(65_536))
                .setTraceContext(TraceContext.newBuilder().setTraceId("41".repeat(16)).setSpanId("12".repeat(8)))
                .setDeadlineEpochMs(end.toEpochMilli()).setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .putSessionProperties("pangrova.policy_context_hash", policy).setDirectResultOutput(true)).build();
        return TableFreeReadTaskContract.require(request);
    }
}
