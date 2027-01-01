package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.RenewWorker;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerPurpose;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Same-route checks with distinct enrolled identities on the live Rust registry. */
final class LiveWorkerAuthority {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private LiveWorkerAuthority() {}

    static void verifyScope(RootRecoveryAuthorityClient administrator, RootRecoveryAuthorityClient worker,
            MetaRoute route) {
        var scope = ByteString.copyFrom(route.scopeId());
        var deadline = MetaCallDeadline.absoluteAfter(TIMEOUT);
        var workflow = MetaCallDeadline.start(deadline, TIMEOUT);
        var active = assertInstanceOf(RootRecoveryAuthorityClient.ActiveScope.class,
                administrator.readScopeStatus(scope, deadline, workflow));
        assertEquals(route, active.route());
        var denied = assertInstanceOf(RootRecoveryAuthorityClient.ScopeUnavailable.class,
                worker.readScopeStatus(scope, deadline, workflow));
        assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                denied.reason());
    }

    static void verifyPeers(MetaClient coordinator, CoordinatorProcessFence fence, MetaRoute route,
            WorkerLease ready, byte[] original, byte[] other, Runnable revoke) {
        var wire = MetaWireCodec.encodeRoute(route);
        var deadline = MetaWireCodec.encodeInstant(MetaCallDeadline.absoluteAfter(TIMEOUT));
        var leaf = ByteString.copyFrom(original);
        var wrongLeaf = ByteString.copyFrom(other);
        var telemetry = VerifyWorkerTelemetryPeerRequest.newBuilder().setRoute(wire).setAbsoluteDeadline(deadline)
                .setExpected(ready.getFence().getIdentity()).setOriginalLeafSha256(leaf).build();
        var grant = assertInstanceOf(WorkerTelemetryVerification.Verified.class,
                coordinator.verifyWorkerTelemetryPeer(route, telemetry)).claim();
        assertEquals(leaf, grant.getOriginalLeafSha256());
        assertEquals(ready, grant.getLease());
        var wrongTelemetry = telemetry.toBuilder().setOriginalLeafSha256(wrongLeaf).build();
        var denied = assertInstanceOf(WorkerTelemetryVerification.Unavailable.class,
                coordinator.verifyWorkerTelemetryPeer(route, wrongTelemetry));
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, denied.reason().getReason());

        var peer = VerifyWorkerPrivatePeerRequest.newBuilder().setRoute(wire).setAbsoluteDeadline(deadline)
                .setExpected(ready.getFence().getIdentity()).setOriginalLeafSha256(leaf)
                .setPurpose(WorkerPrivatePeerPurpose.WORKER_PRIVATE_PEER_PURPOSE_EXISTING_NATIVE_STAGE).build();
        var observed = assertInstanceOf(WorkerPrivatePeerVerification.Verified.class,
                coordinator.verifyWorkerPrivatePeer(route, fence, peer)).claim();
        assertEquals(leaf, observed.getOriginalLeafSha256());
        assertEquals(ready, observed.getLease());
        assertEquals(fence, observed.getCoordinator());
        assertEquals(peer.getPurpose(), observed.getPurpose());
        assertEquals(grant.getRootEnrollmentRevision(), observed.getRootEnrollmentRevision());
        var wrongPeer = peer.toBuilder().setOriginalLeafSha256(wrongLeaf).build();
        var rejected = assertInstanceOf(WorkerPrivatePeerVerification.Unavailable.class,
                coordinator.verifyWorkerPrivatePeer(route, fence, wrongPeer));
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, rejected.reason().getReason());

        // Reuse both exact requests across the Root revocation, including their live deadline.
        revoke.run();
        var unbound = assertInstanceOf(WorkerTelemetryVerification.Unavailable.class,
                coordinator.verifyWorkerTelemetryPeer(route, telemetry));
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, unbound.reason().getReason());
        var retired = assertInstanceOf(WorkerPrivatePeerVerification.Unavailable.class,
                coordinator.verifyWorkerPrivatePeer(route, fence, peer));
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, retired.reason().getReason());
    }

    static void verifyReceipt(MetaClient worker, MetaRoute route, WorkerLease ready, Duration lease) {
        var original = worker.prepareWorkerMutation(route, WorkerMutationRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(MetaCallDeadline.absoluteAfter(TIMEOUT)))
                .setRenew(RenewWorker.newBuilder().setExpected(ready.getFence()).setLeaseMillis(lease.toMillis()))
                .build());
        var committed = worker.mutateWorker(route, original);
        assertTrue(committed.hasReceipt() && committed.getReceipt().hasMember());
        assertEquals(ready.getFence(), committed.getReceipt().getMember().getLease().getFence());
        var request = ResolveWorkerOperationRequest.newBuilder().setRoute(original.getRoute())
                .setOperationId(original.getOperationId()).setIntentSha256(original.getIntentSha256())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(MetaCallDeadline.absoluteAfter(TIMEOUT))).build();
        var resolved = worker.resolveWorkerOperation(route, request);
        assertEquals(committed.getReceipt(), resolved.getReceipt());
        var changed = request.getIntentSha256().toByteArray();
        changed[0] ^= 1;
        var denied = worker.resolveWorkerOperation(route,
                request.toBuilder().setIntentSha256(ByteString.copyFrom(changed)).build());
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, denied.getUnavailable().getReason());
    }
}
