package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorBeginDrain;
import org.pangrova.protocol.meta.v1.CoordinatorCommitInvalidation;
import org.pangrova.protocol.meta.v1.CoordinatorMarkReady;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome.Rejection;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorRetire;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationRequest;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Exercise membership authority at the original TLS boundary before and after process replacement. */
final class LiveCoordinatorAuthority {
    private static final int PAGE_BYTES = 65_536;

    private LiveCoordinatorAuthority() {}

    static void verifyReady(MetaClient worker, MetaRoute registry, CoordinatorMembershipSession session) {
        var fence = session.expectedPrivatePeerFence();
        var denied = worker.coordinatorMembershipClient(registry, fence.getIdentity()).readEnrollment(deadline());
        assertTrue(denied.hasUnavailable(), denied::toString);
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, denied.getUnavailable().getReason());

        var identity = fence.getIdentity();
        denyEndpoint(worker.coordinatorMembershipClient(registry, identity), fence,
                new ExecutionProcess(identity.getCoordinatorId(), identity.getIncarnation()));

        var renewed = session.renew(deadline());
        assertEquals(fence, renewed.getFence());
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY, renewed.getLifecycle());
        assertTrue(session.readyLeaseLive());

        var interval = session.readCatalogInvalidation(PAGE_BYTES, deadline());
        assertTrue(interval.records().isEmpty());
        assertTrue(interval.affectedCatalogs().isEmpty());
        var installed = session.commitInvalidation(interval, deadline());
        assertEquals(fence, installed.getFence());
        assertEquals(renewed.getMemberVersion() + 1, installed.getMemberVersion());
        assertTrue(Long.compareUnsigned(installed.getAppliedRevision(), renewed.getAppliedRevision()) > 0);
        assertEquals(renewed.getExpiresAt(), installed.getExpiresAt());
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY, installed.getLifecycle());
        assertTrue(session.readyLeaseLive());
    }

    static void verifyForeignInstallation(MetaClient peer, MetaRoute registry, CoordinatorProcessFence peerFence,
            CoordinatorMembershipSession owner) {
        var client = peer.coordinatorMembershipClient(registry, peerFence.getIdentity());
        var target = owner.expectedPrivatePeerFence().getIdentity();
        var process = new ExecutionProcess(target.getCoordinatorId(), target.getIncarnation());
        var endpoint = client.readEndpoint(peerFence, process, deadline(), workflow()).owner();
        assertEquals(process.ownerId(), endpoint.coordinatorId());
        assertEquals(process.incarnation(), endpoint.incarnation());
        assertEquals(process.ownerId() + ".coordinator.example", endpoint.host());
        assertEquals(8080, endpoint.port());
        denyEndpoint(client, peerFence, new ExecutionProcess(process.ownerId(), "wrong-incarnation"));
        denyEndpoint(client, peerFence.toBuilder().setToken(peerFence.getToken() + 1).build(), process);
        reject(client, action().setRetire(CoordinatorRetire.newBuilder()
                .setExpected(peerFence)), Rejection.INVALID_TRANSITION);
        // The other Ready Coordinator has a legitimate enrollment and fence, but did not observe these cuts.
        var baseline = owner.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, PAGE_BYTES, 128, 262_144), deadline());
        LiveManagedIcebergCatalog.requireBaseline(baseline);
        var proof = baseline.complete();
        reject(client, action().setMarkReady(CoordinatorMarkReady.newBuilder()
                .setExpected(peerFence).setBaseline(proof.getBaseline())
                .setCompletedSeal(proof.getCompletedSeal())), Rejection.BASELINE_SUPERSEDED);
        var ready = owner.markReady(baseline, deadline());
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY, ready.getLifecycle());
        var interval = owner.pollCatalogInvalidation(PAGE_BYTES, deadline());
        assertTrue(interval.records().isEmpty());
        var page = interval.page();
        reject(client, action().setCommitInvalidation(CoordinatorCommitInvalidation.newBuilder()
                .setExpected(peerFence).setProgress(page.getProgress())
                .setCompletedSeal(page.getCompletedSeal())), Rejection.BASELINE_SUPERSEDED);
        assertTrue(owner.readyLeaseLive());
    }

    static void verifyDraining(CoordinatorMembershipClient original, CoordinatorProcessFence previous) {
        var identity = previous.getIdentity();
        denyEndpoint(original, previous, new ExecutionProcess(identity.getCoordinatorId(), identity.getIncarnation()));
        reject(original, action().setBeginDrain(CoordinatorBeginDrain.newBuilder()
                .setExpected(previous)), Rejection.INVALID_TRANSITION);
    }

    private static void denyEndpoint(CoordinatorMembershipClient client, CoordinatorProcessFence requester,
            ExecutionProcess process) {
        var failure = assertThrows(StatusRuntimeException.class,
                () -> client.readEndpoint(requester, process, deadline(), workflow()));
        assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
    }

    private static MetaCallDeadline workflow() {
        return MetaCallDeadline.start(deadline(), Duration.ofSeconds(10));
    }

    private static CoordinatorMembershipMutationRequest.Builder action() {
        return CoordinatorMembershipMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()));
    }

    private static void reject(CoordinatorMembershipClient client, CoordinatorMembershipMutationRequest.Builder action,
            Rejection expected) {
        var end = deadline();
        var selected = client.readEnrollment(end);
        assertTrue(selected.hasEnrollment(), selected::toString);
        var result = client.mutate(client.prepare(action.build(), selected.getEnrollment(), end));
        assertTrue(result.hasRejected(), result::toString);
        assertEquals(expected, result.getRejected().getReason());
    }

    static void verifyDisplaced(MetaClient original, MetaRoute registry, CoordinatorProcessFence previous) {
        // Observe the exact server reasons before the SDK maps catalog read failures to UNAVAILABLE.
        var stub = CoordinatorMembershipServiceGrpc.newBlockingStub(original.channel())
                .withDeadlineAfter(10, TimeUnit.SECONDS);
        var route = MetaWireCodec.encodeRoute(registry);
        var expiry = MetaWireCodec.encodeInstant(deadline());
        var baseline = stub.readCoordinatorCatalogBaseline(ReadCoordinatorCatalogBaselineRequest.newBuilder()
                .setRegistryRoute(route).setExpected(previous).setAbsoluteDeadline(expiry)
                .setMaxPageRecords(128).setMaxResponseBytes(PAGE_BYTES)
                .setFresh(StartWorkerList.getDefaultInstance()).build());
        assertTrue(baseline.hasUnavailable(), baseline::toString);
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, baseline.getUnavailable().getReason());
        var interval = stub.readCoordinatorCatalogInvalidation(ReadCoordinatorCatalogInvalidationRequest.newBuilder()
                .setRegistryRoute(route).setExpected(previous).setAbsoluteDeadline(expiry)
                .setMaxResponseBytes(PAGE_BYTES).build());
        assertTrue(interval.hasUnavailable(), interval::toString);
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, interval.getUnavailable().getReason());
        var policy = stub.readCoordinatorCatalogConfigPolicy(ReadCoordinatorCatalogConfigPolicyRequest.newBuilder()
                .setRegistryRoute(route).setExpected(previous).setAbsoluteDeadline(expiry).build());
        assertTrue(policy.hasUnavailable(), policy::toString);
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, policy.getUnavailable().getReason());
    }

    private static Instant deadline() {
        return MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
    }
}
