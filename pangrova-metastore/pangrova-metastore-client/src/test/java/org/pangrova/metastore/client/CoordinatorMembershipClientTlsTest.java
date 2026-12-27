package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationResponse;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineResponse;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationProgress;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationPage;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselinePage;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMissing;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationResponse;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CoordinatorRegister;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorEnrollmentResponse;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipRequest;
import org.pangrova.protocol.meta.v1.ResolveCoordinatorMembershipResponse;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual same-channel mutual TLS, seeded root reply fixture only; no claim of Rust durable actor qualification. */
final class CoordinatorMembershipClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/coordinator-registry/v1").toByteArray(), 1, 1, 1);
    private static final MetaRoute EXECUTION_ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/execution-owner/v1").toByteArray(), 1, 1, 1);
    private static final CoordinatorProcessIdentity ID = CoordinatorProcessIdentity.newBuilder()
            .setCoordinatorId("coordinator").setIncarnation("one").build();
    private static final CoordinatorRegistration REGISTRATION = CoordinatorRegistration.newBuilder()
            .setIdentity(ID).setHost("host").setHttpPort(8080).build();
    private static final Context.Key<ByteString> TLS_LEAF = Context.key("actual-test-peer-leaf");
    private static final Duration LEASE = Duration.ofSeconds(60);

    @Test
    void sourceActorRequiresSameChannelFreshRootAndExecutionForNewVersusExisting() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            var registered = session.register(Optional.empty(), deadline());
            var execution = fixture.client.executionOwner(EXECUTION_ROUTE, registered.getFence(), 32);
            var expected = fixture.execution.anchor;
            assertThrows(IllegalStateException.class,
                    () -> session.requireNewQueryOwner(execution, expected, workflow()));
            assertThrows(IllegalStateException.class,
                    () -> session.requireExistingExecutionOwner(execution, expected, workflow()));
            assertEquals(0, fixture.execution.reads);
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            var selected = session.requireNewQueryOwner(execution, expected, workflow());
            assertEquals(expected, selected.owner().anchor());
            assertEquals(java.util.HexFormat.of().formatHex(fixture.leaf.toByteArray()),
                    selected.owner().coordinatorCertificate());
            assertEquals(11, selected.owner().enrollmentRevision());
            try (var other = new MetaClient(fixture.config)) {
                var foreign = other.executionOwner(EXECUTION_ROUTE, registered.getFence(), 32);
                int before = fixture.execution.reads;
                assertThrows(IllegalArgumentException.class,
                        () -> session.requireNewQueryOwner(foreign, expected, workflow()));
                assertEquals(before, fixture.execution.reads);
            }

            fixture.service.badEnrollment = 1;
            int before = fixture.execution.reads;
            assertThrows(StatusRuntimeException.class,
                    () -> session.requireNewQueryOwner(execution, expected, workflow()));
            assertEquals(before, fixture.execution.reads);
            fixture.service.badEnrollment = 0;
            for (int mode : new int[]{1, 2, 3, 4}) {
                fixture.execution.mode = mode;
                assertThrows(IllegalStateException.class,
                        () -> session.requireNewQueryOwner(execution, expected, workflow()));
            }
            fixture.execution.mode = 0;
            assertEquals(expected, session.requireExistingExecutionOwner(execution, expected, workflow()).owner().anchor());
            session.invalidateCatalogReadiness();
            assertThrows(IllegalStateException.class, selected::owner);
            assertThrows(IllegalStateException.class,
                    () -> session.requireNewQueryOwner(execution, expected, workflow()));
            assertEquals(expected, session.requireExistingExecutionOwner(execution, expected, workflow()).owner().anchor());
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            session.beginDrain(deadline());
            assertThrows(IllegalStateException.class,
                    () -> session.requireNewQueryOwner(execution, expected, workflow()));
            var draining = session.requireExistingExecutionOwner(execution, expected, workflow());
            assertEquals(expected, draining.owner().anchor());
            session.retire(deadline());
            assertThrows(IllegalStateException.class, draining::owner);
            assertThrows(IllegalStateException.class,
                    () -> session.requireExistingExecutionOwner(execution, expected, workflow()));
        }
    }

    private static MetaCallDeadline workflow() {
        return MetaCallDeadline.start(deadline(), Duration.ofSeconds(10));
    }

    @Test
    void actualTlsSameProcessLostMutationResolvesExactOnceAndOnlyThenDrainsRetires() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            assertThrows(IllegalStateException.class, session::expectedPrivatePeerFence);
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), deadline())).getStatus().getCode());
            assertTrue(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            assertThrows(IllegalStateException.class, () -> session.renew(deadline()));
            fixture.service.status = 1;
            assertTrue(session.maintainLease().isEmpty());
            fixture.service.status = 2;
            assertTrue(session.resolvePending(deadline()).isEmpty());
            assertFalse(session.registeredLeaseLive());
            fixture.service.status = 0;
            var original = session.resolvePending(deadline()).orElseThrow();
            assertEquals(original.getFence(), session.expectedPrivatePeerFence());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED, original.getLifecycle());
            assertTrue(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
            assertEquals(original, fixture.service.originalReceipt);
            var renewed = session.renew(deadline());
            assertEquals(original.getFence(), renewed.getFence());
            assertEquals(2, renewed.getMemberVersion());
            var draining = session.beginDrain(deadline());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING, draining.getLifecycle());
            var retired = session.retire(deadline());
            assertThrows(IllegalStateException.class, session::expectedPrivatePeerFence);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, retired.getLifecycle());
            assertFalse(session.registeredLeaseLive());
            assertThrows(IllegalStateException.class, () -> session.renew(deadline()));
            assertEquals(4, fixture.service.mutations);
            assertEquals(3, fixture.service.statusCalls);
        }
    }

    @Test
    void enrollmentSpendingTheHardBudgetCannotStartOrSuspendAMutation() throws Exception {
        try (var fixture = new Fixture()) {
            var elapsed = new AtomicLong();
            var session = new CoordinatorMembershipSession(
                    fixture.client.coordinatorMembershipClient(ROUTE, ID), REGISTRATION, LEASE, elapsed::get);
            var cap = CoordinatorMembershipSession.hardOperationBudget();
            fixture.service.beforeEnrollmentReply = () -> elapsed.set(cap.toNanos());
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), Instant.now().plus(cap.multipliedBy(2))))
                    .getStatus().getCode());
            assertEquals(0, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
            assertFalse(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            fixture.service.beforeEnrollmentReply = () -> {};
            session.register(Optional.empty(), deadline());
            assertTrue(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
        }
    }

    @Test
    void expiryBetweenEnrollmentValidationAndDispatchLeavesNoPendingMutation() throws Exception {
        try (var fixture = new Fixture()) {
            var cap = CoordinatorMembershipSession.hardOperationBudget();
            var samplesLeft = new AtomicLong(Long.MAX_VALUE);
            var session = new CoordinatorMembershipSession(
                    fixture.client.coordinatorMembershipClient(ROUTE, ID), REGISTRATION, LEASE,
                    () -> samplesLeft.getAndDecrement() > 0 ? 0L : cap.toNanos());
            // Let both enrollment response checks, the session preflight and the
            // lease start sample finish. Expire inside the local mutation checks.
            fixture.service.beforeEnrollmentReply = () -> samplesLeft.set(4);
            assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), Instant.now().plus(cap.multipliedBy(2))))
                    .getStatus().getCode());
            assertEquals(0, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
            assertFalse(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            fixture.service.beforeEnrollmentReply = () -> {};
            session.register(Optional.empty(), deadline());
            assertTrue(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
        }
    }

    @Test
    void cancelledContextAtDispatchLeavesNoPendingMutation() throws Exception {
        assertCancellationBeforeDispatch(false);
    }

    @Test
    void interruptedThreadAtDispatchLeavesNoPendingMutation() throws Exception {
        assertCancellationBeforeDispatch(true);
    }

    private void assertCancellationBeforeDispatch(boolean interrupt) throws Exception {
        try (var fixture = new Fixture(); var context = Context.current().withCancellation()) {
            var samplesLeft = new AtomicLong(Long.MAX_VALUE);
            var session = new CoordinatorMembershipSession(
                    fixture.client.coordinatorMembershipClient(ROUTE, ID), REGISTRATION, LEASE, () -> {
                        if (samplesLeft.decrementAndGet() == 0) {
                            if (interrupt) Thread.currentThread().interrupt();
                            else context.cancel(null);
                        }
                        return 0L;
                    });
            // After enrollment validation, session preflight, the lease sample and both
            // workflow.limit checks, interrupt the last remainingNanos call before dispatch.
            fixture.service.beforeEnrollmentReply = () -> samplesLeft.set(7);
            try {
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> context.call(() -> session.register(Optional.empty(), deadline())));
                assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
                assertEquals(interrupt, Thread.currentThread().isInterrupted());
            } finally {
                if (interrupt) Thread.interrupted();
            }
            assertEquals(0, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
            assertFalse(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            fixture.service.beforeEnrollmentReply = () -> {};
            session.register(Optional.empty(), deadline());
            assertTrue(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
        }
    }

    @Test
    void cancellationAfterDispatchRetainsOnlyTheOriginalForResolution() throws Exception {
        try (var fixture = new Fixture(); var context = Context.current().withCancellation()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            fixture.service.cancelAfterRecord = context;
            var failure = assertThrows(StatusRuntimeException.class,
                    () -> context.call(() -> session.register(Optional.empty(), deadline())));
            assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
            assertTrue(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
            assertEquals(0, fixture.service.statusCalls);
            assertEquals(fixture.service.originalReceipt, session.resolvePending(deadline()).orElseThrow());
            assertFalse(session.hasUnresolvedOperation());
            assertTrue(session.registeredLeaseLive());
            assertEquals(1, fixture.service.mutations);
            assertEquals(1, fixture.service.statusCalls);
        }
    }

    @Test
    void delayedRegisterReceiptConfirmsHistoryWithoutRestoringAnElapsedLease() throws Exception {
        try (var fixture = new Fixture()) {
            var elapsed = new AtomicLong();
            var session = new CoordinatorMembershipSession(
                    fixture.client.coordinatorMembershipClient(ROUTE, ID), REGISTRATION, LEASE, elapsed::get);
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), deadline())).getStatus().getCode());
            elapsed.set(LEASE.toNanos());
            var original = session.resolvePending(deadline()).orElseThrow();
            assertEquals(fixture.service.originalReceipt, original);
            assertFalse(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            assertFalse(session.readyLeaseLive());
            assertThrows(IllegalStateException.class, () -> session.renew(deadline()));
            assertEquals(1, fixture.service.mutations);
            assertEquals(1, fixture.service.statusCalls);
        }
    }

    @Test
    void recoveredRenewalKeepsOnlyTheLeaseRemainingSinceTheOriginalSubmission() throws Exception {
        try (var fixture = new Fixture()) {
            var elapsed = new AtomicLong();
            var session = new CoordinatorMembershipSession(
                    fixture.client.coordinatorMembershipClient(ROUTE, ID), REGISTRATION, LEASE, elapsed::get);
            session.register(Optional.empty(), deadline());
            long renewalStart = elapsed.addAndGet(TimeUnit.SECONDS.toNanos(10));
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(deadline())).getStatus().getCode());
            assertFalse(session.registeredLeaseLive());
            // The original transport cap is spent, but the committed renewal is still live.
            elapsed.addAndGet(CoordinatorMembershipSession.hardOperationBudget().plusSeconds(1).toNanos());
            var renewal = session.maintainLease().orElseThrow();
            assertEquals(fixture.service.current, renewal);
            elapsed.set(LEASE.toNanos());
            assertTrue(session.registeredLeaseLive());
            elapsed.set(renewalStart + LEASE.toNanos());
            assertFalse(session.registeredLeaseLive());
            assertEquals(2, fixture.service.mutations);
            assertEquals(1, fixture.service.statusCalls);
        }
    }

    @Test
    void actualTlsRenewalCannotClaimDrainWithoutItsOriginalMutation() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            fixture.service.falseDrainOnRenew = true;
            assertThrows(IllegalStateException.class, () -> session.renew(deadline()));
            assertTrue(session.hasUnresolvedOperation());
            assertFalse(session.readyLeaseLive());
            assertFalse(session.registeredLeaseLive());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                    session.maintainLease().orElseThrow().getLifecycle());
            assertTrue(session.readyLeaseLive());
            assertEquals(3, fixture.service.mutations);
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING,
                    session.beginDrain(deadline()).getLifecycle());
        }
    }

    @Test
    void actualTlsMutationUnavailableRequiresResolveForEveryUnknownOutcome() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            fixture.service.mutationUnavailable = WorkerUnavailable.Reason.DEADLINE_EXCEEDED;
            assertThrows(IllegalStateException.class, () -> session.register(Optional.empty(), deadline()));
            assertTrue(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                    session.resolvePending(deadline()).orElseThrow().getLifecycle());
            fixture.service.mutationUnavailable = WorkerUnavailable.Reason.CAPACITY;
            assertThrows(IllegalStateException.class, () -> session.renew(deadline()));
            assertTrue(session.hasUnresolvedOperation());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                    session.maintainLease().orElseThrow().getLifecycle());
            fixture.service.mutationUnavailable = WorkerUnavailable.Reason.DEADLINE_EXCEEDED;
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING,
                    session.beginDrainForShutdown(deadline()).getLifecycle());
            assertFalse(session.hasUnresolvedOperation());
        }
    }

    @Test
    void actualTlsMutationUnknownUnavailableReasonIsRejectedAndRemainsResolvable() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            fixture.service.mutationUnavailableValue = 99;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.register(Optional.empty(), deadline())).getStatus().getCode());
            assertTrue(session.hasUnresolvedOperation());
            assertFalse(session.registeredLeaseLive());
            assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED,
                    session.resolvePending(deadline()).orElseThrow().getLifecycle());
        }
    }

    @Test
    void actualTlsForeignEnrollmentFutureObservationAndForeignReceiptRefusePublication() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.coordinatorMembershipClient(ROUTE, ID);
            fixture.service.badEnrollment = 1;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readEnrollment(deadline())).getStatus().getCode());
            fixture.service.badEnrollment = 2;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readEnrollment(deadline())).getStatus().getCode());
            fixture.service.badEnrollment = 0;
            Instant originalDeadline = deadline();
            var enrollment = client.readEnrollment(originalDeadline).getEnrollment();
            var action = CoordinatorMembershipMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("op"))
                    .setRegister(CoordinatorRegister.newBuilder().setRegistration(REGISTRATION).setLeaseMillis(60_000)).build();
            var frozen = client.prepare(action, enrollment, originalDeadline);
            assertEquals(fixture.leaf, frozen.getOriginalCertificateSha256());
            assertThrows(IllegalArgumentException.class, () -> client.mutate(frozen.toBuilder()
                    .setOriginalEnrollmentRevision(12).build()));
            assertEquals(0, fixture.service.mutations);
            fixture.service.badReceipt = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(frozen)).getStatus().getCode());
            assertEquals(1, fixture.service.mutations);
            fixture.service.badReceipt = false;
            assertEquals(frozen.getOperationId(), client.resolve(frozen, deadline()).getReceipt().getOperationId());
            assertEquals(1, fixture.service.mutations);
        }
    }

    @Test
    void actualTlsCompleteReadyResyncAndIncrementalExactKnownReceipt() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            assertFalse(session.readyLeaseLive());
            var first = session.readCatalogBaseline(limits, deadline());
            assertTrue(first.records().isEmpty());
            fixture.service.superseded = true;
            var visible = new AtomicReference<>("previous");
            var refused = CoordinatorMembershipSession.CatalogPublication.replace(visible, "previous", "refused");
            assertThrows(IllegalStateException.class, () -> session.markReady(first, deadline(), refused));
            assertEquals("previous", visible.get());
            assertFalse(session.hasUnresolvedOperation());
            assertFalse(session.readyLeaseLive());
            var second = session.readCatalogBaseline(limits, deadline());
            assertThrows(IllegalStateException.class, () -> session.markReady(first, deadline()));
            session.markReady(second, deadline(),
                    CoordinatorMembershipSession.CatalogPublication.replace(visible, "previous", "second"));
            assertTrue(session.readyLeaseLive());
            assertEquals("second", visible.get());
            var interval = session.readCatalogInvalidation(65536, deadline());
            assertTrue(interval.records().isEmpty());
            assertTrue(interval.affectedCatalogs().isEmpty());
            assertFalse(session.readyLeaseLive());
            session.commitInvalidation(interval, deadline());
            assertTrue(session.readyLeaseLive());
            var currentReadyResync = session.readCatalogBaseline(limits, deadline());
            session.markReady(currentReadyResync, deadline());
            assertTrue(session.readyLeaseLive());
            fixture.service.badInterval = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogInvalidation(65536, deadline())).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            assertEquals(5, fixture.service.mutations);
        }
    }

    @Test
    void periodicEmptyObservationPreservesReadyUntilTheJournalCannotBeVerified() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            var observed = session.pollCatalogInvalidation(65536, deadline());
            assertTrue(observed.records().isEmpty());
            assertTrue(session.readyLeaseLive());
            assertEquals(2, fixture.service.mutations);
            fixture.service.badInterval = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.pollCatalogInvalidation(65536, deadline())).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            assertTrue(session.registeredLeaseLive());
            assertThrows(IllegalStateException.class, () -> session.commitInvalidation(observed, deadline()));
            session.renew(deadline());
            assertFalse(session.readyLeaseLive());
            fixture.service.badInterval = false;
            assertThrows(IllegalStateException.class, () -> session.pollCatalogInvalidation(65536, deadline()));
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            assertTrue(session.readyLeaseLive());
        }
    }

    @Test
    void verifiedChangeClosesAdmissionBeforeWaitingForTheMutationMonitor() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.service.nonemptyInterval = true;
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            fixture.service.intervalSelected = new java.util.concurrent.CountDownLatch(1);
            fixture.service.releaseInterval = new java.util.concurrent.CountDownLatch(1);
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var poll = executor.submit(() -> session.pollCatalogInvalidation(65536, deadline()));
                assertTrue(fixture.service.intervalSelected.await(5, TimeUnit.SECONDS));
                // Retain the actual renewal monitor from response delivery through
                // renewal. The local admission check must not wait for that lock.
                synchronized (session) {
                    assertTrue(session.readyLeaseLive());
                    fixture.service.releaseInterval.countDown();
                    var start = System.nanoTime();
                    while (session.readyLeaseLive() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3)) {
                        java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                    }
                    assertFalse(session.readyLeaseLive());
                    assertTrue(session.registeredLeaseLive());
                    session.renew(deadline());
                    assertFalse(session.readyLeaseLive());
                }
                var changed = poll.get(5, TimeUnit.SECONDS);
                assertEquals(1, changed.records().size());
                session.commitInvalidation(changed, deadline());
                assertTrue(session.readyLeaseLive());
            } finally {
                fixture.service.releaseInterval.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void changedJournalFencesThroughInstallationAndUnknownCommitResolvesOnlyTheOriginal() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.service.nonemptyInterval = true;
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            var changed = session.pollCatalogInvalidation(65536, deadline());
            assertEquals(1, changed.records().size());
            assertEquals(CatalogCellVerifierTest.golden(), changed.affectedCatalogs().get(0));
            assertFalse(session.readyLeaseLive());
            session.renew(deadline());
            assertFalse(session.readyLeaseLive());
            var visible = new AtomicReference<>("original");
            var publication = CoordinatorMembershipSession.CatalogPublication.replace(visible, "original", "new");
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.commitInvalidation(changed, deadline(), publication)).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            assertTrue(session.hasUnresolvedOperation());
            assertEquals("original", visible.get());
            fixture.service.status = 2;
            assertTrue(session.maintainLease().isEmpty());
            assertEquals("original", visible.get());
            assertFalse(session.readyLeaseLive());
            fixture.service.status = 0;
            assertTrue(session.maintainLease().isPresent());
            assertTrue(session.readyLeaseLive());
            assertEquals("new", visible.get());
            assertEquals(2, fixture.service.statusCalls);
            assertEquals(4, fixture.service.mutations);
        }
    }

    @Test
    void actualTlsOldPendingInstallCannotReopenNewLocalReadEpoch() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            var baseline = session.readCatalogBaseline(limits, deadline());
            var visible = new AtomicReference<>("previous");
            var stale = CoordinatorMembershipSession.CatalogPublication.replace(visible, "previous", "stale");
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.markReady(baseline, deadline(), stale)).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            assertEquals("previous", visible.get());
            session.invalidateCatalogReadiness();
            assertTrue(session.resolvePending(deadline()).isPresent());
            assertFalse(session.readyLeaseLive());
            assertEquals("previous", visible.get());
            var fresh = session.readCatalogBaseline(limits, deadline());
            session.markReady(fresh, deadline());
            assertTrue(session.readyLeaseLive());
            assertEquals(3, fixture.service.mutations);
        }
    }

    @Test
    void actualTlsKnownMarkReadyWithSupersededProjectionCannotReopenOnRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            var baseline = session.readCatalogBaseline(limits, deadline());
            var visible = new AtomicReference<>("previous");
            var stale = CoordinatorMembershipSession.CatalogPublication.replace(visible, "previous", "stale");
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.markReady(baseline, deadline(), stale)).getStatus().getCode());
            visible.set("superseding");
            assertTrue(session.maintainLease().isPresent());
            assertFalse(session.hasUnresolvedOperation());
            assertTrue(session.registeredLeaseLive());
            assertFalse(session.readyLeaseLive());
            assertEquals("superseding", visible.get());
            session.renew(deadline());
            assertFalse(session.readyLeaseLive());
            assertThrows(IllegalStateException.class, () -> session.pollCatalogInvalidation(65536, deadline()));
            var fresh = session.readCatalogBaseline(limits, deadline());
            session.markReady(fresh, deadline(),
                    CoordinatorMembershipSession.CatalogPublication.replace(visible, "superseding", "fresh"));
            assertTrue(session.readyLeaseLive());
            assertEquals("fresh", visible.get());
            assertEquals(4, fixture.service.mutations);
        }
    }

    @Test
    void actualTlsNonemptyRustCurrentAndEventRequireExactSameCutAndFinalName() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            fixture.service.nonemptyInterval = true;
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            fixture.service.badAffected = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogInvalidation(65536, deadline())).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            fixture.service.badAffected = false;
            var update = session.readCatalogInvalidation(65536, deadline());
            assertEquals(1, update.records().size());
            assertEquals(1, update.affectedCatalogs().size());
            assertEquals(CatalogCellVerifierTest.golden(), update.affectedCatalogs().get(0));
            session.commitInvalidation(update, deadline());
            assertTrue(session.readyLeaseLive());
        }
    }

    // Independent Rust source owner's actual MATCHED_EVENT golden (sequence1/log19).
    private static org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord actualRustCatalogEvent() {
        String hex = "001d0000000000000000012000000000000000130000006000000000000000010000000000000001"
                + "000000000000000100000000000000130200086c616b652de59cb0000b636174616c6f672d696e63"
                + "00000000000000071c8b9c3b5a068d957725f1419e1e4eef073d729c29ffa50c7790591f7c44c479"
                + "213e3f5d70f1a7ab093c3034f053c27937464f0f5e97d2284063557e05c0b8ed";
        var current = CatalogCellVerifierTest.golden();
        return org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord.newBuilder()
                .setPosition(org.pangrova.protocol.meta.v1.WorkerWatchPosition.newBuilder()
                        .setSequence(1).setProducingLog(log(19)))
                .setCatalogName(current.getCatalogName()).setCatalogIncarnation(current.getCatalogIncarnation())
                .setDescriptorRevision(current.getDescriptorRevision()).setDescriptorSha256(current.getDescriptorSha256())
                .setCanonicalEvent(ByteString.copyFrom(java.util.HexFormat.of().parseHex(hex))).build();
    }

    @Test
    void localReadinessAndInvalidationNeverWaitForBlockedActualTlsRenew() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            assertTrue(session.readyLeaseLive());
            var fence = session.expectedPrivatePeerFence();
            fixture.service.blockRenew = new java.util.concurrent.CountDownLatch(1);
            fixture.service.renewEntered = new java.util.concurrent.CountDownLatch(1);
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var renewal = executor.submit(() -> session.renew(deadline()));
                assertTrue(fixture.service.renewEntered.await(5, TimeUnit.SECONDS));
                org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofMillis(300), () -> {
                    assertEquals(fence, session.expectedPrivatePeerFence());
                    assertFalse(session.readyLeaseLive());
                    assertFalse(session.registeredLeaseLive());
                    session.invalidateCatalogReadiness();
                });
                fixture.service.blockRenew.countDown();
                assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                        renewal.get(5, TimeUnit.SECONDS).getLifecycle());
                assertTrue(session.registeredLeaseLive());
                assertFalse(session.readyLeaseLive());
                session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
                assertTrue(session.readyLeaseLive());
            } finally {
                fixture.service.blockRenew.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void lostRenewalKeepsOnlyThePeerIdentityAcrossCatalogInvalidation() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            var fence = session.register(Optional.empty(), deadline()).getFence();
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
            fixture.service.lostAck = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.renew(deadline())).getStatus().getCode());
            assertTrue(session.hasUnresolvedOperation());
            assertEquals(fence, session.expectedPrivatePeerFence());
            assertFalse(session.readyLeaseLive());
            assertFalse(session.registeredLeaseLive());
            session.invalidateCatalogReadiness();
            assertEquals(fixture.service.current, session.maintainLease().orElseThrow());
            assertFalse(session.hasUnresolvedOperation());
            assertEquals(fence, session.expectedPrivatePeerFence());
            assertTrue(session.registeredLeaseLive());
            assertFalse(session.readyLeaseLive());
            assertEquals(3, fixture.service.mutations);
            assertEquals(1, fixture.service.statusCalls);
            session.beginDrain(deadline());
            assertEquals(fence, session.expectedPrivatePeerFence());
            session.retire(deadline());
            assertThrows(IllegalStateException.class, session::expectedPrivatePeerFence);
        }
    }

    @Test
    void actualTlsCatalogCommitUsesOneBoundedHardBudgetAndNonblockingAdmission() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            Instant workflowEnd = Instant.now().plusSeconds(40);
            var baseline = session.readCatalogBaseline(limits, workflowEnd);
            var markReadyRelease = new java.util.concurrent.CountDownLatch(1);
            fixture.service.blockMarkReady = markReadyRelease;
            fixture.service.markReadyEntered = new java.util.concurrent.CountDownLatch(1);
            var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                Instant begin = Instant.now();
                var mutation = executor.submit(() -> session.markReady(baseline, workflowEnd));
                assertTrue(fixture.service.markReadyEntered.await(5, TimeUnit.SECONDS));
                Instant frozen = MetaWireCodec.decodeInstant(
                        fixture.service.markReadyDeadline);
                assertTrue(!frozen.isAfter(begin.plusSeconds(11)));
                assertTrue(frozen.isBefore(workflowEnd));
                assertEquals(fixture.service.enrollmentDeadline, fixture.service.markReadyDeadline);
                var maintenanceEntered = new java.util.concurrent.CountDownLatch(1);
                var maintenance = executor.submit(() -> {
                    maintenanceEntered.countDown();
                    return session.maintainLease();
                });
                assertTrue(maintenanceEntered.await(5, TimeUnit.SECONDS));
                assertFalse(maintenance.isDone());
                org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofMillis(300), () -> {
                    assertFalse(session.readyLeaseLive());
                    session.invalidateCatalogReadiness();
                });
                Instant resumed = Instant.now();
                markReadyRelease.countDown();
                assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                        mutation.get(5, TimeUnit.SECONDS).getLifecycle());
                assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY,
                        maintenance.get(5, TimeUnit.SECONDS).orElseThrow().getLifecycle());
                Instant renewed = MetaWireCodec.decodeInstant(fixture.service.renewDeadline);
                assertTrue(!renewed.isBefore(resumed.plusSeconds(9)));
                assertTrue(session.registeredLeaseLive());
                assertFalse(session.readyLeaseLive());
                fixture.service.blockMarkReady = null;
                session.markReady(session.readCatalogBaseline(limits, deadline()), deadline());
                assertTrue(session.readyLeaseLive());
            } finally {
                markReadyRelease.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void policyReadChecksActualConcurrentRenewalAndRejectsACompletedDrain() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            var baseline = session.readCatalogBaseline(limits, deadline());
            var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
            fixture.service.blockPolicy = new java.util.concurrent.CountDownLatch(1);
            fixture.service.policyEntered = new java.util.concurrent.CountDownLatch(1);
            fixture.service.blockRenew = new java.util.concurrent.CountDownLatch(1);
            fixture.service.renewEntered = new java.util.concurrent.CountDownLatch(1);
            try {
                var policy = executor.submit(() -> session.readCatalogConfigPolicy(baseline));
                assertTrue(fixture.service.policyEntered.await(5, TimeUnit.SECONDS));
                var renewal = executor.submit(() -> session.renew(deadline()));
                assertTrue(fixture.service.renewEntered.await(5, TimeUnit.SECONDS));
                fixture.service.blockPolicy.countDown();
                assertThrows(java.util.concurrent.TimeoutException.class,
                        () -> policy.get(100, TimeUnit.MILLISECONDS));
                fixture.service.blockRenew.countDown();
                renewal.get(5, TimeUnit.SECONDS);
                policy.get(5, TimeUnit.SECONDS).requireLive();

                fixture.service.blockPolicy = new java.util.concurrent.CountDownLatch(1);
                fixture.service.policyEntered = new java.util.concurrent.CountDownLatch(1);
                var stale = executor.submit(() -> session.readCatalogConfigPolicy(baseline));
                assertTrue(fixture.service.policyEntered.await(5, TimeUnit.SECONDS));
                session.beginDrain(deadline());
                fixture.service.blockPolicy.countDown();
                var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> stale.get(5, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof IllegalStateException);
            } finally {
                fixture.service.blockPolicy.countDown();
                fixture.service.blockRenew.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void actualTlsCatalogConfigPolicyUsesSameLiveWorkflowAndActivation() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var limits = new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 65536);
            var baseline = session.readCatalogBaseline(limits, deadline());
            var same = baseline.workflowDeadline();
            var policy = session.readCatalogConfigPolicy(baseline);
            var observation = policy.observation();
            assertEquals(org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy.Provider.S3,
                    observation.getProvider());
            assertEquals("private/catalog-config", observation.getKeyPrefix());
            assertEquals(baseline.cut().getRoute(), observation.getCut().getRoute());
            org.junit.jupiter.api.Assertions.assertSame(same, baseline.workflowDeadline());
            session.confirmCatalogConfigPolicy(baseline, policy);
            fixture.service.policyMode = 4;
            assertThrows(IllegalArgumentException.class, () -> session.confirmCatalogConfigPolicy(baseline, policy));
            fixture.service.policyMode = 1;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogConfigPolicy(baseline)).getStatus().getCode());
            fixture.service.policyMode = 2;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogConfigPolicy(baseline)).getStatus().getCode());
            fixture.service.policyMode = 3;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogConfigPolicy(baseline)).getStatus().getCode());
            fixture.service.policyMode = 0;
            session.invalidateCatalogReadiness();
            int calls = fixture.service.policyCalls;
            assertThrows(IllegalStateException.class, () -> session.readCatalogConfigPolicy(baseline));
            assertEquals(calls, fixture.service.policyCalls);
            assertFalse(session.readyLeaseLive());
        }
    }

    @Test
    void catalogPagesRetainExtensionsOnlyWithinTheCompleteByteLimit() throws Exception {
        try (var fixture = new Fixture()) {
            var session = fixture.client.coordinatorMembership(ROUTE, REGISTRATION, LEASE);
            session.register(Optional.empty(), deadline());
            var extension = UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFrom(new byte[4096])).build();
            var fields = UnknownFieldSet.newBuilder().addField(500, extension).build();
            var first = CatalogCellVerifierTest.managedGolden().toBuilder().setUnknownFields(fields).build();
            var last = CatalogCellVerifierTest.golden().toBuilder().setUnknownFields(fields).build();
            fixture.service.catalogs = java.util.List.of(first, last);
            int bytes = first.getSerializedSize() + last.getSerializedSize();
            var tooSmall = new CoordinatorCatalogBaselineClient.Limits(1, 8192, 2, bytes - 1);
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> session.readCatalogBaseline(tooSmall, deadline())).getStatus().getCode());
            assertFalse(session.readyLeaseLive());
            var exact = new CoordinatorCatalogBaselineClient.Limits(1, 8192, 2, bytes);
            assertEquals(fixture.service.catalogs, session.readCatalogBaseline(exact, deadline()).records());
        }
    }

    private static Instant deadline() { return Instant.now().plusSeconds(9); }
    private static AnchorInstant at(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }

    private static final class Service extends CoordinatorMembershipServiceGrpc.CoordinatorMembershipServiceImplBase {
        final ByteString expectedLeaf;
        int mutations;
        int statusCalls;
        int status;
        int badEnrollment;
        boolean lostAck;
        boolean badReceipt;
        boolean falseDrainOnRenew;
        boolean superseded;
        volatile WorkerUnavailable.Reason mutationUnavailable;
        volatile int mutationUnavailableValue = -1;
        boolean badInterval;
        boolean nonemptyInterval;
        boolean badAffected;
        int policyMode;
        int policyCalls;
        volatile java.util.concurrent.CountDownLatch blockPolicy;
        volatile java.util.concurrent.CountDownLatch policyEntered;
        volatile java.util.concurrent.CountDownLatch intervalSelected;
        volatile java.util.concurrent.CountDownLatch releaseInterval;
        volatile java.util.concurrent.CountDownLatch blockRenew;
        volatile java.util.concurrent.CountDownLatch renewEntered;
        volatile java.util.concurrent.CountDownLatch blockMarkReady;
        volatile java.util.concurrent.CountDownLatch markReadyEntered;
        volatile AnchorInstant enrollmentDeadline;
        volatile Runnable beforeEnrollmentReply = () -> {};
        volatile Context.CancellableContext cancelAfterRecord;
        volatile AnchorInstant markReadyDeadline;
        volatile AnchorInstant renewDeadline;
        final java.util.Map<ByteString, CoordinatorMembershipMutationRequest> mutationsById = new java.util.HashMap<>();
        final java.util.Map<ByteString, CoordinatorMembershipReceipt> receiptsById = new java.util.HashMap<>();
        CoordinatorMembershipMutationRequest originalMutation;
        CoordinatorMembershipReceipt originalReceipt;
        CoordinatorMembershipReceipt current;

        Service(ByteString expectedLeaf) { this.expectedLeaf = expectedLeaf; }

        private void requireLeaf() {
            if (!expectedLeaf.equals(TLS_LEAF.get())) throw Status.PERMISSION_DENIED.asRuntimeException();
        }

        @Override public void readCoordinatorEnrollment(ReadCoordinatorEnrollmentRequest request,
                StreamObserver<ReadCoordinatorEnrollmentResponse> out) {
            requireLeaf();
            enrollmentDeadline = request.getAbsoluteDeadline();
            var enrollment = CurrentCoordinatorEnrollment.newBuilder().setRoute(request.getRoute())
                    .setIdentity(badEnrollment == 1 ? ID.toBuilder().setIncarnation("foreign").build() : ID)
                    .setCertificateSha256(expectedLeaf).setEnrollmentRevision(11).setRootApplied(log(12))
                    .setObservedAt(at(badEnrollment == 2 ? Instant.now().plusSeconds(20) : Instant.now()));
            beforeEnrollmentReply.run();
            out.onNext(ReadCoordinatorEnrollmentResponse.newBuilder().setEnrollment(enrollment).build());
            out.onCompleted();
        }

        @Override public void mutateCoordinatorMembership(CoordinatorMembershipMutationRequest request,
                StreamObserver<CoordinatorMembershipMutationResponse> out) {
            requireLeaf();
            assertEquals(expectedLeaf, request.getOriginalCertificateSha256());
            assertEquals(11, request.getOriginalEnrollmentRevision());
            assertEquals(CoordinatorMembershipIntentCodec.intentSha256(request), request.getIntentSha256());
            mutations++;
            if (request.hasMarkReady() && blockMarkReady != null) {
                markReadyDeadline = request.getAbsoluteDeadline();
                markReadyEntered.countDown();
                try {
                    if (!blockMarkReady.await(5, TimeUnit.SECONDS)) throw Status.UNAVAILABLE.asRuntimeException();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw Status.UNAVAILABLE.asRuntimeException();
                }
            }
            if (request.hasRenew()) {
                renewDeadline = request.getAbsoluteDeadline();
            }
            if (request.hasRenew() && blockRenew != null) {
                renewEntered.countDown();
                try {
                    if (!blockRenew.await(5, TimeUnit.SECONDS)) throw Status.UNAVAILABLE.asRuntimeException();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw Status.UNAVAILABLE.asRuntimeException();
                }
            }
            if (superseded) {
                superseded = false;
                out.onNext(CoordinatorMembershipMutationResponse.newBuilder().setRejected(
                        CoordinatorMembershipOutcome.newBuilder().setReason(
                                CoordinatorMembershipOutcome.Rejection.BASELINE_SUPERSEDED)).build());
                out.onCompleted();
                return;
            }
            var previous = current;
            var fence = CoordinatorProcessFence.newBuilder().setIdentity(ID).setGeneration(1).setToken(1).build();
            var life = switch (request.getActionCase()) {
                case REGISTER -> CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED;
                case RENEW -> previous.getLifecycle();
                case BEGIN_DRAIN -> CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
                case RETIRE -> CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED;
                case MARK_READY, COMMIT_INVALIDATION -> CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY;
                default -> throw new IllegalArgumentException("unexpected test action");
            };
            AnchorInstant expiry = previous == null || request.hasRenew()
                    ? at(Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MICROS)) : previous.getExpiresAt();
            current = CoordinatorMembershipReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(12 + mutations).setFence(fence).setLifecycle(life)
                    .setRegistrationSha256(CoordinatorMembershipIntentCodec.registrationSha256(REGISTRATION))
                    .setRegistrationRevision(13).setMemberVersion(previous == null ? 1 : previous.getMemberVersion() + 1)
                    .setExpiresAt(expiry).build();
            mutationsById.put(request.getOperationId(), request);
            receiptsById.put(request.getOperationId(), current);
            if (originalReceipt == null) {
                originalReceipt = current;
                originalMutation = request;
            }
            if (cancelAfterRecord != null) {
                cancelAfterRecord.cancel(null);
                return;
            }
            var unavailableReason = mutationUnavailable;
            var unavailableValue = mutationUnavailableValue;
            mutationUnavailable = null;
            mutationUnavailableValue = -1;
            if (unavailableReason != null || unavailableValue >= 0) {
                var unavailable = WorkerUnavailable.newBuilder();
                if (unavailableReason != null) unavailable.setReason(unavailableReason);
                else unavailable.setReasonValue(unavailableValue);
                out.onNext(CoordinatorMembershipMutationResponse.newBuilder()
                        .setUnavailable(unavailable).build());
                out.onCompleted();
                return;
            }
            if (lostAck) {
                lostAck = false;
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var response = badReceipt ? current.toBuilder().setFence(fence.toBuilder()
                    .setIdentity(ID.toBuilder().setIncarnation("foreign"))).build() : current;
            if (falseDrainOnRenew && request.hasRenew()) {
                response = response.toBuilder()
                        .setLifecycle(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING).build();
            }
            out.onNext(CoordinatorMembershipMutationResponse.newBuilder().setReceipt(response).build());
            out.onCompleted();
        }

        private ReadRoute catalogRoute() {
            return MetaWireCodec.encodeRoute(ROUTE).toBuilder()
                    .setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1")).build();
        }

        private WorkerReadCut cut(AnchorInstant absolute) {
            return WorkerReadCut.newBuilder().setRoute(catalogRoute()).setApplied(log(100 + mutations))
                    .setGeneration(1).setActivationVersion(1).setObservedAt(at(Instant.now()))
                    .setExpiresAt(absolute).build();
        }

        private ByteString emptyDigest(String domain, int countBytes) {
            var digest = Sha256Digests.sha256();
            digest.update(domain.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            digest.update(new byte[countBytes]);
            return ByteString.copyFrom(digest.digest());
        }

        @Override public void readCoordinatorCatalogConfigPolicy(
                org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyResponse> out) {
            requireLeaf();
            assertEquals(current.getFence(), request.getExpected());
            policyCalls++;
            if (blockPolicy != null) {
                policyEntered.countDown();
                try {
                    if (!blockPolicy.await(5, TimeUnit.SECONDS)) throw Status.UNAVAILABLE.asRuntimeException();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw Status.UNAVAILABLE.asRuntimeException();
                }
            }
            var response = org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogConfigPolicyResponse.newBuilder();
            if (policyMode == 2) {
                response.setUnavailable(org.pangrova.protocol.meta.v1.WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.NO_QUORUM));
            } else {
                var cut = cut(request.getAbsoluteDeadline());
                if (policyMode == 1) cut = cut.toBuilder().setGeneration(2).build();
                if (policyMode == 3) cut = cut.toBuilder().setApplied(log(1)).build();
                var digest = ByteString.copyFrom(new byte[] {1, 2, 3, 4, 5, 6, 7, 8,
                        9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
                        25, 26, 27, 28, 29, 30, 31, 32});
                response.setPolicy(org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy.newBuilder()
                        .setProviderValue(1).setScopeSha256(digest).setKeyPrefix("private/catalog-config")
                        .setProviderPolicySha256(digest).setSourceScopePolicySha256(digest)
                        .setQualificationSha256(policyMode == 4
                                ? ByteString.copyFrom(new byte[32]).concat(digest).substring(1, 33) : digest)
                        .setAcceptanceSha256(digest).setCut(cut));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private volatile java.util.List<CoordinatorCatalogRecord> catalogs = java.util.List.of();
        private WorkerReadCut firstPageCut;

        @Override public void readCoordinatorCatalogBaseline(ReadCoordinatorCatalogBaselineRequest request,
                StreamObserver<ReadCoordinatorCatalogBaselineResponse> out) {
            requireLeaf();
            assertEquals(current.getFence(), request.getExpected());
            var cut = cut(request.getAbsoluteDeadline());
            if (nonemptyInterval) cut = cut.toBuilder().setApplied(log(15)).build();
            var baseline = CoordinatorCatalogBaseline.newBuilder().setCatalogRoute(cut.getRoute())
                    .setApplied(cut.getApplied()).setGeneration(1).setActivationVersion(1)
                    .setRegistrationRevision(current.getRegistrationRevision())
                    .setRegistrationSha256(current.getRegistrationSha256()).setCatalogCount(0)
                    .setCatalogRosterSha256(emptyDigest("PANGROVA-META-CURRENT-CATALOG-ROSTER-V1\0", 8));
            var page = CoordinatorCatalogBaselinePage.newBuilder().setCut(cut);
            if (!catalogs.isEmpty() && request.hasFresh()) {
                firstPageCut = cut;
                page.addCatalogs(catalogs.get(0)).setNextPageToken(ByteString.copyFromUtf8("second"));
                out.onNext(ReadCoordinatorCatalogBaselineResponse.newBuilder().setPage(page).build());
                out.onCompleted();
                return;
            }
            if (!catalogs.isEmpty()) {
                assertEquals(ByteString.copyFromUtf8("second"), request.getPageToken());
                page.setCut(firstPageCut).addCatalogs(catalogs.get(1));
                // Independent length-framed digest of the two original Rust descriptor cells.
                baseline.setCatalogCount(2).setCatalogRosterSha256(ByteString.copyFrom(java.util.HexFormat.of()
                        .parseHex("fb13aa528ed2b1de0a083bbc2cbeefb80c05f756331a45918b152dc00ab49d45")));
            }
            page.setComplete(CoordinatorCatalogBaselineComplete.newBuilder().setBaseline(baseline)
                    .setCompletedSeal(ByteString.copyFrom(new byte[65])));
            out.onNext(ReadCoordinatorCatalogBaselineResponse.newBuilder().setPage(page).build());
            out.onCompleted();
        }

        @Override public void readCoordinatorCatalogInvalidation(ReadCoordinatorCatalogInvalidationRequest request,
                StreamObserver<ReadCoordinatorCatalogInvalidationResponse> out) {
            requireLeaf();
            assertEquals(current.getFence(), request.getExpected());
            var cut = cut(request.getAbsoluteDeadline());
            var progress = CoordinatorCatalogInvalidationProgress.newBuilder().setCatalogRoute(cut.getRoute())
                    .setApplied(cut.getApplied()).setGeneration(1).setActivationVersion(1)
                    .setRegistrationRevision(current.getRegistrationRevision())
                    .setRegistrationSha256(current.getRegistrationSha256()).setEventCount(0)
                    .setEventsSha256(emptyDigest(badInterval ? "different"
                            : "PANGROVA-META-CATALOG-INVALIDATION-INTERVAL-V1\0", 2));
            var page = CoordinatorCatalogInvalidationPage.newBuilder().setCut(cut)
                    .setCompletedSeal(ByteString.copyFrom(new byte[65]));
            if (nonemptyInterval) {
                var event = actualRustCatalogEvent();
                var raw = event.getCanonicalEvent();
                var digest = Sha256Digests.sha256();
                digest.update("PANGROVA-META-CATALOG-INVALIDATION-INTERVAL-V1\0"
                        .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
                digest.update(raw.toByteArray());
                digest.update(new byte[]{0, 1});
                progress.setEventCount(1).setTo(event.getPosition())
                        .setEventsSha256(ByteString.copyFrom(digest.digest()));
                page.addEvents(event);
                if (!badAffected) page.addAffectedCatalogs(CatalogCellVerifierTest.golden());
            }
            if (releaseInterval != null) {
                intervalSelected.countDown();
                try {
                    if (!releaseInterval.await(5, TimeUnit.SECONDS)) throw Status.UNAVAILABLE.asRuntimeException();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw Status.UNAVAILABLE.asRuntimeException();
                }
            }
            out.onNext(ReadCoordinatorCatalogInvalidationResponse.newBuilder().setPage(
                    page.setProgress(progress)).build());
            out.onCompleted();
        }

        @Override public void resolveCoordinatorMembership(ResolveCoordinatorMembershipRequest request,
                StreamObserver<ResolveCoordinatorMembershipResponse> out) {
            requireLeaf();
            statusCalls++;
            assertEquals(mutationsById.get(request.getOriginal().getOperationId()), request.getOriginal());
            var response = ResolveCoordinatorMembershipResponse.newBuilder();
            if (status == 1) {
                response.setMissing(CoordinatorMembershipMissing.newBuilder()
                        .setOperationId(originalMutation.getOperationId()).setIntentSha256(originalMutation.getIntentSha256())
                        .setApplied(log(14)).setObservedAt(at(Instant.now())));
            } else if (status == 2) {
                response.setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM));
            } else {
                response.setReceipt(receiptsById.get(request.getOriginal().getOperationId()));
            }
            out.onNext(response.build());
            out.onCompleted();
        }
    }

    /** Exact selected read-only transport fixture, not a source admission implementation. */
    private static final class ExecutionProofService extends
            org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        final ByteString leaf;
        final org.pangrova.execution.api.ownership.ExecutionAnchor anchor;
        volatile int mode;
        volatile int reads;

        ExecutionProofService(ByteString leaf) {
            this.leaf = leaf;
            Instant acquired = Instant.now().minusSeconds(5).truncatedTo(ChronoUnit.MICROS);
            anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor("source-query", "coordinator",
                    "one", 9, acquired, acquired.plusSeconds(120));
        }

        @Override public void readExecutionOwnership(org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse> out) {
            if (!leaf.equals(TLS_LEAF.get())) throw Status.PERMISSION_DENIED.asRuntimeException();
            assertEquals(MetaWireCodec.encodeRoute(EXECUTION_ROUTE), request.getRoute());
            assertEquals(anchor.executionId(), request.getExecutionId());
            reads++;
            var response = org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse.newBuilder();
            if (mode == 1) {
                response.setUnavailable(org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable.newBuilder()
                        .setReason(org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable.Reason.NO_QUORUM));
            } else {
                Instant observed = Instant.now().truncatedTo(ChronoUnit.MICROS);
                var actual = org.pangrova.protocol.meta.v1.CurrentExecutionAnchor.newBuilder()
                        .setExecutionId(anchor.executionId()).setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(mode == 2 ? 10 : 9)
                        .setAcquiredAt(at(anchor.acquiredAt())).setExpiresAt(at(mode == 4 ? observed : anchor.expiresAt()));
                response.setObservation(org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation.newBuilder()
                        .setRoute(request.getRoute()).setExecutionId(request.getExecutionId()).setApplied(log(12))
                        .setObservedAt(at(observed)).setRetirementReady(false)
                        .setOwner(org.pangrova.protocol.meta.v1.PersistedExecutionOwnership
                                .newBuilder().setVersion(2).setRetired(false)
                                .setRecoveryDrainState(mode == 3 ? 1 : 0).setAnchor(actual)));
            }
            out.onNext(response.build());
            out.onCompleted();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final MetaClientConfig config;
        final ByteString leaf;
        final Service service;
        final ExecutionProofService execution;

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            leaf = ByteString.copyFrom(java.util.HexFormat.of().parseHex(fingerprint(clientIdentity.certificateChain())));
            service = new Service(leaf);
            execution = new ExecutionProofService(leaf);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).intercept(new ServerInterceptor() {
                        @Override public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call,
                                Metadata metadata, ServerCallHandler<Q, S> next) {
                            try {
                                var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
                                var cert = session.getPeerCertificates()[0];
                                var digest = ByteString.copyFrom(Sha256Digests.sha256().digest(cert.getEncoded()));
                                return Contexts.interceptCall(Context.current().withValue(TLS_LEAF, digest),
                                        call, metadata, next);
                            } catch (Exception failure) {
                                throw Status.UNAUTHENTICATED.withCause(failure).asRuntimeException();
                            }
                        }
                    }).addService(service).addService(execution).build().start();
            config = new MetaClientConfig("localhost", server.getPort(), new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain()));
            client = new MetaClient(config);
        }

        @Override public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static String fingerprint(Path cert) throws Exception {
        try (var in = Files.newInputStream(cert)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(in).getEncoded());
        }
    }
}
