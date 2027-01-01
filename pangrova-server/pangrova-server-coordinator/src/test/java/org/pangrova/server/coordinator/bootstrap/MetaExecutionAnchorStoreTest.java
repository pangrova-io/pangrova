package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.persistence.query.api.exception.TenantCapacityExceededException;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionClaimedExpired;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMissing;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionQualityParent;
import org.pangrova.protocol.meta.v1.ExecutionRenewedOwned;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises grant delivery through the real mTLS client with a controlled execution-owner peer. */
final class MetaExecutionAnchorStoreTest {
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final ProcessIncarnationStore.Identity PROCESS =
            new ProcessIncarnationStore.Identity("12345678-1234-4234-9234-123456789abc", "one");
    private static final ReadRoute ROUTE = ReadRoute.newBuilder()
            .setClusterIncarnation(ByteString.copyFrom(new byte[]{1})).setGroupId(ByteString.copyFrom(new byte[]{2}))
            .setScopeId(ByteString.copyFromUtf8("system/execution-owner/v1"))
            .setOwnerEpoch(1).setDirectoryRevision(1).setAuthorityEpoch(1).build();
    private static final CoordinatorProcessFence OWNER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coord").setIncarnation("one"))
            .setGeneration(1).setToken(1).build();

    @TempDir static Path temporary;
    private static TestTlsAuthority ca;
    private static TestTlsAuthority.Identity serverIdentity;
    private static TestTlsAuthority.Identity clientIdentity;

    private final OwnerService service = new OwnerService();
    private Server server;
    private MetaClient client;
    private MetaExecutionAnchorStore store;

    @BeforeAll
    static void issueIdentities() throws Exception {
        ca = new TestTlsAuthority(temporary);
        serverIdentity = ca.issue("meta", "localhost", false);
        clientIdentity = ca.issue("coordinator", "localhost", false);
    }

    @AfterAll
    static void closeAuthority() throws Exception {
        if (ca != null) ca.close();
    }

    @BeforeEach
    void connect() throws Exception {
        var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                serverIdentity.privateKey().toFile()).trustManager(ca.root().toFile())
                .clientAuth(ClientAuth.REQUIRE).build();
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .sslContext(ssl).addService(service).build().start();
        try (var input = Files.newInputStream(serverIdentity.certificateChain())) {
            String pin = Sha256Digests.sha256Hex(
                    CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    ROUTE.getClusterIncarnation().toByteArray(),
                    ROUTE.getGroupId().toByteArray(), ca.root(), clientIdentity.certificateChain(),
                    clientIdentity.privateKey(), pin));
        }
        store = storeWithLimit(8);
    }

    private org.pangrova.query.lifecycle.QueryStateMachine observed;

    private org.pangrova.query.lifecycle.QueryStateMachine observe(ExecutionAnchor grant) {
        observed = new org.pangrova.query.lifecycle.QueryStateMachine();
        observed.bindJournalGrant(grant);
        assertTrue(observed.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED));
        return observed;
    }

    private MetaExecutionAnchorStore storeWithLimit(int maximum) {
        return new MetaExecutionAnchorStore(workflow -> {
            if (!service.registered) throw new IllegalStateException("Coordinator retired");
            var owner = SelectedMetaScope.bind(client, ROUTE).executionOwner(OWNER, maximum);
            return new MetaExecutionAnchorStore.Authority(owner, service.currentFence, Optional.empty(), budget -> {
                if (!service.ready) throw new IllegalStateException("Coordinator draining");
            });
        }, maximum, PROCESS, id -> observed);
    }

    @AfterEach
    void disconnect() throws Exception {
        try {
            if (client != null) client.close();
        } finally {
            if (server != null) server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void lostReplyResolvesExactLiveGrantWithoutResubmissionOrExtendingReadBudget() {
        service.reply = Reply.LOST;
        var granted = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        assertEquals(9, granted.fencingToken());
        assertEquals(service.readDeadline, service.original.getAbsoluteDeadline());
        assertResolvedOnce();
    }

    private static ExecutionAnchor qualityParent(String incarnation) {
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return new ExecutionAnchor("parent", "coord", incarnation, 7, now.minusSeconds(1), now.plusSeconds(20));
    }

    @Test
    void lostChildReceiptResolvesOnceWithoutAnotherPermitOrCoordinatorWork() {
        service.reply = Reply.LOST;
        var parent = qualityParent("one");
        var grant = store.tryAcquireQualityRead("query", parent, LEASE, "租户a").orElseThrow();
        assertResolvedOnce();
        assertFalse(service.original.hasAcquireFresh());
        var action = service.original.getAcquireQualityRead();
        assertEquals("parent", action.getParentExecutionId());
        assertEquals(parent.fencingToken(), action.getParentFencingToken());
        assertEquals("租户a", action.getTenantId());
        assertEquals(LEASE.toMillis(), action.getLeaseMillis());
        assertEquals(7, grant.publicationRevision().orElseThrow());
        assertFalse(store.reserveCoordinatorStatement(grant.anchor(), parent.expiresAt()));
        assertEquals(1, service.mutations.get());
        assertTrue(store.releaseLocallyDrainedQuery(grant.anchor()));
        assertEquals(1, service.retirements.get());
        assertEquals("query", service.original.getExecutionId());
        assertEquals(9, service.original.getRetireOwner().getExpected().getFencingToken());
        assertEquals(7, service.persisted.getQualityParent().getFencingToken());
        assertEquals("租户a", service.persisted.getQueryTenant());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void wrongParentInvalidTenantAndDrainCannotSubmitAChild() {
        var parent = qualityParent("one");
        assertThrows(IllegalArgumentException.class,
                () -> store.tryAcquireQualityRead("query", qualityParent("other"), LEASE, "tenant"));
        assertThrows(IllegalArgumentException.class,
                () -> store.tryAcquireQualityRead("parent", parent, LEASE, "tenant"));
        assertThrows(IllegalArgumentException.class,
                () -> store.tryAcquireQualityRead("query", parent, LEASE, " tenant"));
        service.ready = false;
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireQualityRead("query", parent, LEASE, "tenant"));
        assertEquals(0, service.mutations.get());
        service.ready = true;
        service.denial = ExecutionOwnerRejected.Reason.PROTECTED;
        assertTrue(store.tryAcquireQualityRead("query", parent, LEASE, "tenant").isEmpty());
        assertEquals(1, service.mutations.get());
        assertTrue(service.original.hasAcquireQualityRead());
    }

    @Test
    void unresolvedChildCannotBeReenteredOrPublishedAndOnlyRetiresItsOwnGrant() {
        service.reply = Reply.MISSING;
        var parent = qualityParent("one");
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireQualityRead("query", parent, LEASE, "tenant"));
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireQualityRead("query", parent, LEASE, "tenant"));
        assertResolvedOnce();
        var original = service.original;
        service.reply = Reply.LIVE;
        var expected = service.persisted.getQualityParent();
        service.persisted = service.persisted.toBuilder().setQualityParent(expected.toBuilder().setFencingToken(6))
                .build();
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(original, service.resolved);
        assertEquals(0, service.retirements.get());
        service.persisted = service.persisted.toBuilder().setQualityParent(expected).setQueryTenant("other").build();
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(0, service.retirements.get());
        service.persisted = service.persisted.toBuilder().setQueryTenant("tenant").build();
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(1, service.acquisitions.get());
        assertEquals(0, service.yields.get());
        assertEquals(1, service.retirements.get());
        assertEquals("query", service.original.getExecutionId());
        assertEquals(9, service.original.getRetireOwner().getExpected().getFencingToken());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void unchargedExecutionCannotStartCoordinatorWork() {
        var grant = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        assertFalse(service.persisted.hasQueryTenant());
        assertFalse(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(1, service.mutations.get());
        assertFalse(service.persisted.hasCoordinatorWork());
    }

    @Test
    void tenantQueryWithoutALocalLimitStillRequiresTheSignedPermitAndExactRevision() {
        var grant = store.tryAcquireQuery("query", "coord", "one", LEASE, "租户a").orElseThrow();
        var permit = service.original.getAcquireFresh().getTenantPermit();
        assertEquals("租户a", permit.getTenantId());
        assertEquals(Integer.MAX_VALUE, permit.getMaxConcurrentQueries());
        assertEquals(7, grant.publicationRevision().orElseThrow());
        assertEquals(grant.anchor().fencingToken(), service.persisted.getAnchor().getFencingToken());
        assertTrue(store.releaseLocallyDrainedQuery(grant.anchor()));
    }

    @Test
    void limitedGrantUsesOneFreshOriginalAndRetirementUsesItsOwnFencedReceipt() {
        service.reply = Reply.LOST;
        var acquisition = store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "租户a", 3).orElseThrow();
        assertResolvedOnce();
        assertEquals(7, acquisition.publicationRevision().orElseThrow());
        var permit = service.original.getAcquireFresh().getTenantPermit();
        assertEquals("租户a", permit.getTenantId());
        assertEquals(3, permit.getMaxConcurrentQueries());
        assertFalse(store.isQueryRetired("query"));
        assertTrue(store.releaseLocallyDrainedQuery(acquisition.anchor()));
        assertEquals(2, service.mutations.get());
        assertEquals(2, service.lookups.get());
        assertEquals(service.original, service.resolved);
        var expected = service.original.getRetireOwner().getExpected();
        assertEquals(9, expected.getFencingToken());
        assertEquals(1, expected.getVersion());
        assertEquals("coord", expected.getOwnerId());
        assertEquals("one", expected.getOwnerIncarnation());
        assertEquals(0, service.yields.get());
        assertTrue(store.isQueryRetired("query"));
        assertTrue(store.current("query").isEmpty());
        assertTrue(store.tryAcquire("query", "coord", "one", LEASE).isEmpty());
        assertFalse(store.release(acquisition.anchor()));
        assertEquals(2, service.mutations.get());
    }

    private ExecutionAnchor limitedQuery() {
        return store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 1).orElseThrow().anchor();
    }

    private enum ConcurrentAction { CURRENT, RESERVE, EXIT, RENEW, FRESH }
    private enum HeldReply { CLAIM, RESERVE, RETIRE, RENEW }

    @ParameterizedTest
    @EnumSource(ConcurrentAction.class)
    void individualOperationWaitsForLiveBulkClaimWithinOriginalBudget(ConcurrentAction action) throws Exception {
        store = storeWithLimit(4096);
        var grant = limitedQuery();
        if (action == ConcurrentAction.EXIT) {
            assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        }
        try (var calls = new ConcurrentCalls(HeldReply.CLAIM)) {
            var claim = calls.hold(() -> store.claimExpired("coord", "one", LEASE, 256));
            int mutations = service.mutations.get();
            var waiting = calls.queue(() -> {
                switch (action) {
                    case CURRENT -> assertEquals(grant, store.current("query").orElseThrow());
                    case RESERVE -> assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
                    case EXIT -> store.recordCoordinatorExit(grant);
                    case RENEW -> {
                        var renewed = store.renewOwned("coord", "one", LEASE);
                        assertEquals(1, renewed.size());
                        assertEquals(grant.fencingToken(), renewed.get(0).fencingToken());
                    }
                    case FRESH -> assertEquals("other", store.tryAcquireLimitedQuery(
                            "other", "coord", "one", LEASE, "tenant", 3).orElseThrow().anchor().executionId());
                }
                return null;
            });
            calls.release();
            assertEquals(List.of(), claim.get(4, TimeUnit.SECONDS));
            waiting.get(4, TimeUnit.SECONDS);
            assertEquals(mutations + (action == ConcurrentAction.CURRENT ? 0 : 1), service.mutations.get());
            calls.assertOriginalBudget(action == ConcurrentAction.CURRENT
                    ? service.readDeadline : service.original.getAbsoluteDeadline());
            if (action == ConcurrentAction.RESERVE) store.recordCoordinatorExit(grant);
            if (action == ConcurrentAction.RESERVE || action == ConcurrentAction.EXIT) {
                assertEquals(1, service.exits.get());
                assertTrue(store.releaseLocallyDrainedQuery(grant));
                assertEquals(1, service.retirements.get());
            }
        }
    }

    @Test
    void renewalWaitsForInFlightRetirementWithinOriginalBudget() throws Exception {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        try (var calls = new ConcurrentCalls(HeldReply.RETIRE)) {
            var retirement = calls.hold(() -> store.releaseLocallyDrainedQuery(grant));
            var renewal = calls.queue(() -> store.renewOwned("coord", "one", LEASE));
            calls.release();
            assertTrue(retirement.get(4, TimeUnit.SECONDS));
            assertTrue(renewal.get(4, TimeUnit.SECONDS).isEmpty());
            assertTrue(service.original.hasRenewOwned());
            calls.assertOriginalBudget(service.original.getAbsoluteDeadline());
            assertEquals(1, service.exits.get());
            assertEquals(1, service.retirements.get());
        }
    }

    @Test
    void freshAcquisitionWaitsForInFlightRenewalWithinOriginalBudget() throws Exception {
        var grant = limitedQuery();
        try (var calls = new ConcurrentCalls(HeldReply.RENEW)) {
            var renewal = calls.hold(() -> store.renewOwned("coord", "one", LEASE));
            var acquisition = calls.queue(() -> store.tryAcquireLimitedQuery(
                    "other", "coord", "one", LEASE, "tenant", 3));
            calls.release();
            assertEquals(grant.fencingToken(), renewal.get(4, TimeUnit.SECONDS).get(0).fencingToken());
            assertEquals("other", acquisition.get(4, TimeUnit.SECONDS).orElseThrow().anchor().executionId());
            assertTrue(service.original.hasAcquireFresh());
            calls.assertOriginalBudget(service.original.getAbsoluteDeadline());
        }
    }

    @Test
    void renewalPermitsBothLocalWorkMarkersButDefersOrdinaryRetirement() throws Exception {
        var grant = limitedQuery();
        try (var calls = new ConcurrentCalls(HeldReply.RENEW)) {
            var renewal = calls.hold(() -> store.renewOwned("coord", "one", LEASE));
            assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
            store.recordCoordinatorExit(grant);
            assertEquals(1, service.exits.get());
            var current = store.current(grant.executionId()).orElseThrow();
            var retirement = calls.queue(() -> store.releaseLocallyDrainedQuery(current));
            calls.release();
            assertEquals(current, renewal.get(4, TimeUnit.SECONDS).get(0));
            assertTrue(retirement.get(4, TimeUnit.SECONDS));
            assertTrue(service.original.hasRetireOwner());
            calls.assertOriginalBudget(service.original.getAbsoluteDeadline());
            assertEquals(1, service.retirements.get());
        }
    }

    @Test
    void bulkClaimWaitsForLiveReservationWithinOriginalBudget() throws Exception {
        store = storeWithLimit(4096);
        var grant = limitedQuery();
        try (var calls = new ConcurrentCalls(HeldReply.RESERVE)) {
            var reservation = calls.hold(() -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
            var claim = calls.queue(() -> store.claimExpired("coord", "one", LEASE, 256));
            calls.release();
            assertTrue(reservation.get(4, TimeUnit.SECONDS));
            assertEquals(List.of(), claim.get(4, TimeUnit.SECONDS));
            assertEquals(3, service.mutations.get());
            assertTrue(service.original.hasClaimExpired());
            calls.assertOriginalBudget(service.original.getAbsoluteDeadline());
            assertEquals(grant, store.current("query").orElseThrow());
            store.recordCoordinatorExit(grant);
            assertEquals(1, service.exits.get());
            assertTrue(store.releaseLocallyDrainedQuery(grant));
            assertEquals(1, service.retirements.get());
        }
    }

    @Test
    void queuedReadCannotBypassAnUnresolvedBulkClaim() throws Exception {
        store = storeWithLimit(4096);
        var grant = limitedQuery();
        service.reply = Reply.MISSING;
        try (var calls = new ConcurrentCalls(HeldReply.CLAIM)) {
            var claim = calls.hold(() -> store.claimExpired("coord", "one", LEASE, 256));
            int reads = service.reads.get();
            var current = calls.queue(() -> store.current("query"));
            calls.release();
            assertTrue(assertThrows(ExecutionException.class,
                    () -> claim.get(4, TimeUnit.SECONDS)).getCause() instanceof IllegalStateException);
            assertTrue(assertThrows(ExecutionException.class,
                    () -> current.get(4, TimeUnit.SECONDS)).getCause() instanceof IllegalStateException);
            assertThrows(IllegalStateException.class,
                    () -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
            assertEquals(reads, service.reads.get());
            assertEquals(2, service.mutations.get());
            assertEquals(1, service.lookups.get());
            assertEquals(service.original, service.resolved);
            service.reply = Reply.LIVE;
            assertEquals(grant.fencingToken(), store.renewOwned("coord", "one", LEASE).get(0).fencingToken());
            assertEquals(2, service.lookups.get());
        }
    }

    @Test
    void cancellationWhileWaitingForBulkClaimSendsNoRequest() throws Exception {
        store = storeWithLimit(4096);
        limitedQuery();
        try (var calls = new ConcurrentCalls(HeldReply.CLAIM);
                var cancelled = Context.current().withCancellation()) {
            var claim = calls.hold(() -> store.claimExpired("coord", "one", LEASE, 256));
            int reads = service.reads.get();
            var waiting = calls.queue(() -> cancelled.call(() ->
                    store.tryAcquireLimitedQuery("other", "coord", "one", LEASE, "tenant", 3)));
            cancelled.cancel(null);
            var failure = assertThrows(ExecutionException.class, () -> waiting.get(2, TimeUnit.SECONDS));
            assertEquals(Status.Code.CANCELLED, Status.fromThrowable(failure.getCause()).getCode());
            calls.release();
            assertEquals(List.of(), claim.get(4, TimeUnit.SECONDS));
            assertEquals(2, service.mutations.get());
            assertEquals(reads, service.reads.get());
            assertEquals(0, service.lookups.get());
            assertTrue(store.tryAcquireLimitedQuery("other", "coord", "one", LEASE, "tenant", 3).isPresent());
            assertEquals(3, service.mutations.get());
        }
    }

    private final class ConcurrentCalls implements AutoCloseable {
        private final ExecutorService workers = Executors.newFixedThreadPool(2);
        private Instant latestDeadline;

        ConcurrentCalls(HeldReply held) {
            service.held = held;
        }

        <T> Future<T> hold(Callable<T> action) throws InterruptedException {
            var result = workers.submit(action);
            assertTrue(service.arrived.await(3, TimeUnit.SECONDS), "Expected controlled mTLS mutation");
            return result;
        }

        <T> Future<T> queue(Callable<T> action) throws InterruptedException {
            int reads = service.reads.get();
            int mutations = service.mutations.get();
            var started = new CountDownLatch(1);
            var result = workers.submit(() -> {
                started.countDown();
                return action.call();
            });
            assertTrue(started.await(2, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            // The original eight-second budget must already be running before the first reply is released.
            latestDeadline = Instant.now().plusSeconds(8);
            assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            assertEquals(reads, service.reads.get());
            assertEquals(mutations, service.mutations.get());
            assertEquals(0, service.lookups.get());
            return result;
        }

        void assertOriginalBudget(AnchorInstant deadline) {
            assertFalse(Instant.ofEpochSecond(deadline.getEpochSecond(), deadline.getNano()).isAfter(latestDeadline));
        }

        void release() {
            service.resume.countDown();
        }

        @Override
        public void close() {
            release();
            workers.shutdownNow();
        }
    }

    @Test
    void localCancellationNeverBlocksAReplacementGrantOrTriggersStatus() {
        try (var cancelled = Context.current().withCancellation()) {
            cancelled.cancel(null);
            cancelled.run(() -> {
                var failure = assertThrows(IllegalStateException.class, this::limitedQuery);
                assertEquals(Status.Code.CANCELLED, Status.fromThrowable(failure).getCode());
            });
        }
        assertEquals(0, service.mutations.get());
        assertEquals(0, service.lookups.get());
        var grant = limitedQuery();
        assertEquals("query", grant.executionId());
        assertEquals(1, service.mutations.get());
        assertEquals(0, service.lookups.get());
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertEquals(0, service.lookups.get());
    }

    @Test
    void oneUnresolvedRenewalDoesNotConsumeTheLastLocalMarkerSlot() {
        store = storeWithLimit(1);
        var grant = limitedQuery();
        service.reply = Reply.MISSING;
        assertThrows(IllegalStateException.class, () -> store.renewOwned("coord", "one", LEASE));
        assertTrue(service.original.hasRenewOwned());
        service.reply = Reply.LIVE;
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(grant.fencingToken(), service.persisted.getCoordinatorWork().getToken());
        assertEquals(3, service.mutations.get());
        assertEquals(1, service.lookups.get());
    }

    @Test
    void reservationAndConflictRereadUseExactShorterAdmissionExpiry() {
        var grant = limitedQuery();
        var admissionExpiry = Instant.now().plusSeconds(4).truncatedTo(ChronoUnit.MICROS);
        service.renewBeforeReservation = true;
        assertTrue(store.reserveCoordinatorStatement(grant, admissionExpiry));
        var expected = OwnerService.at(admissionExpiry);
        assertEquals(expected, service.rejectedReservation.getAbsoluteDeadline());
        assertEquals(expected, service.readDeadline);
        assertEquals(expected, service.original.getAbsoluteDeadline());
        assertEquals(3, service.mutations.get());
    }

    @Test
    void aQualityChildCannotOutliveTheOriginalAdmissionInItsDispatchDeadline() {
        var parent = limitedQuery();
        var expiry = Instant.now().plusSeconds(4).truncatedTo(ChronoUnit.MICROS);
        service.renewBeforeReservation = true;
        assertTrue(store.reserveCoordinatorStatement(parent, expiry));
        service.denial = ExecutionOwnerRejected.Reason.PROTECTED;
        assertTrue(store.tryAcquireQualityRead("child", parent, LEASE, "tenant").isEmpty());
        assertTrue(service.original.hasAcquireQualityRead());
        assertEquals(OwnerService.at(expiry), service.original.getAbsoluteDeadline());
        assertEquals(LEASE.toMillis(), service.original.getAcquireQualityRead().getLeaseMillis());
    }

    @Test
    void qualityDeadlineTracksOnlyTheReservedGrantAcrossRenewalExitAndReuse() {
        var work = new MetaCoordinatorWork(PROCESS, 1);
        var original = qualityParent("one");
        var expiry = Instant.now().plusSeconds(4);
        var call = expiry.plusSeconds(4);
        work.reserved(original, expiry);
        var renewal = new ExecutionAnchor(original.executionId(), original.ownerId(), original.ownerIncarnation(),
                original.fencingToken(), original.acquiredAt(), original.expiresAt().plusSeconds(30));
        assertEquals(expiry, work.dispatchDeadline(renewal, call));
        assertEquals(expiry.minusSeconds(1), work.dispatchDeadline(renewal, expiry.minusSeconds(1)));
        assertEquals(call, work.dispatchDeadline(qualityParent("other"), call));
        var successor = new ExecutionAnchor(original.executionId(), original.ownerId(), original.ownerIncarnation(),
                original.fencingToken() + 1, original.acquiredAt(), original.expiresAt());
        assertEquals(call, work.dispatchDeadline(successor, call));
        work.exited(successor);
        assertEquals(expiry, work.dispatchDeadline(renewal, call));
        work.exited(renewal);
        assertEquals(call, work.dispatchDeadline(original, call));
        work.reserved(successor, expiry);
        work.exited(original);
        assertEquals(expiry, work.dispatchDeadline(successor, call));
        work.yieldedAll();
        assertEquals(call, work.dispatchDeadline(successor, call));
    }

    @Test
    void expiredAdmissionRefusesReservationBeforeAnyOwnershipRpc() {
        var grant = limitedQuery();
        int reads = service.reads.get();
        var failure = assertThrows(StatusRuntimeException.class,
                () -> store.reserveCoordinatorStatement(grant, Instant.now().minusSeconds(1)));
        assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode());
        assertEquals(reads, service.reads.get());
        assertEquals(1, service.mutations.get());
        assertEquals(0, service.lookups.get());
        assertFalse(service.persisted.hasCoordinatorWork());
    }

    @Test
    void reservationMaySelectTheNewVersionOnlyAfterAConfirmedRenewalConflict() {
        var grant = limitedQuery();
        service.renewBeforeReservation = true;
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        var rejected = service.rejectedReservation;
        var accepted = service.original;
        assertEquals(1, rejected.getReserveCoordinatorWork().getExpected().getVersion());
        assertEquals(2, accepted.getReserveCoordinatorWork().getExpected().getVersion());
        assertNotEquals(rejected.getOperationId(), accepted.getOperationId());
        assertEquals(rejected.getAbsoluteDeadline(), accepted.getAbsoluteDeadline());
        assertEquals(grant.fencingToken(), service.persisted.getCoordinatorWork().getToken());
        assertEquals(3, service.mutations.get());
        assertEquals(0, service.lookups.get());
        assertFalse(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(3, service.mutations.get());
    }

    @Test
    void reservationConflictCannotFollowAChangedTokenOrAnUnchangedVersion() {
        var grant = limitedQuery();
        service.denial = ExecutionOwnerRejected.Reason.CONFLICT;
        assertFalse(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(2, service.mutations.get());
        service.denial = null;
        service.renewBeforeReservation = true;
        service.replaceAfterRenewal = true;
        assertFalse(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(3, service.mutations.get());
        assertFalse(service.persisted.hasCoordinatorWork());
    }

    @Test
    void coordinatorWorkResolvesEachLostReplyBeforeDispatchExitAndRetirement() {
        var grant = limitedQuery();
        service.reply = Reply.LOST;
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(service.original, service.resolved);
        var reservation = service.original.getReserveCoordinatorWork();
        assertEquals(1, reservation.getExpected().getVersion());
        assertEquals(PROCESS.ownershipDomainId(), reservation.getDomainId());
        assertFalse(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertFalse(store.release(grant));
        assertFalse(store.releaseDrainedQuery(grant, true));
        assertEquals(2, service.mutations.get());
        assertEquals(grant, store.current("query").orElseThrow());
        service.ready = false;
        assertTrue(store.releaseLocallyDrainedQuery(grant));
        assertTrue(service.persisted.getCoordinatorWork().getExited());
        assertEquals(1, service.exits.get());
        assertEquals(3, service.original.getRetireOwner().getExpected().getVersion());
        assertEquals(3, service.lookups.get());
        assertEquals(4, service.mutations.get());
    }

    @Test
    void coordinatorWorkRequiresReadinessUpToDispatchButOnlyRegistrationForExit() {
        var grant = limitedQuery();
        service.drainOnRead = true;
        assertThrows(IllegalStateException.class,
                () -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(1, service.mutations.get());
        service.drainOnRead = false;
        service.ready = true;
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class,
                () -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertTrue(service.original.hasReserveCoordinatorWork());
        assertTrue(store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.exits.get());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void lateReservationReceiptCannotRedispatchOrConfirmPhysicalExit() {
        var grant = limitedQuery();
        service.workReply = WorkReply.HIDE_COMMITTED;
        assertThrows(IllegalStateException.class,
                () -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        var reservation = service.original;
        assertTrue(reservation.hasReserveCoordinatorWork());
        assertThrows(IllegalStateException.class,
                () -> store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(2, service.mutations.get());
        service.workReply = WorkReply.LIVE;
        var renewed = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(reservation, service.resolved);
        assertFalse(store.reserveCoordinatorStatement(renewed, renewed.expiresAt()));
        assertEquals(0, service.exits.get());
        assertTrue(store.releaseLocallyDrainedQuery(renewed));
        assertEquals(1, service.exits.get());
    }

    @Test
    void missingWorkReservationDoesNotBlockAnotherExecutionRenewal() {
        var other = store.tryAcquire("other", "coord", "one", LEASE).orElseThrow();
        var query = limitedQuery();
        service.workReply = WorkReply.DROP_BEFORE_APPLY;
        assertThrows(IllegalStateException.class,
                () -> store.reserveCoordinatorStatement(query, query.expiresAt()));
        assertTrue(service.original.hasReserveCoordinatorWork());
        assertFalse(service.persisted.hasCoordinatorWork());
        requireRenewalWithUnsettledWork(query, other);
    }

    @Test
    void missingWorkExitDoesNotBlockAnotherExecutionRenewal() {
        var other = store.tryAcquire("other", "coord", "one", LEASE).orElseThrow();
        var query = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(query, query.expiresAt()));
        service.workReply = WorkReply.DROP_BEFORE_APPLY;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(query));
        assertTrue(service.original.hasExitCoordinatorWork());
        assertFalse(service.persisted.getCoordinatorWork().getExited());
        requireRenewalWithUnsettledWork(query, other);
    }

    private void requireRenewalWithUnsettledWork(ExecutionAnchor query, ExecutionAnchor other) {
        var original = service.original;
        assertEquals(original, service.resolved);
        int mutations = service.mutations.get();
        for (int tick = 1; tick <= 3; tick++) {
            // Test an unchanged version, a stale index and a higher index with a regressing leader ID.
            service.staleRead = tick == 2;
            service.regressingLeader = tick == 3;
            var renewed = store.renewOwned("coord", "one", LEASE);
            assertTrue(service.original.hasRenewOwned());
            assertEquals(mutations + tick, service.mutations.get());
            var live = renewed.stream().filter(anchor -> anchor.executionId().equals(other.executionId()))
                    .findFirst().orElseThrow();
            assertEquals(other.fencingToken(), live.fencingToken());
            assertEquals(other.acquiredAt(), live.acquiredAt());
            assertTrue(live.expiresAt().isAfter(other.expiresAt()));
            assertEquals(original, service.resolved);
            assertEquals(1 + tick, service.lookups.get());
            assertThrows(IllegalStateException.class, () -> store.current(query.executionId()));
            assertThrows(IllegalStateException.class,
                    () -> store.reserveCoordinatorStatement(query, query.expiresAt()));
            assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(query));
            assertThrows(IllegalStateException.class, () -> store.yieldOwned("coord", "one"));
            assertEquals(mutations + tick, service.mutations.get());
        }
        assertEquals(0, service.exits.get());
        assertEquals(0, service.retirements.get());

        // With the same token, a strictly newer version and no effect, the old CAS can never apply.
        service.staleRead = false;
        service.regressingLeader = false;
        var grants = store.renewOwned("coord", "one", LEASE);
        var current = grants.stream().filter(grant -> grant.executionId().equals(query.executionId()))
                .findFirst().orElseThrow();
        assertEquals(original, service.resolved);
        assertEquals(mutations + 4, service.mutations.get());
        service.workReply = WorkReply.LIVE;
        assertTrue(store.releaseLocallyDrainedQuery(current));
        assertEquals(original.hasExitCoordinatorWork() ? 1 : 0, service.exits.get());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void missingExitWaitsForTheOriginalReceiptAndCannotReleaseFromAReadAlone() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.workReply = WorkReply.HIDE_COMMITTED;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        var exit = service.original;
        assertTrue(exit.hasExitCoordinatorWork());
        assertEquals(2, exit.getExitCoordinatorWork().getExpected().getVersion());
        assertTrue(service.persisted.getCoordinatorWork().getExited());
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        var stillPending = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(grant.fencingToken(), stillPending.fencingToken());
        assertEquals(exit, service.resolved);
        assertEquals(2, service.lookups.get());
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(stillPending));
        assertEquals(0, service.retirements.get());
        service.workReply = WorkReply.LIVE;
        var renewed = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(exit, service.resolved);
        assertEquals(3, service.lookups.get());
        assertTrue(store.releaseLocallyDrainedQuery(renewed));
        assertEquals(1, service.exits.get());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void renewalWinningExactExitCasCanRetireWithoutAnotherHeartbeat() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.exitChange = ExitChange.RENEW;
        assertTrue(store.releaseLocallyDrainedQuery(grant));
        assertEquals(2, service.attemptedExits.size());
        var first = service.attemptedExits.get(0);
        var second = service.attemptedExits.get(1);
        assertEquals(2, first.getExitCoordinatorWork().getExpected().getVersion());
        assertEquals(3, second.getExitCoordinatorWork().getExpected().getVersion());
        assertEquals(first.getExitCoordinatorWork().getDomainId(), second.getExitCoordinatorWork().getDomainId());
        assertNotEquals(first.getOperationId(), second.getOperationId());
        assertEquals(first.getAbsoluteDeadline(), second.getAbsoluteDeadline());
        assertEquals(first.getAbsoluteDeadline(), service.readDeadline);
        assertEquals(first.getAbsoluteDeadline(), service.original.getAbsoluteDeadline());
        assertEquals(4, service.original.getRetireOwner().getExpected().getVersion());
        assertEquals(1, service.exits.get());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void provenConcurrentExitNeverStartsAnotherExit() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.exitChange = ExitChange.JOINED;
        assertTrue(store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.attemptedExits.size());
        assertEquals(0, service.exits.get());
        assertEquals(3, service.original.getRetireOwner().getExpected().getVersion());
    }

    @ParameterizedTest
    @EnumSource(value = ExitChange.class, names = {"RENEW", "JOINED"}, mode = EnumSource.Mode.EXCLUDE)
    void renewalConflictNeverFollowsUnprovenExitOrASecondChange(ExitChange change) {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.exitChange = change;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(change == ExitChange.TWICE ? 2 : 1, service.attemptedExits.size());
        assertEquals(0, service.exits.get());
        assertEquals(0, service.retirements.get());
    }

    @Test
    void concurrentRenewalAfterReselectedExitReceiptStillDefersRetirement() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.exitChange = ExitChange.RENEW;
        service.renewAfterExit = true;
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertEquals(2, service.attemptedExits.size());
        assertEquals(1, service.exits.get());
        assertEquals(0, service.retirements.get());
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void staleAtInitialExitReadCannotFollowALaterRenewalConflict() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        service.exitChange = ExitChange.RENEW;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.attemptedExits.size());
        assertEquals(0, service.exits.get());
        assertEquals(0, service.retirements.get());
    }

    @Test
    void missingSecondExitReplyMustResolveItsOwnOperation() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.exitChange = ExitChange.RENEW;
        service.workReply = WorkReply.HIDE_COMMITTED;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(2, service.attemptedExits.size());
        assertEquals(service.attemptedExits.get(1), service.resolved);
        assertEquals(1, service.exits.get());
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(2, service.attemptedExits.size());
        assertEquals(0, service.retirements.get());
    }

    @Test
    void confirmedDeferredRetirementReleasesSuspendedDrainWithoutAnotherHttpRequest() {
        var grant = limitedQuery();
        var query = observe(grant);
        var waiting = query.awaitStatus(org.pangrova.common.enums.QueryWaitTarget.DRAINED, 0);
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertTrue(query.claimPhysicalCleanup(false));
        assertFalse(waiting.isDone());
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
        assertTrue(waiting.isDone(), "Exact retirement must wake the original suspended observer");
        assertTrue(waiting.join().drained());
    }

    @Test
    void deferredRetirementCannotDrainAReplacementGrantWithTheSameQueryId() {
        var grant = limitedQuery();
        var replacement = new ExecutionAnchor(grant.executionId(), grant.ownerId(), grant.ownerIncarnation(),
                grant.fencingToken() + 1, grant.acquiredAt(), grant.expiresAt());
        var query = observe(replacement);
        assertTrue(query.claimPhysicalCleanup(false));
        service.retirementReady = false;
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        service.retirementReady = true;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
        assertFalse(query.status().drained());
    }

    @Test
    void deferredRetirementMayArriveBeforeLocalCleanupButCannotPublishEarly() {
        var grant = limitedQuery();
        var query = observe(grant);
        service.retirementReady = false;
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        service.retirementReady = true;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
        assertFalse(query.status().drained());
        assertTrue(query.claimPhysicalCleanup(false));
        assertTrue(query.status().drained());
    }

    @Test
    void concurrentRenewalRequiresNewExitVersionAndDefersStaleLeaseRetirement() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.denial = ExecutionOwnerRejected.Reason.CONFLICT;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        var rejected = service.original;
        assertTrue(rejected.hasExitCoordinatorWork());
        assertEquals(0, service.exits.get());
        service.denial = null;
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertEquals(3, service.original.getExitCoordinatorWork().getExpected().getVersion());
        assertFalse(rejected.getOperationId().equals(service.original.getOperationId()));
        assertEquals(0, service.retirements.get());
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
        assertEquals(1, service.exits.get());
    }

    @Test
    void exitDuringJournalFailureCannotRetireOrWithholdTheLiveOriginalGrant() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.workReply = WorkReply.HIDE_COMMITTED;
        assertThrows(IllegalStateException.class, () -> store.recordCoordinatorExit(grant));
        var exit = service.original;
        assertTrue(exit.hasExitCoordinatorWork());
        assertThrows(IllegalStateException.class, () -> store.recordCoordinatorExit(grant));
        service.workReply = WorkReply.LIVE;
        var renewed = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(exit, service.resolved);
        store.recordCoordinatorExit(grant);
        assertEquals(renewed, store.current("query").orElseThrow());
        assertEquals(1, service.exits.get());
        assertEquals(0, service.retirements.get());
        assertTrue(store.releaseLocallyDrainedQuery(renewed));
        assertEquals(1, service.exits.get());
        assertEquals(1, service.retirements.get());
    }

    @Test
    void exitDuringJournalFailureIsBoundToTheOriginalExpiredReservation() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.sameTickClose = true;
        assertTrue(store.yield(grant));
        assertTrue(store.current("query").isEmpty());
        var wrong = new ExecutionAnchor(grant.executionId(), grant.ownerId(), grant.ownerIncarnation(),
                grant.fencingToken() + 1, grant.acquiredAt(), grant.expiresAt());
        assertThrows(IllegalStateException.class, () -> store.recordCoordinatorExit(wrong));
        assertEquals(0, service.exits.get());
        store.recordCoordinatorExit(grant);
        store.recordCoordinatorExit(grant);
        assertEquals(1, service.exits.get());
        assertEquals(0, service.retirements.get());
        assertFalse(store.isQueryRetired("query"));
    }

    @Test
    void physicalExitSurvivesSameTickYieldWithoutReleasingAnExpiredGrant() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        service.sameTickClose = true;
        assertTrue(store.yield(grant));
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertTrue(service.original.hasExitCoordinatorWork());
        assertEquals(3, service.original.getExitCoordinatorWork().getExpected().getVersion());
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.exits.get());
        assertEquals(0, service.retirements.get());
        assertFalse(store.isQueryRetired("query"));
    }

    @Test
    void foreignWorkOrAReadBeforeConfirmedExitCannotRetireTheGrant() {
        var grant = limitedQuery();
        assertTrue(store.reserveCoordinatorStatement(grant, grant.expiresAt()));
        var real = service.persisted;
        service.persisted = real.toBuilder().setCoordinatorWork(real.getCoordinatorWork().toBuilder()
                .setDomainId("12345678-1234-4234-9234-123456789abd")).build();
        assertFalse(store.releaseLocallyDrainedQuery(grant));
        assertEquals(0, service.exits.get());
        service.persisted = real;
        service.staleRead = true;
        assertThrows(IllegalStateException.class, () -> store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.exits.get());
        assertEquals(0, service.retirements.get());
        service.staleRead = false;
        assertTrue(store.releaseLocallyDrainedQuery(grant));
        assertEquals(1, service.exits.get());
    }

    @Test
    void onlyTheExactExpiredReadWithPositiveShuffleProofCanBeAdopted() {
        var target = new org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.OriginalRead(
                "query", "tenant", "previous", "prior", 7);
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        var previous = OwnerService.anchor(Instant.now().minus(LEASE).minusSeconds(1), 7).toBuilder()
                .setOwnerId("previous").setOwnerIncarnation("prior").build();
        var row = PersistedExecutionOwnership.newBuilder().setAnchor(previous).setVersion(6)
                .setRecoveryDrainState(0).setRetired(false).setQueryTenant("tenant").build();
        service.persisted = row;
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        service.resumableShuffle = false;
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        service.resumableShuffle = true;
        assertTrue(store.tryAcquire("query", "coord", "one", LEASE).isEmpty());
        service.persisted = row.toBuilder().setQueryTenant("other").build();
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        service.persisted = row.toBuilder().setAnchor(previous.toBuilder().setOwnerIncarnation("new")).build();
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        service.persisted = row.toBuilder().setAnchor(previous.toBuilder().setFencingToken(8)).build();
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        assertEquals(0, service.mutations.get());

        service.persisted = row;
        service.reply = Reply.LOST;
        var grant = store.claimOriginalRead(target, "coord", "one", LEASE).orElseThrow();
        assertEquals(8, grant.fencingToken());
        assertEquals(6, service.original.getReplaceExpired().getExpected().getVersion());
        assertEquals(service.original, service.resolved);
        assertTrue(store.claimOriginalRead(target, "coord", "one", LEASE).isEmpty());
        assertEquals(1, service.mutations.get());
        assertEquals(1, service.lookups.get());
    }

    @Test
    void sameTickYieldAndRetirementHaveNoLiveInterval() {
        var fresh = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.sameTickClose = true;
        assertTrue(store.yield(fresh));
        assertFalse(store.isQueryRetired("query"));
        assertTrue(store.current("query").isEmpty());
        assertFalse(store.release(fresh));
        var next = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        assertTrue(service.original.hasReplaceExpired());
        assertTrue(store.release(next));
        assertTrue(store.isQueryRetired("query"));
        assertTrue(store.current("query").isEmpty());
        assertFalse(store.release(next));
        assertTrue(store.tryAcquire("query", "coord", "one", LEASE).isEmpty());
        assertEquals(4, service.mutations.get());
    }

    @Test
    void onlyTenantCapacityMapsToTheTenantLimitAndExistingSlotsCannotBeReplaced() {
        service.previousOwner = true;
        service.denial = ExecutionOwnerRejected.Reason.TENANT_CAPACITY;
        var failure = assertThrows(TenantCapacityExceededException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 2));
        assertTrue(failure.getMessage().contains("tenant (capacity 2)"));
        assertTrue(failure.getMessage().contains("quota exceeded"));
        assertTrue(service.original.getAcquireFresh().hasTenantPermit());
        for (var reason : List.of(ExecutionOwnerRejected.Reason.CAPACITY, ExecutionOwnerRejected.Reason.CONFLICT)) {
            service.denial = reason;
            assertTrue(store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 2).isEmpty());
            assertTrue(service.original.getAcquireFresh().hasTenantPermit());
        }
        assertEquals(3, service.mutations.get());
        assertEquals(0, service.lookups.get());
        assertFalse(store.isQueryRetired("query"));
    }

    @Test
    void limitedGrantRejectsWrongProcessInvalidCapacityAndDrainBeforeSubmission() {
        assertThrows(IllegalArgumentException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "two", LEASE, "tenant", 1));
        assertThrows(IllegalArgumentException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 0));
        service.ready = false;
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 1));
        assertEquals(0, service.mutations.get());
    }

    @Test
    void onlyCommittedRetirementCanReleaseASlot() {
        assertFalse(store.isQueryRetired("query"));
        var fresh = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        assertTrue(store.yield(fresh));
        assertTrue(service.original.hasYieldOwner());
        assertFalse(store.isQueryRetired("query"));
        var successor = store.claimExpired("coord", "one", LEASE, 1).get(0);
        assertFalse(store.releaseDrainedQuery(fresh, true));
        assertEquals(0, service.retirements.get());
        service.denial = ExecutionOwnerRejected.Reason.PROTECTED;
        assertFalse(store.releaseDrainedQuery(successor, true));
        assertTrue(service.original.hasRetireOwner());
        assertFalse(store.isQueryRetired("query"));
        service.denial = null;
        assertTrue(store.releaseDrainedQuery(successor, true));
        assertEquals(1, service.retirements.get());
        assertEquals(1, service.persisted.getRecoveryDrainState());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void protectedLocalRetirementWaitsForProofWithoutRepublishingOrRewriting() {
        var other = store.tryAcquire("other", "coord", "one", LEASE).orElseThrow();
        var fresh = store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 1)
                .orElseThrow().anchor();
        // Protection can be installed after the exact observation but before the first write.
        service.denial = ExecutionOwnerRejected.Reason.PROTECTED;
        assertFalse(store.releaseLocallyDrainedQuery(fresh));
        var blocked = service.original;
        assertTrue(blocked.hasRetireOwner());
        service.denial = null;
        service.retirementReady = false;
        for (int tick = 0; tick < 2; tick++) {
            int before = service.mutations.get();
            var renewed = store.renewOwned("coord", "one", LEASE);
            assertEquals(1, renewed.size());
            assertEquals(other.fencingToken(), renewed.get(0).fencingToken());
            assertEquals(before + 1, service.mutations.get());
            assertEquals(0, service.retirements.get());
            assertFalse(store.isQueryRetired("query"));
            assertThrows(IllegalStateException.class, () -> store.current("query"));
        }
        service.retirementReady = true;
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertEquals(1, service.retirements.get());
        assertEquals(0, service.yields.get());
        assertFalse(blocked.getOperationId().equals(service.original.getOperationId()));
        var expected = service.original.getRetireOwner().getExpected();
        assertEquals(fresh.fencingToken(), expected.getFencingToken());
        assertEquals(4, expected.getVersion());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void deferredRetirementCannotActOnStaleReadOrSuccessor() {
        var fresh = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.retirementReady = false;
        assertFalse(store.release(fresh));
        assertEquals(1, service.mutations.get());
        service.retirementReady = true;
        service.staleRead = true;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        service.staleRead = false;
        service.replaceAfterRenewal = true;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        service.replaceAfterRenewal = false;
        var successor = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(11, successor.fencingToken());
        assertEquals(0, service.retirements.get());
        assertEquals(0, service.yields.get());
        assertFalse(store.isQueryRetired("query"));
    }

    @Test
    void deferredReleaseWithMissingReceiptOnlyResolvesItsOriginal() {
        var fresh = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.retirementReady = false;
        assertFalse(store.release(fresh));
        service.retirementReady = true;
        service.loseRetirement = true;
        var query = observe(fresh);
        assertTrue(query.claimPhysicalCleanup(false));
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertFalse(query.status().drained());
        var original = service.original;
        assertTrue(original.hasRetireOwner());
        assertEquals(original, service.resolved);
        assertThrows(IllegalStateException.class, () -> store.renewOwned("coord", "one", LEASE));
        assertEquals(original, service.resolved);
        service.reply = Reply.LIVE;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.retirements.get());
        assertEquals(0, service.yields.get());
        assertEquals(3, service.lookups.get());
        assertTrue(query.status().drained());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void recoveredRetirementRemainsUnderTheRecoveryCallersControl() {
        var recovery = store.claimExpired("coord", "one", LEASE, 1).get(0);
        service.retirementReady = false;
        assertFalse(store.releaseDrainedQuery(recovery, false));
        service.retirementReady = true;
        var refreshed = store.renewOwned("coord", "one", LEASE).get(0);
        assertEquals(recovery.fencingToken(), refreshed.fencingToken());
        assertEquals(0, service.retirements.get());
        assertTrue(store.releaseDrainedQuery(refreshed, false));
        assertEquals(1, service.retirements.get());
    }

    @Test
    void unresolvedRetirementIsNotResubmittedOrReplacedByYield() {
        var anchor = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.reply = Reply.MISSING;
        assertThrows(IllegalStateException.class, () -> store.release(anchor));
        var original = service.original;
        assertTrue(original.hasRetireOwner());
        assertEquals(original, service.resolved);
        service.reply = Reply.LIVE;
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(2, service.lookups.get());
        assertEquals(original, service.resolved);
        assertEquals(1, service.retirements.get());
        assertEquals(0, service.yields.get());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void unknownChargedGrantIsRetiredOnlyAfterExactOriginalAndRenewal() {
        service.reply = Reply.MISSING;
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 1));
        assertThrows(IllegalStateException.class,
                () -> store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "tenant", 1));
        assertResolvedOnce();
        var original = service.original;
        assertEquals(0, service.retirements.get());
        assertFalse(store.isQueryRetired("query"));
        service.reply = Reply.LIVE;
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(original, service.resolved);
        assertEquals(1, service.acquisitions.get());
        assertEquals(0, service.yields.get());
        assertEquals(1, service.retirements.get());
        assertEquals(2, service.original.getRetireOwner().getExpected().getVersion());
        assertTrue(store.isQueryRetired("query"));
    }

    @Test
    void noProposalIfReadRacesDrain() {
        service.drainOnRead = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(0, service.mutations.get());
    }

    @Test
    void drainingAfterCommitCannotPublishFreshOrClaimedGrant() {
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        service.ready = true;
        assertThrows(IllegalStateException.class, () -> store.claimExpired("coord", "one", LEASE, 1));
        assertEquals(2, service.mutations.get());
    }

    @Test
    void newerRegistrationCannotUseTheOriginalReceiptDespiteTheSameProcessName() {
        service.replaceOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(1, service.mutations.get());
        assertEquals(OWNER, service.original.getOwner());
    }

    @Test
    void retirementDuringRenewalFencesTheReceiptAndSubsequentDispatch() {
        store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.retireOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.renewOwned("coord", "one", LEASE));
        assertThrows(IllegalStateException.class, () -> store.renewOwned("coord", "one", LEASE));
        assertEquals(2, service.mutations.get());
    }

    @Test
    void expiredHistoricalReplacementReceiptIsNotAnExecutionGrant() {
        service.previousOwner = true;
        service.reply = Reply.LOST;
        service.shift = LEASE.negated();
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(7, service.original.getReplaceExpired().getExpected().getFencingToken());
        assertResolvedOnce();
    }

    @Test
    void futureGrantCannotBeUsedEvenWithinFiveSecondsOfClockSkew() {
        service.shift = Duration.ofSeconds(4);
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(1, service.mutations.get());
    }

    @Test
    void expiryFencesWholeRosterButExistingWorkCanRenewDuringDrain() {
        assertEquals(1, store.claimExpired("coord", "one", LEASE, 1).size());
        // A historical renewal must have applied after the original acquisition.
        var older = service.persisted.getAnchor().toBuilder()
                .setAcquiredAt(OwnerService.at(Instant.now().minus(LEASE).minusSeconds(1)));
        service.persisted = service.persisted.toBuilder().setAnchor(older).build();
        service.staleClaim = true;
        service.shift = LEASE.negated();
        assertThrows(IllegalStateException.class, () -> store.claimExpired("coord", "one", LEASE, 1));
        service.ready = false;
        assertThrows(IllegalStateException.class, () -> store.renewOwned("coord", "one", LEASE));
        service.shift = Duration.ZERO;
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
    }

    @Test
    void statusAfterOriginalDeadlineSettlesReceiptWithoutAuthorizingDispatch() {
        service.reply = Reply.TIMEOUT;
        var failure = assertThrows(StatusRuntimeException.class,
                () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode());
        assertResolvedOnce();
        assertThrows(IllegalStateException.class, () -> store.current("query"));
    }

    @Test
    void missingReceiptLeavesOriginalUnresolvedAndPreventsResubmission() {
        service.reply = Reply.MISSING;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(9, service.persisted.getAnchor().getFencingToken());
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        assertResolvedOnce();
        var original = service.original;
        service.reply = Reply.LIVE;
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(2, service.lookups.get());
        assertEquals(original, service.resolved);
        assertEquals(1, service.acquisitions.get());
        assertEquals(1, service.yields.get());
    }

    @Test
    void unissuedLeaseUsesConditionalYieldWithoutLosingAnExistingRenewal() {
        var other = store.tryAcquire("other", "coord", "one", LEASE).orElseThrow();
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        assertEquals(0, service.yields.get());
        var renewed = store.renewOwned("coord", "one", LEASE);
        assertEquals(1, renewed.size());
        assertEquals(other.fencingToken(), renewed.get(0).fencingToken());
        assertEquals(1, service.yields.get());
        assertEquals("query", service.original.getExecutionId());
        var expected = service.original.getYieldOwner().getExpected();
        assertEquals(9, expected.getFencingToken());
        assertEquals(2, expected.getVersion());
        assertEquals("coord", expected.getOwnerId());
        assertEquals("one", expected.getOwnerIncarnation());
    }

    @Test
    void changedCurrentFenceCannotBeYieldedUsingTheOriginalReceipt() {
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        service.replaceAfterRenewal = true;
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(0, service.yields.get());
        assertThrows(IllegalStateException.class, () -> store.current("query"));
    }

    @Test
    void lateTakeoverCannotReleasePredecessorWork() {
        service.previousOwner = true;
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertEquals(1, service.persisted.getRecoveryDrainState());
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        assertEquals(0, service.yields.get());
    }

    private enum Takeover { REPLACE, CLAIM }
    private enum TakeoverChange { TOKEN, DRAIN, SAME_VERSION }

    @Test
    void undeliveredReplacementYieldsOnlyAfterALaterRenewal() {
        assertTakeoverYield(Takeover.REPLACE);
    }

    @Test
    void recoveredBatchReceiptYieldsOnlyAfterALaterRenewal() {
        assertTakeoverYield(Takeover.CLAIM);
    }

    private PersistedExecutionOwnership firstTakeoverRenewal(Takeover takeover) {
        var old = OwnerService.anchor(Instant.now().minus(LEASE).minusSeconds(1), 7).toBuilder()
                .setOwnerId("previous").setOwnerIncarnation("prior").build();
        service.inheritedWork = ExecutionCoordinatorWork.newBuilder().setToken(old.getFencingToken())
                .setDomainId("12345678-1234-4234-9234-123456789abc")
                .setIncarnationId(old.getOwnerIncarnation()).setExited(true).build();
        service.persisted = PersistedExecutionOwnership.newBuilder().setAnchor(old).setVersion(6)
                .setRecoveryDrainState(0).setRetired(false).setCoordinatorWork(service.inheritedWork).build();
        service.retirementReady = false;
        if (takeover == Takeover.REPLACE) {
            // The grant committed, but this process stopped admitting new work before delivery.
            service.drainOnMutation = true;
            assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
            assertTrue(service.original.hasReplaceExpired());
            assertEquals(6, service.original.getReplaceExpired().getExpected().getVersion());
            assertEquals(service.persisted, service.receipt.getAnchor());
        } else {
            // The first status read is inconclusive. Only the next tick obtains the exact receipt.
            service.reply = Reply.MISSING;
            assertThrows(IllegalStateException.class, () -> store.claimExpired("coord", "one", LEASE, 1));
            assertTrue(service.original.hasClaimExpired());
            assertResolvedOnce();
            assertEquals(List.of(service.persisted.getAnchor()), service.receipt.getClaimedExpired().getAnchorsList());
            service.reply = Reply.LIVE;
        }
        var original = service.original;
        var takeoverGrant = service.persisted.getAnchor();
        assertEquals(7, service.persisted.getVersion());
        assertEquals(1, service.persisted.getRecoveryDrainState());
        int reads = service.reads.get();
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(0, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(2, service.mutations.get());
        assertEquals(reads + 1, service.reads.get());
        assertTrue(service.original.hasRenewOwned());
        assertEquals(takeoverGrant.getFencingToken(), service.persisted.getAnchor().getFencingToken());
        assertEquals(takeoverGrant.getAcquiredAt(), service.persisted.getAnchor().getAcquiredAt());
        assertEquals(8, service.persisted.getVersion());
        assertEquals(1, service.persisted.getRecoveryDrainState());
        assertEquals(service.inheritedWork, service.persisted.getCoordinatorWork());
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        if (takeover == Takeover.CLAIM) {
            assertEquals(2, service.lookups.get());
            assertEquals(original, service.resolved);
        }
        return service.persisted;
    }

    private void assertTakeoverYield(Takeover takeover) {
        var first = firstTakeoverRenewal(takeover);
        int reads = service.reads.get();
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(reads + 1, service.reads.get());
        assertEquals(1, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(4, service.mutations.get());
        assertTrue(service.original.hasYieldOwner());
        assertEquals(first.getAnchor().getExecutionId(), service.original.getExecutionId());
        var expected = service.original.getYieldOwner().getExpected();
        assertEquals(first.getVersion() + 1, expected.getVersion());
        assertEquals(first.getAnchor().getFencingToken(), expected.getFencingToken());
        assertEquals(first.getAnchor().getOwnerId(), expected.getOwnerId());
        assertEquals(first.getAnchor().getOwnerIncarnation(), expected.getOwnerIncarnation());
        assertEquals(expected.getVersion() + 1, service.persisted.getVersion());
        assertEquals(first.getAnchor().getAcquiredAt(), service.persisted.getAnchor().getAcquiredAt());
        assertEquals(first.getCoordinatorWork(), service.persisted.getCoordinatorWork());
        assertEquals(1, service.persisted.getRecoveryDrainState());
        assertFalse(service.persisted.getRetired());
        assertTrue(store.current("query").isEmpty());
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(1, service.yields.get());
        assertEquals(0, service.retirements.get());
    }

    @ParameterizedTest
    @EnumSource(TakeoverChange.class)
    void changedTakeoverObservationCannotYieldOrRetire(TakeoverChange change) {
        var first = firstTakeoverRenewal(Takeover.CLAIM);
        int reads = service.reads.get();
        service.changeAtRead = change;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(reads + 1, service.reads.get());
        assertEquals(0, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(3, service.mutations.get());
        assertTrue(service.original.hasRenewOwned());
        assertEquals(first.getCoordinatorWork(), service.persisted.getCoordinatorWork());
        assertThrows(IllegalStateException.class, () -> store.current("query"));
    }

    @Test
    void missingTakeoverYieldReceiptNeverRetiresOrReplaysTheMutation() {
        var first = firstTakeoverRenewal(Takeover.CLAIM);
        service.loseYield = true;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        var original = service.original;
        assertTrue(original.hasYieldOwner());
        assertEquals(original, service.resolved);
        assertEquals(1, service.yields.get());
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        service.reply = Reply.LIVE;
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(original, service.resolved);
        assertTrue(store.current("query").isEmpty());
        assertEquals(1, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(first.getCoordinatorWork(), service.persisted.getCoordinatorWork());
    }

    @Test
    void yieldReceiptCannotDropOrRebindThePredecessorMarker() {
        var before = firstTakeoverRenewal(Takeover.REPLACE);
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertTrue(service.original.hasYieldOwner());
        var receipt = service.receipt;
        var released = receipt.getAnchor();
        var prior = before.toBuilder().setVersion(released.getVersion() - 1).build();
        var response = ExecutionOwnerMutationResponse.newBuilder();
        var missing = receipt.toBuilder().setAnchor(released.toBuilder().clearCoordinatorWork());
        var changed = receipt.toBuilder().setAnchor(released.toBuilder()
                .setCoordinatorWork(released.getCoordinatorWork().toBuilder().setIncarnationId("different")));
        assertThrows(IllegalStateException.class,
                () -> MetaExecutionGrants.requireReleased(response.setReceipt(missing).build(), prior));
        assertThrows(IllegalStateException.class,
                () -> MetaExecutionGrants.requireReleased(response.setReceipt(changed).build(), prior));
        MetaExecutionGrants.requireReleased(response.setReceipt(receipt).build(), prior);
    }

    @Test
    void undeliveredBatchPinsThenYieldsEachGrantWithinOneDeadlinePerTick() {
        var batch = new TakeoverBatch();
        service.batch = batch;
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.claimExpired("coord", "one", LEASE, 2));
        var claimed = Map.copyOf(batch.rows);
        assertEquals(2, claimed.size());
        assertEquals(2, service.receipt.getClaimedExpired().getAnchorsCount());
        assertEquals(0, service.reads.get());

        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(2, service.reads.get());
        assertEquals(0, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(2, service.mutations.get());
        batch.assertTickDeadline();
        claimed.forEach((id, prior) -> {
            assertEquals(prior.getVersion() + 1, batch.rows.get(id).getVersion());
            assertThrows(IllegalStateException.class, () -> store.current(id));
        });

        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
        assertEquals(4, service.reads.get());
        assertEquals(2, service.yields.get());
        assertEquals(0, service.retirements.get());
        assertEquals(5, service.mutations.get());
        assertEquals(0, service.lookups.get());
        batch.assertTickDeadline();
        assertEquals(List.of("claim-a", "claim-b"), batch.releases.stream()
                .map(ExecutionOwnerMutationRequest::getExecutionId).sorted().toList());
        for (var request : batch.releases) {
            var predecessor = claimed.get(request.getExecutionId());
            var grant = predecessor.getAnchor();
            var expected = request.getYieldOwner().getExpected();
            assertEquals(predecessor.getVersion() + 2, expected.getVersion());
            assertEquals(grant.getFencingToken(), expected.getFencingToken());
            assertEquals(grant.getOwnerId(), expected.getOwnerId());
            assertEquals(grant.getOwnerIncarnation(), expected.getOwnerIncarnation());
            var yielded = batch.rows.get(request.getExecutionId());
            assertEquals(expected.getVersion() + 1, yielded.getVersion());
            assertEquals(grant.getAcquiredAt(), yielded.getAnchor().getAcquiredAt());
            assertEquals(1, yielded.getRecoveryDrainState());
            assertFalse(yielded.getRetired());
            assertTrue(store.current(request.getExecutionId()).isEmpty());
        }
    }

    // Two expired executions with different versions share one real mTLS claim and renewal roster.
    private static final class TakeoverBatch {
        private final Map<String, PersistedExecutionOwnership> rows = new ConcurrentSkipListMap<>();
        private final List<ReadExecutionOwnershipRequest> reads = new CopyOnWriteArrayList<>();
        private final List<ExecutionOwnerMutationRequest> releases = new CopyOnWriteArrayList<>();
        private volatile AnchorInstant renewalDeadline;

        private void mutate(ExecutionOwnerMutationRequest request, ExecutionOwnerMutationReceipt.Builder result,
                Instant now) {
            if (request.hasClaimExpired()) {
                var grants = ExecutionClaimedExpired.newBuilder();
                for (String id : List.of("claim-a", "claim-b")) {
                    var grant = OwnerService.anchor(now, 8 + rows.size()).toBuilder().setExecutionId(id).build();
                    rows.put(id, PersistedExecutionOwnership.newBuilder().setAnchor(grant)
                            .setVersion(rows.isEmpty() ? 3 : 7).setRecoveryDrainState(1).setRetired(false).build());
                    grants.addAnchors(grant);
                }
                result.setClaimedExpired(grants);
            } else if (request.hasRenewOwned()) {
                renewalDeadline = request.getAbsoluteDeadline();
                reads.clear();
                var renewed = ExecutionRenewedOwned.newBuilder();
                var expiry = OwnerService.at(now.plus(LEASE));
                for (var entry : rows.entrySet()) {
                    var prior = entry.getValue();
                    var grant = prior.getAnchor().toBuilder().setExpiresAt(expiry).build();
                    rows.put(entry.getKey(), prior.toBuilder().setVersion(prior.getVersion() + 1)
                            .setAnchor(grant).build());
                    renewed.addAnchors(grant);
                }
                result.setRenewedOwned(renewed);
            } else {
                releases.add(request);
                var prior = rows.get(request.getExecutionId());
                var released = prior.toBuilder().setVersion(prior.getVersion() + 1).setRetired(request.hasRetireOwner())
                        .setAnchor(prior.getAnchor().toBuilder().setExpiresAt(OwnerService.at(now))).build();
                rows.put(request.getExecutionId(), released);
                result.setAnchor(released);
            }
        }

        private void assertTickDeadline() {
            assertEquals(List.of("claim-a", "claim-b"), reads.stream()
                    .map(ReadExecutionOwnershipRequest::getExecutionId).sorted().toList());
            var limit = reads.get(0).getAbsoluteDeadline();
            var cleanup = Instant.ofEpochSecond(limit.getEpochSecond(), limit.getNano());
            assertFalse(cleanup.isAfter(Instant.ofEpochSecond(renewalDeadline.getEpochSecond(),
                    renewalDeadline.getNano())));
            reads.forEach(read -> assertEquals(limit, read.getAbsoluteDeadline()));
            releases.forEach(release -> assertEquals(limit, release.getAbsoluteDeadline()));
        }
    }

    @Test
    void missingBatchReceiptCannotBeBypassedByReadingALiveIncumbent() {
        service.reply = Reply.MISSING;
        assertThrows(IllegalStateException.class, () -> store.claimExpired("coord", "one", LEASE, 1));
        assertThrows(IllegalStateException.class, () -> store.current("query"));
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        assertResolvedOnce();
        service.reply = Reply.LIVE;
        assertEquals(List.of(), store.renewOwned("coord", "one", LEASE));
        assertEquals(0, service.yields.get());
        assertEquals(2, service.lookups.get());
    }

    @Test
    void unknownConditionalYieldResolvesItsOriginalWithoutRepeatingTheMutation() {
        var other = store.tryAcquire("other", "coord", "one", LEASE).orElseThrow();
        service.drainOnMutation = true;
        assertThrows(IllegalStateException.class, () -> store.tryAcquire("query", "coord", "one", LEASE));
        service.loseYield = true;
        assertEquals(other.fencingToken(), store.renewOwned("coord", "one", LEASE).get(0).fencingToken());
        var originalYield = service.original;
        assertEquals(1, service.yields.get());
        assertEquals(originalYield, service.resolved);
        service.reply = Reply.LIVE;
        assertEquals(other.fencingToken(), store.renewOwned("coord", "one", LEASE).get(0).fencingToken());
        assertEquals(2, service.lookups.get());
        assertEquals(originalYield, service.resolved);
        assertEquals(1, service.yields.get());
    }

    @Test
    void explicitNoScopeSealSurvivesRenewalButNeverAuthorizesAnotherGrant() {
        var grant = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.ready = false; // Already accepted work can close during drain.
        store.markPending(grant);
        var expected = service.original.getSealShuffle().getExpected();
        assertEquals(grant.fencingToken(), expected.getFencingToken());
        assertEquals(service.persisted.getVersion() - 1, expected.getVersion());
        service.changeAtRead = TakeoverChange.SAME_VERSION;
        assertThrows(IllegalStateException.class, () -> store.completeWithoutScope(grant));
        service.changeAtRead = null;
        assertTrue(store.completeWithoutScope(grant));
        store.renewOwned("coord", "one", LEASE);
        assertTrue(store.completeWithoutScope(grant));
        assertThrows(IllegalStateException.class, () -> store.prepareProvenRecovery(grant));
        service.changeAtRead = TakeoverChange.TOKEN;
        assertThrows(IllegalStateException.class, () -> store.completeWithoutScope(grant));
        assertEquals(1, service.seals.get());
        assertEquals(0, service.lookups.get());
    }

    @Test
    void recoveryRequiresAnExitedPredecessorAndCannotUseTheFreshCleanupPath() {
        service.inheritedWork = ExecutionCoordinatorWork.newBuilder().setToken(7)
                .setDomainId("12345678-1234-4234-9234-123456789abc")
                .setIncarnationId("previous").setExited(true).build();
        var recovery = store.claimExpired("coord", "one", LEASE, 1).get(0);
        var original = service.persisted;
        assertThrows(IllegalStateException.class, () -> store.markPending(recovery));
        assertThrows(IllegalStateException.class, () -> store.completeWithoutScope(recovery));
        service.persisted = original.toBuilder().setCoordinatorWork(service.inheritedWork.toBuilder()
                .setToken(recovery.fencingToken()).setIncarnationId(recovery.ownerIncarnation())).build();
        assertThrows(IllegalStateException.class, () -> store.prepareProvenRecovery(recovery));
        assertEquals(0, service.seals.get());
        service.persisted = original;
        service.hasScope = true;
        assertTrue(store.prepareProvenRecovery(recovery));
        assertTrue(store.prepareProvenRecovery(recovery));
        assertEquals(1, service.seals.get());
    }

    @Test
    void lostSealResolvesOnlyItsOwnReceiptWhileTheRosterKeepsRenewing() {
        var grant = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.hasScope = true;
        service.hideSeal = true;
        assertThrows(IllegalStateException.class, () -> store.markPending(grant));
        var original = service.original;
        assertTrue(original.hasSealShuffle());
        assertEquals(original, service.resolved);
        assertThrows(IllegalStateException.class, () -> store.completeWithoutScope(grant));
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertEquals(original, service.resolved);
        service.hideSeal = false;
        assertEquals(1, store.renewOwned("coord", "one", LEASE).size());
        assertEquals(original, service.resolved);
        assertFalse(store.completeWithoutScope(grant));
        assertEquals(1, service.seals.get());
        assertEquals(3, service.lookups.get());
    }

    @Test
    void rejectedSealIsNeverCachedAsAnEmptyScope() {
        var grant = store.tryAcquire("query", "coord", "one", LEASE).orElseThrow();
        service.denial = ExecutionOwnerRejected.Reason.CONFLICT;
        assertThrows(IllegalStateException.class, () -> store.completeWithoutScope(grant));
        service.denial = null;
        service.hasScope = true;
        assertFalse(store.completeWithoutScope(grant));
        assertEquals(1, service.seals.get());
        assertEquals(3, service.mutations.get());
    }

    private void assertResolvedOnce() {
        assertEquals(1, service.mutations.get());
        assertEquals(1, service.lookups.get());
        assertEquals(service.original, service.resolved);
    }

    private enum Reply { LIVE, LOST, TIMEOUT, MISSING }
    private enum ExitChange { RENEW, JOINED, DOMAIN, TOKEN, VERSION, STALE_READ, TWICE, REGISTRATION }

    private enum WorkReply { LIVE, DROP_BEFORE_APPLY, HIDE_COMMITTED }

    private static final class OwnerService extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        private static final RaftLogId APPLIED = RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(10).build();
        private final CountDownLatch arrived = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private volatile HeldReply held;
        private volatile TakeoverBatch batch;
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger mutations = new AtomicInteger();
        private final AtomicInteger acquisitions = new AtomicInteger();
        private final AtomicInteger yields = new AtomicInteger();
        private final AtomicInteger retirements = new AtomicInteger();
        private final AtomicInteger exits = new AtomicInteger();
        private final AtomicInteger seals = new AtomicInteger();
        private volatile boolean hasScope;
        private volatile boolean hideSeal;
        private volatile ExecutionOwnerMutationReceipt sealReceipt;
        private volatile ExecutionOwnerRejected.Reason denial;
        private final AtomicInteger lookups = new AtomicInteger();
        private volatile Reply reply = Reply.LIVE;
        private volatile WorkReply workReply = WorkReply.LIVE;
        private volatile ExecutionOwnerMutationRequest pendingWork;
        private volatile ExecutionOwnerMutationReceipt workReceipt;
        private volatile boolean ready = true;
        private volatile boolean registered = true;
        private volatile CoordinatorProcessFence currentFence = OWNER;
        private volatile boolean drainOnRead;
        private volatile boolean drainOnMutation;
        private volatile boolean replaceOnMutation;
        private volatile boolean retireOnMutation;
        private volatile boolean previousOwner;
        private volatile boolean staleClaim;
        private volatile boolean replaceAfterRenewal;
        private volatile ExecutionCoordinatorWork inheritedWork;
        private volatile TakeoverChange changeAtRead;
        private volatile boolean renewBeforeReservation;
        private volatile ExitChange exitChange;
        private volatile boolean renewAfterExit;
        private final List<ExecutionOwnerMutationRequest> attemptedExits = new CopyOnWriteArrayList<>();
        private volatile ExecutionOwnerMutationRequest rejectedReservation;
        private volatile boolean loseYield;
        private volatile boolean loseRetirement;
        private volatile boolean retirementReady = true;
        private volatile boolean staleRead;
        private volatile boolean regressingLeader;
        private volatile boolean sameTickClose;
        private volatile CurrentExecutionAnchor other;
        private volatile PersistedExecutionOwnership persisted;
        private volatile Duration shift = Duration.ZERO;
        private volatile AnchorInstant readDeadline;
        private volatile ExecutionOwnerMutationRequest original;
        private volatile Boolean resumableShuffle;
        private volatile ExecutionOwnerMutationRequest resolved;
        private volatile ExecutionOwnerMutationReceipt receipt;

        @Override
        public void readExecutionOwnership(ReadExecutionOwnershipRequest request,
                StreamObserver<ReadExecutionOwnershipResponse> out) {
            reads.incrementAndGet();
            readDeadline = request.getAbsoluteDeadline();
            var now = Instant.now();
            var observation = ExecutionOwnershipObservation.newBuilder().setRoute(request.getRoute())
                    .setExecutionId(request.getExecutionId()).setObservedAt(at(now))
                    .setRetirementReady(false)
                    .setApplied(APPLIED.toBuilder().setIndex((staleRead ? 9 : 10) + mutations.get()));
            if (batch != null) {
                batch.reads.add(request);
                observation.setOwner(batch.rows.get(request.getExecutionId()));
            } else if (persisted != null && request.getExecutionId().equals(persisted.getAnchor().getExecutionId())) {
                if (resumableShuffle != null) observation.setResumableShuffle(resumableShuffle);
                var expiry = persisted.getAnchor().getExpiresAt();
                boolean live = Instant.ofEpochSecond(expiry.getEpochSecond(), expiry.getNano()).isAfter(now);
                boolean joined = !persisted.hasCoordinatorWork() || persisted.getCoordinatorWork().getExited();
                observation.setOwner(persisted).setRetirementReady(retirementReady && !persisted.getRetired()
                        && live && joined);
                if (changeAtRead != null) {
                    var selected = switch (changeAtRead) {
                        case TOKEN -> persisted.toBuilder().setAnchor(persisted.getAnchor().toBuilder()
                                .setFencingToken(persisted.getAnchor().getFencingToken() + 1)).build();
                        case DRAIN -> persisted.toBuilder().setRecoveryDrainState(2).build();
                        case SAME_VERSION -> persisted.toBuilder().setVersion(persisted.getVersion() - 1).build();
                    };
                    observation.setOwner(selected);
                }
            } else if (previousOwner) {
                observation.setOwner(PersistedExecutionOwnership.newBuilder().setVersion(1)
                        .setRecoveryDrainState(0).setRetired(false)
                        .setAnchor(anchor(now.minus(LEASE).minusSeconds(1), 7)));
            } else {
                observation.setMissing(CurrentAnchorAbsent.getDefaultInstance());
            }
            if (drainOnRead) ready = false;
            out.onNext(ReadExecutionOwnershipResponse.newBuilder().setObservation(observation).build());
            out.onCompleted();
        }

        @Override
        public void mutateExecutionOwner(ExecutionOwnerMutationRequest request,
                StreamObserver<ExecutionOwnerMutationResponse> out) {
            int revision = 10 + mutations.incrementAndGet();
            original = request;
            if (request.hasExitCoordinatorWork()) {
                attemptedExits.add(request);
                if (exitChange != null) {
                    var change = exitChange;
                    exitChange = change == ExitChange.TWICE ? ExitChange.RENEW : null;
                    if (change == ExitChange.JOINED) {
                        persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1)
                                .setCoordinatorWork(persisted.getCoordinatorWork().toBuilder().setExited(true)).build();
                    } else {
                        renew(at(Instant.now().plus(LEASE)));
                        if (change == ExitChange.TOKEN) {
                            persisted = persisted.toBuilder()
                                    .setAnchor(persisted.getAnchor().toBuilder().setFencingToken(11))
                                    .setCoordinatorWork(persisted.getCoordinatorWork().toBuilder().setToken(11)).build();
                        }
                        if (change == ExitChange.DOMAIN) {
                            persisted = persisted.toBuilder().setCoordinatorWork(persisted.getCoordinatorWork()
                                    .toBuilder().setDomainId("12345678-1234-4234-9234-123456789999")).build();
                        }
                        if (change == ExitChange.VERSION) {
                            persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1).build();
                        }
                        if (change == ExitChange.STALE_READ) staleRead = true;
                        if (change == ExitChange.REGISTRATION) registered = false;
                    }
                    out.onNext(ExecutionOwnerMutationResponse.newBuilder().setRejected(
                            ExecutionOwnerRejected.newBuilder().setReason(ExecutionOwnerRejected.Reason.CONFLICT)).build());
                    out.onCompleted();
                    return;
                }
            }
            if (request.hasReserveCoordinatorWork() && renewBeforeReservation) {
                renewBeforeReservation = false;
                rejectedReservation = request;
                renew(at(Instant.now().plus(LEASE)));
                out.onNext(ExecutionOwnerMutationResponse.newBuilder().setRejected(
                        ExecutionOwnerRejected.newBuilder().setReason(ExecutionOwnerRejected.Reason.CONFLICT)).build());
                out.onCompleted();
                return;
            }
            if (denial != null) {
                out.onNext(ExecutionOwnerMutationResponse.newBuilder()
                        .setRejected(ExecutionOwnerRejected.newBuilder().setReason(denial)).build());
                out.onCompleted();
                return;
            }
            var result = ExecutionOwnerMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(revision).setOwner(OWNER);
            if (request.hasAcquireQualityRead() || request.getAcquireFresh().hasTenantPermit()) {
                result.setPublicationRevision(7);
            }
            var now = Instant.now();
            var grant = anchor(now.plus(shift), 9);
            if (batch != null) {
                if (request.hasYieldOwner()) yields.incrementAndGet();
                if (request.hasRetireOwner()) retirements.incrementAndGet();
                batch.mutate(request, result, now);
                var issued = result.build();
                if (request.hasClaimExpired()) receipt = issued;
                if (drainOnMutation) ready = false;
                out.onNext(ExecutionOwnerMutationResponse.newBuilder().setReceipt(issued).build());
                out.onCompleted();
                return;
            }
            if (held != null && request.hasClaimExpired()) {
                result.setClaimedExpired(ExecutionClaimedExpired.getDefaultInstance());
            } else if (request.hasClaimExpired()) {
                if (staleClaim) {
                    grant = grant.toBuilder().setExecutionId("stale").setFencingToken(10).build();
                } else {
                    if (persisted != null) {
                        grant = grant.toBuilder().setFencingToken(persisted.getAnchor().getFencingToken() + 1).build();
                    }
                    persisted = PersistedExecutionOwnership.newBuilder()
                            .setVersion(persisted == null ? 2 : persisted.getVersion() + 1)
                            .setRecoveryDrainState(1).setRetired(false).setAnchor(grant).build();
                }
                result.setClaimedExpired(ExecutionClaimedExpired.newBuilder().addAnchors(grant));
            } else if (request.hasSealShuffle()) {
                seals.incrementAndGet();
                persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1).build();
                result.getShuffleSealedBuilder().setHasScope(hasScope);
                sealReceipt = result.build();
                if (hideSeal) {
                    out.onError(Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
            } else if (request.hasRenewOwned()) {
                result.setRenewedOwned(renew(grant.getExpiresAt()));
            } else if (request.hasReserveCoordinatorWork() || request.hasExitCoordinatorWork()) {
                if (workReply != WorkReply.LIVE) {
                    pendingWork = request;
                    if (workReply == WorkReply.DROP_BEFORE_APPLY) {
                        out.onError(Status.UNAVAILABLE.asRuntimeException());
                        return;
                    }
                }
                var action = request.hasReserveCoordinatorWork()
                        ? request.getReserveCoordinatorWork() : request.getExitCoordinatorWork();
                var work = ExecutionCoordinatorWork.newBuilder().setDomainId(action.getDomainId())
                        .setToken(action.getExpected().getFencingToken())
                        .setIncarnationId(action.getExpected().getOwnerIncarnation())
                        .setExited(request.hasExitCoordinatorWork());
                persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1)
                        .setCoordinatorWork(work).build();
                if (request.hasExitCoordinatorWork()) exits.incrementAndGet();
                result.setAnchor(persisted);
                if (request.hasExitCoordinatorWork() && renewAfterExit) {
                    // Same-tick renewal advances only the persisted version after the receipt was produced.
                    renew(persisted.getAnchor().getExpiresAt());
                }
            } else if (request.hasYieldOwner() || request.hasRetireOwner()) {
                if (request.hasRetireOwner()) retirements.incrementAndGet();
                else yields.incrementAndGet();
                if (request.hasYieldOwner() && loseYield || request.hasRetireOwner() && loseRetirement) {
                    reply = Reply.MISSING;
                }
                var expiry = sameTickClose ? persisted.getAnchor().getAcquiredAt() : at(now);
                persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1)
                        .setRetired(request.hasRetireOwner())
                        .setAnchor(persisted.getAnchor().toBuilder().setExpiresAt(expiry)).build();
                result.setAnchor(persisted);
            } else {
                acquisitions.incrementAndGet();
                boolean replace = request.hasReplaceExpired();
                if ("other".equals(request.getExecutionId())) {
                    grant = grant.toBuilder().setExecutionId("other").setFencingToken(8).build();
                    other = grant;
                }
                if (replace && persisted != null) {
                    grant = grant.toBuilder().setFencingToken(persisted.getAnchor().getFencingToken() + 1).build();
                }
                long version = replace ? request.getReplaceExpired().getExpected().getVersion() + 1 : 1;
                var next = PersistedExecutionOwnership.newBuilder().setVersion(version)
                        .setRecoveryDrainState(replace ? 1 : 0).setRetired(false).setAnchor(grant);
                if (request.hasAcquireQualityRead()) {
                    var read = request.getAcquireQualityRead();
                    next.setQueryTenant(read.getTenantId()).setQualityParent(ExecutionQualityParent.newBuilder()
                            .setExecutionId(read.getParentExecutionId()).setFencingToken(read.getParentFencingToken()));
                } else if (request.getAcquireFresh().hasTenantPermit()) {
                    next.setQueryTenant(request.getAcquireFresh().getTenantPermit().getTenantId());
                } else if (replace && persisted != null && persisted.hasQueryTenant()) {
                    next.setQueryTenant(persisted.getQueryTenant());
                    if (persisted.hasQualityParent()) next.setQualityParent(persisted.getQualityParent());
                }
                persisted = next.build();
                result.setAnchor(persisted);
            }
            if (inheritedWork != null && (request.hasReplaceExpired() || request.hasClaimExpired())) {
                persisted = persisted.toBuilder().setCoordinatorWork(inheritedWork).build();
                if (request.hasReplaceExpired()) result.setAnchor(persisted);
            }
            var issued = result.build();
            receipt = issued;
            if ((held == HeldReply.CLAIM && request.hasClaimExpired())
                    || (held == HeldReply.RETIRE && request.hasRetireOwner())
                    || (held == HeldReply.RENEW && request.hasRenewOwned())
                    || (held == HeldReply.RESERVE && request.hasReserveCoordinatorWork())) {
                arrived.countDown();
                try {
                    assertTrue(resume.await(6, TimeUnit.SECONDS), "Held mTLS response was never released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
            if (request.equals(pendingWork)) {
                // Retain the exact original receipt even after a successful process-wide renewal.
                workReceipt = issued;
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            if (drainOnMutation) ready = false;
            if (replaceOnMutation) currentFence = OWNER.toBuilder().setGeneration(2).setToken(2).build();
            if (retireOnMutation) registered = false;
            // Leave the first call open until its actual transport deadline. Only Resolve can return the receipt.
            if (reply == Reply.TIMEOUT) return;
            if (reply != Reply.LIVE) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(ExecutionOwnerMutationResponse.newBuilder().setReceipt(issued).build());
            out.onCompleted();
        }

        private ExecutionRenewedOwned renew(AnchorInstant expiry) {
            var renewed = ExecutionRenewedOwned.newBuilder();
            if (other != null) renewed.addAnchors(other.toBuilder().setExpiresAt(expiry));
            if (persisted != null && !persisted.getRetired() && yields.get() == 0) {
                var grant = persisted.getAnchor().toBuilder().setExpiresAt(expiry).build();
                var latest = replaceAfterRenewal ? grant.toBuilder().setFencingToken(11).build() : grant;
                persisted = persisted.toBuilder().setVersion(persisted.getVersion() + 1).setAnchor(latest).build();
                renewed.addAnchors(grant);
            }
            return renewed.build();
        }

        @Override
        public void resolveExecutionOwner(ResolveExecutionOwnerRequest request,
                StreamObserver<ResolveExecutionOwnerResponse> out) {
            lookups.incrementAndGet();
            var target = request.getOriginal();
            resolved = target;
            var result = ResolveExecutionOwnerResponse.newBuilder();
            boolean marker = target.equals(pendingWork);
            if (reply == Reply.MISSING || target.hasSealShuffle() && hideSeal
                    || marker && (workReply != WorkReply.LIVE || workReceipt == null)) {
                result.setMissing(ExecutionOwnerMissing.newBuilder().setOperationId(target.getOperationId())
                        .setIntentSha256(target.getIntentSha256()).setObservedAt(at(Instant.now()))
                        .setApplied(APPLIED.toBuilder().setNodeId(regressingLeader ? 2 : 1)
                                .setIndex((regressingLeader ? 9 : 10) + mutations.get())));
            } else {
                result.setReceipt(target.hasSealShuffle() ? sealReceipt : marker ? workReceipt : receipt);
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        private static CurrentExecutionAnchor anchor(Instant acquired, long token) {
            return CurrentExecutionAnchor.newBuilder().setExecutionId("query").setOwnerId("coord")
                    .setOwnerIncarnation("one").setFencingToken(token)
                    .setAcquiredAt(at(acquired)).setExpiresAt(at(acquired.plus(LEASE))).build();
        }

        private static AnchorInstant at(Instant time) {
            return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond())
                    .setNano(time.truncatedTo(ChronoUnit.MICROS).getNano()).build();
        }
    }
}
