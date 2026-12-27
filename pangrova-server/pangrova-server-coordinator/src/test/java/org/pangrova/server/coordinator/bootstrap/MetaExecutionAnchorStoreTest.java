package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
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
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.persistence.query.api.exception.TenantCapacityExceededException;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionClaimedExpired;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMissing;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionRenewedOwned;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises grant delivery through the real mTLS client with a controlled execution-owner peer. */
final class MetaExecutionAnchorStoreTest {
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/execution-owner/v1").toByteArray(), 1, 1, 1);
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
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), ROUTE.clusterIncarnation(),
                    ROUTE.groupId(), ca.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(), pin));
        }
        var owner = client.executionOwner(ROUTE, OWNER, 8);
        store = new MetaExecutionAnchorStore(() -> {
            if (!service.registered) throw new IllegalStateException("Coordinator retired");
            return new MetaExecutionAnchorStore.Authority(owner, service.currentFence, () -> {
                if (!service.ready) throw new IllegalStateException("Coordinator draining");
            });
        }, 8);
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

    @Test
    void limitedGrantUsesOneFreshOriginalAndRetirementUsesItsOwnFencedReceipt() {
        service.reply = Reply.LOST;
        var acquisition = store.tryAcquireLimitedQuery("query", "coord", "one", LEASE, "租户a", 3).orElseThrow();
        assertResolvedOnce();
        assertTrue(acquisition.publicationRevision().isEmpty());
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
        assertTrue(store.renewOwned("coord", "one", LEASE).isEmpty());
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

    private void assertResolvedOnce() {
        assertEquals(1, service.mutations.get());
        assertEquals(1, service.lookups.get());
        assertEquals(service.original, service.resolved);
    }

    private enum Reply { LIVE, LOST, TIMEOUT, MISSING }

    private static final class OwnerService extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        private static final RaftLogId APPLIED = RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(10).build();
        private final AtomicInteger mutations = new AtomicInteger();
        private final AtomicInteger acquisitions = new AtomicInteger();
        private final AtomicInteger yields = new AtomicInteger();
        private final AtomicInteger retirements = new AtomicInteger();
        private volatile ExecutionOwnerRejected.Reason denial;
        private final AtomicInteger lookups = new AtomicInteger();
        private volatile Reply reply = Reply.LIVE;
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
        private volatile boolean loseYield;
        private volatile boolean loseRetirement;
        private volatile boolean retirementReady = true;
        private volatile boolean staleRead;
        private volatile boolean sameTickClose;
        private volatile CurrentExecutionAnchor other;
        private volatile PersistedExecutionOwnership persisted;
        private volatile Duration shift = Duration.ZERO;
        private volatile AnchorInstant readDeadline;
        private volatile ExecutionOwnerMutationRequest original;
        private volatile ExecutionOwnerMutationRequest resolved;
        private volatile ExecutionOwnerMutationReceipt receipt;

        @Override
        public void readExecutionOwnership(ReadExecutionOwnershipRequest request,
                StreamObserver<ReadExecutionOwnershipResponse> out) {
            readDeadline = request.getAbsoluteDeadline();
            var now = Instant.now();
            var observation = ExecutionOwnershipObservation.newBuilder().setRoute(request.getRoute())
                    .setExecutionId(request.getExecutionId()).setObservedAt(at(now))
                    .setRetirementReady(false)
                    .setApplied(APPLIED.toBuilder().setIndex((staleRead ? 9 : 10) + mutations.get()));
            if (persisted != null && request.getExecutionId().equals(persisted.getAnchor().getExecutionId())) {
                var expiry = persisted.getAnchor().getExpiresAt();
                boolean live = Instant.ofEpochSecond(expiry.getEpochSecond(), expiry.getNano()).isAfter(now);
                observation.setOwner(persisted).setRetirementReady(retirementReady && !persisted.getRetired() && live);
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
            if (denial != null) {
                out.onNext(ExecutionOwnerMutationResponse.newBuilder()
                        .setRejected(ExecutionOwnerRejected.newBuilder().setReason(denial)).build());
                out.onCompleted();
                return;
            }
            var result = ExecutionOwnerMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(revision).setOwner(OWNER);
            var now = Instant.now();
            var grant = anchor(now.plus(shift), 9);
            if (request.hasClaimExpired()) {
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
            } else if (request.hasRenewOwned()) {
                result.setRenewedOwned(renew(grant.getExpiresAt()));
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
                persisted = PersistedExecutionOwnership.newBuilder().setVersion(version)
                        .setRecoveryDrainState(replace ? 1 : 0).setRetired(false).setAnchor(grant).build();
                result.setAnchor(persisted);
            }
            receipt = result.build();
            if (drainOnMutation) ready = false;
            if (replaceOnMutation) currentFence = OWNER.toBuilder().setGeneration(2).setToken(2).build();
            if (retireOnMutation) registered = false;
            // Leave the first call open until its actual transport deadline. Only Resolve can return the receipt.
            if (reply == Reply.TIMEOUT) return;
            if (reply != Reply.LIVE) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(ExecutionOwnerMutationResponse.newBuilder().setReceipt(receipt).build());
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
            resolved = request.getOriginal();
            var result = ResolveExecutionOwnerResponse.newBuilder();
            if (reply == Reply.MISSING) {
                result.setMissing(ExecutionOwnerMissing.newBuilder().setOperationId(original.getOperationId())
                        .setIntentSha256(original.getIntentSha256()).setObservedAt(at(Instant.now()))
                        .setApplied(APPLIED));
            } else {
                result.setReceipt(receipt);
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
