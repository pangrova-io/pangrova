package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMissing;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionRenewedOwned;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionOwnedLeaseCapacity;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwned;
import org.pangrova.protocol.meta.v1.ExecutionYieldedOwned;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionClaimedExpired;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual same-channel mutual TLS and independent Rust intent vectors; delayed apply fixture only, not Raft proof. */
final class ExecutionOwnerClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/execution-owner/v1").toByteArray(), 1, 1, 1);
    private static final CoordinatorProcessFence OWNER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coordinator").setIncarnation("one"))
            .setGeneration(1).setToken(1).build();

    @Test
    void exactRustAllSixStableIntentGoldens() {
        var request = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("op"))
                .setExecutionId("execution").setOwner(OWNER).setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        var previous = ExecutionExpectedOwner.newBuilder().setOwnerId("previous").setOwnerIncarnation("old")
                .setFencingToken(7).setVersion(3);
        var self = previous.clone().setOwnerId("coordinator").setOwnerIncarnation("one");
        assertDigest("af93353ad1c61fa6262be82c50d3a264532ecfe49e7d22b76ff14d84937e85bf",
                request.clone().setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(5000)).build());
        assertDigest("43bae4939ca6ece15148c08ad7967f7e6b8f8ccdce094d32a52c98019c59b888",
                request.clone().setReplaceExpired(ExecutionReplaceExpired.newBuilder().setExpected(previous)
                        .setLeaseMillis(5000)).build());
        assertDigest("70b5be1f28a4376e9bc308cf42ff62bc849af5b3078fc0cc62dff98aed0f0a32",
                request.clone().setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(self)).build());
        assertDigest("c7fd051a951bca50c2cef547b312b907bc6a185cf2d93d01ea99b6342a9a5d1a",
                request.clone().clearExecutionId().setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000))
                        .build());
        assertDigest("6203ccf687408619aa515397f4b176ed3923266556849e3af670d186db2e338a",
                request.clone().clearExecutionId().setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build());
        assertDigest("e728dcf462651e773606160bf4f1b7320868685125727fe766cf2ff97b913fd6",
                request.clone().clearExecutionId().setClaimExpired(
                        ExecutionClaimExpired.newBuilder().setLeaseMillis(5000).setMaxBatch(3)).build());
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                .setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                .clearExecutionId().setClaimExpired(
                        ExecutionClaimExpired.newBuilder().setLeaseMillis(5000)).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                .clearExecutionId().setClaimExpired(
                        ExecutionClaimExpired.newBuilder().setLeaseMillis(5000).setMaxBatch(0)).build()));
    }

    @Test
    void tenantAndRetirementIntentVectorsBindUtf8AndExpectedOwner() {
        var request = action("execution").toBuilder().setOwner(OWNER)
                .setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        var permit = ExecutionTenantPermit.newBuilder().setTenantId("租户a").setMaxConcurrentQueries(3);
        var acquire = request.getAcquireFresh().toBuilder().setTenantPermit(permit);
        assertDigest("8dda656223336918e837868c5c33120f81046eb513ee9052acc697b92e7b87d6",
                request.clone().setAcquireFresh(acquire).build());
        assertDigest("d83a6aab4cde8b703e52d0c7e337efbf9e2bb8770868063b9b7313f7251d02fe",
                request.clone().setRetireOwner(retire()).build());
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                .setRetireOwner(ExecutionRetireOwner.getDefaultInstance()).build()));
        for (String id : List.of("", " tenant", "tenant\u00a0", "\u2007tenant", "tenant\u202f",
                "x\ny", "x" + Character.MIN_HIGH_SURROGATE,
                "x".repeat(129), "租".repeat(43))) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                    .setAcquireFresh(acquire.clone().setTenantPermit(permit.clone().setTenantId(id))).build()));
        }
        for (var invalid : List.of(permit.clone().clearMaxConcurrentQueries(),
                permit.clone().setMaxConcurrentQueries(0), permit.clone().setMaxConcurrentQueries(Integer.MIN_VALUE))) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                    .setAcquireFresh(acquire.clone().setTenantPermit(invalid)).build()));
        }
        permit.setTenantId("租".repeat(42) + "xx").setMaxConcurrentQueries(Integer.MAX_VALUE);
        assertEquals(32, ExecutionOwnerIntentCodec.digest(
                request.setAcquireFresh(acquire.setTenantPermit(permit)).build()).size());
    }

    private static ExecutionRetireOwner retire() {
        return ExecutionRetireOwner.newBuilder().setExpected(ExecutionExpectedOwner.newBuilder()
                .setOwnerId("coordinator").setOwnerIncarnation("one").setFencingToken(7).setVersion(3)).build();
    }

    @Test
    void actualTlsKnownMissingDoesNotCloseUnknownOriginalThenDelayedReceiptResolves() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            org.junit.jupiter.api.Assertions.assertSame(client, fixture.client.executionOwner(ROUTE, OWNER, 8));
            var op = client.begin(action("execution"), deadline());
            fixture.service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, op::submit).getStatus().getCode());
            assertTrue(op.unresolved());
            assertTrue(op.resolve(deadline()).hasMissing());
            assertTrue(op.unresolved());
            assertThrows(IllegalStateException.class, op::submit);
            var alternate = client.begin(action("execution").toBuilder()
                    .setOperationId(ByteString.copyFromUtf8("alternate")).build(), deadline());
            assertThrows(IllegalStateException.class, alternate::submit);
            var bulk = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("bulk")).setRenewOwned(
                            ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build(), deadline());
            assertThrows(IllegalStateException.class, bulk::submit);
            assertEquals(1, fixture.service.mutations);
            fixture.service.delayed = true;
            assertEquals(op.original(), fixture.service.original);
            assertTrue(op.resolve(deadline()).hasReceipt());
            assertFalse(op.unresolved());
            assertEquals(1, fixture.service.mutations);
            assertThrows(IllegalStateException.class, () -> op.resolve(deadline()));
        }
    }

    @Test
    void actualTlsExpiredPersistedOwnerTrueAbsenceUnavailableAndExactBulkOwner() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var missing = client.read("execution", deadline());
            assertTrue(missing.getObservation().hasMissing());
            fixture.service.readMode = 1;
            var expired = client.read("execution", deadline()).getObservation().getOwner();
            assertEquals(3, expired.getVersion());
            assertEquals(expired.getAnchor().getAcquiredAt(), expired.getAnchor().getExpiresAt());
            fixture.service.readMode = 2;
            assertTrue(client.read("execution", deadline()).hasUnavailable());
            fixture.service.readMode = 3;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
            fixture.service.readMode = 0;
            var renew = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("renew"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build();
            var receipt = client.begin(renew, deadline()).submit().getReceipt();
            assertEquals(OWNER, receipt.getOwner());
            assertEquals(0, receipt.getRenewedOwned().getAnchorsCount());
            fixture.service.bulkMode = 1;
            var capacity = client.begin(renew.toBuilder().setOperationId(ByteString.copyFromUtf8("capacity")).build(),
                    deadline()).submit().getReceipt();
            assertTrue(capacity.hasOwnedLeaseCapacity());
            fixture.service.bulkMode = 2;
            var bad = client.begin(renew.toBuilder().setOperationId(ByteString.copyFromUtf8("foreign")).build(),
                    deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, bad::submit)
                    .getStatus().getCode());
            assertTrue(bad.unresolved());
            assertThrows(IllegalStateException.class, () -> fixture.client.executionOwner(
                    ROUTE, OWNER.toBuilder().setToken(2).build(), 8));
        }
    }

    @Test
    void actualTlsRetirementRequiresExplicitConsistentPersistence() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            for (int mode : List.of(4, 5, 6, 7)) {
                fixture.service.readMode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("execution", deadline())).getStatus().getCode());
            }
            fixture.service.readMode = 1;
            fixture.service.fault = Fault.OMIT_RETIRED;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
            var absent = client.begin(action("absent"), deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    absent::submit).getStatus().getCode());
            assertTrue(absent.unresolved());
            fixture.service.fault = Fault.RETIRED_LIVE;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
            fixture.service.fault = Fault.INVERT_RETIRED;
            var falseRetirement = client.begin(action("retire").toBuilder().setRetireOwner(retire()).build(),
                    deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    falseRetirement::submit).getStatus().getCode());
            assertTrue(falseRetirement.unresolved());
            var falseYield = client.begin(action("yield").toBuilder().setYieldOwner(ExecutionYieldOwner.newBuilder()
                    .setExpected(retire().getExpected())).build(), deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    falseYield::submit).getStatus().getCode());
            assertTrue(falseYield.unresolved());
            fixture.service.fault = Fault.TENANT_DENIAL;
            var unrelated = client.begin(action("ordinary"), deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    unrelated::submit).getStatus().getCode());
            assertTrue(unrelated.unresolved());
        }
    }

    @Test
    void actualTlsDuplicateBulkRosterCannotPublish() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.service.bulkMode = 3;
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var renew = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("duplicate"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build();
            var duplicate = client.begin(renew, deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, duplicate::submit)
                    .getStatus().getCode());
            assertTrue(duplicate.unresolved());
        }
    }

    @Test
    void actualTlsUnknownBulkBlocksEveryIndividualUntilExactDelayedReceipt() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var bulk = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("bulk")).setRenewOwned(
                            ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build(), deadline());
            fixture.service.lose = true;
            assertThrows(StatusRuntimeException.class, bulk::submit);
            assertTrue(bulk.resolve(deadline()).hasMissing());
            var individual = client.begin(action("another"), deadline());
            assertThrows(IllegalStateException.class, individual::submit);
            assertTrue(bulk.unresolved());
            assertEquals(1, fixture.service.mutations);
            fixture.service.delayed = true;
            assertTrue(bulk.resolve(deadline()).getReceipt().hasRenewedOwned());
            assertFalse(bulk.unresolved());
            assertTrue(individual.submit().hasReceipt());
            assertEquals(2, fixture.service.mutations);
        }
    }

    @Test
    void actualTlsExactAcquisitionReplacementAndYieldAndWrongDurationRejected() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            assertTrue(client.begin(action("fresh"), deadline()).submit().hasReceipt());
            var expected = ExecutionExpectedOwner.newBuilder().setOwnerId("previous").setOwnerIncarnation("old")
                    .setFencingToken(7).setVersion(3);
            var replace = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("replace"))
                    .setExecutionId("expired").setReplaceExpired(ExecutionReplaceExpired.newBuilder()
                            .setExpected(expected).setLeaseMillis(5000)).build();
            var replaced = client.begin(replace, deadline()).submit().getReceipt().getAnchor();
            assertEquals(4, replaced.getVersion());
            assertTrue(replaced.getAnchor().getFencingToken() > expected.getFencingToken());
            var yielded = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("yield")).setExecutionId("expired")
                    .setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(expected.clone()
                            .setOwnerId("coordinator").setOwnerIncarnation("one")
                            .setFencingToken(replaced.getAnchor().getFencingToken()).setVersion(replaced.getVersion())))
                    .build(), deadline()).submit().getReceipt().getAnchor();
            assertEquals(5, yielded.getVersion());
            fixture.service.badDuration = true;
            var bad = client.begin(action("bad-duration"), deadline());
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, bad::submit).getStatus().getCode());
            assertTrue(bad.unresolved());
        }
    }

    @Test
    void actualTlsAtomicYieldZeroCountCapacityAndMalformedCount() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var action = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("yield-all"))
                    .setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build();
            var zero = client.begin(action, deadline()).submit().getReceipt().getYieldedOwned();
            assertTrue(zero.hasCount());
            assertEquals(0, zero.getCount());
            fixture.service.bulkMode = 1;
            assertTrue(client.begin(action.toBuilder().setOperationId(ByteString.copyFromUtf8("capacity")).build(),
                    deadline()).submit().getReceipt().hasOwnedLeaseCapacity());
            fixture.service.bulkMode = 4;
            var invalid = client.begin(action.toBuilder().setOperationId(ByteString.copyFromUtf8("missing-count"))
                    .build(), deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, invalid::submit)
                    .getStatus().getCode());
            assertTrue(invalid.unresolved());
        }
    }

    @Test
    void actualTlsClaimExpiredUnknownBlocksAllBulkAndIndividualUntilExactKnownReceipt() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var action = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("claim"))
                    .setClaimExpired(ExecutionClaimExpired.newBuilder().setLeaseMillis(5000).setMaxBatch(3)).build();
            assertThrows(IllegalArgumentException.class, () -> client.begin(action.toBuilder()
                    .setClaimExpired(ExecutionClaimExpired.newBuilder().setLeaseMillis(5000).setMaxBatch(9))
                    .build(), deadline()));
            var claim = client.begin(action, deadline());
            fixture.service.lose = true;
            assertThrows(StatusRuntimeException.class, claim::submit);
            assertTrue(claim.resolve(deadline()).hasMissing());
            var another = client.begin(action("another"), deadline());
            var yield = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("yield")).setYieldOwned(ExecutionYieldOwned.getDefaultInstance())
                    .build(), deadline());
            assertThrows(IllegalStateException.class, another::submit);
            assertThrows(IllegalStateException.class, yield::submit);
            assertEquals(1, fixture.service.mutations);
            fixture.service.delayed = true;
            var actual = claim.resolve(deadline()).getReceipt().getClaimedExpired();
            assertEquals(2, actual.getAnchorsCount());
            assertEquals("a", actual.getAnchors(0).getExecutionId());
            assertEquals("b", actual.getAnchors(1).getExecutionId());
            assertFalse(claim.unresolved());
            assertTrue(yield.submit().hasReceipt());
            assertEquals(2, fixture.service.mutations);
            fixture.service.bulkMode = 4;
            var invalid = client.begin(action.toBuilder().setOperationId(ByteString.copyFromUtf8("bad-grant")).build(),
                    deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, invalid::submit)
                    .getStatus().getCode());
            assertTrue(invalid.unresolved());
        }
    }

    @Test
    void actualTlsDistinctExecutionIdsCannotReuseOneGlobalTokenInBulkRoster() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            fixture.service.bulkMode = 5;
            var request = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("claim"))
                    .setClaimExpired(ExecutionClaimExpired.newBuilder().setLeaseMillis(5000).setMaxBatch(3)).build();
            var invalid = client.begin(request, deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, invalid::submit)
                    .getStatus().getCode());
            assertTrue(invalid.unresolved());
        }
    }

    private static void assertDigest(String expected, ExecutionOwnerMutationRequest request) {
        assertEquals(expected, HexFormat.of().formatHex(ExecutionOwnerIntentCodec.digest(request).toByteArray()));
    }

    private static ExecutionOwnerMutationRequest action(String id) {
        return ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("op"))
                .setExecutionId(id).setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(5000)).build();
    }

    private static Instant now() { return Instant.now().truncatedTo(ChronoUnit.MICROS); }
    private static Instant deadline() { return now().plusSeconds(8); }
    private static AnchorInstant at(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }

    private enum Fault { NONE, OMIT_RETIRED, RETIRED_LIVE, INVERT_RETIRED, TENANT_DENIAL }

    private static final class Service extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        volatile boolean lose;
        volatile boolean delayed;
        volatile int readMode;
        volatile int bulkMode;
        volatile boolean badDuration;
        volatile Fault fault = Fault.NONE;
        int mutations;
        ExecutionOwnerMutationRequest original;
        ExecutionOwnerMutationReceipt receipt;

        @Override public void readExecutionOwnership(ReadExecutionOwnershipRequest request,
                StreamObserver<ReadExecutionOwnershipResponse> out) {
            var response = ReadExecutionOwnershipResponse.newBuilder();
            var observation = ExecutionOwnershipObservation.newBuilder().setRoute(request.getRoute())
                    .setExecutionId(request.getExecutionId()).setApplied(log(10)).setObservedAt(at(now()))
                    .setRetirementReady(false);
            switch (readMode) {
                case 1, 6, 7 -> {
                    Instant past = now().minusSeconds(5);
                    boolean live = fault == Fault.RETIRED_LIVE;
                    var owner = PersistedExecutionOwnership.newBuilder().setVersion(3).setRecoveryDrainState(1)
                            .setRetired(live).setAnchor(anchor(request.getExecutionId(), past,
                                    live ? now().plusSeconds(5) : past));
                    if (fault == Fault.OMIT_RETIRED) owner.clearRetired();
                    if (readMode == 6) owner.setRetired(true);
                    if (readMode == 6 || readMode == 7) observation.setRetirementReady(true);
                    observation.setOwner(owner);
                    response.setObservation(observation);
                }
                case 4 -> response.setObservation(observation.clearRetirementReady()
                        .setMissing(CurrentAnchorAbsent.getDefaultInstance()));
                case 5 -> response.setObservation(observation.setRetirementReady(true)
                        .setMissing(CurrentAnchorAbsent.getDefaultInstance()));
                case 3 -> response.setObservation(observation.setApplied(log(0))
                        .setMissing(CurrentAnchorAbsent.getDefaultInstance()));
                case 2 -> response.setUnavailable(CurrentAnchorUnavailable.newBuilder()
                        .setReason(CurrentAnchorUnavailable.Reason.NO_QUORUM));
                default -> response.setObservation(observation.setMissing(CurrentAnchorAbsent.getDefaultInstance()));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private static CurrentExecutionAnchor anchor(String id, Instant acquired, Instant expires) {
            return CurrentExecutionAnchor.newBuilder().setExecutionId(id).setOwnerId("coordinator")
                    .setOwnerIncarnation("one").setFencingToken(9).setAcquiredAt(at(acquired)).setExpiresAt(at(expires))
                    .build();
        }

        @Override public synchronized void mutateExecutionOwner(ExecutionOwnerMutationRequest request,
                StreamObserver<ExecutionOwnerMutationResponse> out) {
            mutations++;
            original = request;
            assertEquals(ExecutionOwnerIntentCodec.digest(request), request.getIntentSha256());
            assertEquals(OWNER, request.getOwner());
            if (fault == Fault.TENANT_DENIAL) {
                out.onNext(ExecutionOwnerMutationResponse.newBuilder().setRejected(ExecutionOwnerRejected.newBuilder()
                        .setReason(ExecutionOwnerRejected.Reason.TENANT_CAPACITY)).build());
                out.onCompleted();
                return;
            }
            var result = ExecutionOwnerMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(11).setOwner(OWNER);
            if (request.hasRenewOwned()) {
                switch (bulkMode) {
                    case 1 -> result.setOwnedLeaseCapacity(ExecutionOwnedLeaseCapacity.getDefaultInstance());
                    case 2 -> result.setRenewedOwned(ExecutionRenewedOwned.getDefaultInstance())
                            .setOwner(OWNER.toBuilder().setToken(2));
                    case 3 -> {
                        var a = anchor("duplicate", now(), now().plusSeconds(5));
                        result.setRenewedOwned(ExecutionRenewedOwned.newBuilder().addAnchors(a).addAnchors(a));
                    }
                    default -> result.setRenewedOwned(ExecutionRenewedOwned.getDefaultInstance());
                }
            } else if (request.hasYieldOwned()) {
                if (bulkMode == 1) {
                    result.setOwnedLeaseCapacity(ExecutionOwnedLeaseCapacity.getDefaultInstance());
                } else if (bulkMode == 4) {
                    result.setYieldedOwned(ExecutionYieldedOwned.getDefaultInstance());
                } else {
                    result.setYieldedOwned(ExecutionYieldedOwned.newBuilder().setCount(0));
                }
            } else if (request.hasClaimExpired()) {
                Instant acquired = now();
                long duration = request.getClaimExpired().getLeaseMillis();
                Instant expires = acquired.plusMillis(bulkMode == 4 ? duration + 1 : duration);
                var first = anchor("a", acquired, expires);
                var second = anchor("b", acquired, expires).toBuilder().setFencingToken(bulkMode == 5 ? 9 : 10);
                result.setClaimedExpired(ExecutionClaimedExpired.newBuilder().addAnchors(first).addAnchors(second));
            } else {
                Instant acquired = now();
                boolean retired = request.hasRetireOwner();
                var persisted = PersistedExecutionOwnership.newBuilder()
                        .setRetired(fault == Fault.INVERT_RETIRED ? !retired : retired);
                if (fault == Fault.OMIT_RETIRED) persisted.clearRetired();
                if (request.hasAcquireFresh()) {
                    long lease = request.getAcquireFresh().getLeaseMillis();
                    persisted.setVersion(1).setRecoveryDrainState(0).setAnchor(anchor(request.getExecutionId(),
                            acquired, acquired.plusMillis(badDuration ? lease + 1 : lease)));
                } else if (request.hasReplaceExpired()) {
                    var old = request.getReplaceExpired().getExpected();
                    persisted.setVersion(old.getVersion() + 1).setRecoveryDrainState(1)
                            .setAnchor(anchor(request.getExecutionId(), acquired,
                                    acquired.plusMillis(request.getReplaceExpired().getLeaseMillis()))
                                    .toBuilder().setFencingToken(old.getFencingToken() + 1));
                } else {
                    var old = retired ? request.getRetireOwner().getExpected() : request.getYieldOwner().getExpected();
                    persisted.setVersion(old.getVersion() + 1).setRecoveryDrainState(1)
                            .setAnchor(anchor(request.getExecutionId(), acquired, acquired)
                                    .toBuilder().setFencingToken(old.getFencingToken()));
                }
                result.setAnchor(persisted);
            }
            receipt = result.build();
            if (lose) {
                lose = false;
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(ExecutionOwnerMutationResponse.newBuilder().setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override public synchronized void resolveExecutionOwner(ResolveExecutionOwnerRequest request,
                StreamObserver<ResolveExecutionOwnerResponse> out) {
            assertEquals(original, request.getOriginal());
            var response = ResolveExecutionOwnerResponse.newBuilder();
            if (delayed) response.setReceipt(receipt);
            else response.setMissing(ExecutionOwnerMissing.newBuilder().setOperationId(original.getOperationId())
                    .setIntentSha256(original.getIntentSha256()).setApplied(log(10)).setObservedAt(at(now())));
            out.onNext(response.build());
            out.onCompleted();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority ca;
        final io.grpc.Server server;
        final MetaClient client;
        final Service service = new Service();

        Fixture() throws Exception {
            ca = new TestTlsAuthority(temporary);
            var serverIdentity = ca.issue("meta", "localhost", false);
            var clientIdentity = ca.issue("coordinator", "localhost", false);
            String leaf = fingerprint(clientIdentity.certificateChain());
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(ca.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).intercept(new ServerInterceptor() {
                        @Override public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call,
                                Metadata metadata, ServerCallHandler<Q, S> next) {
                            try {
                                var tls = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
                                String peer = Sha256Digests.sha256Hex(tls.getPeerCertificates()[0].getEncoded());
                                if (!leaf.equals(peer)) throw new IllegalArgumentException("Wrong actor leaf");
                                return next.startCall(call, metadata);
                            } catch (Exception denied) {
                                call.close(Status.PERMISSION_DENIED, new Metadata());
                                return new ServerCall.Listener<>() {};
                            }
                        }
                    }).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), new byte[]{1}, new byte[]{2},
                    ca.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override public void close() throws Exception {
            try {
                client.close();
            } finally {
                try {
                    server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    ca.close();
                }
            }
        }
    }

    private static String fingerprint(Path cert) throws Exception {
        try (var input = Files.newInputStream(cert)) {
            return Sha256Digests.sha256Hex(
                    CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }
}
