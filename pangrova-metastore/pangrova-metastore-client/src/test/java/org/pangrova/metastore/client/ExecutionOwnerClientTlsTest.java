package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Context;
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
import org.pangrova.protocol.meta.v1.ClosedScheduledQuality;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionAcquireLeadership;
import org.pangrova.protocol.meta.v1.ExecutionAcquireQualityRead;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionClaimedExpired;
import org.pangrova.protocol.meta.v1.ExecutionCloseExpiredScheduledQuality;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWorkAction;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnedLeaseCapacity;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMissing;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.ExecutionQualityParent;
import org.pangrova.protocol.meta.v1.ExecutionReleaseLeadership;
import org.pangrova.protocol.meta.v1.ExecutionRenewLeadership;
import org.pangrova.protocol.meta.v1.ExecutionRenewOwned;
import org.pangrova.protocol.meta.v1.ExecutionRenewedOwned;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionSealShuffle;
import org.pangrova.protocol.meta.v1.ExecutionShuffleSealed;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwned;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.ExecutionYieldedOwned;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;
import org.pangrova.protocol.meta.v1.LeadershipTerm;
import org.pangrova.protocol.meta.v1.LeadershipTermObservation;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ReadLeadershipTermRequest;
import org.pangrova.protocol.meta.v1.ReadLeadershipTermResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;
import org.pangrova.protocol.meta.v1.ScheduledQualityCursor;
import org.pangrova.protocol.meta.v1.ScheduledQualityPage;
import org.pangrova.protocol.meta.v1.ScheduledQualityScan;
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
    private static final String WORK_DOMAIN = "12345678-1234-4234-9234-123456789abc";
    private static final String OTHER_DOMAIN = "12345678-1234-4234-9234-123456789abd";
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/execution-owner/v1").toByteArray(), 1, 1, 1);
    private static final CoordinatorProcessFence OWNER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coordinator").setIncarnation("one"))
            .setGeneration(1).setToken(1).build();

    @Test
    void tenantEncodingRejectsMissingIdentityBeforeCreatingAnIntent() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> ExecutionOwnerIntentCodec.tenantIdBytes(null));
    }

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

    private static ExecutionAcquireQualityRead.Builder qualityRead() {
        return ExecutionAcquireQualityRead.newBuilder().setParentExecutionId("parent").setParentFencingToken(7)
                .setTenantId("租户a").setLeaseMillis(5000);
    }

    @Test
    void exactQualityIntentBindsOriginalParentTokenTenantAndDuration() {
        var request = action("execution").toBuilder().setOwner(OWNER)
                .setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        assertDigest("7a6c053de17175425aeec9b0aab9d0165db0dc002d912f4800c4445a24a3481d",
                request.clone().setAcquireQualityRead(qualityRead()).build());
        for (var malformed : List.of(qualityRead().clearParentExecutionId(),
                qualityRead().setParentExecutionId("execution"),
                qualityRead().setParentExecutionId(AnchorIdentity.ROOT_RECOVERY_EXECUTION),
                qualityRead().clearParentFencingToken(), qualityRead().setParentFencingToken(-1),
                qualityRead().setParentFencingToken(0), qualityRead().clearTenantId(),
                qualityRead().setTenantId("租".repeat(43)), qualityRead().clearLeaseMillis(),
                qualityRead().setLeaseMillis(0), qualityRead().setLeaseMillis(-1))) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                    request.clone().setAcquireQualityRead(malformed).build()));
        }
    }

    @Test
    void lostQualityGrantRequiresTheExactChildAndCannotAcquireCoordinatorWork() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            var op = client.begin(action("execution").toBuilder().setAcquireQualityRead(qualityRead()).build(),
                    deadline());
            var parent = ExecutionQualityParent.newBuilder().setExecutionId("parent").setFencingToken(7);
            Instant start = now().minusSeconds(12);
            var anchor = Service.anchor("execution", start, start.plusSeconds(5));
            var row = PersistedExecutionOwnership.newBuilder().setVersion(1).setRecoveryDrainState(0)
                    .setRetired(false).setAnchor(anchor).setQueryTenant("租户a").setQualityParent(parent).build();
            service.workReceipt = row;
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, op::submit)
                    .getStatus().getCode());
            var exact = service.receipt;
            service.delayed = true;
            assertTrue(exact.hasPublicationRevision());
            assertEquals(0, exact.getPublicationRevision());
            for (var invalid : List.of(exact.toBuilder().clearPublicationRevision(),
                    exact.toBuilder().setPublicationRevision(exact.getAppliedRevision()),
                    exact.toBuilder().setPublicationRevision(-1))) {
                service.receipt = invalid.build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> op.resolve(deadline())).getStatus().getCode());
                assertTrue(op.unresolved());
            }
            for (var changed : List.of(row.toBuilder().clearQueryTenant(), row.toBuilder().setQueryTenant("other"),
                    row.toBuilder().clearQualityParent(), row.toBuilder().setVersion(2),
                    row.toBuilder().setRecoveryDrainState(1), row.toBuilder().setRetired(true),
                    row.toBuilder().setQualityParent(parent.clone().setExecutionId("other")),
                    row.toBuilder().setQualityParent(parent.clone().setFencingToken(6)),
                    row.toBuilder().setAnchor(anchor.toBuilder().setFencingToken(7)),
                    row.toBuilder().setAnchor(anchor.toBuilder().setExpiresAt(at(start.plusMillis(5001)))))) {
                service.receipt = exact.toBuilder().setAnchor(changed).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> op.resolve(deadline())).getStatus().getCode());
                assertTrue(op.unresolved());
            }
            service.receipt = exact;
            assertEquals(row, op.resolve(deadline()).getReceipt().getAnchor());
            assertEquals(1, service.mutations);
            assertThrows(IllegalStateException.class, op::submit);
            var marker = workRow(start, start.plusSeconds(5), false).getCoordinatorWork();
            for (var malformed : List.of(row.toBuilder().setQualityParent(parent.clone().clearFencingToken()),
                    row.toBuilder().setQualityParent(parent.clone().setExecutionId("execution")),
                    row.toBuilder().setQualityParent(parent.clone()
                            .setExecutionId(AnchorIdentity.ROOT_RECOVERY_EXECUTION)),
                    row.toBuilder().setQualityParent(parent.clone().setFencingToken(10)),
                    row.toBuilder().clearQueryTenant(), row.toBuilder().setQueryTenant(" tenant"),
                    row.toBuilder().setVersion(2).setCoordinatorWork(marker.toBuilder().setToken(9)))) {
                service.workObservation = malformed.build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("execution", deadline())).getStatus().getCode());
            }
            var retired = row.toBuilder().setVersion(3).setRetired(true).build();
            service.workObservation = retired;
            assertEquals(retired, client.read("execution", deadline()).getObservation().getOwner());
        }
    }

    @Test
    void chargedReceiptCannotDropOrChangeTheTenantOrBecomeAChild() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            var permit = ExecutionTenantPermit.newBuilder().setTenantId("tenant").setMaxConcurrentQueries(1);
            var request = action("execution").toBuilder().setAcquireFresh(ExecutionAcquireFresh.newBuilder()
                    .setLeaseMillis(5000).setTenantPermit(permit)).build();
            var op = client.begin(request, deadline());
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, op::submit)
                    .getStatus().getCode());
            var exact = service.receipt;
            var row = exact.getAnchor();
            service.delayed = true;
            assertTrue(exact.hasPublicationRevision());
            assertEquals(0, exact.getPublicationRevision());
            for (var invalid : List.of(exact.toBuilder().clearPublicationRevision(),
                    exact.toBuilder().setPublicationRevision(exact.getAppliedRevision()),
                    exact.toBuilder().setPublicationRevision(-1))) {
                service.receipt = invalid.build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> op.resolve(deadline())).getStatus().getCode());
                assertTrue(op.unresolved());
            }
            for (var changed : List.of(row.toBuilder().clearQueryTenant(), row.toBuilder().setQueryTenant("other"),
                    row.toBuilder().setQualityParent(ExecutionQualityParent.newBuilder().setExecutionId("parent")
                            .setFencingToken(7)))) {
                service.receipt = exact.toBuilder().setAnchor(changed).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> op.resolve(deadline())).getStatus().getCode());
            }
            service.receipt = exact;
            assertEquals("tenant", op.resolve(deadline()).getReceipt().getAnchor().getQueryTenant());
            service.workReceipt = row;
            var plain = client.begin(action("execution"), deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, plain::submit)
                    .getStatus().getCode());
        }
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
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerClient.requireTenantId(id));
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                    .setAcquireFresh(acquire.clone().setTenantPermit(permit.clone().setTenantId(id))).build()));
        }
        for (var invalid : List.of(permit.clone().clearMaxConcurrentQueries(),
                permit.clone().setMaxConcurrentQueries(0), permit.clone().setMaxConcurrentQueries(Integer.MIN_VALUE))) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                    .setAcquireFresh(acquire.clone().setTenantPermit(invalid)).build()));
        }
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerClient.requireTenantId(null));
        permit.setTenantId("租".repeat(42) + "xx").setMaxConcurrentQueries(Integer.MAX_VALUE);
        ExecutionOwnerClient.requireTenantId(permit.getTenantId());
        assertEquals(32, ExecutionOwnerIntentCodec.digest(
                request.setAcquireFresh(acquire.setTenantPermit(permit)).build()).size());
    }

    private static ExecutionOwnerMutationRequest shuffleSeal() {
        return action("execution").toBuilder().setSealShuffle(ExecutionSealShuffle.newBuilder()
                .setExpected(retire().getExpected())).build();
    }

    @Test
    void shuffleSealIntentBindsTheExecutionAndExactPredecessor() {
        var request = shuffleSeal().toBuilder().setOwner(OWNER)
                .setAbsoluteDeadline(at(Instant.ofEpochSecond(30))).build();
        assertDigest("c825f5eeca2b9c3469d8ba4b162808d6558b23f0a126a8bb35bf0c6bd2ae76be", request);
        var expected = request.getSealShuffle().getExpected();
        for (var invalid : List.of(expected.toBuilder().setOwnerId("another"),
                expected.toBuilder().setOwnerIncarnation("old"),
                expected.toBuilder().clearFencingToken(), expected.toBuilder().setVersion(0))) {
            var action = request.toBuilder().setSealShuffle(ExecutionSealShuffle.newBuilder()
                    .setExpected(invalid)).build();
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(action));
        }
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.toBuilder()
                .setSealShuffle(ExecutionSealShuffle.getDefaultInstance()).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.toBuilder()
                .clearExecutionId().build()));
    }

    @Test
    void coordinatorWorkIntentVectorsBindActionDomainAndPredecessor() {
        var request = action("execution").toBuilder().setOwner(OWNER)
                .setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        var work = workAction(3);
        assertDigest("6a36448d91a1af25a37084b0b0478e94de138ec6824ef13ace621208091a8c4f",
                request.clone().setReserveCoordinatorWork(work).build());
        assertDigest("72f1dea924b403afa9a0f4eca1d74342ec56381b712ac97c37df3901d5b1d85b",
                request.clone().setExitCoordinatorWork(work).build());
        for (String id : List.of("", "1-2-3-4-5", "00000000-0000-0000-0000-000000000000",
                "12345678-1234-4234-9234-123456789ABC", "12345678-1234-4234-9234-123456789abg")) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(request.clone()
                    .setReserveCoordinatorWork(work.toBuilder().setDomainId(id)).build()));
        }
        for (var invalid : List.of(work.toBuilder().clearExpected(),
                work.toBuilder().setExpected(work.getExpected().toBuilder().setOwnerId("another")),
                work.toBuilder().setExpected(work.getExpected().toBuilder().setOwnerIncarnation("previous")),
                work.toBuilder().setExpected(work.getExpected().toBuilder().clearFencingToken()),
                work.toBuilder().setExpected(work.getExpected().toBuilder().clearVersion()))) {
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                    request.clone().setReserveCoordinatorWork(invalid).build()));
            assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                    request.clone().setExitCoordinatorWork(invalid).build()));
        }
    }

    private static ExecutionCoordinatorWorkAction workAction(long version) {
        return ExecutionCoordinatorWorkAction.newBuilder().setDomainId(WORK_DOMAIN)
                .setExpected(retire().getExpected().toBuilder().setVersion(version)).build();
    }

    private static ExecutionRetireOwner retire() {
        return ExecutionRetireOwner.newBuilder().setExpected(ExecutionExpectedOwner.newBuilder()
                .setOwnerId("coordinator").setOwnerIncarnation("one").setFencingToken(7).setVersion(3)).build();
    }

    @Test
    void preflightFailureNeverClaimsAnExecutionOrAllowsAStatusRead() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var expired = client.begin(action("execution"), Instant.EPOCH);
            assertLocalFailure(expired, Status.Code.DEADLINE_EXCEEDED);
            assertLocalFailure(expired, Status.Code.DEADLINE_EXCEEDED);

            var cancelled = client.begin(action("execution"), deadline());
            try (var context = Context.current().withCancellation()) {
                context.cancel(null);
                context.run(() -> assertLocalFailure(cancelled, Status.Code.CANCELLED));
            }
            var interrupted = client.begin(action("execution"), deadline());
            try {
                Thread.currentThread().interrupt();
                assertLocalFailure(interrupted, Status.Code.CANCELLED);
            } finally {
                Thread.interrupted();
            }
            assertEquals(0, fixture.service.mutations);
            assertEquals(0, fixture.service.resolutions);
            var next = client.begin(action("execution").toBuilder()
                    .setOperationId(ByteString.copyFromUtf8("next")).build(), deadline());
            assertTrue(next.submit().hasReceipt());
            assertThrows(IllegalStateException.class, next::submit);
            assertEquals(1, fixture.service.mutations);
            assertEquals(0, fixture.service.resolutions);
        }
    }

    private static void assertLocalFailure(ExecutionOwnerOperation operation, Status.Code code) {
        assertEquals(code, assertThrows(StatusRuntimeException.class, operation::submit).getStatus().getCode());
        assertFalse(operation.unresolved());
        assertThrows(IllegalStateException.class, () -> operation.resolve(deadline()));
    }

    @Test
    void originalMustFitInsideTheStatusRequestBeforeItCanBeSubmitted() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var until = deadline();
            var status = ResolveExecutionOwnerRequest.newBuilder()
                    .setStatusDeadline(at(Instant.MAX.truncatedTo(ChronoUnit.MICROS)));
            int payload = 16_000;
            var sample = client.begin(withExtension(payload), until).original();
            int size = status.setOriginal(sample).build().getSerializedSize();
            int exactLength = payload + 16 * 1024 - size;
            assertThrows(IllegalArgumentException.class, () -> client.begin(withExtension(exactLength + 1), until));
            assertThrows(IllegalArgumentException.class, () -> client.begin(withExtension(16 * 1024), until));
            assertEquals(0, fixture.service.mutations);
            assertEquals(0, fixture.service.resolutions);
            var valid = client.begin(withExtension(exactLength), until);
            assertEquals(16 * 1024, status.setOriginal(valid.original()).build().getSerializedSize());
            fixture.service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, valid::submit).getStatus().getCode());
            fixture.service.delayed = true;
            assertTrue(valid.resolve(deadline()).hasReceipt());
            assertEquals(valid.original(), fixture.service.original);
            assertEquals(1, fixture.service.mutations);
            assertEquals(1, fixture.service.resolutions);
        }
    }

    private static ExecutionOwnerMutationRequest withExtension(int length) {
        var extra = UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.copyFrom(new byte[length]));
        var unknown = UnknownFieldSet.newBuilder().addField(500, extra.build()).build();
        return action("execution").toBuilder().setUnknownFields(unknown).build();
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
    void lostShuffleSealResolvesOnlyTheOriginalReceiptWhileRenewalIsPending() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var service = fixture.service;
            var renewal = client.begin(ExecutionOwnerMutationRequest.newBuilder().setOperationId(
                    ByteString.copyFromUtf8("renew")).setRenewOwned(ExecutionRenewOwned.newBuilder()
                    .setLeaseMillis(5000)).build(), deadline());
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    renewal::submit).getStatus().getCode());
            var seal = client.begin(shuffleSeal(), deadline());
            assertTrue(seal.isShuffleSeal());
            assertFalse(seal.isCoordinatorWork());
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    seal::submit).getStatus().getCode());
            assertThrows(IllegalStateException.class, seal::submit);
            assertTrue(seal.reconcileOwnership(deadline(), java.util.Optional.empty()).hasMissing());
            assertTrue(seal.unresolved());
            assertThrows(IllegalStateException.class, () -> client.begin(shuffleSeal().toBuilder()
                    .setOperationId(ByteString.copyFromUtf8("another")).build(), deadline()).submit());
            service.delayed = true;
            var committed = service.receipt;
            var request = seal.original();
            var wrongVersion = request.getSealShuffle().getExpected().toBuilder().setVersion(4);
            for (var different : List.of(request.toBuilder().setExecutionId("different").build(),
                    request.toBuilder().setSealShuffle(ExecutionSealShuffle.newBuilder()
                            .setExpected(wrongVersion)).build())) {
                service.receipt = committed.toBuilder().setIntentSha256(ExecutionOwnerIntentCodec.digest(different)).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> seal.resolve(deadline())).getStatus().getCode());
                assertTrue(seal.unresolved());
            }
            service.receipt = committed;
            assertTrue(seal.reconcileOwnership(deadline(), java.util.Optional.empty())
                    .getReceipt().getShuffleSealed().getHasScope());
            assertFalse(seal.unresolved());
            assertTrue(renewal.resolve(deadline()).getReceipt().hasRenewedOwned());
            assertEquals(2, service.mutations);
        }
    }

    @Test
    void omittedScopeCannotAuthorizeCleanupAndExplicitFalseIsDefinitive() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var service = fixture.service;
            var seal = client.begin(shuffleSeal(), deadline());
            service.fault = Fault.OMIT_SCOPE;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    seal::submit).getStatus().getCode());
            assertTrue(seal.unresolved());
            service.delayed = true;
            var original = service.receipt;
            var empty = original.toBuilder().setShuffleSealed(ExecutionShuffleSealed.newBuilder()
                    .setHasScope(false)).build();
            for (var wrong : List.of(empty.toBuilder().setOwner(OWNER.toBuilder().setToken(2)),
                    empty.toBuilder().setPublicationRevision(1),
                    empty.toBuilder().setYieldedOwned(ExecutionYieldedOwned.newBuilder().setCount(0)))) {
                service.receipt = wrong.build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> seal.resolve(deadline())).getStatus().getCode());
                assertTrue(seal.unresolved());
            }
            service.receipt = empty;
            var scope = seal.resolve(deadline()).getReceipt().getShuffleSealed();
            assertTrue(scope.hasHasScope());
            assertFalse(scope.getHasScope());
            assertFalse(seal.unresolved());
            assertEquals(1, service.mutations);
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

    private static PersistedExecutionOwnership workRow(Instant acquired, Instant expires, boolean exited) {
        var work = ExecutionCoordinatorWork.newBuilder().setDomainId(WORK_DOMAIN).setIncarnationId("one")
                .setToken(7).setExited(exited);
        return PersistedExecutionOwnership.newBuilder().setVersion(exited ? 5 : 4).setQueryTenant("tenant")
                .setRecoveryDrainState(0).setRetired(false).setCoordinatorWork(work)
                .setAnchor(Service.anchor("execution", acquired, expires).toBuilder().setFencingToken(7)).build();
    }

    @Test
    void actualTlsCoordinatorWorkResolvesOnlyTheOriginalReservationAfterReplyLoss() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            var row = workRow(now().minusSeconds(10), now().minusSeconds(5), false);
            var work = row.getCoordinatorWork();
            service.workReceipt = row;
            service.lose = true;
            var op = client.begin(action("execution").toBuilder().setReserveCoordinatorWork(workAction(3)).build(),
                    deadline());
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, op::submit)
                    .getStatus().getCode());
            assertThrows(IllegalStateException.class, op::submit);
            var exact = service.receipt;
            service.delayed = true;
            for (var changed : List.of(row.toBuilder().clearQueryTenant(),
                    row.toBuilder().clearCoordinatorWork(), row.toBuilder().setVersion(5),
                    row.toBuilder().setRetired(true), row.toBuilder().setRecoveryDrainState(1),
                    row.toBuilder().setCoordinatorWork(work.toBuilder().setExited(true)),
                    row.toBuilder().setCoordinatorWork(work.toBuilder().setDomainId(OTHER_DOMAIN)),
                    row.toBuilder().setCoordinatorWork(work.toBuilder().setIncarnationId("other")),
                    row.toBuilder().setCoordinatorWork(work.toBuilder().setToken(8))
                            .setAnchor(row.getAnchor().toBuilder().setFencingToken(8)))) {
                service.receipt = exact.toBuilder().setAnchor(changed).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> op.resolve(deadline())).getStatus().getCode());
                assertTrue(op.unresolved());
            }
            service.receipt = exact;
            assertEquals(row, op.resolve(deadline()).getReceipt().getAnchor());
            assertFalse(op.unresolved());
            assertEquals(1, service.mutations);
        }
    }

    @Test
    void actualTlsCoordinatorWorkExitConfirmsAnExpiredGrantWithoutRetiringIt() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var past = now().minusSeconds(5);
            var row = workRow(past, past, true);
            var op = client.begin(action("execution").toBuilder().setExitCoordinatorWork(workAction(4)).build(),
                    deadline());
            fixture.service.workReceipt = row;
            var persisted = op.submit().getReceipt().getAnchor();
            assertEquals(row, persisted);
            assertTrue(persisted.getCoordinatorWork().getExited());
            assertFalse(persisted.getRetired());
            fixture.service.workReceipt = row.toBuilder().setCoordinatorWork(row.getCoordinatorWork().toBuilder()
                    .setToken(6).setIncarnationId("previous")).build();
            var wrong = client.begin(action("execution").toBuilder().setOperationId(ByteString.copyFromUtf8("wrong"))
                    .setExitCoordinatorWork(workAction(4)).build(), deadline());
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, wrong::submit).getStatus().getCode());
            assertTrue(wrong.unresolved());
        }
    }

    @Test
    void resumableShuffleRequiresExpiredDrainedSqlOwnership() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            service.resumable = true;
            var past = now().minusSeconds(60);
            var drained = workRow(past, now().minusSeconds(5), true);
            service.workObservation = drained;
            assertTrue(client.read("execution", deadline()).getObservation().getResumableShuffle());
            for (var invalid : List.of(workRow(past, now().plusSeconds(60), true),
                    workRow(past, now().minusSeconds(5), false),
                    drained.toBuilder().setRetired(true).build())) {
                service.workObservation = invalid;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("execution", deadline())).getStatus().getCode());
            }
            service.workObservation = null;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
        }
    }

    @Test
    void actualTlsReadsRejectInconsistentWorkAndKeepExitedWorkAfterTransfer() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            var row = workRow(now().minusSeconds(5), now().plusSeconds(60), false);
            var work = row.getCoordinatorWork();
            service.workObservation = row;
            assertEquals(row, client.read("execution", deadline()).getObservation().getOwner());
            service.ready = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
            service.ready = false;
            for (var changed : List.of(row.toBuilder().clearQueryTenant(), row.toBuilder().setVersion(1),
                    row.toBuilder().setRecoveryDrainState(1), row.toBuilder().setRecoveryDrainState(2))) {
                service.workObservation = changed.build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("execution", deadline())).getStatus().getCode());
            }
            for (var changed : List.of(work.toBuilder().clearToken(), work.toBuilder().setToken(0),
                    work.toBuilder().setToken(8), work.toBuilder().setToken(6), work.toBuilder().clearExited(),
                    work.toBuilder().clearDomainId(), work.toBuilder().setIncarnationId("another"),
                    work.toBuilder().setDomainId("00000000-0000-0000-0000-000000000000"))) {
                service.workObservation = row.toBuilder().setCoordinatorWork(changed).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.read("execution", deadline())).getStatus().getCode());
            }
            service.workObservation = workRow(now().minusSeconds(6), now().minusSeconds(5), false)
                    .toBuilder().setRetired(true).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read("execution", deadline())).getStatus().getCode());
            var transferred = row.toBuilder().setRecoveryDrainState(1).setCoordinatorWork(
                    work.toBuilder().setToken(6).setIncarnationId("previous").setExited(true)).build();
            service.workObservation = transferred;
            assertEquals(transferred, client.read("execution", deadline()).getObservation().getOwner());
            // A completed predecessor marker can be retained when the original charge no longer exists.
            service.workObservation = transferred.toBuilder().clearQueryTenant().build();
            assertEquals(service.workObservation, client.read("execution", deadline()).getObservation().getOwner());
        }
    }

    @Test
    void actualTlsAcquireAndReplaceCannotInventCoordinatorWork() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var service = fixture.service;
            Instant start = now();
            var row = workRow(start, start.plusSeconds(5), true);
            service.workReceipt = row.toBuilder().setVersion(1).build();
            var acquire = client.begin(action("execution"), deadline());
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, acquire::submit).getStatus().getCode());
            assertTrue(acquire.unresolved());

            var old = retire().getExpected().toBuilder().setOwnerId("previous").setOwnerIncarnation("old");
            var replace = client.begin(action("replacement").toBuilder().setOperationId(ByteString.copyFromUtf8("new"))
                    .setReplaceExpired(ExecutionReplaceExpired.newBuilder().setExpected(old).setLeaseMillis(5000))
                    .build(), deadline());
            var transferred = row.toBuilder().setVersion(4).setRecoveryDrainState(1)
                    .setAnchor(row.getAnchor().toBuilder().setExecutionId("replacement").setFencingToken(9));
            service.workReceipt = transferred.build();
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, replace::submit).getStatus().getCode());
            assertTrue(replace.unresolved());
            service.delayed = true;
            var marker = row.getCoordinatorWork().toBuilder().setIncarnationId("old");
            service.receipt = service.receipt.toBuilder()
                    .setAnchor(transferred.setCoordinatorWork(marker.setToken(8))).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> replace.resolve(deadline())).getStatus().getCode());
            service.receipt = service.receipt.toBuilder()
                    .setAnchor(transferred.setCoordinatorWork(marker.setToken(7))).build();
            assertEquals(transferred.build(), replace.resolve(deadline()).getReceipt().getAnchor());
            assertEquals(2, service.mutations);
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
    void renewalCannotApplyBeforeAcquisitionAndCanResolveAnExpiredReceipt() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var service = fixture.service;
            Instant acquired = Instant.ofEpochSecond(100, 987_654_000);
            var anchor = Service.anchor("execution", acquired, acquired.plusMillis(5001));
            service.renewedGrant = anchor;
            service.lose = true;
            var operation = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("historical-renew"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5001)).build(), deadline());
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, operation::submit).getStatus().getCode());
            var historical = service.renewalReceipt;
            service.delayed = true;
            for (var expiry : List.of(acquired.plusMillis(1), acquired.plusMillis(5001).minusNanos(1000))) {
                var changed = anchor.toBuilder().setExpiresAt(at(expiry));
                service.renewalReceipt = historical.toBuilder().setRenewedOwned(
                        ExecutionRenewedOwned.newBuilder().addAnchors(changed)).build();
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> operation.resolve(deadline())).getStatus().getCode());
                assertTrue(operation.unresolved());
            }
            service.renewalReceipt = historical;
            assertEquals(historical, operation.resolve(deadline()).getReceipt());
            assertFalse(operation.unresolved());
            assertEquals(1, service.mutations);
        }
    }

    @Test
    void renewalMustApplyBeforeItsOriginalDeadlineEvenOnLookup() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var service = fixture.service;
            var deadline = deadline();
            service.renewedGrant = Service.anchor("execution", deadline.minusSeconds(30),
                    deadline.plusMillis(5001));
            var operation = client.begin(ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("late-renew"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5001)).build(), deadline);
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, operation::submit).getStatus().getCode());
            service.delayed = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> operation.resolve(deadline.plusSeconds(10))).getStatus().getCode());
            assertTrue(operation.unresolved());
            assertEquals(1, service.mutations);
            assertEquals(1, service.resolutions);
        }
    }

    @Test
    void unresolvedRenewalAllowsOnlyBoundedCoordinatorWork() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 1);
            var service = fixture.service;
            var renew = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("renew"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build();
            var renewal = client.begin(renew, deadline());
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, renewal::submit).getStatus().getCode());
            var ordinary = client.begin(action("other"), deadline());
            assertThrows(IllegalStateException.class, ordinary::submit);
            assertFalse(ordinary.unresolved());
            assertThrows(IllegalStateException.class, () -> ordinary.resolve(deadline()));
            var acquired = now().minusSeconds(1);
            var expires = acquired.plusSeconds(30);
            service.workReceipt = workRow(acquired, expires, false);
            var reserve = client.begin(action("execution").toBuilder().setReserveCoordinatorWork(workAction(3))
                    .setOperationId(ByteString.copyFromUtf8("reserve")).build(), deadline());
            assertEquals(service.workReceipt, reserve.submit().getReceipt().getAnchor());
            assertTrue(renewal.unresolved());
            var exit = client.begin(action("execution").toBuilder().setExitCoordinatorWork(workAction(4))
                    .setOperationId(ByteString.copyFromUtf8("exit")).build(), deadline());
            service.workReceipt = workRow(acquired, expires, true);
            service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, exit::submit).getStatus().getCode());
            var another = client.begin(action("another").toBuilder().setReserveCoordinatorWork(workAction(3))
                    .build(), deadline());
            assertThrows(IllegalStateException.class, another::submit);
            assertThrows(IllegalStateException.class, () -> client.begin(renew, deadline()).submit());
            assertThrows(IllegalStateException.class, () -> client.begin(renew.toBuilder()
                    .setYieldOwned(ExecutionYieldOwned.getDefaultInstance()).build(), deadline()).submit());
            assertEquals(3, service.mutations);
            assertEquals(0, service.resolutions);
            service.delayed = true;
            assertTrue(exit.resolve(deadline()).getReceipt().getAnchor().getCoordinatorWork().getExited());
            assertTrue(renewal.unresolved());
            assertThrows(IllegalStateException.class, ordinary::submit);
            assertTrue(renewal.resolve(deadline()).getReceipt().hasRenewedOwned());
            service.workReceipt = null;
            assertTrue(ordinary.submit().hasReceipt());
            assertEquals(4, service.mutations);
            assertEquals(2, service.resolutions);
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

    @Test
    void scheduledRecoveryMatchesRustAndRequiresStrictExpiryOrder() {
        var page = ExecutionCloseExpiredScheduledQuality.newBuilder().setMaintenanceEpoch(7);
        var request = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("op"))
                .setOwner(OWNER).setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        assertDigest("3ae59b6fb6198bfa24fb72005a9b96a99d690f12f5cf0ada968a8e614db898b4",
                request.setCloseExpiredScheduledQuality(page).build());
        var cursor = ScheduledQualityCursor.newBuilder().setEligibleAfter(at(Instant.ofEpochSecond(12)))
                .setExecutionId("query");
        var original = request.setCloseExpiredScheduledQuality(page.setAfter(cursor)).build();
        assertDigest("3ebe8577bbd9a2f2a9f75b0bf133688830c75065b8f62377546a92d6909702bd", original);
        var receipt = ExecutionOwnerMutationReceipt.newBuilder().setAppliedRevision(11);
        var result = ScheduledQualityPage.newBuilder().setNext(cursor);
        assertThrows(IllegalArgumentException.class, () -> ScheduledQualityRecoveryCodec.requirePage(
                original, receipt.setScheduledQuality(result).build()));
        result.setNext(cursor.setExecutionId("query-2"));
        assertThrows(IllegalArgumentException.class, () -> ScheduledQualityRecoveryCodec.requirePage(
                original, receipt.setScheduledQuality(result).build()));
        var closed = ClosedScheduledQuality.newBuilder().setExecutionId("query-2")
                .setEventId(ByteString.copyFromUtf8("0123456789abcdef"))
                .setDraftSha256(ByteString.copyFromUtf8("0123456789abcdef".repeat(2))).setVerifiedRevision(10);
        result.setClosed(closed);
        ScheduledQualityRecoveryCodec.requirePage(original, receipt.setScheduledQuality(result).build());
        for (var bad : java.util.List.of(closed.clone().setVerifiedRevision(11), closed.clone().clearVerifiedRevision(),
                closed.clone().setExecutionId("query-3"), closed.clone().setEventId(ByteString.copyFrom(new byte[16])),
                closed.clone().setDraftSha256(ByteString.copyFrom(new byte[32])))) {
            assertThrows(IllegalArgumentException.class, () -> ScheduledQualityRecoveryCodec.requirePage(original,
                    receipt.setScheduledQuality(result.setClosed(bad)).build()));
        }
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                request.setCloseExpiredScheduledQuality(page.setAfter(
                        cursor.setEligibleAfter(request.getAbsoluteDeadline()))).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                request.setCloseExpiredScheduledQuality(page.clearAfter().clearMaintenanceEpoch()).build()));
    }

    @Test
    void lostScheduledCleanupResolvesTheOriginalAndCannotBlockLeadershipRenewal() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var request = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("quality-page"))
                    .setCloseExpiredScheduledQuality(ExecutionCloseExpiredScheduledQuality.newBuilder()
                            .setMaintenanceEpoch(7));
            var op = client.begin(request.build(), deadline());
            fixture.service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, op::submit)
                    .getStatus().getCode());
            assertThrows(IllegalStateException.class, client.begin(request.build(), deadline())::submit);
            assertTrue(op.resolve(deadline()).hasMissing());
            var renewal = request.setOperationId(ByteString.copyFromUtf8("renew"))
                    .setRenewLeadership(ExecutionRenewLeadership.newBuilder()
                            .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setEpoch(11).setLeaseMillis(5000));
            assertTrue(client.begin(renewal.build(), deadline()).submit().hasReceipt());
            fixture.service.delayed = true;
            assertTrue(op.resolve(deadline()).getReceipt().hasScheduledQuality());
            assertFalse(op.unresolved());
            assertEquals(2, fixture.service.mutations);
            assertEquals(2, fixture.service.resolutions);
            fixture.service.noCandidate = true;
            var next = client.begin(op.original().toBuilder().clearOwner().clearRoute()
                    .clearAbsoluteDeadline().clearIntentSha256().setOperationId(ByteString.copyFromUtf8("scan"))
                    .build(), deadline());
            assertTrue(next.submit().hasScheduledQualityScan());
            assertFalse(next.unresolved());
            assertThrows(IllegalStateException.class, next::submit);
        }
    }

    @Test
    void maintenanceMutationsMatchRustGoldenDigestsAndRejectUnknownEpochs() {
        var request = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("op"))
                .setOwner(OWNER).setAbsoluteDeadline(at(Instant.ofEpochSecond(30)));
        assertDigest("dce7211b79c9a2b30f36066ae467a3cb511579f8c681eb7ce1e2ca8bf819ee48",
                request.setAcquireLeadership(ExecutionAcquireLeadership.newBuilder()
                        .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setLeaseMillis(5000)).build());
        assertDigest("e36d88080a8ac294fa6d80c4e2bac4877e260046db25ead7323c9751ef5b595b",
                request.setRenewLeadership(ExecutionRenewLeadership.newBuilder()
                        .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                        .setEpoch(7).setLeaseMillis(5000)).build());
        assertDigest("bf1002d56f6e01151b2badc5b5bb650d9052f2ba866a43d9843a07a706fd85ef",
                request.setReleaseLeadership(ExecutionReleaseLeadership.newBuilder()
                        .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setEpoch(7)).build());
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                request.setReleaseLeadership(ExecutionReleaseLeadership.getDefaultInstance()).build()));
        assertThrows(IllegalArgumentException.class, () -> ExecutionOwnerIntentCodec.digest(
                request.setRenewLeadership(ExecutionRenewLeadership.newBuilder()
                        .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setEpoch(7)).build()));
    }

    @Test
    void unresolvedMaintenanceBlocksOnlyItsOriginalSlot() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var request = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("maintenance-first"))
                    .setAcquireLeadership(ExecutionAcquireLeadership.newBuilder()
                            .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setLeaseMillis(5000));
            var term = client.begin(request.build(), deadline());
            fixture.service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, term::submit)
                    .getStatus().getCode());
            var next = client.begin(request.setOperationId(ByteString.copyFromUtf8("next-term")).build(), deadline());
            assertThrows(IllegalStateException.class, next::submit);
            fixture.service.lose = false;
            var renewal = request.setOperationId(ByteString.copyFromUtf8("owned"))
                    .setRenewOwned(ExecutionRenewOwned.newBuilder().setLeaseMillis(5000)).build();
            assertTrue(client.begin(renewal, deadline()).submit().hasReceipt());
            assertTrue(term.unresolved());
            assertEquals(2, fixture.service.mutations);
            var control = request.setOperationId(ByteString.copyFromUtf8("control"))
                    .setAcquireLeadership(ExecutionAcquireLeadership.newBuilder()
                            .setPurpose(LeadershipPurpose.COORDINATOR_LEADER).setLeaseMillis(5000)).build();
            var grant = client.begin(control, deadline()).submit().getReceipt().getLeadership();
            assertEquals(LeadershipPurpose.COORDINATOR_LEADER, grant.getPurpose());
            assertEquals(3, fixture.service.mutations);
            assertTrue(term.unresolved());
            assertThrows(IllegalStateException.class, next::submit);
            assertEquals(3, fixture.service.mutations);
        }
    }

    @Test
    void maintenanceRequiresTheOriginalTermAndExactReceiptAcrossReplyLoss() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.client.executionOwner(ROUTE, OWNER, 8);
            var builder = ExecutionOwnerMutationRequest.newBuilder()
                    .setOperationId(ByteString.copyFromUtf8("acquire-term"))
                    .setAcquireLeadership(ExecutionAcquireLeadership.newBuilder()
                            .setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL).setLeaseMillis(5000));
            assertThrows(IllegalArgumentException.class,
                    () -> client.begin(builder.clone().setExecutionId("query").build(), deadline()));
            var op = client.begin(builder.build(), deadline());
            fixture.service.lose = true;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, op::submit)
                    .getStatus().getCode());
            assertThrows(IllegalStateException.class, op::submit);
            assertTrue(op.resolve(deadline()).hasMissing());
            fixture.service.delayed = true;
            var original = op.resolve(deadline()).getReceipt().getLeadership();
            assertEquals(11, original.getEpoch());
            assertFalse(original.getReleased());
            assertEquals(1, fixture.service.mutations);
            assertEquals(original, client.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                    .getObservation().getTerm());
            fixture.service.lose = false;
            var renewal = builder.setOperationId(ByteString.copyFromUtf8("renew-term")).setRenewLeadership(
                    ExecutionRenewLeadership.newBuilder().setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                            .setEpoch(11).setLeaseMillis(5000)).build();
            assertEquals(11, client.begin(renewal, deadline()).submit().getReceipt().getLeadership().getEpoch());
            var release = builder.setOperationId(ByteString.copyFromUtf8("release-term")).setReleaseLeadership(
                    ExecutionReleaseLeadership.newBuilder().setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                            .setEpoch(11)).build();
            assertTrue(client.begin(release, deadline()).submit().getReceipt().getLeadership().getReleased());
            assertTrue(client.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                    .getObservation().getTerm().getReleased());
            assertThrows(IllegalArgumentException.class,
                    () -> client.readLeadershipTerm(LeadershipPurpose.LEADERSHIP_PURPOSE_UNSPECIFIED, deadline()));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readLeadershipTerm(LeadershipPurpose.COORDINATOR_LEADER, deadline()))
                    .getStatus().getCode());
            fixture.service.wrongTerm = true;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline()))
                            .getStatus().getCode());
            var changed = client.begin(renewal.toBuilder().setOperationId(ByteString.copyFromUtf8("changed")).build(),
                    deadline());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, changed::submit)
                    .getStatus().getCode());
        }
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

    private enum Fault { NONE, OMIT_SCOPE, OMIT_RETIRED, RETIRED_LIVE, INVERT_RETIRED, TENANT_DENIAL }

    private static final class Service extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        private ExecutionOwnerMutationRequest recovery;
        private ExecutionOwnerMutationReceipt recovered;
        volatile boolean noCandidate;
        volatile boolean lose;
        volatile boolean delayed;
        volatile int readMode;
        volatile int bulkMode;
        volatile boolean badDuration;
        volatile Fault fault = Fault.NONE;
        volatile int mutations;
        volatile int resolutions;
        ExecutionOwnerMutationRequest original;
        volatile ExecutionOwnerMutationReceipt receipt;
        private ExecutionOwnerMutationRequest renewal;
        private volatile ExecutionOwnerMutationReceipt renewalReceipt;
        private volatile CurrentExecutionAnchor renewedGrant;
        volatile PersistedExecutionOwnership workReceipt;
        volatile boolean resumable;
        volatile PersistedExecutionOwnership workObservation;
        volatile boolean ready;

        volatile boolean wrongTerm;
        private final Instant acquired = now();

        @Override public void readLeadershipTerm(ReadLeadershipTermRequest request,
                StreamObserver<ReadLeadershipTermResponse> out) {
            var term = receipt.getLeadership().toBuilder();
            if (wrongTerm) term.setEpoch(15);
            out.onNext(ReadLeadershipTermResponse.newBuilder()
                    .setObservation(LeadershipTermObservation.newBuilder().setPurpose(request.getPurpose())
                    .setRoute(request.getRoute()).setApplied(log(14)).setObservedAt(at(now())).setTerm(term)).build());
            out.onCompleted();
        }

        @Override public void readExecutionOwnership(ReadExecutionOwnershipRequest request,
                StreamObserver<ReadExecutionOwnershipResponse> out) {
            var response = ReadExecutionOwnershipResponse.newBuilder();
            var observation = ExecutionOwnershipObservation.newBuilder().setRoute(request.getRoute())
                    .setExecutionId(request.getExecutionId()).setApplied(log(10)).setObservedAt(at(now()))
                    .setRetirementReady(false);
            if (resumable) observation.setResumableShuffle(true);
            if (workObservation != null) {
                out.onNext(response.setObservation(observation.setOwner(workObservation)
                        .setRetirementReady(ready)).build());
                out.onCompleted();
                return;
            }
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
            if (request.hasAcquireQualityRead() || request.getAcquireFresh().hasTenantPermit()) {
                result.setPublicationRevision(0);
            }
            if (request.hasCloseExpiredScheduledQuality()) {
                if (noCandidate) {
                    out.onNext(ExecutionOwnerMutationResponse.newBuilder()
                            .setScheduledQualityScan(ScheduledQualityScan.newBuilder().setAppliedRevision(15)
                                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()))
                            .build());
                    out.onCompleted();
                    return;
                }
                result.setScheduledQuality(ScheduledQualityPage.newBuilder().setClosed(
                        ClosedScheduledQuality.newBuilder().setExecutionId("abandoned")
                                .setEventId(ByteString.copyFromUtf8("0123456789abcdef"))
                                .setDraftSha256(ByteString.copyFromUtf8("0123456789abcdef".repeat(2)))
                                .setVerifiedRevision(9)));
                recovery = request;
                recovered = result.build();
            } else if (request.hasSealShuffle()) {
                var sealed = ExecutionShuffleSealed.newBuilder();
                if (fault != Fault.OMIT_SCOPE) sealed.setHasScope(true);
                result.setShuffleSealed(sealed);
            } else if (ExecutionOwnerIntentCodec.leadership(request)) {
                result.setAppliedRevision(request.hasAcquireLeadership() ? 11 : 13);
                result.setLeadership(LeadershipTerm.newBuilder()
                        .setPurpose(ExecutionOwnerIntentCodec.purpose(request)).setHolder(OWNER)
                                .setEpoch(wrongTerm ? 10 : 11)
                        .setReleased(request.hasReleaseLeadership()).setAcquiredAt(at(acquired))
                        .setExpiresAt(at(now().plusSeconds(5))));
            } else if (workReceipt != null) {
                result.setAnchor(workReceipt);
            } else if (request.hasRenewOwned() && renewedGrant != null) {
                result.setRenewedOwned(ExecutionRenewedOwned.newBuilder().addAnchors(renewedGrant));
            } else if (request.hasRenewOwned()) {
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
                    if (request.getAcquireFresh().hasTenantPermit()) {
                        persisted.setQueryTenant(request.getAcquireFresh().getTenantPermit().getTenantId());
                    }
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
            if (request.hasRenewOwned()) {
                renewal = request;
                renewalReceipt = receipt;
            }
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
            resolutions++;
            boolean roster = request.getOriginal().hasRenewOwned();
            boolean cleanup = request.getOriginal().hasCloseExpiredScheduledQuality();
            var expected = cleanup ? recovery : roster ? renewal : original;
            assertEquals(expected, request.getOriginal());
            var response = ResolveExecutionOwnerResponse.newBuilder();
            if (delayed) response.setReceipt(cleanup ? recovered : roster ? renewalReceipt : receipt);
            else response.setMissing(ExecutionOwnerMissing.newBuilder().setOperationId(expected.getOperationId())
                    .setIntentSha256(expected.getIntentSha256()).setApplied(log(10)).setObservedAt(at(now())));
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
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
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
