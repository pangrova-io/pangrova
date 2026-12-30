package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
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
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.TenantMembershipClient.Action;
import org.pangrova.metastore.client.TenantMembershipClient.Intent;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.NoActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.TenantMembershipResult;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Unavailable;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceTenantMembershipObservation;
import org.pangrova.protocol.meta.v1.SourceTenantMembershipOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Exercises the narrow membership projection through the existing authenticated catalog ACL method. */
final class TenantMembershipClientTlsTest {
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 4, 1);
    private static final RaftLogId APPLIED = RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8).build();
    private static final Duration CAP = Duration.ofSeconds(15);
    @TempDir static Path directory;
    private static TestTlsAuthority authority;
    private static TestTlsAuthority.Identity serverIdentity;
    private static TestTlsAuthority.Identity actor;
    private static String peer;

    private final MembershipService service = new MembershipService();
    private Server server;
    private MetaClient client;
    private SourceCatalogAuthorityClient source;
    private Instant deadline;

    @BeforeAll
    static void issue() throws Exception {
        authority = new TestTlsAuthority(directory);
        serverIdentity = authority.issue("meta", "localhost", false);
        actor = authority.issue("coordinator", "localhost", false);
        try (var input = Files.newInputStream(serverIdentity.certificateChain())) {
            peer = Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input)
                    .getEncoded());
        }
    }

    @AfterAll
    static void close() throws Exception {
        if (authority != null) authority.close();
    }

    @BeforeEach
    void connect() throws Exception {
        var tls = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                .clientAuth(ClientAuth.REQUIRE).build();
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .sslContext(tls).addService(service).build().start();
        client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                ROUTE.clusterIncarnation(),
                ROUTE.groupId(), authority.root(), actor.certificateChain(), actor.privateKey(), peer));
        source = client.sourceCatalogAuthority(ROUTE);
        deadline = Instant.now().plusSeconds(30);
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
    void membershipUsesOnlyPrincipalAndOptionalRevisionEvenWithZeroSlots() {
        var active = assertInstanceOf(ActiveTenantMembership.class, read());
        active.requireLive();
        assertEquals("alice", active.principal());
        assertEquals(2, active.authorizationRevision());
        assertEquals("tenant-a", active.tenant());
        assertEquals(new TenantQueryLimits(0, 0, 0, 0), active.queryLimits());
        assertEquals(ReadSourceCatalogAclRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(ROUTE))
                .setPrincipal("alice").setResolveTenantFromPrincipal(true).setMembershipOnly(true)
                .setExpectedAuthorizationRevision(2).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .build(), service.request);
        service.alter = value -> value.setMaxConcurrentQueries(Integer.MAX_VALUE)
                .setMaxQueuedQueries(Integer.MAX_VALUE).setMaxDailyQueryCount(Long.MAX_VALUE)
                .setMaxDailyScanBytes(Long.MAX_VALUE);
        var next = source.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow());
        assertEquals(new TenantQueryLimits(Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE),
                assertInstanceOf(ActiveTenantMembership.class, next).queryLimits());
        assertFalse(service.request.hasExpectedAuthorizationRevision());
    }

    @Test
    void activeSlotsRequireAnExplicitRequestAndTheSameTenant() {
        assertEquals(OptionalLong.empty(), assertInstanceOf(ActiveTenantMembership.class,
                read()).activeExecutionCount());
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, this::usage)
                .getStatus().getCode());
        service.alter = reply -> reply.setActiveExecutionCount(0);
        assertEquals(OptionalLong.of(0), usage().activeExecutionCount());
        assertEquals("tenant-a", service.request.getExecutionCountTenant());
        assertMalformed();
        service.alter = reply -> reply.setActiveExecutionCount(2);
        assertEquals(OptionalLong.of(2), usage().activeExecutionCount());
        service.alter = reply -> reply.setActiveExecutionCount(1).setTenant("foreign");
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, this::usage)
                .getStatus().getCode());
        service.alter = reply -> reply.setActiveExecutionCount(-1);
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, this::usage)
                .getStatus().getCode());
    }

    private ActiveTenantMembership usage() {
        return assertInstanceOf(ActiveTenantMembership.class, source.readTenantExecutionCount(
                "alice", "tenant-a", OptionalLong.of(2), deadline, workflow()));
    }

    @Test
    void signedCeilingsStayDistinctAndDailyValuesRetainAllBits() {
        service.alter = value -> value.setMaxConcurrentQueries(7).setMaxQueuedQueries(11)
                .setMaxDailyQueryCount((1L << 32) + 17).setMaxDailyScanBytes((1L << 48) + 23);
        var active = assertInstanceOf(ActiveTenantMembership.class, read());
        assertEquals(new TenantQueryLimits(7, 11, (1L << 32) + 17, (1L << 48) + 23), active.queryLimits());
    }

    @Test
    void membershipRejectsEveryPartialCombinationIncludingOnlyAConcurrencyLimit() {
        var clear = List.<UnaryOperator<SourceTenantMembershipObservation.Builder>>of(
                SourceTenantMembershipObservation.Builder::clearTenant,
                SourceTenantMembershipObservation.Builder::clearMaxConcurrentQueries,
                SourceTenantMembershipObservation.Builder::clearMaxQueuedQueries,
                SourceTenantMembershipObservation.Builder::clearMaxDailyQueryCount,
                SourceTenantMembershipObservation.Builder::clearMaxDailyScanBytes);
        int all = (1 << clear.size()) - 1;
        for (int subset = 1; subset < all; subset++) {
            int missing = subset;
            service.alter = value -> {
                for (int field = 0; field < clear.size(); field++) {
                    if ((missing & (1 << field)) != 0) clear.get(field).apply(value);
                }
                return value;
            };
            assertMalformed();
        }
    }

    @Test
    void authoritativeAbsenceIsDistinctFromUnavailableAndCannotStandInForFileAcl() {
        service.alter = TenantMembershipClientTlsTest::withoutMembership;
        var absent = assertInstanceOf(NoActiveTenantMembership.class, read());
        assertEquals("alice", absent.principal());
        assertEquals(2, absent.authorizationRevision());
        absent.requireLive();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> source.readFileAcl(Optional.empty(), "alice", Optional.empty(), OptionalLong.empty(),
                        deadline, workflow())).getStatus().getCode());
        assertFalse(service.request.getMembershipOnly());
        service.override = ReadSourceCatalogAclResponse.newBuilder().setUnavailable(SourceAuthorityUnavailable
                .newBuilder().setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build();
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, read()).reason());
        service.override = ReadSourceCatalogAclResponse.newBuilder().setUnavailable(SourceAuthorityUnavailable
                .newBuilder().setReasonValue(999)).build();
        assertMalformed();
        service.override = ReadSourceCatalogAclResponse.getDefaultInstance();
        assertMalformed();
        service.override = ReadSourceCatalogAclResponse.newBuilder()
                .setObservation(SourceCatalogAclObservation.getDefaultInstance()).build();
        assertMalformed();
    }

    @Test
    void membershipRejectsPartialOrForeignResultsAndUnsignedOverflow() {
        var wrong = List.<UnaryOperator<SourceTenantMembershipObservation.Builder>>of(
                v -> v.clearRoute(), v -> v.setRoute(v.getRoute().toBuilder().setOwnerEpoch(99)),
                v -> v.clearApplied(), v -> v.setApplied(APPLIED.toBuilder().clearTerm()),
                v -> v.setApplied(APPLIED.toBuilder().setIndex(3)),
                v -> v.setApplied(APPLIED.toBuilder().setIndex(0)),
                v -> v.clearObservedAt(), v -> v.clearObservationExpiresAt(),
                v -> v.setObservedAt(MetaWireCodec.encodeInstant(Instant.now().plusSeconds(2))),
                v -> v.setObservationExpiresAt(v.getObservedAt()),
                v -> v.setObservationExpiresAt(MetaWireCodec.encodeInstant(Instant.now().plusSeconds(6))),
                v -> v.setPrincipal("bob"), v -> v.setAuthorizationRevision(3),
                v -> v.clearTenant(), v -> v.clearMaxConcurrentQueries(),
                v -> v.setMaxConcurrentQueries(Integer.MIN_VALUE), v -> v.setMaxQueuedQueries(Integer.MIN_VALUE),
                v -> v.setMaxDailyQueryCount(Long.MIN_VALUE), v -> v.setMaxDailyScanBytes(Long.MIN_VALUE),
                v -> v.setTenant(" "), v -> v.setTenant("租".repeat(342)));
        for (var change : wrong) {
            service.alter = change;
            assertMalformed();
        }
        for (long invalid : List.of(0L, Long.MIN_VALUE)) {
            service.alter = v -> v.setAuthorizationRevision(invalid);
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> source.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow()))
                    .getStatus().getCode());
        }
    }

    @Test
    void membershipUsesUnsignedRaftOrderAndRejectsAStaleCutAboveTheSignedRange() {
        var high = new MetaRoute(ROUTE.clusterIncarnation(), ROUTE.groupId(), ROUTE.scopeId(),
                1, Long.MIN_VALUE + 1, 1);
        var selected = client.sourceCatalogAuthority(high);
        service.alter = v -> v.setApplied(APPLIED.toBuilder().setIndex(Long.MIN_VALUE));
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> selected.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow()))
                .getStatus().getCode());
        for (long index : List.of(Long.MIN_VALUE + 1, -1L)) {
            service.alter = v -> v.setApplied(APPLIED.toBuilder().setIndex(index));
            assertInstanceOf(ActiveTenantMembership.class,
                    selected.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow()));
        }
    }

    @Test
    void membershipDoesNotBorrowTheFullCatalogResponseBudget() {
        var oversized = UnknownFieldSet.Field.newBuilder()
                .addLengthDelimited(ByteString.copyFrom(new byte[16 * 1024])).build();
        service.alter = v -> v.setUnknownFields(UnknownFieldSet.newBuilder().addField(500, oversized).build());
        // gRPC cancels the stream when the bounded response marshaller refuses an oversized frame.
        var failure = assertThrows(StatusRuntimeException.class, this::read);
        assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
        assertEquals(Status.Code.DATA_LOSS, Status.fromThrowable(failure.getCause()).getCode());
    }

    @Test
    void invalidCallerInputsAreRejectedBeforeAnyRead() {
        for (String name : List.of("", " ", "a\0b", "租".repeat(342), "a" + Character.MIN_HIGH_SURROGATE)) {
            assertThrows(IllegalArgumentException.class, () -> source.readTenantMembership(name,
                    OptionalLong.empty(), deadline, workflow()));
        }
        for (long revision : List.of(0L, -1L)) {
            assertThrows(IllegalArgumentException.class, () -> source.readTenantMembership("alice",
                    OptionalLong.of(revision), deadline, workflow()));
        }
        assertNull(service.request);
    }

    @Test
    void membershipAndAbsenceCannotOutliveTheSelectedObservation() {
        for (boolean active : List.of(true, false)) {
            var elapsed = new AtomicLong();
            var now = Instant.now();
            var workflow = MetaCallDeadline.fromOriginalSample(deadline, CAP, now, 0, now, Instant::now, elapsed::get);
            service.alter = v -> active ? v : withoutMembership(v);
            var result = source.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow);
            var verified = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedTenantMembership.class, result);
            verified.requireLive();
            elapsed.set(Duration.ofSeconds(5).toNanos());
            assertEquals(Status.Code.DEADLINE_EXCEEDED,
                    assertThrows(StatusRuntimeException.class, verified::requireLive).getStatus().getCode());
            if (active) {
                var membership = assertInstanceOf(ActiveTenantMembership.class, result);
                assertEquals(Status.Code.DEADLINE_EXCEEDED,
                        assertThrows(StatusRuntimeException.class, membership::queryLimits).getStatus().getCode());
            }
        }
    }

    @Test
    void replyCannotRestartAnExpiredMonotonicWorkflow() {
        var elapsed = new AtomicLong();
        var now = Instant.now();
        var workflow = MetaCallDeadline.fromOriginalSample(deadline, CAP, now, 0, now, Instant::now, elapsed::get);
        service.beforeReply = () -> elapsed.set(CAP.toNanos());
        assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                () -> source.readTenantMembership("alice", OptionalLong.empty(), deadline, workflow))
                .getStatus().getCode());
    }

    private static SourceTenantMembershipObservation.Builder withoutMembership(
            SourceTenantMembershipObservation.Builder value) {
        return value.clearTenant().clearMaxConcurrentQueries().clearMaxQueuedQueries()
                .clearMaxDailyQueryCount().clearMaxDailyScanBytes();
    }

    private MetaCallDeadline workflow() { return MetaCallDeadline.start(deadline, CAP); }

    private static Intent intent(String certificate, Action action) {
        var owner = new DdlOwner(new ExecutionAnchor("membership", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), certificate, 1);
        return new Intent(owner, "21".repeat(32), "tenant", "alice", 7, "bob", action);
    }

    @Test
    void matchesRustOriginalAndRejectsMissingOrInconsistentReceipts() {
        vector(Action.GRANT, "2218272144ac29ce5b2885f5f6893c2974cb44f84abd5c26f174836c73969b9a",
                "5a36c45f4ae283104c14319d4013199681c59844633542504e0214f2db9bfdb6");
        vector(Action.REVOKE, "0a62ba710b03935f7acf525994e9498cd3f4bd26a6b7d64520ea9b67e6be05d0",
                "0e9b953e4dc29a7211cbbf4f6ec9086b8faa206297ed938bc815d4c919620532");
    }

    private static void vector(Action action, String statement, String digest) {
        var change = intent("19".repeat(32), action);
        var input = change.request(MetaWireCodec.encodeRoute(ROUTE), Instant.ofEpochSecond(100));
        var hex = HexFormat.of();
        assertEquals("205d204bfa7a8cc364f108b53493bfce14176ec77798a0095f4dea633d4999f4",
                hex.formatHex(input.getOperationId().toByteArray()));
        assertEquals(statement, change.statementSha256());
        assertEquals(digest, hex.formatHex(input.getIntentSha256().toByteArray()));
        var receipt = receipt(input);
        var result = receipt.getTenantMembership();
        assertEquals(new TenantMembershipClient.Committed(true, 8, 9),
                TenantMembershipClient.checked(input, change, receipt));
        for (var wrong : List.of(receipt.toBuilder().clearTenantMembership().build(),
                receipt.toBuilder().clearIntentSha256().build(), receipt.toBuilder().clearOperationId().build(),
                receipt.toBuilder().setTenantMembership(result.toBuilder().clearChanged()).build(),
                receipt.toBuilder().setTenantMembership(result.toBuilder().setChanged(false)).build(),
                receipt.toBuilder().setTenantMembership(result.toBuilder().setAuthorizationRevision(7)).build())) {
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> TenantMembershipClient.checked(input, change, wrong)).getStatus().getCode());
        }
    }

    @Test
    void resolvesLostMembershipReceiptOnTheSameAuthenticatedChannelWithoutResubmission() throws Exception {
        var authorityClient = client.tenantMembership(ROUTE);
        String certificate;
        try (var input = Files.newInputStream(actor.certificateChain())) {
            certificate = Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                    .generateCertificate(input).getEncoded());
        }
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                () -> authorityClient.mutate(intent(peer, Action.GRANT), deadline, workflow())).getStatus().getCode());
        var change = intent(certificate, Action.GRANT);
        assertEquals(new TenantMembershipClient.Committed(true, 8, 9),
                authorityClient.mutate(change, deadline, workflow()));
        assertEquals(1, service.submissions.get());
        assertEquals(change.request(MetaWireCodec.encodeRoute(ROUTE), deadline), service.original);
        assertEquals(service.original, service.lookup.getOriginal());
    }

    @Test
    void lostPrivilegeReceiptResolvesTheExactStatementAndRejectsAFalseSuccess() throws Exception {
        var authorityClient = client.privilegeAuthority(ROUTE);
        String certificate;
        try (var input = Files.newInputStream(actor.certificateChain())) {
            certificate = Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                    .generateCertificate(input).getEncoded());
        }
        var base = intent(certificate, Action.GRANT);
        var grant = new PrivilegeAuthorityClient.Change(PrivilegeAuthorityClient.Operation.GRANT,
                true, false, "TABLE", "lake", "sales", "orders", java.util.Set.of("SELECT", "INSERT"),
                java.util.Set.of("qa", "数据"));
        var change = new PrivilegeAuthorityClient.Intent(base.owner(), base.acceptanceSha256(),
                base.tenant(), base.actor(), base.authorizationRevision(), grant);
        var committed = assertInstanceOf(PrivilegeAuthorityClient.Committed.class,
                authorityClient.mutate(change, deadline, workflow()));
        assertEquals(new PrivilegeAuthorityClient.Outcome(8, 4, Instant.ofEpochSecond(7)),
                committed.original().orElseThrow());
        assertEquals(1, service.submissions.get());
        assertEquals(change.request(MetaWireCodec.encodeRoute(ROUTE), deadline), service.original);
        assertEquals(service.original, service.lookup.getOriginal());
        var receipt = receipt(service.original);
        var value = receipt.getPrivilege();
        for (var invalid : List.of(value.toBuilder().clearConfirmed(), value.toBuilder().setConfirmed(false),
                value.toBuilder().clearChangedGrants(), value.toBuilder().setAuthorizationRevision(7),
                value.toBuilder().clearRecordedAt(), value.toBuilder().setRecordedAt(receipt.getOriginalDeadline()))) {
            var malformed = receipt.toBuilder().setPrivilege(invalid).build();
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> PrivilegeAuthorityClient.checked(service.original, change, malformed)).getStatus().getCode());
        }
    }

    private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest input) {
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setAppliedRevision(9)
                .setOriginalDeadline(input.getAbsoluteDeadline()).setOperationId(input.getOperationId())
                .setIntentSha256(input.getIntentSha256());
        if (input.hasPrivilege()) {
            return receipt.setPrivilege(org.pangrova.protocol.meta.v1.SourcePrivilegeOutcome.newBuilder()
                    .setConfirmed(true).setAuthorizationRevision(8).setChangedGrants(4)
                    .setRecordedAt(MetaWireCodec.encodeInstant(Instant.ofEpochSecond(7)))).build();
        }
        return receipt.setTenantMembership(SourceTenantMembershipOutcome
                        .newBuilder().setChanged(true).setAuthorizationRevision(8)).build();
    }

    private TenantMembershipResult read() {
        return source.readTenantMembership("alice", OptionalLong.of(2), deadline, workflow());
    }

    private void assertMalformed() {
        assertEquals(Status.Code.DATA_LOSS,
                assertThrows(StatusRuntimeException.class, this::read).getStatus().getCode());
    }

    private static final class MembershipService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        private final AtomicLong submissions = new AtomicLong();
        volatile SourceAuthorityMutationRequest original;
        volatile ResolveSourceAuthorityRequest lookup;

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest input,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            original = input;
            submissions.incrementAndGet();
            out.onError(Status.UNAVAILABLE.asRuntimeException());
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest input,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            lookup = input;
            out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(receipt(original)).build());
            out.onCompleted();
        }

        volatile ReadSourceCatalogAclRequest request;
        volatile ReadSourceCatalogAclResponse override;
        volatile UnaryOperator<SourceTenantMembershipObservation.Builder> alter = value -> value;
        volatile Runnable beforeReply = () -> {};

        @Override
        public void readSourceCatalogAcl(ReadSourceCatalogAclRequest input,
                StreamObserver<ReadSourceCatalogAclResponse> out) {
            request = input;
            Instant now = Instant.now();
            var value = SourceTenantMembershipObservation.newBuilder().setRoute(input.getRoute()).setApplied(APPLIED)
                    .setObservedAt(MetaWireCodec.encodeInstant(now))
                    .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(4)))
                    .setPrincipal(input.getPrincipal()).setAuthorizationRevision(2)
                    .setTenant("tenant-a").setMaxConcurrentQueries(0).setMaxQueuedQueries(0)
                    .setMaxDailyQueryCount(0).setMaxDailyScanBytes(0);
            beforeReply.run();
            out.onNext(override != null ? override : ReadSourceCatalogAclResponse.newBuilder()
                    .setMembership(alter.apply(value)).build());
            out.onCompleted();
        }
    }
}
