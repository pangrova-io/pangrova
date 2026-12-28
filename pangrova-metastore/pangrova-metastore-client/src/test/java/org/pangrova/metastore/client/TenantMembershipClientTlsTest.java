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
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.NoActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.TenantMembershipResult;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Unavailable;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceTenantMembershipObservation;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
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

    private TenantMembershipResult read() {
        return source.readTenantMembership("alice", OptionalLong.of(2), deadline, workflow());
    }

    private void assertMalformed() {
        assertEquals(Status.Code.DATA_LOSS,
                assertThrows(StatusRuntimeException.class, this::read).getStatus().getCode());
    }

    private static final class MembershipService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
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
