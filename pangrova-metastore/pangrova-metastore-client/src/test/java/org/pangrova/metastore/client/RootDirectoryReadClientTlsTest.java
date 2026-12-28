package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.ResolvedScopeRoute;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Actual local root TLS transport fixture, not Rust authority qualification. */
final class RootDirectoryReadClientTlsTest {
    @TempDir Path temporary;
    private static final ByteString ROOT = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final ByteString WORKER = ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final MetaRoute ROOT_ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ROOT.toByteArray(), 1, 1, 1);

    @Test
    void actualRootSelectedScopeHasOwnExactEpochAndInitialMembershipZeroIsValid() throws Exception {
        try (var fixture = new Fixture()) {
            var picked = fixture.client.resolveScopeRoute(ROOT_ROUTE, WORKER, deadline());
            assertEquals(new MetaRoute(new byte[]{1}, new byte[]{2}, WORKER.toByteArray(), 4, 9, 7), picked);
            assertEquals(1, fixture.service.calls);
        }
    }

    @Test
    void actualRootForeignGroupUnknownScopeAndExpiredFutureCutNeverRedirect() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.service.mode = 1;
            expect(Status.Code.UNAVAILABLE, fixture);
            fixture.service.mode = 2;
            expect(Status.Code.DATA_LOSS, fixture);
            fixture.service.mode = 3;
            expect(Status.Code.DATA_LOSS, fixture);
            fixture.service.mode = 4;
            expect(Status.Code.DATA_LOSS, fixture);
            fixture.service.mode = 5;
            expect(Status.Code.UNAVAILABLE, fixture);
            fixture.service.mode = 6;
            expect(Status.Code.DATA_LOSS, fixture);
            assertEquals(6, fixture.service.calls);
        }
    }

    private static void expect(Status.Code code, Fixture fixture) {
        assertEquals(code, assertThrows(StatusRuntimeException.class,
                () -> fixture.client.resolveScopeRoute(ROOT_ROUTE, WORKER, deadline())).getStatus().getCode());
    }

    private static Instant deadline() { return Instant.now().plusSeconds(8); }

    private static AnchorInstant at(Instant instant) {
        return AnchorInstant.newBuilder().setEpochSecond(instant.getEpochSecond()).setNano(instant.getNano()).build();
    }

    private static final class Service extends RootDirectoryReadServiceGrpc.RootDirectoryReadServiceImplBase {
        int mode;
        int calls;

        @Override public void resolveScopeRoute(ResolveScopeRouteRequest request,
                StreamObserver<ResolveScopeRouteResponse> out) {
            calls++;
            assertEquals(MetaWireCodec.encodeRoute(ROOT_ROUTE), request.getRootRoute());
            assertEquals(WORKER, request.getScopeId());
            if (mode == 5) {
                out.onNext(ResolveScopeRouteResponse.newBuilder().setUnavailable(WorkerUnavailable.newBuilder()
                        .setReason(WorkerUnavailable.Reason.NO_QUORUM)).build());
            } else {
                var route = request.getRootRoute().toBuilder().setScopeId(mode == 2 ? ROOT : WORKER)
                        .setGroupId(mode == 1 ? ByteString.copyFrom(new byte[]{9}) : request.getRootRoute().getGroupId())
                        .setOwnerEpoch(4).setDirectoryRevision(9).setAuthorityEpoch(7);
                var rootApplied = RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(12);
                var membership = RaftLogId.newBuilder().setTerm(0).setNodeId(0).setIndex(0);
                if (mode == 6) membership.setTerm(2).setIndex(10);
                Instant now = Instant.now();
                var selected = ResolvedScopeRoute.newBuilder().setRoute(route).setRootApplied(rootApplied)
                        .setGroupMembership(membership).setObservedAt(at(mode == 3 ? now.plusSeconds(3) : now.minusSeconds(2)))
                        .setExpiresAt(at(mode == 4 ? now.minusSeconds(1) : now.plusSeconds(4)));
                out.onNext(ResolveScopeRouteResponse.newBuilder().setRoute(selected).build());
            }
            out.onCompleted();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final Service service = new Service();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            try (var input = Files.newInputStream(serverIdentity.certificateChain())) {
                String pin = Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                        .generateCertificate(input).getEncoded());
                client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                        new byte[]{1}, new byte[]{2},
                        authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(), pin));
            }
        }

        @Override public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }
}
