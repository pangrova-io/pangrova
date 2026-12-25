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
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceStageProgressOutcome;
import org.pangrova.protocol.meta.v1.SourceTaskProgressOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class SourcePublicationAuthorityClientTlsTest {
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    @TempDir Path temporary;

    @Test
    void onlyActualDirectEnteredCanBeClaimedAndResolutionNeverReenters() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            var workflow = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    api.mutate(original, workflow));
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow(deadline)));
            var foreign = original(api, f.certificate, deadline);
            assertThrows(StatusRuntimeException.class, () -> entered.claim(foreign, workflow));
            var receipt = entered.claim(original, workflow);
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow));
            var replay = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.mutate(original, workflow(deadline)));
            assertEquals(receipt, replay.receipt());
            var status = assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(original, deadline, workflow(deadline)));
            assertEquals(receipt, status.receipt());
            assertEquals(2, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void wrongOrdinalAndLostReplyNeverGrantPhysicalIoOrRetry() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var original = original(api, f.certificate, deadline);
            f.service.mode = 1;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 3;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 4;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 2;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            assertEquals(4, f.service.mutations.get());
            f.service.mode = 0;
            assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    api.resolve(original, deadline, workflow(deadline)));
            assertEquals(4, f.service.mutations.get());
        }
    }

    @Test
    void newlyEnteredRevisionMustBeStrictlyAfterRouteUnsigned() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var normal = f.client.sourcePublicationAuthority(route(6));
            var original = original(normal, f.certificate, deadline);
            f.service.mode = 8;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> normal.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            var high = f.client.sourcePublicationAuthority(route(Long.MIN_VALUE));
            var highOriginal = original(high, f.certificate, deadline);
            f.service.mode = 9;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> high.mutate(highOriginal, workflow(deadline)))
                            .getStatus().getCode());
            var lower = f.client.sourcePublicationAuthority(route(Long.MAX_VALUE));
            var lowerOriginal = original(lower, f.certificate, deadline);
            f.service.mode = 10;
            var live = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    lower.mutate(lowerOriginal, live));
            assertEquals(Long.MIN_VALUE, entered.claim(lowerOriginal, live).getAppliedRevision());
            f.service.mode = 0;
            assertInstanceOf(SourcePublicationAuthorityClient.Known.class,
                    lower.resolve(lowerOriginal, deadline, workflow(deadline)));
            assertEquals(3, f.service.mutations.get());
        }
    }

    private static MetaRoute route(long revision) {
        return new MetaRoute(ROUTE.clusterIncarnation(), ROUTE.groupId(), ROUTE.scopeId(), 1, revision, 1);
    }

    @Test
    void taskFrameStartRequiresExactTaskEntryAndAction() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var api = f.client.sourcePublicationAuthority(ROUTE);
            var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                    "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
            var coordinator = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                    Instant.ofEpochSecond(1), deadline.plusSeconds(10)), f.certificate, 6);
            var owner = new SourceTaskIntentCodec.Owner(source, coordinator, "writer", "14".repeat(32),
                    "15".repeat(32), 8, 9, "16".repeat(32));
            var role = new SourceTaskIntentCodec.Logical();
            var original = api.originalTaskFrame(owner, role, f.certificate, new SourceTaskIntentCodec.Start(),
                    ByteString.copyFromUtf8("task-frame-start"), deadline);
            f.service.mode = 5;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 6;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> api.mutate(original, workflow(deadline)))
                            .getStatus().getCode());
            f.service.mode = 7;
            var workflow = workflow(deadline);
            var entered = assertInstanceOf(SourcePublicationAuthorityClient.Entered.class,
                    api.mutate(original, workflow));
            assertEquals(6, entered.claim(original, workflow).getTaskProgress().getAction());
            assertThrows(StatusRuntimeException.class, () -> entered.claim(original, workflow));
            assertEquals(3, f.service.mutations.get());
        }
    }

    private static SourcePublicationAuthorityClient.OriginalCall original(SourcePublicationAuthorityClient api,
            String certificate, Instant deadline) {
        var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
        var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                Instant.ofEpochSecond(1), deadline.plusSeconds(10)), certificate, 6);
        var write = new SourcePublicationIntentCodec.Write(source, owner, "writer", "05".repeat(32),
                "06".repeat(32), 8, 9);
        return api.originalStage(write, certificate, new SourcePublicationIntentCodec.Start(2),
                ByteString.copyFromUtf8("start"), deadline);
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();
        volatile int mode;

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            int count = mutations.incrementAndGet();
            if (mode == 2) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            var receipt = receipt(request, mode == 1 ? 3 : 2, mode == 3 ? 1 : 2);
            if (mode == 4) {
                receipt = receipt.toBuilder().setAppliedRevision(request.getRoute().getDirectoryRevision()).build();
            }
            if (mode == 8 || mode == 9 || mode == 10) {
                long revision = switch (mode) {
                    case 8 -> request.getRoute().getDirectoryRevision() - 1;
                    case 9 -> Long.MAX_VALUE;
                    default -> Long.MIN_VALUE;
                };
                receipt = receipt.toBuilder().setAppliedRevision(revision).build();
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(SourceAuthorityEntered.Kind.STAGE)
                        .setReceipt(receipt));
            } else if (mode >= 5) {
                receipt = receipt.toBuilder().setTaskProgress(SourceTaskProgressOutcome.newBuilder()
                        .setAction(mode == 6 ? 7 : 6).setStateSha256(ByteString.copyFromUtf8("a".repeat(32))))
                        .build();
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(mode == 5
                        ? SourceAuthorityEntered.Kind.STAGE : SourceAuthorityEntered.Kind.TASK).setReceipt(receipt));
            } else if (count == 1 || mode == 1 || mode == 3 || mode == 4) {
                response.setEntered(SourceAuthorityEntered.newBuilder().setKind(SourceAuthorityEntered.Kind.STAGE)
                        .setReceipt(receipt));
            } else {
                response.setReceipt(receipt);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            resolutions.incrementAndGet();
            out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(receipt(request.getOriginal(), 2, 2))
                    .build());
            out.onCompleted();
        }

        private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest original, int ordinal,
                int phase) {
            return SourceAuthorityMutationReceipt.newBuilder().setOperationId(original.getOperationId())
                    .setIntentSha256(original.getIntentSha256()).setOriginalDeadline(original.getAbsoluteDeadline())
                    .setAppliedRevision(7).setStageProgress(SourceStageProgressOutcome.newBuilder().setAction(3)
                            .setPhase(phase).setOrdinal(ordinal).setStateSha256(ByteString.copyFromUtf8("a".repeat(32))))
                    .build();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final String certificate;
        final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            certificate = fingerprint(clientIdentity.certificateChain());
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override
        public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static String fingerprint(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return Sha256Digests.sha256Hex(
                    CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }
}
