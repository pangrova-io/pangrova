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
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogState;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogUse;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Ack;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.ProviderActor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Reserve;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Start;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceCatalogConfigProgressOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Actual mutual TLS generated RPC transport, not independent Rust durable state qualification. */
final class SourceCatalogAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final ByteString DIGEST = ByteString.copyFrom(new byte[32]);
    private static final String SUBJECT = "21".repeat(32);
    private static final Start START = new Start(new ProviderActor("19".repeat(32), 3));

    @Test
    void sharedMutationAndResolutionDecodersKeepTheirOwnInclusiveBounds() {
        var original = SourceAuthorityChecks.original(MetaWireCodec.encodeRoute(ROUTE),
                ByteString.copyFromUtf8("catalog-op"), ByteString.copyFromUtf8("a".repeat(32)), Instant.now()).build();
        var receipt = FixtureService.receipt(original);
        var mutation = SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build();
        var resolution = ResolveSourceAuthorityResponse.newBuilder().setReceipt(receipt).build();
        byte[] first = mutation.toByteArray();
        byte[] second = resolution.toByteArray();
        assertEquals(mutation, SourceAuthorityChecks.mutationMethod(first.length)
                .parseResponse(new ByteArrayInputStream(first)));
        assertEquals(resolution, SourceAuthorityChecks.resolutionMethod(second.length)
                .parseResponse(new ByteArrayInputStream(second)));
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> SourceAuthorityChecks.mutationMethod(first.length - 1)
                        .parseResponse(new ByteArrayInputStream(first))).getStatus().getCode());
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> SourceAuthorityChecks.resolutionMethod(second.length - 1)
                        .parseResponse(new ByteArrayInputStream(second))).getStatus().getCode());
    }

    @Test
    void onlyFirstEnteredAllowsProviderStartAndExplicitResolutionCannotEnter() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var original = original();
            var client = f.client.sourceCatalogAuthority(ROUTE);
            var startWorkflow = workflow(deadline);
            var first = assertInstanceOf(SourceCatalogAuthorityClient.Entered.class,
                    client.mutate(original, SUBJECT, START, deadline, startWorkflow));
            assertThrows(IllegalArgumentException.class,
                    () -> first.claimStart(original, SUBJECT, START, deadline, workflow(deadline)));
            assertEquals(SourceCatalogIntentCodec.startSha256(original, START.actor()),
                    first.claimStart(original, SUBJECT, START, deadline, startWorkflow));
            assertThrows(IllegalStateException.class,
                    () -> first.claimStart(original, SUBJECT, START, deadline, startWorkflow));
            var replay = assertInstanceOf(SourceCatalogAuthorityClient.Committed.class,
                    client.mutate(original, SUBJECT, START, deadline, workflow(deadline)));
            assertEquals(first.receipt(), replay.receipt());
            Instant status = Instant.now().plusSeconds(30);
            var resolved = assertInstanceOf(SourceCatalogAuthorityClient.Committed.class,
                    client.resolve(original, SUBJECT, START, deadline, status, workflow(status)));
            assertEquals(first.receipt(), resolved.receipt());
            var encoded = SourceCatalogIntentCodec.encodeIntent(original, SUBJECT, START, deadline);
            var sent = f.service.lastStatus.getOriginal();
            assertEquals(encoded.intentSha256(), sent.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(sent.getCatalog(), 27,
                    encoded.canonicalOriginalBody(), encoded.intentSha256());
            f.service.mode = 1;
            var missing = assertInstanceOf(SourceCatalogAuthorityClient.Missing.class,
                    client.resolve(original, SUBJECT, START, deadline, status, workflow(status)));
            assertEquals(first.receipt().getOperationId(), missing.observation().getOperationId());
            f.service.mode = 6;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.resolve(original, SUBJECT, START, deadline, status, workflow(status)))
                    .getStatus().getCode());
            assertEquals(2, f.service.mutations.get());
        }
    }

    @Test
    void malformedEntryReceiptAndLostReplyDoNotEnterOrRetry() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            for (int mode : List.of(2, 3, 4)) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.mutate(original(), SUBJECT, START, deadline, workflow(deadline)))
                        .getStatus().getCode());
            }
            f.service.mode = 5;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(original(), SUBJECT, START, deadline, workflow(deadline)))
                    .getStatus().getCode());
            assertEquals(4, f.service.mutations.get());
            f.service.mode = 0;
            assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(original(), SUBJECT, new Reserve(), deadline, workflow(deadline)));
            assertEquals(5, f.service.mutations.get());
        }
    }

    @Test
    void separateStatusDeadlineMayResolveExpiredOriginalButDoesNotRewriteIt() throws Exception {
        try (var f = new Fixture()) {
            Instant expired = Instant.now().minusSeconds(1);
            Instant live = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(original(), SUBJECT, START, expired, workflow(live)));
            assertEquals(0, f.service.mutations.get());
            f.service.mode = 1;
            assertInstanceOf(SourceCatalogAuthorityClient.Missing.class,
                    client.resolve(original(), SUBJECT, START, expired, live, workflow(live)));
            assertEquals(at(expired), f.service.lastStatus.getOriginal().getAbsoluteDeadline());
            assertEquals(at(live), f.service.lastStatus.getStatusDeadline());
        }
    }

    @Test
    void oldStartDeadlineDoesNotDiscardExactLateCustodyAck() throws Exception {
        try (var f = new Fixture()) {
            Instant expired = Instant.now().minusSeconds(1);
            Instant custody = Instant.now().plusSeconds(30);
            var original = original();
            var exact = new ObjectRef(original.draft().target().target().acknowledged("original-version"),
                    original.draft().target().contentSha256());
            var action = new Ack(START.actor(), SourceCatalogIntentCodec.startSha256(original, START.actor()), exact);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(original, SUBJECT, START, expired, workflow(custody)));
            f.service.mode = 7;
            var ack = assertInstanceOf(SourceCatalogAuthorityClient.Committed.class,
                    client.mutate(original, SUBJECT, action, custody, workflow(custody)));
            assertEquals(3, ack.receipt().getCatalogConfigProgress().getPhase());
            assertEquals(1, f.service.mutations.get());
            assertEquals(at(custody), ack.receipt().getOriginalDeadline());
        }
    }

    private static class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final AtomicInteger mutations = new AtomicInteger();
        volatile int mode;
        volatile ResolveSourceAuthorityRequest lastStatus;

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            int count = mutations.incrementAndGet();
            if (mode == 5) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var receipt = receipt(request);
            if (mode == 7) {
                receipt = receipt.toBuilder().setCatalogConfigProgress(
                        receipt.getCatalogConfigProgress().toBuilder().setAction(3).setPhase(3)).build();
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
                out.onCompleted();
                return;
            }
            if (mode == 3) receipt = receipt.toBuilder().setIntentSha256(DIGEST).build();
            if (mode == 4) {
                receipt = receipt.toBuilder().setCatalogConfigProgress(
                        receipt.getCatalogConfigProgress().toBuilder().setPhase(3)).build();
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            if (count == 1 || mode != 0 || count == 5) {
                response.setEntered(SourceAuthorityEntered.newBuilder().setReceipt(receipt)
                        .setKind(mode == 2 ? SourceAuthorityEntered.Kind.TASK : SourceAuthorityEntered.Kind.CATALOG_CONFIG));
            } else {
                response.setReceipt(receipt);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            lastStatus = request;
            var original = request.getOriginal();
            var response = ResolveSourceAuthorityResponse.newBuilder();
            if (mode == 1 || mode == 6) {
                response.setMissing(SourceAuthorityMissing.newBuilder().setOperationId(original.getOperationId())
                        .setIntentSha256(original.getIntentSha256())
                        .setObservedAt(at(mode == 6 ? Instant.now().plusSeconds(10) : Instant.now()))
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8)));
            } else {
                response.setReceipt(receipt(original));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request) {
            return SourceAuthorityMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(7).setCatalogConfigProgress(SourceCatalogConfigProgressOutcome.newBuilder()
                            .setAction(2).setPhase(2).setTransferSha256(ByteString.copyFromUtf8("a".repeat(32)))).build();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static String fingerprint(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }

    private static DraftIntent original() {
        var projection = new CatalogProjection("lake", "lance", "inc", CatalogType.CONNECTOR,
                CatalogState.ACTIVE, CatalogUse.SERVING, 1, List.of("tenant"), Optional.empty(), Optional.empty());
        var target = new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3, "44".repeat(32),
                "private/config", 42), "15".repeat(32));
        var owner = new DdlOwner(new ExecutionAnchor("create-catalog", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new DraftIntent("create-catalog", "tenant", "writer", owner, Optional.empty(),
                new CatalogDraft(projection, target, "2c".repeat(32)));
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static AnchorInstant at(Instant time) {
        return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond()).setNano(time.getNano()).build();
    }
}
