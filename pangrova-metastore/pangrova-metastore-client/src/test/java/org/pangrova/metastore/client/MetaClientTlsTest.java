package org.pangrova.metastore.client;

import io.grpc.stub.StreamObserver;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentAnchorObservation;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MetaClientTlsTest {
    @TempDir
    Path temporary;

    @Test
    void realMutualTlsLeafPinHostnameAndGroupGate() throws Exception {
        try (var authority = new TestTlsAuthority(temporary)) {
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var otherIdentity = authority.issue("other-meta", "localhost", false);
            var pin = fingerprint(serverIdentity.certificateChain());
            var otherPin = fingerprint(otherIdentity.certificateChain());
            AtomicInteger calls = new AtomicInteger();
            var service = new ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase() {
                @Override
                public void readCurrentExecutionAnchor(ReadCurrentExecutionAnchorRequest request,
                        StreamObserver<ReadCurrentExecutionAnchorResponse> observer) {
                    calls.incrementAndGet();
                    Instant now = Instant.now();
                    observer.onNext(ReadCurrentExecutionAnchorResponse.newBuilder()
                            .setObservation(CurrentAnchorObservation.newBuilder()
                                    .setRoute(request.getRoute()).setExecutionId(request.getExecutionId())
                                    .setAppliedRevision(2).setObservedAt(AnchorInstant.newBuilder()
                                            .setEpochSecond(now.getEpochSecond()).setNano(now.getNano()))
                                    .setAbsent(CurrentAnchorAbsent.getDefaultInstance()))
                            .build());
                    observer.onCompleted();
                }
            };
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                            serverIdentity.privateKey().toFile())
                    .trustManager(authority.root().toFile()).clientAuth(ClientAuth.REQUIRE).build();
            var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            try {
                var route = new MetaRoute(new byte[] {1}, new byte[] {2}, new byte[] {3}, 1, 1, 1);
                assertThrows(IllegalArgumentException.class, () -> new MetaClientConfig("localhost",
                        server.getPort(), "localhost", new byte[] {1}, new byte[] {2}, authority.root(),
                        clientIdentity.certificateChain(), clientIdentity.privateKey(), "AB".repeat(32)));
                var config = new MetaClientConfig("localhost", server.getPort(), "localhost",
                        new byte[] {1}, new byte[] {2},
                        authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(), pin);
                assertEquals("localhost", config.tlsServerName());
                SelectedMetaScope selected;
                try (var client = new MetaClient(config)) {
                    var original = MetaWireCodec.encodeRoute(route);
                    var bytes = original.getScopeId().toByteArray();
                    var external = original.toBuilder().setScopeId(
                            com.google.protobuf.UnsafeByteOperations.unsafeWrap(bytes)).build();
                    selected = SelectedMetaScope.bind(client, external);
                    bytes[0] = 0;
                    assertEquals(original, selected.wire());
                    assertThrows(IllegalArgumentException.class, () -> SelectedMetaScope.bind(client,
                            original.toBuilder().clearDirectoryRevision().build()));
                    assertTrue(selected.readCurrentExecutionAnchor("query", Instant.now().plusSeconds(5),
                            OptionalLong.of(1)).isEmpty());
                    assertTrue(client.readCurrentExecutionAnchor(route, "query", Instant.now().plusSeconds(5),
                            OptionalLong.of(2)).isEmpty());
                    var wrongGroup = new MetaRoute(new byte[] {1}, new byte[] {9}, new byte[] {3}, 1, 1, 1);
                    assertThrows(IllegalStateException.class, () -> SelectedMetaScope.bind(client,
                            MetaWireCodec.encodeRoute(wrongGroup)));
                    assertThrows(IllegalStateException.class, () -> client.readCurrentExecutionAnchor(wrongGroup,
                            "query", Instant.now().plusSeconds(1), OptionalLong.empty()));
                }
                assertThrows(IllegalStateException.class, selected::wire);
                assertEquals(2, calls.get());
                for (var wrong : new MetaClientConfig[] {
                        new MetaClientConfig("localhost", server.getPort(), "localhost", new byte[] {1}, new byte[] {2},
                                authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(), otherPin),
                        new MetaClientConfig("127.0.0.1", server.getPort(), "127.0.0.1", new byte[] {1}, new byte[] {2},
                                authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(), pin),
                        new MetaClientConfig("127.0.0.1", server.getPort(), "other.example", new byte[] {1},
                                new byte[] {2}, authority.root(), clientIdentity.certificateChain(),
                                clientIdentity.privateKey(), pin),
                        new MetaClientConfig("127.0.0.1", server.getPort(), "localhost", new byte[] {1},
                                new byte[] {2}, authority.root(), clientIdentity.certificateChain(),
                                clientIdentity.privateKey(), otherPin)}) {
                    try (var client = new MetaClient(wrong)) {
                        assertThrows(RuntimeException.class, () -> client.readCurrentExecutionAnchor(route,
                                "query", Instant.now().plusSeconds(2), OptionalLong.empty()));
                    }
                }
                assertEquals(2, calls.get());
                var separated = new MetaClientConfig("127.0.0.1", server.getPort(), "localhost",
                        new byte[] {1}, new byte[] {2}, authority.root(),
                        clientIdentity.certificateChain(), clientIdentity.privateKey(), pin);
                assertEquals("localhost", separated.tlsServerName());
                try (var client = new MetaClient(separated)) {
                    assertTrue(client.readCurrentExecutionAnchor(route, "query", Instant.now().plusSeconds(5),
                            OptionalLong.empty()).isEmpty());
                }
                assertEquals(3, calls.get());
            } finally {
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void tlsServerNameIsBoundedDnsAndRejectsBlankInvalidOrOversizedNames() {
        var ca = temporary.resolve("ca.pem");
        var cert = temporary.resolve("cert.pem");
        var key = temporary.resolve("key.pem");
        var digest = "AB".repeat(32).toLowerCase();
        for (String invalid : new String[] {"", " ", "localhost:443", "bad name", "-bad", "bad-", "a..b",
                ".example", "example.", "under_score", "x".repeat(254), "a".repeat(64) + ".example"}) {
            assertThrows(IllegalArgumentException.class, () -> new MetaClientConfig("127.0.0.1", 7041,
                    invalid, new byte[] {1}, new byte[] {2}, ca, cert, key, digest), invalid);
        }
    }

    private static String fingerprint(Path cert) throws Exception {
        try (var input = Files.newInputStream(cert)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }
}
