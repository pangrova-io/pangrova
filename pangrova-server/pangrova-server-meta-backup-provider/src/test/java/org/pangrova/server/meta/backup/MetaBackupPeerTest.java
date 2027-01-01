package org.pangrova.server.meta.backup;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightRequest;
import org.pangrova.protocol.meta.v1.MetaBackupProviderServiceGrpc;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaBackupPeerTest {
    @Test
    void authenticatedHandlerFailureKeepsItsOriginalStatus(@TempDir Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var server = ca.issue("provider", "localhost", false);
            var caller = ca.issue("caller", "localhost", false);
            var listener = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(GrpcSslContexts.forServer(server.certificateChain().toFile(),
                            server.privateKey().toFile()).trustManager(ca.root().toFile())
                            .clientAuth(ClientAuth.REQUIRE).build())
                    .addService(admission()).build().start();
            try {
                var channel = NettyChannelBuilder.forAddress("localhost", listener.getPort()).disableRetry()
                        .sslContext(GrpcSslContexts.forClient().trustManager(ca.root().toFile())
                                .keyManager(caller.certificateChain().toFile(), caller.privateKey().toFile()).build())
                        .build();
                try {
                    var client = MetaBackupProviderServiceGrpc.newBlockingStub(channel)
                            .withDeadlineAfter(5, TimeUnit.SECONDS);
                    var rejected = assertThrows(StatusRuntimeException.class,
                            () -> client.preflightBackupTarget(MetaBackupPreflightRequest.getDefaultInstance()));
                    assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode());
                } finally {
                    assertTrue(channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
                }
            } finally {
                assertTrue(listener.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    private static ServerServiceDefinition admission() {
        var method = MetaBackupProviderServiceGrpc.getPreflightBackupTargetMethod();
        return ServerServiceDefinition.builder(MetaBackupProviderServiceGrpc.SERVICE_NAME)
                .addMethod(method, (call, headers) -> {
                    try {
                        return new MetaBackupPeer().interceptCall(call, headers, (accepted, metadata) -> {
                            MetaBackupPeer.originalLeaf();
                            throw Status.RESOURCE_EXHAUSTED.asRuntimeException();
                        });
                    } catch (StatusRuntimeException failure) {
                        call.close(failure.getStatus(), new Metadata());
                        return new ServerCall.Listener<>() {};
                    }
                }).build();
    }
}
