package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.TlsChannelCredentials;
import org.pangrova.metastore.api.MetaRoute;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.cert.CertificateFactory;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns the sole authenticated channel and local certificate identity for one selected Meta endpoint. */
final class MetaClientChannel implements AutoCloseable {
    private final MetaClientConfig config;
    private final ManagedChannel channel;
    private final ByteString localLeafSha256;
    private final AtomicBoolean closed = new AtomicBoolean();

    MetaClientChannel(MetaClientConfig config) {
        this.config = Objects.requireNonNull(config);
        try {
            // Parse and install the exact same immutable PEM chain bytes.
            // The server leaf pin is separate and never becomes a local actor identity.
            byte[] certificateChain;
            try (var chain = Files.newInputStream(config.certificateChain())) {
                certificateChain = chain.readNBytes(256 * 1024 + 1);
            }
            if (certificateChain.length == 0 || certificateChain.length > 256 * 1024) {
                throw new IllegalArgumentException("Invalid bounded local Meta certificate chain");
            }
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(
                    new ByteArrayInputStream(certificateChain));
            localLeafSha256 = ByteString.copyFrom(
                    MessageDigest.getInstance("SHA-256").digest(leaf.getEncoded()));
            io.grpc.ChannelCredentials credentials;
            try (var key = Files.newInputStream(config.privateKey())) {
                credentials = TlsChannelCredentials.newBuilder()
                        .trustManager(MetaPeerTrust.create(config))
                        .keyManager(new ByteArrayInputStream(certificateChain), key).build();
            }
            channel = Grpc.newChannelBuilderForAddress(config.hostname(), config.port(), credentials)
                    .overrideAuthority(config.tlsServerName())
                    .disableRetry().maxInboundMessageSize(RegistryClient.MAX_CHANNEL_MESSAGE_BYTES).build();
        } catch (Exception failure) {
            throw new IllegalArgumentException("Failed to initialize authenticated Meta endpoint", failure);
        }
    }

    Channel channel() { return channel; }

    ByteString localLeafSha256() { return localLeafSha256; }

    void requireRoute(MetaRoute route) {
        if (closed.get() || !config.matches(route)) {
            throw new IllegalStateException("Meta endpoint is closed or not the exact directory group");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
