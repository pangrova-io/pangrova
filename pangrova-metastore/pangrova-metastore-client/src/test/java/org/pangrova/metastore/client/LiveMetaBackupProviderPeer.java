package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Attributes;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutRequest;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaBackupDataChunk;
import org.pangrova.protocol.meta.v1.MetaBackupObjectRevision;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightRequest;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightResponse;
import org.pangrova.protocol.meta.v1.MetaBackupProviderServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupPutAck;
import org.pangrova.protocol.meta.v1.MetaBackupPutFrame;
import org.pangrova.protocol.meta.v1.MetaBackupPutHeader;
import org.pangrova.protocol.meta.v1.MetaBackupReadClaim;
import org.pangrova.protocol.meta.v1.MetaBackupReadEnd;
import org.pangrova.protocol.meta.v1.MetaBackupReadFrame;
import org.pangrova.protocol.meta.v1.MetaBackupSlot;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyRequest;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyResponse;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLPeerUnverifiedException;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.security.cert.CertificateEncodingException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Real pinned-mTLS test peer that speaks the production reverse
 * MetaBackupProviderService protocol against the live Rust root authority.
 * It holds only bounded immutable objects in memory; the root server alone
 * owns admission, receipts, retention and recovery.
 */
final class LiveMetaBackupProviderPeer implements AutoCloseable {
    private static final int MAX_CHUNK = 1024 * 1024;

    private record Stored(byte[] bytes, byte[] sha256) {}

    private final AtomicInteger initialReads = new AtomicInteger();
    private final AtomicInteger fragmentedInitialReads = new AtomicInteger();
    private final InitialRecoveryTrace trace = new InitialRecoveryTrace();
    private final Server server;
    private final MetaClient metaClient;
    final MetaBackupAuthorityClient authority;
    volatile MetaBackupVerifyResponse verifiedManifest;
    private final Map<String, Stored> objects = new ConcurrentHashMap<>();

    LiveMetaBackupProviderPeer(PathContext tls, MetaRoute rootRoute, TestTlsAuthority.Identity provider,
            String logicalId, String processIncarnation, byte[] providerLeaf, byte[] adminLeaf)
            throws Exception {
        metaClient = new MetaClient(new MetaClientConfig("localhost", tls.userPort(), "localhost",
                tls.cluster(), tls.group(),
                tls.ca(), provider.certificateChain(), provider.privateKey(), tls.userLeafHex()));
        authority = metaClient.backupAuthority(rootRoute, logicalId, processIncarnation);
        var service = new MetaBackupProviderServiceGrpc.MetaBackupProviderServiceImplBase() {
            @Override public void preflightBackupTarget(MetaBackupPreflightRequest request,
                    StreamObserver<MetaBackupPreflightResponse> out) {
                run(out, () -> {
                    var claim = request.getClaim();
                    Instant deadline = MetaWireCodec.decodeInstant(claim.getAbsoluteDeadline());
                    Instant required = MetaWireCodec.decodeInstant(claim.getRequiredThrough());
                    Instant now = micros();
                    Instant available = now.plusSeconds(3600);
                    if (!required.isAfter(now) || required.isAfter(available)) {
                        throw Status.PERMISSION_DENIED.withDescription("provider protection horizon").asRuntimeException();
                    }
                    var observation = authority.read(MetaBackupAuthorityRequest.newBuilder()
                            .setOriginalPeerCertificateSha256(ByteString.copyFrom(adminLeaf))
                            .setPreflight(request).build(), MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
                    out.onNext(MetaBackupPreflightResponse.newBuilder().setClaim(claim)
                            .setObservedApplied(observation.getObservedApplied())
                            .setObservedAt(at(now)).setDefaultComplianceThrough(at(available)).build());
                    out.onCompleted();
                });
            }

            @Override public StreamObserver<MetaBackupPutFrame> putReservedBackup(
                    StreamObserver<MetaBackupPutAck> out) {
                return new StreamObserver<>() {
                    private MetaBackupPutHeader header;
                    private final ByteArrayOutputStream data = new ByteArrayOutputStream();
                    private long offset;
                    private boolean failed;

                    @Override public void onNext(MetaBackupPutFrame frame) {
                        if (failed) return;
                        try {
                            switch (frame.getValueCase()) {
                                case HEADER -> {
                                    if (header != null || frame.getHeader().getStarted().getClaim().getTarget().getSizeBytes() <= 0) {
                                        throw Status.INVALID_ARGUMENT.withDescription("duplicate/missing put header").asRuntimeException();
                                    }
                                    header = frame.getHeader();
                                }
                                case CHUNK -> {
                                    if (header == null) throw Status.INVALID_ARGUMENT.withDescription("put chunk before header").asRuntimeException();
                                    var chunk = frame.getChunk();
                                    if (!chunk.hasOffset() || chunk.getOffset() != offset || chunk.getData().isEmpty()
                                            || chunk.getData().size() > MAX_CHUNK) {
                                        throw Status.INVALID_ARGUMENT.withDescription("noncontiguous put chunk").asRuntimeException();
                                    }
                                    data.writeBytes(chunk.getData().toByteArray());
                                    offset += chunk.getData().size();
                                }
                                default -> throw Status.INVALID_ARGUMENT.withDescription("empty put frame").asRuntimeException();
                            }
                        } catch (RuntimeException failure) {
                            failed = true;
                            out.onError(failure);
                        }
                    }

                    @Override public void onError(Throwable failure) { failed = true; }

                    @Override public void onCompleted() {
                        if (failed) return;
                        failed = true;
                        run(out, () -> {
                            if (header == null) throw Status.INVALID_ARGUMENT.withDescription("missing put header").asRuntimeException();
                            var started = header.getStarted();
                            var claim = started.getClaim();
                            var target = claim.getTarget();
                            byte[] bytes = data.toByteArray();
                            byte[] digest = sha256(bytes);
                            if (bytes.length != target.getSizeBytes()
                                    || !MessageDigest.isEqual(digest, target.getContentSha256().toByteArray())
                                    || target.getContentSha256().size() != 32) {
                                throw Status.INVALID_ARGUMENT.withDescription("staged bytes differ from claim").asRuntimeException();
                            }
                            Instant deadline = MetaWireCodec.decodeInstant(claim.getAbsoluteDeadline());
                            var previewObservation = authority.read(MetaBackupAuthorityRequest.newBuilder()
                                    .setOriginalPeerCertificateSha256(ByteString.copyFrom(adminLeaf))
                                    .setPreviewPut(started).build(), MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
                            var preview = previewObservation.getPreview();
                            if (!MessageDigest.isEqual(preview.getProviderCertificateSha256().toByteArray(), providerLeaf)) {
                                throw Status.PERMISSION_DENIED.withDescription("provider preview identity").asRuntimeException();
                            }
                            var admitted = authority.admit(MetaBackupAdmitPutRequest.newBuilder()
                                    .setStarted(started).setOriginalPeerCertificateSha256(ByteString.copyFrom(adminLeaf))
                                    .setClaimId(preview.getClaimId())
                                    .setProviderEnrollmentRevision(preview.getProviderEnrollmentRevision()).build(),
                                    previewObservation, ByteString.copyFrom(providerLeaf), MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
                            objects.put(target.getObjectKey(), new Stored(bytes, digest));
                            out.onNext(MetaBackupPutAck.newBuilder().setStarted(started)
                                    .setAdmission(admitted.getAdmission())
                                    .setOriginal(MetaBackupObjectRevision.newBuilder().setTarget(target)
                                            .setVersionId("qualification-v1")).build());
                            out.onCompleted();
                        });
                    }
                };
            }

            @Override public void verifyReservedBackup(MetaBackupVerifyRequest request,
                    StreamObserver<MetaBackupVerifyResponse> out) {
                run(out, () -> {
                    Instant deadline = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
                    var observation = authority.read(MetaBackupAuthorityRequest.newBuilder()
                            .setOriginalPeerCertificateSha256(ByteString.copyFrom(adminLeaf))
                            .setVerify(request).build(), MetaCallDeadline.start(deadline, Duration.ofSeconds(10)));
                    var target = request.getOriginal().getTarget();
                    var stored = objects.get(target.getObjectKey());
                    if (stored == null) throw Status.NOT_FOUND.withDescription("provider object absent").asRuntimeException();
                    if (!MessageDigest.isEqual(stored.sha256(), target.getContentSha256().toByteArray())) {
                        throw Status.DATA_LOSS.withDescription("provider object digest differs").asRuntimeException();
                    }
                    Instant now = micros();
                    Instant retained = now.plusSeconds(3600);
                    if (observation.getRequest().getSerializedSize() == 0) {
                        throw Status.INTERNAL.withDescription("missing authority observation").asRuntimeException();
                    }
                    var response = MetaBackupVerifyResponse.newBuilder().setRequest(request)
                            .setObservedContentSha256(ByteString.copyFrom(stored.sha256()))
                            .setObservedAt(at(now)).setRetainedThrough(at(retained)).build();
                    if (request.getStarted().getClaim().getSlot() == MetaBackupSlot.META_BACKUP_SLOT_MANIFEST) {
                        verifiedManifest = response;
                    }
                    out.onNext(response);
                    out.onCompleted();
                });
            }

            @Override public void readExactBackupRange(MetaBackupReadClaim request,
                    StreamObserver<MetaBackupReadFrame> out) {
                try {
                    var target = request.getOriginal().getTarget();
                    var stored = objects.get(target.getObjectKey());
                    if (stored == null) throw Status.NOT_FOUND.withDescription("provider object absent").asRuntimeException();
                    if (!MessageDigest.isEqual(stored.sha256(), target.getContentSha256().toByteArray())) {
                        throw Status.DATA_LOSS.withDescription("provider object digest differs").asRuntimeException();
                    }
                    long offset = request.getOffset();
                    long length = request.getLength();
                    if (offset < 0 || length <= 0 || offset + length > stored.bytes().length) {
                        throw Status.INVALID_ARGUMENT.withDescription("range outside object").asRuntimeException();
                    }
                    if (initialReads.getAndIncrement() < 2
                            && (offset != 0 || length != Math.min(MAX_CHUNK, stored.bytes().length))) {
                        fragmentedInitialReads.incrementAndGet();
                    }
                    byte[] range = Arrays.copyOfRange(stored.bytes(), (int) offset, (int) (offset + length));
                    int sent = 0;
                    while (sent < range.length) {
                        int end = Math.min(sent + MAX_CHUNK, range.length);
                        out.onNext(MetaBackupReadFrame.newBuilder().setChunk(MetaBackupDataChunk.newBuilder()
                                .setOffset(offset + sent).setData(ByteString.copyFrom(range, sent, end - sent))).build());
                        sent = end;
                    }
                    Instant now = micros();
                    out.onNext(MetaBackupReadFrame.newBuilder().setEnd(MetaBackupReadEnd.newBuilder()
                            .setNextOffset(offset + length).setBytesRead(length)
                            .setRangeSha256(ByteString.copyFrom(sha256(range)))
                            .setObservedAt(at(now)).setRetainedThrough(at(now.plusSeconds(3600)))).build());
                    out.onCompleted();
                } catch (RuntimeException failure) {
                    out.onError(failure);
                }
            }
        };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", tls.providerPort()))
                .sslContext(GrpcSslContexts.forServer(provider.certificateChain().toFile(), provider.privateKey().toFile())
                        .trustManager(tls.ca().toFile()).clientAuth(ClientAuth.REQUIRE).build())
                .maxInboundMessageSize(MAX_CHUNK + 16 * 1024)
                .addTransportFilter(trace).intercept(trace)
                .addService(service).build().start();
    }

    private record Transport(int number, ByteString peerLeaf) {}

    private record Dispatch(String method, Transport transport) {}

    /** Each accepted HTTP/2 transport gets its own number, even on TLS session resumption. */
    private static final class InitialRecoveryTrace extends ServerTransportFilter implements ServerInterceptor {
        private static final Attributes.Key<Transport> TRANSPORT = Attributes.Key.create("provider-transport");
        private final AtomicInteger connections = new AtomicInteger();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicReferenceArray<Dispatch> first = new AtomicReferenceArray<>(10);

        @Override public Attributes transportReady(Attributes attributes) {
            var tls = attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            if (tls == null) throw new AssertionError("provider requires mTLS");
            try {
                var leaf = ByteString.copyFrom(sha256(tls.getPeerCertificates()[0].getEncoded()));
                var transport = new Transport(connections.incrementAndGet(), leaf);
                return attributes.toBuilder().set(TRANSPORT, transport).build();
            } catch (SSLPeerUnverifiedException | CertificateEncodingException failure) {
                throw new AssertionError("provider peer identity unavailable", failure);
            }
        }

        @Override public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call,
                Metadata headers, ServerCallHandler<Q, S> next) {
            int index = calls.getAndIncrement();
            if (index < first.length()) {
                first.set(index, new Dispatch(call.getMethodDescriptor().getFullMethodName(),
                        call.getAttributes().get(TRANSPORT)));
            }
            return next.startCall(call, headers);
        }
    }

    /** The initial two immutable objects use distinct one-shot PUTs, followed by voter reads. */
    void assertInitialRecoveryConnections(byte[] adminLeaf, byte[] voterLeaf) {
        var admin = ByteString.copyFrom(adminLeaf);
        var first = new Transport(1, admin);
        var second = new Transport(2, admin);
        var third = new Transport(3, admin);
        var reader = new Transport(4, ByteString.copyFrom(voterLeaf));
        String preflight = MetaBackupProviderServiceGrpc.getPreflightBackupTargetMethod().getFullMethodName();
        String put = MetaBackupProviderServiceGrpc.getPutReservedBackupMethod().getFullMethodName();
        String verify = MetaBackupProviderServiceGrpc.getVerifyReservedBackupMethod().getFullMethodName();
        String read = MetaBackupProviderServiceGrpc.getReadExactBackupRangeMethod().getFullMethodName();
        var expected = List.of(
                new Dispatch(preflight, first), new Dispatch(preflight, first),
                new Dispatch(preflight, first), new Dispatch(put, first),
                new Dispatch(verify, second), new Dispatch(preflight, second), new Dispatch(put, second),
                new Dispatch(verify, third), new Dispatch(read, reader), new Dispatch(read, reader));
        assertEquals(0, fragmentedInitialReads.get(), "Manifest and first content range must use bounded reads");
        assertEquals(expected.size(), trace.first.length());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i), trace.first.get(i), "initial recovery RPC " + (i + 1));
        }
    }

    private interface Operation { void run() throws Exception; }

    private static void run(StreamObserver<?> out, Operation operation) {
        try {
            operation.run();
        } catch (io.grpc.StatusRuntimeException failure) {
            out.onError(failure);
        } catch (Exception failure) {
            out.onError(Status.INTERNAL.withDescription("provider peer failure").withCause(failure).asRuntimeException());
        }
    }

    private static Instant micros() { return Instant.now().truncatedTo(ChronoUnit.MICROS); }

    private static org.pangrova.protocol.meta.v1.AnchorInstant at(Instant value) {
        return org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    @Override public void close() throws Exception {
        server.shutdown();
        if (!server.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
            server.shutdownNow();
        }
        metaClient.close();
    }

    /** Immutable shared endpoint/TLS coordinates for live process and test clients. */
    record PathContext(int peerPort, int userPort, int providerPort, byte[] cluster, byte[] group,
                       java.nio.file.Path ca, String userLeafHex) {}
}
