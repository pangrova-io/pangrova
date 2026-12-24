package org.pangrova.server.meta.backup;

import com.google.protobuf.ByteString;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutRequest;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutResponse;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaBackupDataChunk;
import org.pangrova.protocol.meta.v1.MetaBackupObjectTarget;
import org.pangrova.protocol.meta.v1.MetaBackupOperationAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupOwner;
import org.pangrova.protocol.meta.v1.MetaBackupPreflightRequest;
import org.pangrova.protocol.meta.v1.MetaBackupProviderAdmission;
import org.pangrova.protocol.meta.v1.MetaBackupProviderPreview;
import org.pangrova.protocol.meta.v1.MetaBackupProviderServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupPutAck;
import org.pangrova.protocol.meta.v1.MetaBackupPutFrame;
import org.pangrova.protocol.meta.v1.MetaBackupPutHeader;
import org.pangrova.protocol.meta.v1.MetaBackupReadClaim;
import org.pangrova.protocol.meta.v1.MetaBackupSlot;
import org.pangrova.protocol.meta.v1.MetaBackupSlotClaim;
import org.pangrova.protocol.meta.v1.MetaBackupStartedClaim;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyRequest;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@org.junit.jupiter.api.parallel.Isolated
class MetaBackupProviderServiceTest {
    private static final String OWNER = "123456789012";
    private static final byte[] DATA = {1, 2, 3, 4, 5};
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/root-directory/v1").toByteArray(), 1, 1, 1);
    private static final ReadRoute WIRE = ReadRoute.newBuilder().setClusterIncarnation(ByteString.copyFrom(new byte[]{1}))
            .setGroupId(ByteString.copyFrom(new byte[]{2})).setScopeId(ByteString.copyFrom(ROUTE.scopeId()))
            .setOwnerEpoch(1).setDirectoryRevision(1).setAuthorityEpoch(1).build();

    @Test void realMutualTlsRootAdmissionAndOriginalS3SdkNeverReplayUnknown(@TempDir Path dir) throws Exception {
        exercise(dir, StorageType.S3);
    }

    @Test void realMutualTlsRootAdmissionAndOriginalOssSdkNeverReplayUnknown(@TempDir Path dir) throws Exception {
        exercise(dir, StorageType.OSS);
    }

    private void exercise(Path dir, StorageType type) throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        var cancellation = Executors.newSingleThreadScheduledExecutor();
        try (var storage = new StorageFixture(Files.createDirectory(dir.resolve("storage")), type);
             var process = new ProcessFixture(dir.resolve("process"));
             var ca = new TestTlsAuthority(Files.createDirectory(dir.resolve("meta")))) {
            var root = ca.issue("meta-root", "localhost", false);
            var provider = ca.issue("provider", "localhost", false);
            var caller = ca.issue("caller", "localhost", false);
            var successor = ca.issue("successor", "localhost", false);
            ByteString providerLeaf = fingerprint(provider.certificateChain());
            ByteString callerLeaf = fingerprint(caller.certificateChain());
            ByteString successorLeaf = fingerprint(successor.certificateChain());
            var rootFixture = new RootFixture(providerLeaf, callerLeaf, successorLeaf, process.identity());
            var rootServer = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(GrpcSslContexts.forServer(root.certificateChain().toFile(), root.privateKey().toFile())
                            .trustManager(ca.root().toFile()).clientAuth(ClientAuth.REQUIRE).build())
                    .addService(ServerInterceptors.intercept(rootFixture, new MetaBackupPeer())).build().start();
            var profile = new StorageProfile("meta", type, "bucket", "root", storage.endpoint(),
                    type == StorageType.S3 ? "us-east-1" : "cn-hangzhou",
                    Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"),
                    type == StorageType.S3 ? Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER)
                            : Map.of("path-style-access", "true", "sse-type", "AES256"));
            var location = new ObjectLocation(profile, "root");
            try (var sdk = storage.provider(location, cancellation);
                 var meta = new MetaClient(new MetaClientConfig("localhost", rootServer.getPort(), new byte[]{1},
                         new byte[]{2}, ca.root(), provider.certificateChain(), provider.privateKey(),
                         HexFormat.of().formatHex(fingerprint(root.certificateChain()).toByteArray())))) {
                var service = new MetaBackupProviderService(sdk, meta.backupAuthority(ROUTE, "provider-id", process.identity()), providerLeaf,
                        Files.createDirectory(dir.resolve("stage")), Duration.ofSeconds(20), 2, workers, cancellation);
                var listener = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .sslContext(GrpcSslContexts.forServer(provider.certificateChain().toFile(),
                                provider.privateKey().toFile()).trustManager(ca.root().toFile())
                                .clientAuth(ClientAuth.REQUIRE).build())
                        .addService(ServerInterceptors.intercept(service.bind(), new MetaBackupPeer())).build().start();
                var channel = NettyChannelBuilder.forAddress("localhost", listener.getPort()).disableRetry()
                        .sslContext(GrpcSslContexts.forClient().trustManager(ca.root().toFile())
                                .keyManager(caller.certificateChain().toFile(), caller.privateKey().toFile()).build())
                        .build();
                var recoveryChannel = NettyChannelBuilder.forAddress("localhost", listener.getPort()).disableRetry()
                        .sslContext(GrpcSslContexts.forClient().trustManager(ca.root().toFile())
                                .keyManager(successor.certificateChain().toFile(), successor.privateKey().toFile()).build())
                        .build();
                try {
                    var blocking = MetaBackupProviderServiceGrpc.newBlockingStub(channel);
                    var recovery = MetaBackupProviderServiceGrpc.newBlockingStub(recoveryChannel);
                    var start = start(location, callerLeaf, 1);
                    rootFixture.wrongProcess = true;
                    assertThrows(RuntimeException.class, () -> blocking.preflightBackupTarget(
                            MetaBackupPreflightRequest.newBuilder().setClaim(start.getClaim())
                                    .setExpectedApplied(log(1)).build()));
                    rootFixture.wrongProcess = false;
                    assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT,
                            assertThrows(io.grpc.StatusRuntimeException.class, () -> blocking.preflightBackupTarget(
                                    MetaBackupPreflightRequest.getDefaultInstance())).getStatus().getCode());
                    var preflight = blocking.preflightBackupTarget(MetaBackupPreflightRequest.newBuilder()
                            .setClaim(start.getClaim()).setExpectedApplied(log(1)).build());
                    assertEquals(start.getClaim(), preflight.getClaim());
                    assertTrue(storage.requestsEmpty());
                    assertThrows(Exception.class, () -> upload(channel, start, new byte[]{9}));
                    assertTrue(rootFixture.admitted.isEmpty());
                    assertTrue(storage.requestsEmpty());

                    var ack = upload(channel, start, DATA);
                    assertEquals(start, ack.getStarted());
                    assertEquals(1, rootFixture.admitted.size());
                    assertEquals(1, storage.objectCount());
                    var original = ack.getOriginal();
                    assertEquals(start.getClaim().getTarget(), original.getTarget());
                    assertTrue(storage.historical(original.getTarget().getObjectKey(), original.getVersionId()));
                    assertThrows(Exception.class, () -> upload(channel, start, DATA));
                    assertEquals(1, storage.objectCount());

                    Instant horizon = Instant.now().plusSeconds(300);
                    var verify = MetaBackupVerifyRequest.newBuilder().setStarted(start).setAdmission(ack.getAdmission())
                            .setAcknowledgedAt(log(5)).setOriginal(original).setRequiredThrough(at(horizon))
                            .setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                            .setCurrentOwner(start.getClaim().getOwner().toBuilder().setOwnerId("successor")
                                    .setOwnerIncarnation("next").setFencingToken(2).setCertificateSha256(successorLeaf))
                            .build();
                    assertThrows(RuntimeException.class, () -> recovery.verifyReservedBackup(verify));
                    assertEquals(io.grpc.Status.Code.PERMISSION_DENIED,
                            assertThrows(io.grpc.StatusRuntimeException.class,
                                    () -> blocking.verifyReservedBackup(verify)).getStatus().getCode());
                    storage.protect(original.getTarget().getObjectKey(), original.getVersionId(),
                            horizon.plusSeconds(60));
                    rootFixture.acknowledged = true;
                    // Wait out the *actual original* immutable START deadline;
                    // do not edit the old serialized START or known provider ACK.
                    Instant oldDeadline = Instant.ofEpochSecond(start.getClaim().getAbsoluteDeadline().getEpochSecond(),
                            start.getClaim().getAbsoluteDeadline().getNano());
                    org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(12))
                            .pollInterval(java.time.Duration.ofMillis(25))
                            .until(() -> !Instant.now().isBefore(oldDeadline));
                    assertTrue(!Instant.now().isBefore(oldDeadline));
                    assertEquals(start, ack.getStarted());
                    int beforeExpired = rootFixture.verifyCalls;
                    int beforeExpiredProvider = storage.requestCount();
                    assertEquals(io.grpc.Status.Code.DEADLINE_EXCEEDED,
                            assertThrows(io.grpc.StatusRuntimeException.class, () -> recovery.verifyReservedBackup(
                                    verify.toBuilder().setAbsoluteDeadline(at(Instant.now().minusSeconds(1))).build()))
                                    .getStatus().getCode());
                    assertEquals(beforeExpired, rootFixture.verifyCalls);
                    assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT,
                            assertThrows(io.grpc.StatusRuntimeException.class, () -> recovery.verifyReservedBackup(
                                    verify.toBuilder().clearAbsoluteDeadline().build())).getStatus().getCode());
                    assertEquals(beforeExpired, rootFixture.verifyCalls);
                    assertEquals(beforeExpiredProvider, storage.requestCount());
                    var currentVerify = verify.toBuilder().setAbsoluteDeadline(at(Instant.now().plusSeconds(15))).build();
                    var verified = recovery.verifyReservedBackup(currentVerify);
                    assertEquals(currentVerify, verified.getRequest());
                    assertEquals(start.getClaim().getTarget().getContentSha256(), verified.getObservedContentSha256());
                    var read = MetaBackupReadClaim.newBuilder().setRoute(WIRE)
                            .setCanonicalSnapshotManifestSha256(digest(DATA)).setOriginal(original)
                            .setAbsoluteDeadline(at(Instant.now().plusSeconds(15))).setOffset(1).setLength(3)
                            .setRequiredThrough(at(horizon)).build();
                    int beforeExpiredRead = storage.requestCount();
                    var expiredRead = recovery.readExactBackupRange(read.toBuilder()
                            .setAbsoluteDeadline(at(Instant.now().minusSeconds(1))).build());
                    assertEquals(io.grpc.Status.Code.DEADLINE_EXCEEDED,
                            assertThrows(io.grpc.StatusRuntimeException.class, expiredRead::next).getStatus().getCode());
                    assertEquals(beforeExpiredRead, storage.requestCount());
                    var frames = recovery.readExactBackupRange(read);
                    var first = frames.next();
                    assertEquals(ByteString.copyFrom(new byte[]{2, 3, 4}), first.getChunk().getData());
                    var end = frames.next().getEnd();
                    assertEquals(digest(new byte[]{2, 3, 4}), end.getRangeSha256());
                    assertTrue(end.hasObservedAt() && end.hasRetainedThrough());
                    assertTrue(!Instant.ofEpochSecond(end.getObservedAt().getEpochSecond(),
                            end.getObservedAt().getNano()).isAfter(Instant.now()));
                    assertTrue(!Instant.ofEpochSecond(end.getRetainedThrough().getEpochSecond(),
                            end.getRetainedThrough().getNano()).isBefore(horizon));
                    assertTrue(!frames.hasNext());

                    var unknown = start(location, callerLeaf, 2);
                    rootFixture.loseAdmission = true;
                    assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
                    assertEquals(2, rootFixture.admitted.size());
                    assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
                    assertEquals(1, storage.objectCount()); // no PUT after unknown durable admission ACK.
                    // Actual timer scheduler rejection before the first frame must release each acquired permit.
                    // More calls than the configured capacity distinguish a leak from repeated unavailability.
                    cancellation.shutdownNow();
                    int beforeRejectedProvider = storage.requestCount();
                    for (int i = 0; i < 3; i++) {
                        var failure = new CompletableFuture<MetaBackupPutAck>();
                        var observer = MetaBackupProviderServiceGrpc.newStub(channel)
                                .putReservedBackup(new StreamObserver<>() {
                                    @Override public void onNext(MetaBackupPutAck value) { failure.complete(value); }
                                    @Override public void onError(Throwable error) { failure.completeExceptionally(error); }
                                    @Override public void onCompleted() {}
                                });
                        observer.onCompleted();
                        assertEquals(io.grpc.Status.Code.UNAVAILABLE, io.grpc.Status.fromThrowable(
                                assertThrows(java.util.concurrent.ExecutionException.class,
                                        () -> failure.get(5, TimeUnit.SECONDS)).getCause()).getCode());
                    }
                    assertEquals(2, rootFixture.admitted.size());
                    assertEquals(beforeRejectedProvider, storage.requestCount());
                } finally {
                    recoveryChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                    channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                    listener.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                }
            } finally {
                rootServer.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        } finally {
            workers.shutdownNow();
            cancellation.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(cancellation.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static MetaBackupPutAck upload(io.grpc.Channel channel, MetaBackupStartedClaim started, byte[] bytes)
            throws Exception {
        var result = new CompletableFuture<MetaBackupPutAck>();
        var observer = MetaBackupProviderServiceGrpc.newStub(channel).withDeadlineAfter(20, TimeUnit.SECONDS)
                .putReservedBackup(new StreamObserver<>() {
                    @Override public void onNext(MetaBackupPutAck value) { result.complete(value); }
                    @Override public void onError(Throwable failure) { result.completeExceptionally(failure); }
                    @Override public void onCompleted() {}
                });
        observer.onNext(MetaBackupPutFrame.newBuilder().setHeader(MetaBackupPutHeader.newBuilder()
                .setStarted(started)).build());
        observer.onNext(MetaBackupPutFrame.newBuilder().setChunk(MetaBackupDataChunk.newBuilder()
                .setOffset(0).setData(ByteString.copyFrom(bytes))).build());
        observer.onCompleted();
        return result.get(22, TimeUnit.SECONDS);
    }

    private static MetaBackupStartedClaim start(ObjectLocation location, ByteString caller, int sequence) {
        var target = MetaBackupObjectTarget.newBuilder()
                .setProvider(location.profile().type() == StorageType.S3
                        ? org.pangrova.protocol.meta.v1.MetaBackupObjectProvider.META_BACKUP_OBJECT_PROVIDER_S3
                        : org.pangrova.protocol.meta.v1.MetaBackupObjectProvider.META_BACKUP_OBJECT_PROVIDER_OSS)
                .setProviderScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(location.revisionScopeSha256())))
                .setObjectKey(location.key("backup-" + sequence)).setSizeBytes(DATA.length)
                .setContentSha256(digest(DATA)).build();
        return MetaBackupStartedClaim.newBuilder().setStartedAt(log(2)).setClaim(MetaBackupSlotClaim.newBuilder()
                .setRoute(WIRE).setSequence(sequence).setSlot(MetaBackupSlot.META_BACKUP_SLOT_CONTENT)
                .setTarget(target).setOwner(MetaBackupOwner.newBuilder().setExecutionId("backup")
                        .setOwnerId("coordinator").setOwnerIncarnation("original").setFencingToken(1)
                        .setCertificateSha256(caller).setScopedRoleSha256(digest(DATA)))
                .setAbsoluteDeadline(at(Instant.now().plusSeconds(sequence == 1 ? 10 : 60)))).build();
    }

    private static ByteString fingerprint(Path cert) throws Exception {
        try (var input = Files.newInputStream(cert)) {
            return digest(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }

    private static ByteString digest(byte[] bytes) { return ByteString.copyFrom(Sha256Digests.sha256().digest(bytes)); }
    private static AnchorInstant at(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();
    }

    private static final class ProcessFixture implements AutoCloseable {
        final org.pangrova.common.lifecycle.ProcessIncarnationStore store;

        ProcessFixture(Path dir) { store = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(dir); }
        String identity() { return store.identity().incarnationId(); }
        @Override public void close() { store.closeAfterDrain(() -> {}); }
    }

    /** Existing real provider SDK fixtures, never a replacement object implementation. */
    private static final class StorageFixture implements AutoCloseable {
        final S3VersionedMultipartFixture s3;
        final org.pangrova.testing.testkit.file.OssVersionedObjectFixture oss;
        final org.pangrova.testing.testkit.security.TestJvmTrustStore trust;
        final TestTlsAuthority ossCa;

        StorageFixture(Path dir, StorageType type) throws Exception {
            if (type == StorageType.S3) {
                s3 = new S3VersionedMultipartFixture(dir, "bucket", OWNER);
                trust = s3.trustInIsolatedJvm();
                oss = null;
                ossCa = null;
            } else {
                s3 = null;
                trust = null;
                ossCa = new TestTlsAuthority(dir);
                var identity = ossCa.issue("oss-storage", "localhost", false);
                oss = org.pangrova.testing.testkit.file.OssVersionedObjectFixture.exactRetirement(
                        org.pangrova.testing.testkit.security.TestHttpsEndpoint.serverContext(ossCa.root(), identity),
                        bytes -> {
                            var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        });
            }
        }

        String endpoint() { return s3 != null ? s3.endpoint() : oss.endpoint(); }
        boolean requestsEmpty() { return requestCount() == 0; }
        int requestCount() { return s3 != null ? s3.requests().size() : oss.requests().size(); }
        int objectCount() { return s3 != null ? s3.currentObjects().size() : oss.currentObjects().size(); }
        boolean historical(String key, String version) throws java.io.IOException {
            return s3 != null ? s3.historicalObject(key, version).isPresent()
                    : oss.historicalObject("/bucket/" + key, version).isPresent();
        }
        void protect(String key, String version, Instant through) {
            if (s3 != null) s3.protectComplianceVersion(key, version, through);
            else oss.protectComplianceVersion("/bucket/" + key, version, through);
        }
        org.pangrova.server.meta.backup.MetaBackupObjectProvider provider(ObjectLocation location,
                java.util.concurrent.ScheduledExecutorService scheduler) throws Exception {
            if (s3 != null) return org.pangrova.server.meta.backup.MetaBackupObjectProvider.open(location, 1024, scheduler);
            var scoped = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                    new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                    org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ossCa.root()));
            return new org.pangrova.server.meta.backup.MetaBackupObjectProvider(scoped, location, 1024, scheduler);
        }
        @Override public void close() throws Exception {
            if (s3 != null) {
                try {
                    trust.close();
                } finally {
                    s3.close();
                }
            } else {
                try {
                    oss.close();
                } finally {
                    ossCa.close();
                }
            }
        }
    }

    /** Explicit test-side authority, not a durable Rust state-machine or authorization implementation. */
    private static final class RootFixture extends MetaBackupOperationAuthorityServiceGrpc
            .MetaBackupOperationAuthorityServiceImplBase {
        final Set<Long> admitted = new HashSet<>();
        final ByteString provider;
        final ByteString caller;
        final ByteString successor;
        volatile boolean acknowledged;
        volatile int verifyCalls;
        final java.util.Map<Long, MetaBackupStartedClaim> exactStarts = new java.util.HashMap<>();
        volatile boolean loseAdmission;
        volatile boolean wrongProcess;
        final String process;

        RootFixture(ByteString provider, ByteString caller, ByteString successor, String process) {
            this.provider = provider;
            this.caller = caller;
            this.successor = successor;
            this.process = process;
        }

        private MetaBackupProviderPreview preview(MetaBackupStartedClaim claim) {
            return MetaBackupProviderPreview.newBuilder().setClaimId(digest(
                    java.nio.ByteBuffer.allocate(8).putLong(claim.getClaim().getSequence()).array()))
                    .setProviderCertificateSha256(provider).setProviderEnrollmentRevision(3)
                    .setProviderEnrollmentSha256(digest(new byte[]{7})).setPermanentProcessSha256(digest(new byte[]{8}))
                    .build();
        }

        @Override public synchronized void readCurrentBackupAuthority(MetaBackupAuthorityRequest request,
                StreamObserver<MetaBackupAuthorityObservation> out) {
            boolean recovery = request.hasVerify() || request.hasRead();
            if (!MetaBackupPeer.originalLeaf().equals(provider)
                    || !request.getOriginalPeerCertificateSha256().equals(recovery ? successor : caller)) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            var response = MetaBackupAuthorityObservation.newBuilder().setRequest(request).setObservedApplied(log(6))
                    .setProviderLogicalId("provider-id").setProviderProcessIncarnation(wrongProcess
                            ? "00000000-0000-0000-0000-000000000009" : process);
            switch (request.getOperationCase()) {
                case PREFLIGHT -> response.setExpiresAt(request.getPreflight().getClaim().getAbsoluteDeadline());
                case PREVIEW_PUT -> {
                    if (admitted.contains(request.getPreviewPut().getClaim().getSequence())) {
                        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    response.setExpiresAt(request.getPreviewPut().getClaim().getAbsoluteDeadline())
                            .setObservedApplied(log(3)).setPreview(preview(request.getPreviewPut()));
                }
                case VERIFY -> {
                    verifyCalls++;
                    var verify = request.getVerify();
                    if (!acknowledged || !verify.hasAbsoluteDeadline()
                            || !verify.getCurrentOwner().getCertificateSha256().equals(successor)
                            || !verify.getStarted().getClaim().getOwner().getCertificateSha256().equals(caller)
                            || !verify.getStarted().equals(exactStarts.get(verify.getStarted().getClaim().getSequence()))) {
                        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    response.setExpiresAt(verify.getAbsoluteDeadline());
                }
                case READ -> response.setExpiresAt(request.getRead().getAbsoluteDeadline());
                default -> throw new AssertionError("Unexpected fixture root operation");
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override public synchronized void admitBackupPut(MetaBackupAdmitPutRequest request,
                StreamObserver<MetaBackupAdmitPutResponse> out) {
            var preview = preview(request.getStarted());
            if (!MetaBackupPeer.originalLeaf().equals(provider)
                    || !request.getOriginalPeerCertificateSha256().equals(caller)
                    || !request.getClaimId().equals(preview.getClaimId())
                    || !admitted.add(request.getStarted().getClaim().getSequence())) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            exactStarts.put(request.getStarted().getClaim().getSequence(), request.getStarted());
            if (loseAdmission) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(MetaBackupAdmitPutResponse.newBuilder().setStarted(request.getStarted())
                    .setAdmission(MetaBackupProviderAdmission.newBuilder().setStartedAt(request.getStarted().getStartedAt())
                            .setAdmittedAt(log(4)).setClaimId(preview.getClaimId())
                            .setProviderCertificateSha256(provider).setProviderEnrollmentRevision(3)
                            .setProviderEnrollmentSha256(preview.getProviderEnrollmentSha256())
                            .setPermanentProcessSha256(preview.getPermanentProcessSha256()))
                    .setProviderLogicalId("provider-id").setProviderProcessIncarnation(wrongProcess
                            ? "00000000-0000-0000-0000-000000000009" : process)
                    .setExpiresAt(request.getStarted().getClaim().getAbsoluteDeadline()).build());
            out.onCompleted();
        }
    }
}
