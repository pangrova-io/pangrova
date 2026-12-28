package org.pangrova.server.meta.backup;

import com.google.protobuf.ByteString;
import io.grpc.MethodDescriptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaBackupAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionStart;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionReconcile;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmitRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmitResponse;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmission;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionObserver;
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
import org.pangrova.protocol.meta.v1.MetaBackupObjectRevision;
import org.pangrova.protocol.meta.v1.MetaBackupProviderServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupPutAck;
import org.pangrova.protocol.meta.v1.MetaBackupPutFrame;
import org.pangrova.protocol.meta.v1.MetaBackupPutHeader;
import org.pangrova.protocol.meta.v1.MetaBackupReadClaim;
import org.pangrova.protocol.meta.v1.MetaBackupReadFrame;
import org.pangrova.protocol.meta.v1.MetaBackupSlot;
import org.pangrova.protocol.meta.v1.MetaBackupSlotClaim;
import org.pangrova.protocol.meta.v1.MetaBackupStartedClaim;
import org.pangrova.protocol.meta.v1.MetaBackupVerifyRequest;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test void allColdPurposesUseTheirActualOriginalCanonicalDecoderLimit() {
        int[] limits = {4_227_072, 194, 4096, 4096, 131_072, 131_072, 8_192, 8_192,
                524_561, 524_561, 1_312_773, 1_312_773, 16_384};
        for (int purpose = 1; purpose <= limits.length; purpose++) {
            int kind = purpose <= 2 ? 2 : purpose <= 4 ? 10 : purpose <= 6 ? 13
                    : purpose <= 8 ? 14 : 4;
            String scope = purpose <= 2 ? "system/worker-registry/v1"
                    : purpose <= 8 ? "system/execution-owner/v1"
                    : "system/security-source-publication/v1";
            var builder = org.pangrova.protocol.meta.v1.MetaReceiptAdmissionWitness.newBuilder()
                    .setScopeRoute(WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8(scope)))
                    .setPurposeValue(purpose).setReceiptKindValue(kind)
                    .setArchiveOperationId(ByteString.copyFromUtf8("original-op"))
                    .setStableIntentSha256(digest(DATA)).setOriginalUserCertificateSha256(digest(DATA))
                    .setOriginalUserAuthoritySha256(digest(DATA)).setRootCommitmentSha256(digest(DATA))
                    .setExpectedApplied(log(6));
            if (purpose != 2 && purpose != 13) builder.setOriginalAbsoluteDeadline(at(Instant.now().plusSeconds(10)));
            var exact = builder.build();
            assertEquals(limits[purpose - 1],
                    org.pangrova.metastore.client.MetaBackupAuthorityClient.originalIntentLimit(exact));
            assertThrows(IllegalArgumentException.class,
                    () -> org.pangrova.metastore.client.MetaBackupAuthorityClient.originalIntentLimit(
                            exact.toBuilder().setReceiptKindValue(0).build()));
            assertThrows(IllegalArgumentException.class,
                    () -> org.pangrova.metastore.client.MetaBackupAuthorityClient.originalIntentLimit(
                            exact.toBuilder().setScopeRoute(WIRE).build()));
            var badDeadline = exact.toBuilder();
            if (purpose == 2 || purpose == 13) badDeadline.setOriginalAbsoluteDeadline(at(Instant.now().plusSeconds(10)));
            else badDeadline.clearOriginalAbsoluteDeadline();
            assertThrows(IllegalArgumentException.class,
                    () -> org.pangrova.metastore.client.MetaBackupAuthorityClient.originalIntentLimit(badDeadline.build()));
        }
    }

    @Test void reverseCoverageUsesGeneratedProtobufSemanticsWithinMethodBounds() throws IOException {
        var client = org.pangrova.metastore.client.MetaBackupAuthorityClient.COVERAGE_READ;
        var server = RootFixture.COVERAGE_READ;
        var request = MetaCoverageExtensionAuthorityRequest.newBuilder()
                .setReconcileAdmitted(MetaCoverageExtensionReconcile.getDefaultInstance()).build();
        try (var wire = client.streamRequest(request)) {
            assertEquals(request, server.parseRequest(wire));
        }
        // Standard oneof selection keeps only the last purpose, in both orders.
        var reconcile = new ByteArrayInputStream(new byte[]{0x12, 0, 0x1a, 0});
        assertEquals(request, server.parseRequest(reconcile));
        var preview = new ByteArrayInputStream(new byte[]{0x1a, 0, 0x12, 0});
        assertEquals(MetaCoverageExtensionAuthorityRequest.newBuilder()
                .setPreviewStarted(MetaCoverageExtensionStart.getDefaultInstance()).build(),
                server.parseRequest(preview));

        var observer = MetaCoverageExtensionAuthorityObservation.newBuilder().setRequest(request)
                .setCurrentReadOnlyObserver(MetaCoverageExtensionObserver.getDefaultInstance())
                .setProviderLogicalId("p").setProviderProcessIncarnation("i").build();
        var generated = MetaBackupOperationAuthorityServiceGrpc.getReadCurrentCoverageExtensionMethod();
        try (var wire = server.streamResponse(observer); var numeric = generated.streamResponse(observer)) {
            assertEquals(observer, client.parseResponse(wire));
            assertEquals(observer, client.parseResponse(numeric));
        }
        // Prost writes the selected observer before fields 5 and 6.
        var interleaved = new ByteArrayInputStream(new byte[]{0x0a, 2, 0x1a, 0, 0x3a, 0, 0x2a, 1, 'p', 0x32, 1, 'i'});
        assertEquals(observer, client.parseResponse(interleaved));
        // A legal unknown length-delimited field (100) ends exactly at the method bound.
        int limit = 32 * 1024;
        byte[] exact = new byte[limit];
        byte[] prefix = {(byte) 0xa2, 6, (byte) 0xfb, (byte) 0xff, 1};
        System.arraycopy(prefix, 0, exact, 0, prefix.length);
        assertEquals(MetaCoverageExtensionAuthorityRequest.parseFrom(exact),
                server.parseRequest(new ByteArrayInputStream(exact)));
        assertEquals(MetaCoverageExtensionAuthorityObservation.parseFrom(exact),
                client.parseResponse(new ByteArrayInputStream(exact)));
        byte[] over = java.util.Arrays.copyOf(exact, limit + 1);
        over[2] = (byte) 0xfc;
        assertEquals(limit + 1, MetaCoverageExtensionAuthorityRequest.parseFrom(over).getSerializedSize());
        for (var invalid : new byte[][]{{0x12, 0, 0x1a, 1}, {0x3a, 1}, {0}, over}) {
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> server.parseRequest(new ByteArrayInputStream(invalid))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> client.parseResponse(new ByteArrayInputStream(invalid))).getStatus().getCode());
        }
    }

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
                    .addService(ServerInterceptors.intercept(rootFixture.bind(), new MetaBackupPeer())).build().start();
            var profile = new StorageProfile("meta", type, "bucket", "root", storage.endpoint(),
                    type == StorageType.S3 ? "us-east-1" : "cn-hangzhou",
                    Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"),
                    type == StorageType.S3 ? Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER)
                            : Map.of("path-style-access", "true", "sse-type", "AES256"));
            var location = new ObjectLocation(profile, "root");
            var archiveLocation = new ObjectLocation(profile, "root/archive");
            var ordinaryLocation = new ObjectLocation(profile, "root/ordinary");
            try (var sdk = storage.provider(location, cancellation);
                 var capturedRoutes = new BackupProviderRoutes(sdk,
                         List.of(storage.readOnlyProvider(archiveLocation, cancellation),
                                 storage.provider(ordinaryLocation, cancellation)),
                         java.util.Set.of(BackupProviderRoutes.scope(archiveLocation)),
                         java.util.Set.of(BackupProviderRoutes.scope(ordinaryLocation)));
                 var meta = new MetaClient(new MetaClientConfig("localhost", rootServer.getPort(), "localhost",
                         new byte[]{1},
                         new byte[]{2}, ca.root(), provider.certificateChain(), provider.privateKey(),
                         HexFormat.of().formatHex(fingerprint(root.certificateChain()).toByteArray())))) {
                var authority = meta.backupAuthority(ROUTE, "provider-id", process.identity());
                var service = new MetaBackupProviderService(sdk, capturedRoutes, authority, providerLeaf,
                        Files.createDirectory(dir.resolve("stage")), Duration.ofSeconds(20), 2, 3 * 1024 * 1024,
                        4_227_072, workers, cancellation);
                var listener = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .sslContext(GrpcSslContexts.forServer(provider.certificateChain().toFile(),
                                provider.privateKey().toFile()).trustManager(ca.root().toFile())
                                .clientAuth(ClientAuth.REQUIRE).build())
                        .maxInboundMessageSize(MetaBackupProviderService.MAX_INBOUND_BYTES)
                        .addService(ServerInterceptors.intercept(service.bind(), new MetaBackupPeer(),
                                rootFixture.cancellations, rootFixture.output)).build().start();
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
                    verifyCancelledPutPreview(channel, rootFixture, storage, start(location, callerLeaf, 9001),
                            dir.resolve("stage"));
                    var start = start(location, callerLeaf, 1);
                    rootFixture.wrongProcess = true;
                    assertThrows(RuntimeException.class, () -> blocking.preflightBackupTarget(
                            MetaBackupPreflightRequest.newBuilder().setClaim(start.getClaim())
                                    .setExpectedApplied(log(1)).build()));
                    rootFixture.wrongProcess = false;
                    assertTrue(storage.requestsEmpty());
                    assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT,
                            assertThrows(io.grpc.StatusRuntimeException.class, () -> blocking.preflightBackupTarget(
                                    MetaBackupPreflightRequest.getDefaultInstance())).getStatus().getCode());
                    var preflightRequest = MetaBackupPreflightRequest.newBuilder().setClaim(start.getClaim())
                            .setExpectedApplied(log(1)).build();
                    storage.defaultRetentionDays(3);
                    assertThrows(RuntimeException.class, () -> blocking.preflightBackupTarget(preflightRequest));
                    assertEquals(0, storage.objectCount());
                    assertTrue(rootFixture.admitted.isEmpty());
                    storage.defaultRetentionDays(1);
                    var preflight = blocking.preflightBackupTarget(MetaBackupPreflightRequest.newBuilder()
                            .setClaim(start.getClaim()).setExpectedApplied(log(1)).build());
                    assertEquals(start.getClaim(), preflight.getClaim());
                    assertTrue(preflight.hasObservedAt() && preflight.hasDefaultComplianceThrough());
                    assertEquals(0, storage.objectCount());
                    int beforeMalformed = storage.requestCount();
                    assertThrows(Exception.class, () -> upload(channel, start, new byte[]{9}));
                    assertTrue(rootFixture.admitted.isEmpty());
                    assertEquals(beforeMalformed, storage.requestCount());

                    // A provider default can change after the original valid root preflight.
                    // Recheck immediately before admission: no durable admit or content PUT.
                    storage.defaultRetentionDays(3);
                    assertThrows(Exception.class, () -> upload(channel, start, DATA));
                    assertTrue(rootFixture.admitted.isEmpty());
                    assertEquals(0, storage.objectCount());
                    storage.defaultRetentionDays(1);
                    var ack = upload(channel, start, DATA);
                    assertEquals(start, ack.getStarted());
                    assertEquals(1, rootFixture.admitted.size());
                    assertEquals(1, storage.objectCount());
                    var original = ack.getOriginal();
                    assertEquals(start.getClaim().getTarget(), original.getTarget());
                    assertTrue(storage.historical(original.getTarget().getObjectKey(), original.getVersionId()));
                    assertThrows(Exception.class, () -> upload(channel, start, DATA));
                    assertEquals(1, storage.objectCount());

                    Instant horizon = Instant.ofEpochSecond(start.getClaim().getRequiredThrough().getEpochSecond(),
                            start.getClaim().getRequiredThrough().getNano());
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
                    rootFixture.acknowledged = true;
                    // Wait out the *actual original* immutable START deadline;
                    // do not edit the old serialized START or known provider ACK.
                    Instant oldDeadline = Instant.ofEpochSecond(start.getClaim().getAbsoluteDeadline().getEpochSecond(),
                            start.getClaim().getAbsoluteDeadline().getNano());
                    awaitUntil(java.time.Duration.ofSeconds(12), () -> !Instant.now().isBefore(oldDeadline));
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
                    assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT,
                            assertThrows(io.grpc.StatusRuntimeException.class, () -> recovery.verifyReservedBackup(
                                    currentVerify.toBuilder().setRequiredThrough(at(horizon.plusSeconds(1))).build()))
                                    .getStatus().getCode());
                    assertEquals(beforeExpiredProvider, storage.requestCount());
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

                    verifyCapturedReads(blocking, recovery, rootFixture, storage, read, horizon);
                    verifySpoolAdmission(recovery, rootFixture, storage, read, dir.resolve("stage"));

                    var unknown = start(location, callerLeaf, 2);
                    rootFixture.loseAdmission = true;
                    assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
                    assertEquals(2, rootFixture.admitted.size());
                    assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
                    assertEquals(1, storage.objectCount()); // no PUT after unknown durable admission ACK.
                    // Create an independent immutable archive fixture through the original SDK outside the service.
                    // No captured read method can create this object or infer its authority from matching bytes.
                    byte[] archiveData = new byte[1024 * 1024 + 17];
                    System.arraycopy(DATA, 0, archiveData, 0, DATA.length);
                    var archive = seedArchive(storage, archiveLocation, archiveData);
                    storage.protect(archive.objectKey(), archive.versionId(), horizon.plusSeconds(90));
                    var archiveOriginal = original.toBuilder().setVersionId(archive.versionId())
                            .setTarget(original.getTarget().toBuilder().setObjectKey(archive.objectKey())
                                    .setProviderScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(archive.scopeSha256())))
                                    .setSizeBytes(archive.sizeBytes()).setContentSha256(digest(archiveData)))
                            .build();
                    verifyCapturedReads(blocking, recovery, rootFixture, storage,
                            read.toBuilder().setOriginal(archiveOriginal).build(), horizon);
                    verifyCapturedWhole(recovery, rootFixture, read.toBuilder().setOriginal(archiveOriginal).build(),
                            archiveData);
                    verifyCurrentCoverageWitness(blocking, recovery, rootFixture, storage,
                            read.toBuilder().setOriginal(archiveOriginal).build(), verify.getCurrentOwner());
                    var reconciliation = verifyCoverageExtension(blocking, recovery, rootFixture, storage,
                            original, archiveOriginal, start.getClaim().getOwner(), verify.getCurrentOwner(),
                            horizon.plusSeconds(90), authority);
                    verifySuccessorObserver(ca, root, rootServer.getPort(), rootFixture, reconciliation);
                    verifyWritableProviderReadback(sdk, storage, original, horizon);
                    assertEquals(2, storage.objectCount());
                    rootFixture.loseAdmission = false;
                    verifyOrdinaryArchives(channel, blocking, recovery, rootFixture, storage, location, archiveLocation,
                            ordinaryLocation, callerLeaf, verify.getCurrentOwner(), dir.resolve("stage"));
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
                    assertEquals(5, rootFixture.admitted.size());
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

    private static org.pangrova.common.file.ExactObjectRevision seedArchive(StorageFixture storage,
            ObjectLocation archiveLocation, byte[] data) throws Exception {
        // This is a prior independently owned archive, not a new root backup.
        // Keep the original generic SDK fixture PUT and separate retained evidence.
        try (var seed = storage.originalProvider(archiveLocation)) {
            return seed.accessor(archiveLocation.profile()).putReservedRevision(archiveLocation,
                    "receipt-fixture", new java.io.ByteArrayInputStream(data), data.length,
                    "application/octet-stream", Duration.ofSeconds(10));
        }
    }

    private static void verifyCapturedWhole(MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub recovery,
            RootFixture root, MetaBackupReadClaim read, byte[] data) {
        var claim = read.toBuilder().setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setOffset(0).setLength(data.length)
                .setCapturedCustody(org.pangrova.protocol.meta.v1.MetaBackupKnownCustody.newBuilder()
                        .setScopeRoute(WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/worker-registry/v1")))
                        .setTransferSequence(3).setSlot(org.pangrova.protocol.meta.v1.MetaBackupArchiveSlotKind
                                .META_BACKUP_ARCHIVE_SLOT_KIND_RECEIPT)
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_RANGE)).build();
        root.expectedCaptured = claim;
        root.expectedWitnessBytes = 0;
        root.expectedWitnessSha = digest(new byte[0]);
        var frames = captured(recovery, claim, new byte[0]);
        var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
        long offset = 0;
        while (frames.hasNext()) {
            var frame = frames.next();
            if (frame.hasEnd()) {
                assertEquals(data.length, offset);
                assertEquals(ByteString.copyFrom(sha.digest()), frame.getEnd().getRangeSha256());
                assertEquals(digest(data), frame.getEnd().getRangeSha256());
                assertTrue(!frames.hasNext());
                return;
            }
            assertEquals(offset, frame.getChunk().getOffset());
            assertTrue(frame.getChunk().getData().size() <= 64 * 1024);
            sha.update(frame.getChunk().getData().asReadOnlyByteBuffer());
            offset += frame.getChunk().getData().size();
        }
        throw new AssertionError("Missing exact captured range terminal");
    }

    private static void verifyCapturedReads(MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub caller,
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub recovery,
            RootFixture root, StorageFixture storage, MetaBackupReadClaim read, Instant horizon) {
        var scope = WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/worker-registry/v1")).build();
        var captured = read.toBuilder().setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setCapturedWitness(org.pangrova.protocol.meta.v1.MetaBackupCapturedWitness.newBuilder()
                        .setScopeRoute(scope)
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse.META_BACKUP_CAPTURED_READ_USE_RANGE))
                .build();
        byte[] witness = new byte[2 * 1024 * 1024 + 1];
        root.expectedCaptured = captured;
        root.expectedWitnessBytes = witness.length;
        root.expectedWitnessSha = digest(witness);
        int before = storage.requestCount();
        int calls = root.capturedCalls;
        assertThrows(RuntimeException.class, () -> recovery.withDeadlineAfter(2, TimeUnit.SECONDS).readExactBackupRange(captured).next());
        assertEquals(calls, root.capturedCalls);
        assertEquals(before, storage.requestCount());
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(caller, captured, witness).next()).getStatus().getCode());
        assertEquals(before, storage.requestCount());
        calls = root.capturedCalls;
        var frames = captured(recovery, captured, witness);
        assertEquals(ByteString.copyFrom(new byte[]{2, 3, 4}), frames.next().getChunk().getData());
        assertEquals(digest(new byte[]{2, 3, 4}), frames.next().getEnd().getRangeSha256());
        assertTrue(!frames.hasNext());
        assertEquals(calls + 2, root.capturedCalls);
        int beforeMalformed = storage.requestCount();
        int rootBeforeMalformed = root.capturedCalls;
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, captured, witness, witness.length, digest(new byte[]{3}), false)).getStatus()
                .getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, captured, witness, witness.length + 1L, digest(witness), false)).getStatus()
                .getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, captured, witness, 3 * 1024 * 1024 + 1L, digest(witness), false)).getStatus()
                .getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, captured, witness, witness.length, digest(witness), true)).getStatus()
                .getCode());
        assertEquals(beforeMalformed, storage.requestCount());
        assertEquals(rootBeforeMalformed, root.capturedCalls);
        var fixed = captured.toBuilder().setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setOffset(0).setLength(0)
                .setCapturedCustody(org.pangrova.protocol.meta.v1.MetaBackupKnownCustody.newBuilder().setScopeRoute(scope)
                        .setTransferSequence(3).setSlot(org.pangrova.protocol.meta.v1.MetaBackupArchiveSlotKind
                                .META_BACKUP_ARCHIVE_SLOT_KIND_RECEIPT)
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_FIXED_RETENTION)).build();
        root.expectedCaptured = fixed;
        root.expectedWitnessBytes = 0;
        root.expectedWitnessSha = digest(new byte[0]);
        int payloadReads = storage.payloadReadCount();
        var retained = captured(recovery, fixed, new byte[0]);
        var terminal = retained.next().getEnd();
        assertEquals(0, terminal.getBytesRead());
        assertEquals(0, terminal.getNextOffset());
        assertEquals(digest(new byte[0]), terminal.getRangeSha256());
        assertTrue(!Instant.ofEpochSecond(terminal.getRetainedThrough().getEpochSecond(),
                terminal.getRetainedThrough().getNano()).isBefore(horizon));
        assertTrue(!retained.hasNext());
        assertEquals(payloadReads, storage.payloadReadCount());
        int beforeDenied = storage.requestCount();
        int beforeRoot = root.capturedCalls;
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> recovery.readExactBackupRange(fixed).next()).getStatus().getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, fixed.toBuilder().clearCapturedCustody().build(), new byte[0]).next())
                .getStatus().getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, fixed.toBuilder().setOffset(1).build(), new byte[0]).next())
                .getStatus().getCode());
        assertEquals(Status.Code.UNAVAILABLE, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, fixed.toBuilder().setOriginal(fixed.getOriginal().toBuilder()
                        .setTarget(fixed.getOriginal().getTarget().toBuilder()
                                .setProviderScopeSha256(digest(new byte[]{99})))).build(), new byte[0]).next()).getStatus().getCode());
        assertEquals(beforeDenied, storage.requestCount());
        assertEquals(beforeRoot, root.capturedCalls);
    }

    // Observe the actual server-side callback, not just the local client cancel.
    private static final class CancellationProbe implements io.grpc.ServerInterceptor {
        private final AtomicReference<CountDownLatch> next = new AtomicReference<>();

        CountDownLatch observeNextCall() {
            var cancelled = new CountDownLatch(1);
            assertTrue(next.compareAndSet(null, cancelled));
            return cancelled;
        }

        @Override
        public <I, O> io.grpc.ServerCall.Listener<I> interceptCall(io.grpc.ServerCall<I, O> call,
                io.grpc.Metadata metadata, io.grpc.ServerCallHandler<I, O> handler) {
            var cancelled = next.getAndSet(null);
            var listener = handler.startCall(call, metadata);
            if (cancelled == null) return listener;
            return new io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
                @Override public void onCancel() {
                    super.onCancel();
                    cancelled.countDown();
                }
            };
        }
    }

    /** A one-call observation at the real server transport, after the SDK and root authority checks. */
    private static final class CapturedOutputProbe implements io.grpc.ServerInterceptor {
        private final AtomicReference<CompletableFuture<Boolean>> overlap = new AtomicReference<>();
        private final AtomicReference<CompletableFuture<Void>> rejection = new AtomicReference<>();

        CompletableFuture<Boolean> holdNextFrame() {
            var observed = new CompletableFuture<Boolean>();
            assertTrue(overlap.compareAndSet(null, observed));
            return observed;
        }

        CompletableFuture<Void> rejectNextClose() {
            var propagated = new CompletableFuture<Void>();
            assertTrue(rejection.compareAndSet(null, propagated));
            return propagated;
        }

        @Override
        public <I, O> io.grpc.ServerCall.Listener<I> interceptCall(io.grpc.ServerCall<I, O> call,
                io.grpc.Metadata metadata, io.grpc.ServerCallHandler<I, O> handler) {
            var observed = overlap.getAndSet(null);
            var propagated = rejection.getAndSet(null);
            if (observed == null && propagated == null) return handler.startCall(call, metadata);
            var closed = new CountDownLatch(1);
            var refused = new IllegalStateException("fixture transport rejected close");
            var output = new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<I, O>(call) {
                @Override public void sendMessage(O frame) {
                    super.sendMessage(frame);
                    if (observed == null) return;
                    try {
                        // Hold the actual send across the shorter authenticated deadline.
                        observed.complete(closed.await(4, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                }

                @Override public void close(Status status, io.grpc.Metadata trailers) {
                    closed.countDown();
                    super.close(status, trailers);
                    if (propagated != null) throw refused;
                }
            };
            var listener = handler.startCall(output, metadata);
            return new io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener<>(listener) {
                @Override public void onHalfClose() {
                    try {
                        super.onHalfClose();
                    } catch (IllegalStateException failure) {
                        if (propagated == null || failure != refused) throw failure;
                        propagated.complete(null);
                    }
                }
            };
        }
    }

    private static void verifyCancelledPutPreview(io.grpc.Channel channel, RootFixture root, StorageFixture storage,
            MetaBackupStartedClaim started, Path spool) throws Exception {
        int before = storage.requestCount();
        var cancelled = root.cancellations.observeNextCall();
        var call = io.grpc.stub.ClientCalls.blockingClientStreamingCall(channel,
                MetaBackupProviderServiceGrpc.getPutReservedBackupMethod(),
                io.grpc.CallOptions.DEFAULT.withDeadlineAfter(15, TimeUnit.SECONDS));
        var release = new CountDownLatch(1);
        try {
            assertTrue(call.write(MetaBackupPutFrame.newBuilder()
                    .setHeader(MetaBackupPutHeader.newBuilder().setStarted(started)).build()));
            // Staging proves the initial START preview finished. Only block the worker's fresh preview.
            awaitSpools(spool, 1);
            var blocked = new CountDownLatch(1);
            root.putRelease = release;
            root.putBlocked = blocked;
            assertTrue(call.write(MetaBackupPutFrame.newBuilder()
                    .setChunk(MetaBackupDataChunk.newBuilder().setOffset(0).setData(ByteString.copyFrom(DATA))).build()));
            call.halfClose();
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            call.cancel("cancel during final root preview", null);
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            awaitSpools(spool, 1);
            assertEquals(before, storage.requestCount());
        } finally {
            release.countDown();
            call.cancel("fixture done", null);
            root.putBlocked = null;
            root.putRelease = null;
        }
        awaitSpools(spool, 0);
        assertEquals(before, storage.requestCount(), "cancelled PUT entered provider retention preflight");
        assertTrue(root.admitted.isEmpty());
        assertEquals(0, storage.objectCount());
    }

    private static void verifySpoolAdmission(MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub recovery,
            RootFixture root, StorageFixture storage, MetaBackupReadClaim read, Path spool) throws Exception {
        byte[] witness = new byte[128 * 1024];
        var claim = read.toBuilder().setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setCapturedWitness(org.pangrova.protocol.meta.v1.MetaBackupCapturedWitness.newBuilder()
                        .setScopeRoute(WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/worker-registry/v1")))
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_RANGE)).build();
        root.expectedCaptured = claim;
        root.expectedWitnessBytes = witness.length;
        root.expectedWitnessSha = digest(witness);
        int providerBefore = storage.requestCount();
        int rootBefore = root.capturedCalls;
        // The malformed half-close owns a real spool. Its transport error must escape the session,
        // with both permits available to the two subsequent partial calls.
        var propagated = root.output.rejectNextClose();
        var malformed = openPartial(recovery, claim, witness);
        try {
            awaitSpools(spool, 1);
            malformed.halfClose();
            assertEquals(Status.Code.INVALID_ARGUMENT,
                    assertThrows(io.grpc.StatusException.class, malformed::read).getStatus().getCode());
            propagated.get(5, TimeUnit.SECONDS);
            awaitSpools(spool, 0);
        } finally {
            malformed.cancel("fixture done", null);
        }
        var first = openPartial(recovery, claim, witness);
        var second = openPartial(recovery, claim, witness);
        try {
            awaitSpools(spool, 2);
            assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> captured(recovery, claim, witness)).getStatus().getCode());
            assertEquals(rootBefore, root.capturedCalls);
            assertEquals(providerBefore, storage.requestCount());
        } finally {
            first.cancel("fixture early cancellation", null);
            second.cancel("fixture early cancellation", null);
        }
        awaitSpools(spool, 0);

        var blocked = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        root.capturedBlocked = blocked;
        root.capturedRelease = release;
        var cancelled = root.cancellations.observeNextCall();
        var joined = openPartial(recovery, claim, witness);
        try {
            assertTrue(joined.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                    .setChunk(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk.newBuilder().setOffset(64 * 1024)
                            .setData(ByteString.copyFrom(witness, 64 * 1024, 64 * 1024))).build()));
            joined.halfClose();
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            joined.cancel("fixture cancellation while reverse read in flight", null);
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            awaitSpools(spool, 1);
            var other = openPartial(recovery, claim, witness);
            try {
                awaitSpools(spool, 2);
                assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> captured(recovery, claim, witness)).getStatus().getCode());
            } finally {
                other.cancel("fixture done", null);
            }
            awaitSpools(spool, 1);
            assertEquals(providerBefore, storage.requestCount());
        } finally {
            release.countDown();
            joined.cancel("fixture done", null);
        }
        awaitSpools(spool, 0);
        root.capturedBlocked = null;
        root.capturedRelease = null;
        assertEquals(providerBefore, storage.requestCount());

        var fixed = claim.toBuilder().setOffset(0).setLength(0)
                .setCapturedWitness(claim.getCapturedWitness().toBuilder()
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_FIXED_RETENTION))
                .setAbsoluteDeadline(at(Instant.now().plusSeconds(3))).build();
        root.expectedCaptured = fixed;
        int calls = root.capturedCalls;
        var overlap = root.output.holdNextFrame();
        assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(recovery, fixed, witness)).getStatus().getCode());
        assertFalse(overlap.get(5, TimeUnit.SECONDS), "Deadline closed the call concurrently with frame delivery");
        assertEquals(calls + 2, root.capturedCalls);
        awaitSpools(spool, 0);
    }

    private static io.grpc.stub.BlockingClientCall<org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame,
            MetaBackupReadFrame> openPartial(MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub stub,
            MetaBackupReadClaim claim, byte[] witness) throws Exception {
        var call = io.grpc.stub.ClientCalls.blockingBidiStreamingCall(stub.getChannel(),
                MetaBackupProviderServiceGrpc.getReadCapturedArchiveRangeMethod(),
                io.grpc.CallOptions.DEFAULT.withDeadlineAfter(15, TimeUnit.SECONDS));
        assertTrue(call.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                .setHeader(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadHeader.newBuilder().setClaim(claim)
                        .setWitnessBytes(witness.length).setWitnessSha256(digest(witness))).build()));
        assertTrue(call.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                .setChunk(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk.newBuilder().setOffset(0)
                        .setData(ByteString.copyFrom(witness, 0, 64 * 1024))).build()));
        return call;
    }

    private static void awaitSpools(Path spool, long count) throws Exception {
        awaitUntil(Duration.ofSeconds(5), () -> {
            try (var files = Files.list(spool)) {
                return files.count() == count;
            }
        });
    }

    private static java.util.Iterator<MetaBackupReadFrame> captured(
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub stub,
            MetaBackupReadClaim claim, byte[] witness) {
        return captured(stub, claim, witness, witness.length, digest(witness), false);
    }

    private static java.util.Iterator<MetaBackupReadFrame> captured(
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub stub,
            MetaBackupReadClaim claim, byte[] witness, long declared, ByteString sha, boolean wrongOffset) {
        return coldCaptured(stub, claim, witness, declared, sha, wrongOffset, null, false);
    }

    private static java.util.Iterator<MetaBackupReadFrame> coldCaptured(
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub stub,
            MetaBackupReadClaim claim, byte[] witness, long declared, ByteString sha, boolean wrongOffset,
            byte[] intent, boolean wrongOrder) {
        var call = io.grpc.stub.ClientCalls.blockingBidiStreamingCall(stub.getChannel(),
                MetaBackupProviderServiceGrpc.getReadCapturedArchiveRangeMethod(),
                io.grpc.CallOptions.DEFAULT.withDeadlineAfter(15, TimeUnit.SECONDS));
        try {
            var header = org.pangrova.protocol.meta.v1.MetaBackupCapturedReadHeader.newBuilder()
                    .setClaim(claim).setWitnessBytes(declared).setWitnessSha256(sha);
            if (intent != null) {
                header.setOriginalIntentBytes(intent.length).setOriginalIntentSha256(digest(intent));
            }
            call.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder().setHeader(header).build());
            if (intent != null && !wrongOrder) {
                for (int offset = 0; offset < intent.length; ) {
                    int count = Math.min(64 * 1024, intent.length - offset);
                    if (!call.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                            .setOriginalIntentChunk(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk.newBuilder()
                                    .setOffset(offset).setData(ByteString.copyFrom(intent, offset, count))).build())) {
                        break;
                    }
                    offset += count;
                }
            }
            int offset = 0;
            while (offset < witness.length) {
                int count = Math.min(64 * 1024, witness.length - offset);
                if (!call.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                        .setChunk(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk.newBuilder()
                                .setOffset(wrongOffset ? offset + 1 : offset)
                                .setData(ByteString.copyFrom(witness, offset, count))).build())) {
                    break;
                }
                offset += count;
            }
            call.halfClose();
            var frames = new java.util.ArrayList<MetaBackupReadFrame>();
            for (MetaBackupReadFrame frame; (frame = call.read()) != null; ) frames.add(frame);
            return frames.iterator();
        } catch (io.grpc.StatusException error) {
            throw error.getStatus().asRuntimeException();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError(error);
        } finally {
            call.cancel("fixture done", null);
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


    private static MetaBackupStartedClaim ordinaryStart(ObjectLocation location, ByteString caller, int sequence,
            int slot) {
        var original = start(location, caller, sequence);
        return original.toBuilder().setClaim(original.getClaim().toBuilder()
                .setRoute(WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/worker-registry/v1")))
                .setSlotValue(slot).setArchiveOperationId(ByteString.copyFromUtf8("operation-" + sequence))).build();
    }

    private static void verifyOrdinaryArchives(io.grpc.Channel channel,
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub originalCaller,
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub current, RootFixture root,
            StorageFixture storage, ObjectLocation primary, ObjectLocation capturedOnly, ObjectLocation ordinary,
            ByteString callerLeaf, MetaBackupOwner currentOwner, Path spool) throws Exception {
        int before = storage.requestCount();
        int admissions = root.admitted.size();
        for (var denied : List.of(ordinaryStart(primary, callerLeaf, 20, 3),
                ordinaryStart(capturedOnly, callerLeaf, 21, 4))) {
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> originalCaller.preflightBackupTarget(MetaBackupPreflightRequest.newBuilder()
                            .setClaim(denied.getClaim()).setExpectedApplied(log(1)).build())).getStatus().getCode());
            assertThrows(Exception.class, () -> upload(channel, denied, DATA));
        }
        var missingOperation = ordinaryStart(ordinary, callerLeaf, 22, 3);
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> originalCaller.preflightBackupTarget(MetaBackupPreflightRequest.newBuilder()
                        .setClaim(missingOperation.getClaim().toBuilder().clearArchiveOperationId())
                        .setExpectedApplied(log(1)).build())).getStatus().getCode());
        assertEquals(before, storage.requestCount());
        assertEquals(admissions, root.admitted.size());
        for (int slot = 3; slot <= 4; slot++) {
            var started = ordinaryStart(ordinary, callerLeaf, slot + 20, slot);
            root.expectedOrdinary = started;
            var preflight = originalCaller.preflightBackupTarget(MetaBackupPreflightRequest.newBuilder()
                    .setClaim(started.getClaim()).setExpectedApplied(log(1)).build());
            assertEquals(started.getClaim(), preflight.getClaim());
            var ack = upload(channel, started, DATA);
            assertEquals(started, ack.getStarted());
            assertEquals(started.getClaim().getTarget(), ack.getOriginal().getTarget());
            assertTrue(storage.historical(ack.getOriginal().getTarget().getObjectKey(), ack.getOriginal().getVersionId()));
            assertThrows(Exception.class, () -> upload(channel, started, DATA));
            var verify = MetaBackupVerifyRequest.newBuilder().setStarted(started).setAdmission(ack.getAdmission())
                    .setAcknowledgedAt(log(5)).setOriginal(ack.getOriginal()).setCurrentOwner(currentOwner)
                    .setRequiredThrough(started.getClaim().getRequiredThrough())
                    .setAbsoluteDeadline(at(Instant.now().plusSeconds(15))).build();
            root.expectedOrdinaryVerifyHorizon = verify.getRequiredThrough();
            assertEquals(verify, current.verifyReservedBackup(verify).getRequest());
            var oldRequired = Instant.ofEpochSecond(verify.getRequiredThrough().getEpochSecond(),
                    verify.getRequiredThrough().getNano());
            var raised = verify.toBuilder().setRequiredThrough(at(oldRequired.plusSeconds(120)))
                    .setAbsoluteDeadline(at(Instant.now().plusSeconds(15))).build();
            root.expectedOrdinaryVerifyHorizon = raised.getRequiredThrough();
            int priorVerify = storage.requestCount();
            int priorRoot = root.verifyCalls;
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> current.verifyReservedBackup(verify.toBuilder()
                            .setRequiredThrough(at(oldRequired.minusSeconds(1))).build())).getStatus().getCode());
            assertEquals(priorRoot, root.verifyCalls);
            assertEquals(priorVerify, storage.requestCount());
            // A still-covering frozen horizon is not the exact newly selected
            // obligation. Root denies it before any provider read.
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> current.verifyReservedBackup(verify)).getStatus().getCode());
            assertEquals(priorVerify, storage.requestCount());
            assertEquals(raised, current.verifyReservedBackup(raised).getRequest());
            var cold = MetaBackupReadClaim.newBuilder().setRoute(WIRE).setOriginal(ack.getOriginal())
                    .setOffset(slot == 3 ? 1 : 0).setLength(slot == 3 ? 3 : DATA.length)
                    .setRequiredThrough(raised.getRequiredThrough())
                    .setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                    .setReceiptAdmissionWitness(org.pangrova.protocol.meta.v1.MetaReceiptAdmissionWitness.newBuilder()
                            .setScopeRoute(started.getClaim().getRoute()).setPurposeValue(1).setReceiptKindValue(2)
                            .setArchiveOperationId(started.getClaim().getArchiveOperationId())
                            .setStableIntentSha256(digest(DATA)).setOriginalUserCertificateSha256(callerLeaf)
                            .setOriginalUserAuthoritySha256(digest(new byte[]{42}))
                            .setOriginalAbsoluteDeadline(started.getClaim().getAbsoluteDeadline())
                            .setRootCommitmentSha256(digest(DATA)).setExpectedApplied(log(6))).build();
            // Transport-only fixture: actual root separately decodes original canonical intent.
            byte[] coldIntent = new byte[70 * 1024];
            byte[] coldWitness = new byte[65537];
            root.expectedCaptured = cold;
            root.expectedWitnessBytes = coldWitness.length;
            root.expectedWitnessSha = digest(coldWitness);
            root.expectedIntentBytes = coldIntent.length;
            root.expectedIntentSha = digest(coldIntent);
            int beforeCold = storage.requestCount();
            int beforeReverse = root.capturedCalls;
            var partial = io.grpc.stub.ClientCalls.blockingBidiStreamingCall(current.getChannel(),
                    MetaBackupProviderServiceGrpc.getReadCapturedArchiveRangeMethod(),
                    io.grpc.CallOptions.DEFAULT.withDeadlineAfter(15, TimeUnit.SECONDS));
            try {
                assertTrue(partial.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                        .setHeader(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadHeader.newBuilder()
                                .setClaim(cold).setWitnessBytes(coldWitness.length)
                                .setWitnessSha256(digest(coldWitness)).setOriginalIntentBytes(coldIntent.length)
                                .setOriginalIntentSha256(digest(coldIntent))).build()));
                assertTrue(partial.write(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadFrame.newBuilder()
                        .setOriginalIntentChunk(org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk.newBuilder()
                                .setOffset(0).setData(ByteString.copyFrom(coldIntent, 0, 64 * 1024))).build()));
                awaitSpools(spool, 2);
            } finally {
                partial.cancel("cold original intent interrupted", null);
            }
            awaitSpools(spool, 0);
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> captured(current, cold, coldWitness).next()).getStatus().getCode());
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> coldCaptured(current, cold, coldWitness, coldWitness.length, digest(coldWitness),
                            false, coldIntent, true).next()).getStatus().getCode());
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> current.readExactBackupRange(cold).next()).getStatus().getCode());
            var wrongKind = cold.toBuilder().setReceiptAdmissionWitness(cold.getReceiptAdmissionWitness()
                    .toBuilder().setReceiptKindValue(10)).build();
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> coldCaptured(current, wrongKind, coldWitness, coldWitness.length, digest(coldWitness),
                            false, coldIntent, false).next()).getStatus().getCode());
            var resolve = cold.toBuilder().setReceiptAdmissionWitness(cold.getReceiptAdmissionWitness()
                    .toBuilder().setPurposeValue(2).clearOriginalAbsoluteDeadline()).build();
            assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> coldCaptured(current, resolve, coldWitness, coldWitness.length, digest(coldWitness),
                            false, new byte[195], false).next()).getStatus().getCode());
            assertEquals(beforeReverse, root.capturedCalls);
            assertEquals(beforeCold, storage.requestCount());
            var wrongActor = cold.toBuilder().setReceiptAdmissionWitness(cold.getReceiptAdmissionWitness()
                    .toBuilder().setOriginalUserAuthoritySha256(digest(new byte[]{43}))).build();
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> coldCaptured(current, wrongActor, coldWitness, coldWitness.length, digest(coldWitness),
                            false, coldIntent, false).next()).getStatus().getCode());
            assertEquals(beforeCold, storage.requestCount());
            root.omitIntentEcho = true;
            try {
                assertEquals(Status.Code.DATA_LOSS, assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> coldCaptured(current, cold, coldWitness, coldWitness.length, digest(coldWitness),
                                false, coldIntent, false).next()).getStatus().getCode());
                assertEquals(beforeCold, storage.requestCount());
            } finally {
                root.omitIntentEcho = false;
            }
            var coldFrames = coldCaptured(current, cold, coldWitness, coldWitness.length, digest(coldWitness),
                    false, coldIntent, false);
            byte[] expectedRange = slot == 3 ? java.util.Arrays.copyOfRange(DATA, 1, 4) : DATA;
            assertEquals(ByteString.copyFrom(expectedRange), coldFrames.next().getChunk().getData());
            assertEquals(digest(expectedRange), coldFrames.next().getEnd().getRangeSha256());
            assertTrue(!coldFrames.hasNext());
            root.expectedIntentBytes = 0;
            root.expectedIntentSha = ByteString.EMPTY;
            if (slot == 4) {
                var path = MetaBackupReadClaim.newBuilder().setRoute(WIRE).setOriginal(ack.getOriginal())
                        .setOffset(0).setLength(DATA.length).setRequiredThrough(started.getClaim().getRequiredThrough())
                        .setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                        .setReceiptIndexPathWitness(org.pangrova.protocol.meta.v1.MetaReceiptIndexPathWitness.newBuilder()
                                .setScopeRoute(started.getClaim().getRoute())
                                .setTransferSequence(started.getClaim().getSequence())
                                .setArchiveOperationId(started.getClaim().getArchiveOperationId())
                                .setCurrentOwner(currentOwner).setRootCommitmentSha256(digest(DATA))
                                .setExpectedApplied(log(6))).build();
                byte[] witness = new byte[65537];
                root.expectedCaptured = path;
                root.expectedWitnessBytes = witness.length;
                root.expectedWitnessSha = digest(witness);
                int prior = storage.requestCount();
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> captured(current, path.toBuilder().setLength(1).build(), witness).next())
                        .getStatus().getCode());
                assertEquals(prior, storage.requestCount());
                assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> captured(originalCaller, path, witness).next()).getStatus().getCode());
                assertEquals(prior, storage.requestCount());
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> current.readExactBackupRange(path).next()).getStatus().getCode());
                assertEquals(prior, storage.requestCount());
                var frames = captured(current, path, witness);
                assertEquals(ByteString.copyFrom(DATA), frames.next().getChunk().getData());
                assertEquals(digest(DATA), frames.next().getEnd().getRangeSha256());
                assertTrue(!frames.hasNext());
            }
        }
        assertEquals(admissions + 2, root.admitted.size());
        assertEquals(4, storage.objectCount());
        var unknown = ordinaryStart(ordinary, callerLeaf, 25, 3);
        root.expectedOrdinary = unknown;
        root.loseAdmission = true;
        assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
        assertEquals(admissions + 3, root.admitted.size());
        assertThrows(Exception.class, () -> upload(channel, unknown, DATA));
        assertEquals(4, storage.objectCount());
        root.loseAdmission = false;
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
                .setAbsoluteDeadline(at(Instant.now().plusSeconds(sequence == 1 ? 10 : 60)))
                .setRequiredThrough(at(Instant.now().plusSeconds(300).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).plusNanos(123_000)))).build();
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

    private static void verifyCurrentCoverageWitness(
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub previous,
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub current, RootFixture root,
            StorageFixture storage, MetaBackupReadClaim original, org.pangrova.protocol.meta.v1.MetaBackupOwner owner) {
        var claim = original.toBuilder().clearCanonicalSnapshotManifestSha256()
                .setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setCoverageCurrentWitness(org.pangrova.protocol.meta.v1.MetaCoverageCurrentWitness.newBuilder()
                        .setScopeRoute(WIRE.toBuilder().setScopeId(ByteString.copyFromUtf8("system/test-coverage/v1")))
                        .setExpectedProgressSha256(digest(new byte[]{41})).setCurrentOwner(owner)
                        .setUsage(org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_RANGE)).build();
        byte[] witness = new byte[2 * 1024 * 1024 + 1];
        root.expectedCaptured = claim;
        root.expectedWitnessBytes = witness.length;
        root.expectedWitnessSha = digest(witness);
        int before = storage.requestCount();
        int rootBefore = root.capturedCalls;
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(previous, claim, witness).next()).getStatus().getCode());
        assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> captured(current, claim.toBuilder().setCanonicalSnapshotManifestSha256(digest(DATA)).build(),
                        witness).next()).getStatus().getCode());
        assertEquals(before, storage.requestCount());
        assertEquals(rootBefore, root.capturedCalls);
        var frames = captured(current, claim, witness);
        assertEquals(ByteString.copyFrom(new byte[]{2, 3, 4}), frames.next().getChunk().getData());
        assertEquals(digest(new byte[]{2, 3, 4}), frames.next().getEnd().getRangeSha256());
        assertTrue(!frames.hasNext());
        var fixed = claim.toBuilder().setOffset(0).setLength(0)
                .setAbsoluteDeadline(at(Instant.now().plusSeconds(15)))
                .setCoverageCurrentWitness(claim.getCoverageCurrentWitness().toBuilder().setUsage(
                        org.pangrova.protocol.meta.v1.MetaBackupCapturedReadUse
                                .META_BACKUP_CAPTURED_READ_USE_FIXED_RETENTION)).build();
        root.expectedCaptured = fixed;
        int payloads = storage.payloadReadCount();
        var retention = captured(current, fixed, witness);
        assertEquals(0, retention.next().getEnd().getBytesRead());
        assertTrue(!retention.hasNext());
        assertEquals(payloads, storage.payloadReadCount());
    }

    private static void verifyWritableProviderReadback(MetaBackupObjectProvider sdk, StorageFixture storage,
            MetaBackupObjectRevision original, Instant required) throws IOException {
        var target = original.getTarget();
        var revision = new org.pangrova.common.file.ExactObjectRevision(sdk.routeProvider(), sdk.routeScopeSha256(),
                target.getObjectKey(), original.getVersionId(), target.getSizeBytes());
        String expected = HexFormat.of().formatHex(target.getContentSha256().toByteArray());
        int before = storage.requestCount();
        var proof = sdk.reconcileCoverageRetention(revision, expected, required, budget());
        assertEquals(expected, proof.sha256());
        storage.assertCoverageReadback(before, original);
    }

    private static MetaCoverageExtensionReconcile verifyCoverageExtension(
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub originalCaller,
            MetaBackupProviderServiceGrpc.MetaBackupProviderServiceBlockingStub recovery, RootFixture root,
            StorageFixture storage, MetaBackupObjectRevision primary, MetaBackupObjectRevision scoped,
            MetaBackupOwner originalOwner, MetaBackupOwner successor, Instant priorRetained,
            MetaBackupAuthorityClient authority) throws Exception {
        String execution = "system/root-recovery/v1";
        originalOwner = originalOwner.toBuilder().setExecutionId(execution).build();
        successor = successor.toBuilder().setExecutionId(execution).build();
        var first = coverageStart(scoped, originalOwner, priorRetained, priorRetained.plusSeconds(120), 21);
        root.coverageStart = first;
        int before = storage.requestCount();
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> originalCaller.extendExactCoverageRetention(first.toBuilder().setOriginal(primary).build()))
                .getStatus().getCode());
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                () -> recovery.extendExactCoverageRetention(first)).getStatus().getCode());
        assertEquals(before, storage.requestCount());
        assertEquals(0, root.coverageAdmitted.size());
        var foreign = MetaCoverageExtensionAuthorityRequest.newBuilder().setPreviewStarted(first)
                .setOriginalPeerCertificateSha256(root.successor).build();
        int beforeReads = root.coverageReads;
        assertThrows(IllegalArgumentException.class, () -> authority.readCoverage(foreign, root.provider, budget()));
        var late = first.toBuilder().setAbsoluteDeadline(first.getRequiredThrough()).build();
        var invalid = foreign.toBuilder().setPreviewStarted(late).setOriginalPeerCertificateSha256(root.caller).build();
        assertThrows(IllegalArgumentException.class, () -> authority.readCoverage(invalid, root.provider, budget()));
        assertEquals(beforeReads, root.coverageReads);
        var ack = originalCaller.extendExactCoverageRetention(first);
        assertEquals(first, ack.getOriginalStart());
        assertEquals(scoped, ack.getReadback().getOriginal());
        assertEquals(scoped.getTarget().getContentSha256(), ack.getReadback().getObservedContentSha256());
        assertEquals(1, storage.retentionPuts());
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(first));
        assertEquals(1, storage.retentionPuts());
        var second = coverageStart(scoped, originalOwner, priorRetained.plusSeconds(120),
                priorRetained.plusSeconds(240), 31);
        root.coverageStart = second;
        root.loseCoverageAdmission = true;
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(second));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(second));
        assertEquals(1, storage.retentionPuts());
        root.loseCoverageAdmission = false;
        var third = coverageStart(scoped, originalOwner, priorRetained.plusSeconds(120),
                priorRetained.plusSeconds(360), 41);
        root.coverageStart = third;
        storage.loseRetentionAcknowledgement(true);
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(third));
        assertEquals(2, storage.retentionPuts());
        storage.loseRetentionAcknowledgement(false);
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(third));
        var admitted = root.coverageAdmitted.get(third.getExpectedProgressSha256());
        var reconcile = MetaCoverageExtensionReconcile.newBuilder().setOriginalStart(third)
                .setOriginalAdmission(admitted.getAdmission())
                .setExpectedCurrentProgressSha256(admitted.getAdmittedProgressSha256())
                .setCurrentOwner(successor).setAbsoluteDeadline(coverageDeadline()).build();
        assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.reconcileExactCoverageRetention(reconcile));
        int beforeReconcile = storage.requestCount();
        var reconciled = recovery.reconcileExactCoverageRetention(reconcile);
        assertEquals(scoped, reconciled.getReadback().getOriginal());
        assertEquals(scoped.getTarget().getContentSha256(), reconciled.getReadback().getObservedContentSha256());
        storage.assertCoverageReadback(beforeReconcile, scoped);
        assertEquals(2, storage.retentionPuts());
        assertEquals(2, storage.objectCount());

        var proof = MetaCoverageExtensionAuthorityRequest.newBuilder().setReconcileAdmitted(reconcile)
                .setOriginalPeerCertificateSha256(root.successor).build();
        var stale = proof.toBuilder().setOriginalPeerCertificateSha256(root.caller).build();
        var admission = reconcile.getOriginalAdmission();
        var malformed = proof.toBuilder().setReconcileAdmitted(reconcile.toBuilder()
                .setOriginalAdmission(admission.toBuilder().setProviderAdmission(
                        admission.getProviderAdmission().toBuilder().clearPermanentProcessSha256()))).build();
        int calls = root.coverageReads;
        assertThrows(IllegalArgumentException.class, () -> authority.readCoverage(stale, root.provider, budget()));
        assertThrows(IllegalArgumentException.class, () -> authority.readCoverage(malformed, root.provider, budget()));
        assertEquals(calls, root.coverageReads);

        // The observer is a valid read identity, but replacing it before or
        // after the SDK call cannot authorize a new write or acknowledge one.
        for (int changeAt : List.of(1, 2)) {
            var next = coverageStart(scoped, originalOwner, priorRetained.plusSeconds(360),
                    priorRetained.plusSeconds(480), 50 + changeAt * 10L);
            root.coverageStart = next;
            root.changeObserverAt = changeAt;
            root.observations = 0;
            int requests = storage.requestCount();
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> originalCaller.extendExactCoverageRetention(next)).getStatus().getCode());
            assertEquals(changeAt, root.observations);
            assertEquals(changeAt == 1 ? 2 : 3, storage.retentionPuts());
            if (changeAt == 1) assertEquals(requests, storage.requestCount());
            assertThrows(io.grpc.StatusRuntimeException.class, () -> originalCaller.extendExactCoverageRetention(next));
            assertEquals(changeAt == 1 ? 2 : 3, storage.retentionPuts());
        }
        root.changeObserverAt = 0;
        return reconcile;
    }

    private static MetaCallDeadline budget() {
        return MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10)), Duration.ofSeconds(10));
    }

    private static void verifySuccessorObserver(TestTlsAuthority ca, TestTlsAuthority.Identity server, int port,
            RootFixture root, MetaCoverageExtensionReconcile reconcile) throws Exception {
        var replacement = ca.issue("replacement-provider", "localhost", false);
        root.replacement = fingerprint(replacement.certificateChain());
        try (var meta = new MetaClient(new MetaClientConfig("localhost", port, "localhost",
                new byte[]{1}, new byte[]{2},
                ca.root(), replacement.certificateChain(), replacement.privateKey(),
                HexFormat.of().formatHex(fingerprint(server.certificateChain()).toByteArray())))) {
            var authority = meta.backupAuthority(ROUTE, "provider-id", root.replacementProcess);
            var read = MetaCoverageExtensionAuthorityRequest.newBuilder()
                    .setOriginalPeerCertificateSha256(root.successor)
                    .setReconcileAdmitted(reconcile.toBuilder().setAbsoluteDeadline(coverageDeadline())).build();
            var observed = authority.readCoverage(read, root.replacement, budget());
            assertEquals(root.replacement, observed.getCurrentReadOnlyObserver().getCertificateSha256());
            assertEquals(root.provider, observed.getRequest().getReconcileAdmitted().getOriginalAdmission()
                    .getProviderAdmission().getProviderCertificateSha256());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> authority.readCoverage(read, root.provider, budget())).getStatus().getCode());
        }
    }

    private static AnchorInstant coverageDeadline() {
        return at(Instant.now().plusSeconds(15).truncatedTo(ChronoUnit.MICROS));
    }

    private static MetaCoverageExtensionStart coverageStart(MetaBackupObjectRevision original,
            org.pangrova.protocol.meta.v1.MetaBackupOwner owner, Instant prior, Instant required, long index) {
        return MetaCoverageExtensionStart.newBuilder().setScopeRoute(WIRE.toBuilder()
                        .setScopeId(ByteString.copyFromUtf8("system/test-coverage/v1")))
                .setExpectedProgressSha256(digest(java.nio.ByteBuffer.allocate(8).putLong(index).array()))
                .setSlotValue(1).setOriginal(original).setOriginalOwner(owner).setStartedAt(log(index))
                .setAbsoluteDeadline(coverageDeadline())
                .setPriorObservedAt(at(Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS)))
                .setPriorRequiredThrough(at(prior)).setPriorRetainedThrough(at(prior)).setRequiredThrough(at(required))
                .build();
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
        void defaultRetentionDays(int days) {
            String rule = "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>" + days
                    + "</Days></DefaultRetention></Rule>";
            if (s3 != null) {
                s3.defaultRetentionXml("<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>"
                        + rule + "</ObjectLockConfiguration>");
            } else {
                oss.defaultRetentionXml("<ObjectWormConfiguration><ObjectWormEnabled>Enabled</ObjectWormEnabled>"
                        + rule + "</ObjectWormConfiguration>");
            }
        }
        boolean requestsEmpty() { return requestCount() == 0; }
        int requestCount() { return s3 != null ? s3.requests().size() : oss.requests().size(); }

        void assertCoverageReadback(int before, MetaBackupObjectRevision revision) {
            // One exact version/encryption stat, then fixed retention on both sides of the content GET.
            // S3 returns retention on HEAD. OSS observes it separately after each pinned HEAD.
            if (s3 != null) {
                assertEquals(List.of("HEAD", "HEAD", "GET", "HEAD"), s3.requests().stream().skip(before)
                        .map(r -> exactOperation(revision, r.method(), r.path(), r.query())).toList());
            } else {
                assertEquals(List.of("HEAD", "HEAD", "GET retention", "GET", "HEAD", "GET retention"),
                        oss.requests().stream().skip(before)
                                .map(r -> exactOperation(revision, r.method(), r.path(), r.query())).toList());
            }
        }

        private static String exactOperation(MetaBackupObjectRevision revision, String method, String path,
                String query) {
            assertEquals("/bucket/" + revision.getTarget().getObjectKey(), path);
            assertTrue(query != null && List.of(query.split("&")).contains("versionId=" + revision.getVersionId()));
            return query.contains("retention") ? method + " retention" : method;
        }

        int payloadReadCount() {
            return s3 != null ? (int) s3.requests().stream().filter(r -> r.method().equals("GET")).count()
                    : (int) oss.requests().stream().filter(r -> r.method().equals("GET")
                            && !String.valueOf(r.query()).contains("retention")).count();
        }
        int retentionPuts() {
            return s3 != null ? (int) s3.calls().stream().filter("retention-put"::equals).count()
                    : (int) oss.requests().stream().filter(r -> r.method().equals("PUT")
                            && String.valueOf(r.query()).contains("retention")).count();
        }
        void loseRetentionAcknowledgement(boolean value) {
            if (s3 != null) s3.loseRetentionAcknowledgement(value);
            else oss.loseRetentionAcknowledgement(value);
        }
        int objectCount() { return s3 != null ? s3.currentObjects().size() : oss.currentObjects().size(); }
        boolean historical(String key, String version) throws java.io.IOException {
            return s3 != null ? s3.historicalObject(key, version).isPresent()
                    : oss.historicalObject("/bucket/" + key, version).isPresent();
        }
        void protect(String key, String version, Instant through) {
            if (s3 != null) s3.protectComplianceVersion(key, version, through);
            else oss.protectComplianceVersion("/bucket/" + key, version, through);
        }
        org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider originalProvider(ObjectLocation location) throws Exception {
            if (s3 != null) return org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile());
            return new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                    new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                    org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ossCa.root()));
        }
        org.pangrova.server.meta.backup.MetaBackupObjectProvider provider(ObjectLocation location,
                java.util.concurrent.ScheduledExecutorService scheduler) throws Exception {
            if (s3 != null) return org.pangrova.server.meta.backup.MetaBackupObjectProvider.open(location, 2 * 1024 * 1024, Duration.ofDays(2), scheduler);
            var scoped = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                    new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                    org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ossCa.root()));
            return new org.pangrova.server.meta.backup.MetaBackupObjectProvider(scoped, location, 2 * 1024 * 1024, Duration.ofDays(2), scheduler, true);
        }
        MetaBackupObjectProvider readOnlyProvider(ObjectLocation location,
                java.util.concurrent.ScheduledExecutorService scheduler) throws Exception {
            if (s3 != null) return MetaBackupObjectProvider.openReadOnly(location, 2 * 1024 * 1024, scheduler);
            var scoped = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                    new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                    org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ossCa.root()));
            return new MetaBackupObjectProvider(scoped, location, 2 * 1024 * 1024, Duration.ZERO, scheduler, false);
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
        private static final MethodDescriptor<MetaCoverageExtensionAuthorityRequest,
                MetaCoverageExtensionAuthorityObservation> COVERAGE_READ = MetaWireCodec.boundedRequest(
                        org.pangrova.metastore.client.MetaBackupAuthorityClient.COVERAGE_READ,
                        MetaCoverageExtensionAuthorityRequest.parser(), 32 * 1024);

        final Set<Long> admitted = new HashSet<>();
        final ByteString provider;
        final ByteString caller;
        final ByteString successor;
        volatile boolean acknowledged;
        volatile MetaBackupStartedClaim expectedOrdinary;
        volatile AnchorInstant expectedOrdinaryVerifyHorizon;
        volatile int verifyCalls;
        volatile int capturedCalls;
        volatile MetaBackupReadClaim expectedCaptured;
        volatile long expectedWitnessBytes;
        volatile ByteString expectedWitnessSha;
        volatile long expectedIntentBytes;
        volatile boolean omitIntentEcho;
        volatile ByteString expectedIntentSha = ByteString.EMPTY;
        final CancellationProbe cancellations = new CancellationProbe();
        final CapturedOutputProbe output = new CapturedOutputProbe();
        volatile CountDownLatch putBlocked;
        volatile CountDownLatch putRelease;
        volatile CountDownLatch capturedBlocked;
        volatile CountDownLatch capturedRelease;
        final java.util.Map<Long, MetaBackupStartedClaim> exactStarts = new java.util.HashMap<>();
        volatile boolean loseAdmission;
        volatile boolean wrongProcess;
        final String process;
        volatile MetaCoverageExtensionStart coverageStart;
        volatile boolean loseCoverageAdmission;
        volatile int coverageReads;
        volatile int observations;
        volatile int changeObserverAt;
        volatile ByteString replacement;
        final String replacementProcess = java.util.UUID.randomUUID().toString();
        final Map<ByteString, MetaCoverageExtensionAdmitResponse> coverageAdmitted = new java.util.concurrent.ConcurrentHashMap<>();

        RootFixture(ByteString provider, ByteString caller, ByteString successor, String process) {
            this.provider = provider;
            this.caller = caller;
            this.successor = successor;
            this.process = process;
        }

        private ServerServiceDefinition bind() {
            var service = ServerServiceDefinition.builder(MetaBackupOperationAuthorityServiceGrpc.SERVICE_NAME);
            for (var method : bindService().getMethods()) {
                if (!method.getMethodDescriptor().getFullMethodName().equals(COVERAGE_READ.getFullMethodName())) {
                    service.addMethod(method);
                }
            }
            return service.addMethod(COVERAGE_READ, ServerCalls.asyncUnaryCall(this::readCurrentCoverageExtension))
                    .build();
        }

        private static void holdReverseCall(CountDownLatch entered, CountDownLatch release) {
            if (entered == null || release == null) return;
            entered.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS), "Reverse fixture not released");
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            }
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
            if (request.hasRead() && (request.getRead().hasCapturedWitness() || request.getRead().hasCapturedCustody())) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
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
                case PREFLIGHT -> {
                    var claim = request.getPreflight().getClaim();
                    if (claim.getSlotValue() >= 3
                            && (expectedOrdinary == null || !claim.equals(expectedOrdinary.getClaim()))) {
                        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    response.setExpiresAt(claim.getAbsoluteDeadline());
                }
                case PREVIEW_PUT -> {
                    if (admitted.contains(request.getPreviewPut().getClaim().getSequence())
                            || request.getPreviewPut().getClaim().getSlotValue() >= 3
                            && !request.getPreviewPut().equals(expectedOrdinary)) {
                        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    holdReverseCall(putBlocked, putRelease);
                    response.setExpiresAt(request.getPreviewPut().getClaim().getAbsoluteDeadline())
                            .setObservedApplied(log(3)).setPreview(preview(request.getPreviewPut()));
                }
                case VERIFY -> {
                    verifyCalls++;
                    var verify = request.getVerify();
                    if (!acknowledged || !verify.hasAbsoluteDeadline()
                            || verify.getStarted().getClaim().getSlotValue() >= 3
                            && !verify.getRequiredThrough().equals(expectedOrdinaryVerifyHorizon)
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

        @Override public StreamObserver<org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityFrame>
                readCurrentCapturedBackupAuthority(
                        StreamObserver<org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityObservation> out) {
            var actualLeaf = MetaBackupPeer.originalLeaf();
            return new StreamObserver<>() {
                private org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityHeader header;
                private long received;
                private long receivedIntent;
                private final java.security.MessageDigest intentSha = org.pangrova.common.crypto.Sha256Digests.sha256();
                private final java.security.MessageDigest sha = org.pangrova.common.crypto.Sha256Digests.sha256();

                @Override public void onNext(org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityFrame frame) {
                    if (header == null) {
                        assertTrue(frame.hasHeader());
                        header = frame.getHeader();
                    } else if (frame.hasOriginalIntentChunk()) {
                        assertEquals(0, received);
                        assertEquals(receivedIntent, frame.getOriginalIntentChunk().getOffset());
                        var bytes = frame.getOriginalIntentChunk().getData();
                        assertTrue(bytes.size() <= 64 * 1024);
                        intentSha.update(bytes.asReadOnlyByteBuffer());
                        receivedIntent += bytes.size();
                    } else {
                        assertEquals(header.getOriginalIntentBytes(), receivedIntent);
                        assertTrue(frame.hasChunk());
                        assertEquals(received, frame.getChunk().getOffset());
                        assertTrue(frame.getChunk().getData().size() <= 64 * 1024);
                        sha.update(frame.getChunk().getData().asReadOnlyByteBuffer());
                        received += frame.getChunk().getData().size();
                    }
                }

                @Override public void onError(Throwable ignored) {}

                @Override public void onCompleted() {
                    capturedCalls++;
                    holdReverseCall(capturedBlocked, capturedRelease);
                    var request = header.getRequest();
                    if (!actualLeaf.equals(provider) || !request.getOriginalPeerCertificateSha256().equals(successor)
                            || !request.hasRead() || !request.getRead().equals(expectedCaptured)
                            || receivedIntent != expectedIntentBytes
                            || header.getOriginalIntentBytes() != receivedIntent
                            || !header.getOriginalIntentSha256().equals(expectedIntentSha)
                            || (receivedIntent > 0) != header.hasOriginalIntentBytes()
                            || receivedIntent > 0 && !ByteString.copyFrom(intentSha.digest()).equals(expectedIntentSha)
                            || received != expectedWitnessBytes || header.getWitnessBytes() != received
                            || !header.getWitnessSha256().equals(expectedWitnessSha)
                            || !ByteString.copyFrom(sha.digest()).equals(expectedWitnessSha)) {
                        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                        return;
                    }
                    var response = org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityObservation.newBuilder()
                            .setObservation(MetaBackupAuthorityObservation.newBuilder().setRequest(request)
                                    .setObservedApplied(log(6)).setProviderLogicalId("provider-id")
                                    .setProviderProcessIncarnation(process)
                                    .setExpiresAt(request.getRead().getAbsoluteDeadline()))
                            .setWitnessBytes(received).setWitnessSha256(expectedWitnessSha);
                    if (receivedIntent > 0 && !omitIntentEcho) {
                        response.setOriginalIntentBytes(receivedIntent).setOriginalIntentSha256(expectedIntentSha);
                    }
                    out.onNext(response.build());
                    out.onCompleted();
                }
            };
        }

        private MetaBackupProviderPreview coveragePreview(MetaCoverageExtensionStart start) {
            return MetaBackupProviderPreview.newBuilder().setClaimId(start.getExpectedProgressSha256())
                    .setProviderCertificateSha256(provider).setProviderEnrollmentRevision(3)
                    .setProviderEnrollmentSha256(digest(new byte[]{7})).setPermanentProcessSha256(digest(new byte[]{8}))
                    .build();
        }

        @Override public synchronized void readCurrentCoverageExtension(MetaCoverageExtensionAuthorityRequest request,
                StreamObserver<MetaCoverageExtensionAuthorityObservation> out) {
            coverageReads++;
            var leaf = MetaBackupPeer.originalLeaf();
            boolean successorProvider = leaf.equals(replacement) && request.hasReconcileAdmitted();
            if (!leaf.equals(provider) && !successorProvider) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            var response = MetaCoverageExtensionAuthorityObservation.newBuilder().setRequest(request)
                    .setProviderLogicalId("provider-id")
                    .setProviderProcessIncarnation(successorProvider ? replacementProcess : process);
            if (request.hasPreviewStarted()) {
                var start = request.getPreviewStarted();
                if (!start.equals(coverageStart) || coverageAdmitted.containsKey(start.getExpectedProgressSha256())
                        || !request.getOriginalPeerCertificateSha256().equals(caller)) {
                    out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                    return;
                }
                response.setObservedApplied(log(start.getStartedAt().getIndex() + 1))
                        .setExpiresAt(start.getAbsoluteDeadline()).setPreviewStarted(coveragePreview(start));
            } else {
                var reconcile = request.getReconcileAdmitted();
                var start = reconcile.getOriginalStart();
                var extensionAdmission = coverageAdmitted.get(start.getExpectedProgressSha256());
                if (extensionAdmission == null || !extensionAdmission.getAdmission().equals(reconcile.getOriginalAdmission())
                        || !extensionAdmission.getAdmittedProgressSha256().equals(reconcile.getExpectedCurrentProgressSha256())
                        || !reconcile.getCurrentOwner().getCertificateSha256().equals(request.getOriginalPeerCertificateSha256())) {
                    out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                    return;
                }
                boolean changed = ++observations == changeObserverAt || successorProvider;
                response.setObservedApplied(log(start.getStartedAt().getIndex() + 3))
                        .setExpiresAt(reconcile.getAbsoluteDeadline())
                        .setCurrentReadOnlyObserver(MetaCoverageExtensionObserver.newBuilder()
                                .setCertificateSha256(leaf).setEnrollmentRevision(changed ? 4 : 3)
                                .setEnrollmentSha256(digest(changed ? new byte[]{9} : new byte[]{7}))
                                .setPermanentProcessSha256(digest(changed ? new byte[]{10} : new byte[]{8})));
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override public synchronized void admitCoverageExtension(MetaCoverageExtensionAdmitRequest request,
                StreamObserver<MetaCoverageExtensionAdmitResponse> out) {
            var start = request.getOriginalStart();
            var preview = coveragePreview(start);
            if (!MetaBackupPeer.originalLeaf().equals(provider) || !start.equals(coverageStart)
                    || !request.getOriginalPeerCertificateSha256().equals(caller)
                    || !request.getClaimId().equals(preview.getClaimId())
                    || coverageAdmitted.containsKey(start.getExpectedProgressSha256())) {
                out.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            var extensionAdmission = MetaCoverageExtensionAdmitResponse.newBuilder().setOriginalStart(start)
                    .setAdmission(MetaCoverageExtensionAdmission.newBuilder()
                            .setPriorProgressSha256(start.getExpectedProgressSha256())
                            .setOriginalAbsoluteDeadline(start.getAbsoluteDeadline())
                            .setProviderAdmission(MetaBackupProviderAdmission.newBuilder().setStartedAt(start.getStartedAt())
                                    .setAdmittedAt(log(start.getStartedAt().getIndex() + 2)).setClaimId(preview.getClaimId())
                                    .setProviderCertificateSha256(provider).setProviderEnrollmentRevision(3)
                                    .setProviderEnrollmentSha256(preview.getProviderEnrollmentSha256())
                                    .setPermanentProcessSha256(preview.getPermanentProcessSha256())))
                    .setAdmittedProgressSha256(digest(preview.getClaimId().toByteArray()))
                    .setProviderLogicalId("provider-id").setProviderProcessIncarnation(process)
                    .setExpiresAt(start.getAbsoluteDeadline()).build();
            coverageAdmitted.put(start.getExpectedProgressSha256(), extensionAdmission);
            if (loseCoverageAdmission) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(extensionAdmission);
            out.onCompleted();
        }

        @Override public synchronized void admitBackupPut(MetaBackupAdmitPutRequest request,
                StreamObserver<MetaBackupAdmitPutResponse> out) {
            var preview = preview(request.getStarted());
            if (!MetaBackupPeer.originalLeaf().equals(provider)
                    || !request.getOriginalPeerCertificateSha256().equals(caller)
                    || !request.getClaimId().equals(preview.getClaimId())
                    || request.getStarted().getClaim().getSlotValue() >= 3
                    && !request.getStarted().equals(expectedOrdinary)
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

    private static void awaitUntil(Duration timeout, java.util.concurrent.Callable<Boolean> condition)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.call()) {
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError("condition not met within " + timeout);
            }
            Thread.sleep(25);
        }
    }
}
