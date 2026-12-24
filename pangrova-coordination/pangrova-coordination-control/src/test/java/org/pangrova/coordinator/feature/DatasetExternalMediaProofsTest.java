package org.pangrova.coordinator.feature;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.file.FileAuthorityTestFixture;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.file.InMemoryStorageProfileRegistry;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetExternalMediaProofsTest {
    private static final Instant HORIZON = Instant.parse("2035-01-01T00:00:00Z");
    private static final String TENANT = "tenant-a";
    private static final String SECRET = "external-media-qualification-test";
    private static final UserIdentity CALLER = new UserIdentity("alice", Set.of(),
            Map.of("tenant_id", TENANT), Instant.EPOCH);

    @Test
    void proofWorkCountsUniqueOriginalAuthorizationScopesWithoutRaisingTheByteBound() {
        var original = new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/media.bin", "fixed-v1",
                33L * 1024 * 1024);
        var stage = UUID.randomUUID();
        var profile = UUID.randomUUID();
        var first = new DatasetExternalMediaManifest.DeclaredMember("before", stage, Instant.EPOCH,
                "media", profile, 1, "media.bin", original, "b".repeat(64), 1, 5);
        var same = new DatasetExternalMediaManifest.DeclaredMember("after", stage, Instant.EPOCH,
                "media", profile, 1, "media.bin", original, "b".repeat(64), 9, 5);
        var rotated = new DatasetExternalMediaManifest.DeclaredMember("after", stage, Instant.EPOCH,
                "media", profile, 2, "media.bin", original, "b".repeat(64), 9, 5);
        assertThat(new DatasetExternalMediaManifest.Declaration(List.of(first, same)).members()).hasSize(2);
        assertThatThrownBy(() -> new DatasetExternalMediaManifest.Declaration(List.of(first, rotated)))
                .hasMessageContaining("proof work budget");
    }

    @Test
    void currentAuthorityAndAdmittedIntervalAreEnforcedAtTheActualWorkerTransport() throws Exception {
        verifyExactWindow(FileAuthorityTestFixture.authority());
    }

    void verifyExactWindow(FileSpaceAuthority authority) throws Exception {
        verifyExactWindow(authority, new DatasetMediaRangeCache(), null, null, null);
    }

    @Test
    void referenceLocalCacheUsesTheOriginalWorkerAndCurrentBoundedAuthority(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path parent) throws Exception {
        FileSpaceAuthority authority = referenceAuthority();
        var backingDelay = new AtomicReference<Runnable>(() -> {});
        var cacheTicks = new AtomicLong();
        try (var backing = new LocalReferenceMediaRangeBackend(parent)) {
            DatasetMediaRangeCache.Backend controlled = exact -> {
                var original = backing.store(exact);
                backingDelay.get().run();
                return new DatasetMediaRangeCache.Stored() {
                    @Override public StageObjectRetention.JoinedWindow read() throws java.io.IOException {
                        var result = original.read();
                        backingDelay.get().run();
                        return result;
                    }

                    @Override public void discard() throws java.io.IOException { original.discard(); }
                };
            };
            verifyExactWindow(authority, new DatasetMediaRangeCache(cacheTicks::get,
                    DatasetMediaRangeCache.TOTAL_BYTES, DatasetMediaRangeCache.TENANT_BYTES, controlled),
                    parent, backingDelay, cacheTicks);
        }
    }

    @Test
    void preseededReadOnlyReplicaUsesOriginalWorkerAndCurrentAuthority(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path parent) throws Exception {
        verifyPreseededReplica(parent, FileAuthorityTestFixture.authority());
    }

    @Test
    void preseededReplicaLocalReferenceUsesOriginalWorker(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path parent) throws Exception {
        verifyPreseededReplica(parent, referenceAuthority());
    }

    private static FileSpaceAuthority referenceAuthority() {
        // Explicit isolated authority fixture only, not a substitute for the unchanged PostgreSQL test.
        return new FileSpaceAuthority() {
            @Override public <T> T read(java.util.function.Supplier<T> operation) { return operation.get(); }
            @Override public UserIdentity resolve(UserIdentity authenticated, FileSpace space) {
                if (!CALLER.equals(authenticated)) throw new AccessDeniedException("Fixture principal denied");
                return CALLER;
            }
        };
    }

    private void verifyPreseededReplica(java.nio.file.Path parent, FileSpaceAuthority authority) throws Exception {
        // An operator-seeded local reference is not a qualified remote mount.
        var directory = java.nio.file.Files.createDirectory(parent.resolve("replica"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
        byte[] content = {1, 2, 3};
        var file = java.nio.file.Files.createFile(directory.resolve(Sha256Digests.sha256Hex(content) + ".bytes"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")));
        java.nio.file.Files.write(file, content);
        var backing = new ReadOnlyReplicaMediaRangeBackend(directory,
                ReadOnlyReplicaMediaRangeBackend.Profile.LOCAL_REFERENCE);
        verifyExactWindow(authority, new DatasetMediaRangeCache(System::nanoTime,
                DatasetMediaRangeCache.TOTAL_BYTES, DatasetMediaRangeCache.TENANT_BYTES, backing),
                null, null, null);
        assertThat(java.nio.file.Files.readAllBytes(file)).containsExactly(content);
    }

    @Test
    void configuredMemoryUsesTheOriginalWorkerAndCurrentAuthority(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path ordinaryRoot) throws Exception {
        verifyExactWindow(referenceAuthority(), null, ordinaryRoot, null, null);
    }

    private void verifyExactWindow(FileSpaceAuthority authority, DatasetMediaRangeCache rangeCache,
            java.nio.file.Path referenceDirectory, AtomicReference<Runnable> backingDelay,
            AtomicLong cacheTicks) throws Exception {
        var stage = new FileSpace(UUID.randomUUID(), FileSpaceType.STAGE, "media", "raw", "landing",
                true, "media", "s3://acme/stage/landing", "", false, "", "alice", Instant.EPOCH, Instant.EPOCH);
        var profile = new StorageProfile("media", StorageType.S3, "acme", "",
                "http://localhost:9000", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        var profiles = new InMemoryStorageProfileRegistry();
        profiles.register(profile);
        var revision = profiles.getCurrentRevision("media").orElseThrow();
        var object = new ObjectLocation(profile, "stage/landing").exactRevision("media.bin", "fixed-v1", 30);
        var declared = new DatasetExternalMediaManifest.DeclaredMember("frame", stage.id(), stage.updatedAt(),
                "media", UUID.fromString(revision.incarnationId()), revision.revision(), "media.bin", object,
                "e".repeat(64), 10, 20);
        var admitted = declared.prove(object, declared.objectSha256(), HORIZON);
        var window = new StageObjectRetention.Window(12, 3);
        var challenge = new StageObjectRetention.Challenge(object, declared.objectSha256(), HORIZON.toEpochMilli());
        var content = new byte[] {1, 2, 3};
        var observed = new AtomicInteger();
        var pause = new AtomicReference<Runnable>(() -> {});
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var windowBody = new java.util.concurrent.atomic.AtomicReference<>(JsonMapperFactory.create().writeValueAsBytes(
                new StageObjectRetention.JoinedWindow(challenge, window, content, Sha256Digests.sha256Hex(content))));
        server.createContext("/v1/file-space/retention-window", exchange -> {
            try (exchange) {
                if (!SECRET.equals(exchange.getRequestHeaders().getFirst("X-Internal-Auth"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                observed.incrementAndGet();
                pause.get().run();
                byte[] body = windowBody.get();
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        var observedProofs = new AtomicInteger();
        byte[] proofBody = JsonMapperFactory.create().writeValueAsBytes(
                new StageObjectRetention.Proof(challenge, HORIZON.toEpochMilli()));
        server.createContext("/v1/file-space/retention-proof", exchange -> {
            try (exchange) {
                if (!SECRET.equals(exchange.getRequestHeaders().getFirst("X-Internal-Auth"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                observedProofs.incrementAndGet();
                exchange.sendResponseHeaders(200, proofBody.length);
                exchange.getResponseBody().write(proofBody);
            }
        });
        server.start();
        try {
            var privileges = new MediaStagePrivileges();
            var grantClock = new java.util.concurrent.atomic.AtomicLong(1_000_000L);
            var issuer = new FileSpaceAccessService(new MediaStageLookup(stage), profiles,
                    privileges, new FileSpaceAccessService.FileSpaceAccessContext("media",
                            Duration.ofMinutes(5), grantClock::get,
                            () -> List.of("http://127.0.0.1:" + server.getAddress().getPort()),
                            new FileGrantAudit(event -> {}), SECRET, authority));
            var workerClient = new WorkerFileClient(HttpClient.newHttpClient(), SECRET, grantClock::get);
            if (rangeCache == null) {
                var privateDirectory = java.nio.file.Files.createDirectory(referenceDirectory.resolve("private"),
                        java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                                java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
                for (var mode : List.of(org.pangrova.config.enums.DatasetMediaCacheMode.JUICEFS,
                        org.pangrova.config.enums.DatasetMediaCacheMode.ALLUXIO)) {
                    var settings = new org.pangrova.config.DatasetMediaCacheSettings(mode,
                            java.util.Optional.of(privateDirectory));
                    assertThatThrownBy(() -> DatasetExternalMediaProofs.configured(issuer, workerClient, settings))
                            .isInstanceOf(java.io.IOException.class).hasMessageContaining("read-only filesystem type");
                }
            }
            var access = rangeCache == null ? DatasetExternalMediaProofs.configured(issuer, workerClient,
                    org.pangrova.config.DatasetMediaCacheSettings.defaults())
                    : new DatasetExternalMediaProofs(issuer, workerClient, rangeCache);
            assertThatThrownBy(() -> access.read(CALLER, TENANT, declared, admitted, HORIZON,
                    new StageObjectRetention.Window(9, 3), () -> {})).hasMessageContaining("admitted member interval");
            assertThat(observed.get()).isZero();
            assertThat(access.read(CALLER, TENANT, declared, admitted, HORIZON, window, () -> {}).bytes())
                    .containsExactly(content);
            var checks = new AtomicInteger();
            Runnable revokedAfterRead = () -> {
                if (checks.incrementAndGet() == 2) {
                    throw new AccessDeniedException("Current Dataset authorization revoked");
                }
            };
            assertThatThrownBy(() -> access.read(CALLER, TENANT, declared, admitted, HORIZON, window, revokedAfterRead))
                    .isInstanceOf(AccessDeniedException.class).hasMessageContaining("authorization revoked");
            assertThat(checks.get()).isEqualTo(2);
            assertThat(observed.get()).isEqualTo(2);

            var tail = new DatasetExternalMediaWindowBatch.Request("tail", new StageObjectRetention.Window(13, 2));
            var head = new DatasetExternalMediaWindowBatch.Request("head", new StageObjectRetention.Window(12, 1));
            var outside = new DatasetExternalMediaWindowBatch.Request(
                    "outside", new StageObjectRetention.Window(9, 1));
            var binaryRoot = new DatasetMediaRangeCache.Identity(
                    TENANT, CALLER.principal(), "a".repeat(64), "b".repeat(64));
            assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(head, outside), () -> {}, binaryRoot)).hasMessageContaining("admitted member interval");
            assertThat(observed.get()).isEqualTo(2);
            long coldStart = System.nanoTime();
            var batch = access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, binaryRoot);
            assertThat(batch).extracting(DatasetExternalMediaWindowBatch.Part::requestId)
                    .containsExactly("tail", "head");
            assertThat(batch.get(0).data()).containsExactly((byte) 2, (byte) 3);
            assertThat(batch.get(1).data()).containsExactly((byte) 1);
            assertThat(batch.get(0).windowSha256()).isEqualTo(Sha256Digests.sha256Hex(new byte[] {2, 3}));
            assertThat(observed.get()).isEqualTo(3);
            long coldNanos = System.nanoTime() - coldStart;
            long warmStart = System.nanoTime();
            int readChecksBeforeHit = privileges.readProfileChecks.get();
            var permittedReplay = access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, binaryRoot);
            assertThat(permittedReplay.get(0).data()).containsExactly((byte) 2, (byte) 3);
            assertThat(observed.get()).isEqualTo(3);
            assertThat(privileges.readProfileChecks.get()).isGreaterThan(readChecksBeforeHit);
            long warmNanos = System.nanoTime() - warmStart;
            org.slf4j.LoggerFactory.getLogger(DatasetExternalMediaProofsTest.class).info(
                    "Original media cache cold/warm Worker requests=1/0 bytes=3/0 nanos={}/{}", coldNanos, warmNanos);
            assertThatThrownBy(() -> access.readBatch(CALLER, "tenant-b", declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, binaryRoot)).isInstanceOf(AccessDeniedException.class);
            var forgedPrincipal = new DatasetMediaRangeCache.Identity(
                    TENANT, "unrelated-principal", "a".repeat(64), "b".repeat(64));
            assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, forgedPrincipal)).isInstanceOf(AccessDeniedException.class);
            assertThat(observed.get()).isEqualTo(3);
            privileges.rejectAt = privileges.readProfileChecks.get() + 1;
            assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, binaryRoot)).isInstanceOf(AccessDeniedException.class);
            assertThat(observed.get()).isEqualTo(3);
            privileges.rejectAt = Integer.MAX_VALUE;
            var independentRoot = new DatasetMediaRangeCache.Identity(
                    TENANT, CALLER.principal(), "a".repeat(64), "c".repeat(64));
            assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, independentRoot)).hasSize(2);
            assertThat(observed.get()).isEqualTo(4);
            disconnectStopsAfterTheOriginalPendingWindow(access, declared, admitted, window, observed, pause);

            // Late reply cannot enter the cache even when original Dataset and
            // Stage are still valid. A fresh signed grant must fetch again.
            var expiredRoot = new DatasetMediaRangeCache.Identity(
                    TENANT, CALLER.principal(), "a".repeat(64), "f".repeat(64));
            int priorReads = observed.get();
            pause.set(() -> grantClock.addAndGet(StageObjectRetention.IO_TIMEOUT.toMillis()));
            try {
                assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, expiredRoot)).isInstanceOf(PangrovaException.class);
                assertThat(observed.get()).isEqualTo(priorReads + 1);
            } finally {
                pause.set(() -> {});
            }
            assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                    List.of(tail, head), () -> {}, expiredRoot)).hasSize(2);
            assertThat(observed.get()).isEqualTo(priorReads + 2);

            var secondClip = new DatasetExternalMediaManifest.DeclaredMember("next", declared.stageId(),
                    declared.stageRevision(), declared.profileName(), declared.profileIncarnation(),
                    declared.profileRevision(), declared.path(), object, declared.objectSha256(), 9, 2);
            var both = new DatasetExternalMediaManifest.Declaration(List.of(secondClip, declared));
            int checksBeforeProof = privileges.readProfileChecks.get();
            var manifest = access.prove(CALLER, TENANT, both, "a".repeat(64), HORIZON, () -> {}, () -> {});
            assertThat(manifest.members()).extracting(member -> member.offset()).containsExactly(10L, 9L);
            assertThat(observedProofs.get()).isEqualTo(1);
            assertThat(privileges.readProfileChecks.get() - checksBeforeProof).isEqualTo(3);

            privileges.rejectAt = privileges.readProfileChecks.get() + 3;
            assertThatThrownBy(() -> access.prove(CALLER, TENANT, both, "a".repeat(64), HORIZON, () -> {}, () -> {}))
                    .isInstanceOf(AccessDeniedException.class).hasMessageContaining("capability revoked");
            assertThat(observedProofs.get()).isEqualTo(2);
            privileges.rejectAt = Integer.MAX_VALUE;
            var large = new ObjectLocation(profile, "stage/landing")
                    .exactRevision("media.bin", "fixed-large-v1", 207_393_866);
            var largeMember = new DatasetExternalMediaManifest.DeclaredMember("large", declared.stageId(),
                    declared.stageRevision(), declared.profileName(), declared.profileIncarnation(),
                    declared.profileRevision(), declared.path(), large, declared.objectSha256(), 123, 4);
            var managed = new DatasetExternalMediaManifest.Declaration(
                    List.of(largeMember), Map.of("large", UUID.randomUUID()));
            var boundedProbe = new StageObjectRetention.Window(0, 1);
            var largeChallenge = new StageObjectRetention.Challenge(large, declared.objectSha256(),
                    HORIZON.toEpochMilli());
            byte[] probeBytes = {3};
            windowBody.set(JsonMapperFactory.create().writeValueAsBytes(new StageObjectRetention.JoinedWindow(
                    largeChallenge, boundedProbe, probeBytes, Sha256Digests.sha256Hex(probeBytes))));
            int readsBefore = observed.get();
            assertThatThrownBy(() -> access.prove(CALLER, TENANT, managed, "a".repeat(64), HORIZON, () -> {}, () -> {
                throw new IllegalStateException("original copy is not retained");
            })).hasMessageContaining("original copy is not retained");
            assertThat(observed.get()).isEqualTo(readsBefore);
            var custodyChecks = new AtomicInteger();
            var largeProof = access.prove(CALLER, TENANT, managed, "a".repeat(64), HORIZON,
                    () -> {}, custodyChecks::incrementAndGet);
            assertThat(custodyChecks.get()).isOne();
            assertThat(observed.get()).isEqualTo(readsBefore + 1);
            assertThat(observedProofs.get()).isEqualTo(2);
            assertThat(largeProof.members()).containsExactly(
                    largeMember.prove(large, largeMember.objectSha256(), HORIZON));
            var expectedLargeSlice = new StageObjectRetention.Window(123, 4);
            byte[] largeSlice = {7, 6, 5, 4};
            windowBody.set(JsonMapperFactory.create().writeValueAsBytes(new StageObjectRetention.JoinedWindow(
                    largeChallenge, expectedLargeSlice, largeSlice, Sha256Digests.sha256Hex(largeSlice))));
            int sliceReadsBefore = observed.get();
            var qualified = access.verifyQualitySliceDigests(CALLER, TENANT, managed, largeProof, () -> {});
            qualified.requireDistinct(largeProof);
            assertThat(qualified.sha256(largeProof)).hasSize(64);
            assertThat(observed.get()).isEqualTo(sliceReadsBefore + 1);
            privileges.rejectAt = privileges.readProfileChecks.get() + 1;
            assertThatThrownBy(() -> access.verifyQualitySliceDigests(CALLER, TENANT, managed, largeProof, () -> {}))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(observed.get()).isEqualTo(sliceReadsBefore + 1);
            privileges.rejectAt = Integer.MAX_VALUE;
            windowBody.set(JsonMapperFactory.create().writeValueAsBytes(new StageObjectRetention.JoinedWindow(
                    largeChallenge, boundedProbe, probeBytes, Sha256Digests.sha256Hex(probeBytes))));
            assertThatThrownBy(() -> access.verifyQualitySliceDigests(CALLER, TENANT, managed, largeProof, () -> {}))
                    .hasMessageContaining("Worker could not prove immutable Stage object retention");
            assertThat(observed.get()).isEqualTo(sliceReadsBefore + 2);

            if (referenceDirectory != null && backingDelay != null) {
                // Actual same original signed Worker path: corrupted local backing is only a miss,
                // and a denied subject cannot make it a new read or a detached local delivery.
                windowBody.set(JsonMapperFactory.create().writeValueAsBytes(
                        new StageObjectRetention.JoinedWindow(challenge, window, content,
                                Sha256Digests.sha256Hex(content))));
                var faultRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "1".repeat(64));
                int before = observed.get();
                var original = access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, faultRoot);
                assertThat(observed.get()).isEqualTo(before + 1);
                try (var files = java.nio.file.Files.walk(referenceDirectory)) {
                    for (var cached : files.filter(path -> path.getFileName().toString().endsWith(".bytes")).toList()) {
                        java.nio.file.Files.write(cached, new byte[] {6, 6, 6});
                    }
                }
                privileges.rejectAt = privileges.readProfileChecks.get() + 1;
                assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, faultRoot)).isInstanceOf(AccessDeniedException.class);
                assertThat(observed.get()).isEqualTo(before + 1);
                privileges.rejectAt = Integer.MAX_VALUE;
                var recovered = access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, faultRoot);
                assertThat(recovered).extracting(DatasetExternalMediaWindowBatch.Part::windowSha256)
                        .isEqualTo(original.stream().map(DatasetExternalMediaWindowBatch.Part::windowSha256).toList());
                assertThat(observed.get()).isEqualTo(before + 2);

                var stageRevokedRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "3".repeat(64));
                int stageBefore = observed.get();
                backingDelay.set(() -> privileges.rejectAt = privileges.readProfileChecks.get() + 1);
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, stageRevokedRoot))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(observed.get()).isEqualTo(stageBefore + 1);
                } finally {
                    backingDelay.set(() -> {});
                    privileges.rejectAt = Integer.MAX_VALUE;
                }
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, stageRevokedRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(stageBefore + 2);

                var datasetRevokedRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "4".repeat(64));
                var revoked = new AtomicBoolean();
                Runnable currentDataset = () -> {
                    if (revoked.get()) throw new AccessDeniedException("Dataset revoked during backing store");
                };
                int datasetBefore = observed.get();
                backingDelay.set(() -> revoked.set(true));
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), currentDataset, datasetRevokedRoot))
                            .hasMessageContaining("Dataset revoked during backing store");
                    assertThat(observed.get()).isEqualTo(datasetBefore + 1);
                } finally {
                    backingDelay.set(() -> {});
                    revoked.set(false);
                }
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), currentDataset, datasetRevokedRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(datasetBefore + 2);

                // A warm backing read can take time. Original Stage/Dataset authority must
                // still be current before returning the exact bytes to the caller.
                int warmBefore = observed.get();
                backingDelay.set(() -> privileges.rejectAt = privileges.readProfileChecks.get() + 1);
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, stageRevokedRoot))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(observed.get()).isEqualTo(warmBefore);
                } finally {
                    backingDelay.set(() -> {});
                    privileges.rejectAt = Integer.MAX_VALUE;
                }
                backingDelay.set(() -> revoked.set(true));
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), currentDataset, datasetRevokedRoot))
                            .hasMessageContaining("Dataset revoked during backing store");
                    assertThat(observed.get()).isEqualTo(warmBefore);
                } finally {
                    backingDelay.set(() -> {});
                    revoked.set(false);
                }

                // TTL expires during the read, not before it. Reuse is rejected; the only fallback
                // is the original authorized exact Worker transport, not the late cached bytes.
                int expiredBefore = observed.get();
                backingDelay.set(() -> {
                    cacheTicks.addAndGet(java.time.Duration.ofSeconds(30).toNanos());
                    backingDelay.set(() -> {});
                });
                var refreshed = access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, faultRoot);
                assertThat(refreshed).extracting(DatasetExternalMediaWindowBatch.Part::windowSha256)
                        .isEqualTo(original.stream().map(DatasetExternalMediaWindowBatch.Part::windowSha256).toList());
                assertThat(observed.get()).isEqualTo(expiredBefore + 1);

                // A backing miss that outlives the already-issued grant's authority must
                // not start a new internal Worker request before checking the original owner.
                var stageMissRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "6".repeat(64));
                var datasetMissRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "7".repeat(64));
                var deadlineMissRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "8".repeat(64));
                int missBefore = observed.get();
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, stageMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);
                backingDelay.set(() -> {
                    cacheTicks.addAndGet(java.time.Duration.ofSeconds(30).toNanos());
                    privileges.rejectAt = privileges.readProfileChecks.get() + 1;
                    backingDelay.set(() -> {});
                });
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, stageMissRoot)).isInstanceOf(AccessDeniedException.class);
                    assertThat(observed.get()).isEqualTo(missBefore);
                } finally {
                    backingDelay.set(() -> {});
                    privileges.rejectAt = Integer.MAX_VALUE;
                }
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, stageMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);

                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), currentDataset, datasetMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);
                backingDelay.set(() -> {
                    cacheTicks.addAndGet(java.time.Duration.ofSeconds(30).toNanos());
                    revoked.set(true);
                    backingDelay.set(() -> {});
                });
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), currentDataset, datasetMissRoot))
                            .isInstanceOf(AccessDeniedException.class);
                    assertThat(observed.get()).isEqualTo(missBefore);
                } finally {
                    backingDelay.set(() -> {});
                    revoked.set(false);
                }
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), currentDataset, datasetMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);

                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, deadlineMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);
                backingDelay.set(() -> {
                    cacheTicks.addAndGet(java.time.Duration.ofSeconds(30).toNanos());
                    grantClock.addAndGet(StageObjectRetention.IO_TIMEOUT.toMillis());
                    backingDelay.set(() -> {});
                });
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, deadlineMissRoot)).isInstanceOf(PangrovaException.class);
                    assertThat(observed.get()).isEqualTo(missBefore);
                } finally {
                    backingDelay.set(() -> {});
                }
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, deadlineMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(++missBefore);
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, deadlineMissRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(missBefore);

                // The exact Worker response remains valid, but a backing store crossing its
                // cache TTL cannot be indexed. A fresh authorized read goes to the Worker again.
                var storeExpiredRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "5".repeat(64));
                int expiredStoreBefore = observed.get();
                backingDelay.set(() -> {
                    cacheTicks.addAndGet(java.time.Duration.ofSeconds(30).toNanos());
                    backingDelay.set(() -> {});
                });
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, storeExpiredRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(expiredStoreBefore + 1);
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, storeExpiredRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(expiredStoreBefore + 2);
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, storeExpiredRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(expiredStoreBefore + 2);

                var deadlineRoot = new DatasetMediaRangeCache.Identity(
                        TENANT, CALLER.principal(), "a".repeat(64), "2".repeat(64));
                int deadlineBefore = observed.get();
                // Only the backing clock moves; no new issuance or provider retry may hide a late result.
                backingDelay.set(() -> grantClock.addAndGet(StageObjectRetention.IO_TIMEOUT.toMillis()));
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, deadlineRoot)).isInstanceOf(PangrovaException.class);
                    assertThat(observed.get()).isEqualTo(deadlineBefore + 1);
                } finally {
                    backingDelay.set(() -> {});
                }
                // A deadline-expired store was never indexed, so fresh authorized retry reads the Worker.
                assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                        List.of(tail, head), () -> {}, deadlineRoot)).hasSize(2);
                assertThat(observed.get()).isEqualTo(deadlineBefore + 2);
                backingDelay.set(() -> grantClock.addAndGet(StageObjectRetention.IO_TIMEOUT.toMillis()));
                try {
                    assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                            List.of(tail, head), () -> {}, deadlineRoot)).isInstanceOf(PangrovaException.class);
                    assertThat(observed.get()).isEqualTo(deadlineBefore + 2);
                } finally {
                    backingDelay.set(() -> {});
                }
            }

        } finally {
            server.stop(0);
        }
    }

    private record MediaStageLookup(FileSpace source) implements FileSpaceLookup {
        @Override
        public Optional<FileSpace> find(UUID id) {
            return Optional.of(source).filter(space -> space.id().equals(id));
        }

        @Override
        public Optional<FileSpace> find(FileSpaceType type, String catalog, String schema, String name) {
            return Optional.empty();
        }
    }

    private static void disconnectStopsAfterTheOriginalPendingWindow(DatasetExternalMediaProofs access,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member admitted,
            StageObjectRetention.Window window, AtomicInteger observed, AtomicReference<Runnable> pause)
            throws Exception {
        var first = new DatasetExternalMediaWindowBatch.Request("first", window);
        var later = new DatasetExternalMediaWindowBatch.Request("later", new StageObjectRetention.Window(20, 1));
        var identity = new DatasetMediaRangeCache.Identity(TENANT, CALLER.principal(), "a".repeat(64), "d".repeat(64));
        var stopped = new AtomicBoolean(true);
        Runnable checkpoint = () -> TrainingDatasetReadService.requireMediaTransport(stopped::get);
        int before = observed.get();
        assertThatThrownBy(() -> access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                List.of(first, later), checkpoint, identity)).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(observed.get()).isEqualTo(before);
        var opened = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        pause.set(() -> {
            opened.countDown();
            try {
                if (!finish.await(5, TimeUnit.SECONDS)) throw new AssertionError("Worker window did not drain");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        });
        stopped.set(false);
        var batch = CompletableFuture.supplyAsync(() -> access.readBatch(CALLER, TENANT, declared, admitted,
                HORIZON, HORIZON, List.of(first, later), checkpoint, identity));
        try {
            assertThat(opened.await(5, TimeUnit.SECONDS)).isTrue();
            stopped.set(true);
            assertThat(batch).isNotDone();
        } finally {
            finish.countDown();
            pause.set(() -> {});
        }
        assertThatThrownBy(() -> batch.orTimeout(5, TimeUnit.SECONDS).join()).isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(observed.get()).isEqualTo(before + 1);
        stopped.set(false);
        assertThat(access.readBatch(CALLER, TENANT, declared, admitted, HORIZON, HORIZON,
                List.of(first), checkpoint, identity)).hasSize(1);
        assertThat(observed.get()).isEqualTo(before + 2);
    }

    private static final class MediaStagePrivileges implements FileSpaceAccessControl, StorageProfileAccessControl {
        final AtomicInteger readProfileChecks = new AtomicInteger();
        int rejectAt = Integer.MAX_VALUE;

        @Override public void checkCanReadStorageProfile(UserIdentity user, String profileName) {
            if (readProfileChecks.incrementAndGet() >= rejectAt) {
                throw new AccessDeniedException("Original storage capability revoked");
            }
        }
        @Override public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {}
        @Override public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {}
    }
}
