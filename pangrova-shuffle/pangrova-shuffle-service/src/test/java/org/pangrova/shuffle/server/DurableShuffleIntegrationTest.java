package org.pangrova.shuffle.server;

import org.pangrova.shuffle.server.exception.RejectedPutException;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;

import org.pangrova.shuffle.checksum.ShuffleChecksums;

import java.net.URI;
import java.nio.ByteBuffer;

import java.nio.file.Path;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;

import java.util.List;

import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.protocol.v2.BatchChunk;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.shuffle.CleanupRequest;
import org.pangrova.protocol.v2.shuffle.CleanupResponse;
import org.pangrova.protocol.v2.shuffle.RenewAccessRequest;
import org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation;
import org.pangrova.protocol.v2.shuffle.CommitProducerAttemptRequest;
import org.pangrova.protocol.v2.shuffle.CompressionCodec;
import org.pangrova.protocol.v2.shuffle.FinalizeShuffleRequest;
import org.pangrova.protocol.v2.shuffle.PartitionCommitSummary;
import org.pangrova.protocol.v2.shuffle.ReadPartitionRequest;
import org.pangrova.protocol.v2.shuffle.RegisterShuffleRequest;
import org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc;
import org.pangrova.protocol.v2.shuffle.WriteBatchRequest;
import org.pangrova.protocol.v2.shuffle.WriteBatchResponse;
import org.pangrova.protocol.shuffle.codec.ShufflePartitionManifestChecksum;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.security.ShuffleCapabilityAuthority;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;
import org.pangrova.shuffle.transport.CompleteWriteBatch;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.testcontainers.containers.GenericContainer;
import org.pangrova.testing.testkit.MetaShuffleAuthority;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.interceptor.Context.BeforeExecution;
import software.amazon.awssdk.core.interceptor.Context.BeforeTransmission;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import static org.pangrova.shuffle.server.ShuffleServiceModel.BatchIdentity;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupLease;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupPlan;
import static org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.StoredBatch;

@Execution(ExecutionMode.SAME_THREAD)
class DurableShuffleIntegrationTest extends ContainerTestBase {

    private static final String ACCESS_KEY = "pangrova-test";
    private static final String SECRET_KEY = "pangrova-test-secret";
    private static final String BUCKET = "shuffle-test";
    private static final byte[] SECRET = new byte[32];

    private static final GenericContainer<?> MINIO = org.pangrova.testing.testkit.MinioContainer.create()
            .withEnv("MINIO_ROOT_USER", ACCESS_KEY)
            .withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .withCommand("server", "/data")
            .withExposedPorts(9000);
    @TempDir
    static Path workspace;

    private static TestTlsAuthority tls;
    private static TestTlsAuthority.Identity leaf;
    private static MetaShuffleAuthority authority;
    private static ExecutionOwnerIdentity original;

    @BeforeAll
    static void startBackends() throws Exception {
        tls = new TestTlsAuthority(workspace);
        leaf = tls.issue("service", "localhost", false);
        MINIO.start();
        try (S3Client client = s3Client()) {
            client.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        }
    }

    @BeforeEach
    void startAuthority(@TempDir Path scenario) throws Exception {
        // A signed Root without archive release has a finite log. Share it across restarts
        // of the same scenario, never across unrelated cleanup inventories and lease histories.
        authority = MetaShuffleAuthority.start(scenario, leaf.certificateChain(), tls.root());
        try (var store = MetaShuffleStore.create(config())) {
            store.requireObjectNamespace(config().objectStorage());
        }
    }

    @AfterEach
    void closeAuthority() throws Exception {
        try {
            // Each scenario owns its signed Root. Shutdown must not manufacture
            // retirement for scopes intentionally left active, pinned or unresolved.
            if (authority != null) authority.close();
        } finally {
            original = null;
            authority = null;
        }
    }

    @AfterAll
    static void stopBackends() throws Exception {
        try {
            MINIO.stop();
        } finally {
            if (tls != null) tls.close();
        }
    }

    @Test
    void survivesRestartFencesRetriesDetectsCorruptionAndCleansOrphans() throws Exception {
        seedAnchor("query-1");
        Harness first = openHarness();
        var request = registration();
        byte[] staleDigest = request.getProtocol().getDescriptorSetSha256().toByteArray();
        staleDigest[0] ^= 1;
        var stale = request.toBuilder().setProtocol(request.getProtocol().toBuilder()
                .setDescriptorSetSha256(ByteString.copyFrom(staleDigest))).build();
        assertThatThrownBy(() -> first.engine.register(stale))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Shuffle registration protocol differs from the service deployment");
        var registration = first.engine.register(request);
        String shuffleId = registration.getShuffleId();
        var emptyCommit = first.engine.commit(CommitProducerAttemptRequest.newBuilder()
                .setShuffleId(shuffleId).setProducerAttempt(attempt(0, 5))
                .setAccessCapability(taskGrant(first, registration,
                        attempt(0, 5), org.pangrova.protocol.v2.shuffle
                                .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE))
                .build());
        assertThat(emptyCommit.getAcceptedPartitions()).isZero();
        assertThat(emptyCommit.getTotalBytes()).isZero();
        byte[] firstPayload = "attempt-zero".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        accept(first, registration, attempt(1, 10), firstPayload);
        assertThatThrownBy(() -> first.engine.commit(CommitProducerAttemptRequest.newBuilder()
                .setShuffleId(shuffleId).setProducerAttempt(attempt(1, 10))
                .setAccessCapability(taskGrant(first, registration,
                        attempt(1, 10), org.pangrova.protocol.v2.shuffle
                                .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE))
                .build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing shuffle partition coverage");
        first.engine.commit(commitRequest(first, registration,
                attempt(1, 10), firstPayload, 7));
        assertThatThrownBy(() -> first.engine.commit(commitRequest(
                first, registration, attempt(1, 10), firstPayload, 8)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("manifest checksum");

        byte[] winnerPayload = "attempt-one-wins".getBytes(
                java.nio.charset.StandardCharsets.UTF_8);
        acceptAndCommit(first, registration, attempt(2, 20), winnerPayload);
        var finalized = first.engine.finalizeShuffle(FinalizeShuffleRequest.newBuilder()
                .setShuffleId(shuffleId).setPlanEpoch(2).setExecutionOwner(owner())
                .setExpectedProducerPartitions(1).setExpectedProducerSetChecksum(
                        ShuffleChecksums.protocol(producerChecksum()))
                .setAccessCapability(registration.getFinalizeCapability()).build());
        assertThat(finalized.getTotalRows()).isEqualTo(7);
        assertThat(finalized.getPartitions(0).getOutputChecksum().getDigest().toByteArray())
                .isEqualTo(manifest(winnerPayload, 7));
        first.engine.close();

        Harness restarted = openHarness();
        var readRequest = ReadPartitionRequest.newBuilder()
                .setShuffleId(shuffleId).setPartitionId(0).setStartSequence(0)
                .setConsumerAttempt(consumerAttempt()).setDeadlineEpochMs(
                        System.currentTimeMillis() + 60_000)
                .setAccessCapability(taskGrant(restarted, registration,
                        consumerAttempt(), org.pangrova.protocol.v2.shuffle
                                .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ))
                .build();
        try (var transport = new CanonicalShuffleGrpcServer(restarted.engine, config().limits())) {
            var server = io.grpc.ServerBuilder.forPort(0).addService(transport).build().start();
            var channel = io.grpc.ManagedChannelBuilder.forAddress("localhost", server.getPort())
                    .usePlaintext().build();
            try {
                var stub = org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(10, java.util.concurrent.TimeUnit.SECONDS);
                var frames = stub.readPartition(readRequest);
                assertThat(frames.next().getChunk().getData().toByteArray()).isEqualTo(winnerPayload);
                assertThat(frames.next().getTerminal().getCommittedLastSequence()).isZero();
                assertThat(frames.hasNext()).isFalse();
                // Starting immediately after the final batch yields only the committed terminal.
                var tail = stub.readPartition(readRequest.toBuilder().setStartSequence(1).build());
                assertThat(tail.next().hasTerminal()).isTrue();
                assertThat(tail.hasNext()).isFalse();
            } finally {
                channel.shutdownNow().awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
            }
        }
        long beforeRead = revision("query-1");
        var read = restarted.engine.read(readRequest);
        assertThat(revision("query-1")).isEqualTo(beforeRead + 2);
        assertThat(read.committedProducerCount()).isEqualTo(1);
        assertThat(read.planEpoch()).isEqualTo(2);
        assertThat(read.producerSetChecksum()).isEqualTo(producerChecksum());
        long beforeFrames = revision("query-1");
        for (int frame = 0; frame < 128; frame++) restarted.engine.requireReadAuthority(read);
        var page = restarted.engine.readPage(read, 0);
        assertThat(page).hasSize(1);
        assertThat(restarted.engine.readPayload(read, page.get(0))).isEqualTo(winnerPayload);
        assertThat(revision("query-1")).isEqualTo(beforeFrames);
        assertThat(protectedReaders("query-1")).isEqualTo(1);

        try (S3Client client = s3Client()) {
            String key = "integration/" + shuffleId
                    + "/producer-0/attempt-2/output-0/batch-0.bin";
            byte[] changed = winnerPayload.clone();
            changed[0] ^= 1;
            client.putObject(PutObjectRequest.builder().bucket(BUCKET).key(key).build(),
                    RequestBody.fromBytes(changed));
        }
        assertThatThrownBy(() -> restarted.engine.readPayload(read, page.get(0)))
                .isInstanceOf(org.pangrova.shuffle.server.exception.ShuffleServiceException.class)
                .hasMessageContaining("checksum");
        try (S3Client client = s3Client()) {
            client.putObject(PutObjectRequest.builder().bucket(BUCKET)
                            .key("integration/" + page.get(0).objectKey()).build(),
                    RequestBody.fromBytes(new byte[winnerPayload.length + 1]));
        }
        assertThatThrownBy(() -> restarted.engine.readPayload(read, page.get(0)))
                .isInstanceOf(org.pangrova.shuffle.server.exception.ShuffleServiceException.class)
                .hasMessageContaining("unexpected length");

        Harness concurrent = openHarness();
        try {
            assertThatThrownBy(() -> concurrent.engine.cleanup(CleanupRequest.newBuilder()
                    .setQueryId("query-1").setExecutionOwner(owner())
                    .setAccessCapability(registration.getCleanupCapability()).build()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("still protected");
        } finally {
            concurrent.engine.close();
        }
        read.close();
        assertThat(protectedReaders("query-1")).isZero();
        assertThatThrownBy(() -> restarted.engine.readPayload(read, page.get(0)))
                .isInstanceOf(SecurityException.class).hasMessageContaining("closed or expired");
        authority.yieldOwner("query-1");
        assertThatThrownBy(() -> restarted.engine.renewAccess(org.pangrova.protocol.v2.shuffle
                .RenewAccessRequest.newBuilder().setOperation(org.pangrova.protocol.v2.shuffle
                        .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                .setQueryId("query-1").setExecutionOwner(owner()).build(), true))
                .isInstanceOf(SecurityException.class);
        var successor = takeOver("query-1");
        var renew = org.pangrova.protocol.v2.shuffle.RenewAccessRequest.newBuilder()
                .setOperation(org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                .setQueryId("query-1").setExecutionOwner(successor).build();

        var permit = restarted.engine.renewAccess(renew, true).getAccessCapability();
        var cleanupRequest = CleanupRequest.newBuilder().setQueryId("query-1").setExecutionOwner(successor)
                .setAccessCapability(permit).build();
        var receipt = restarted.engine.cleanup(cleanupRequest);
        assertThat(receipt.getQueryId()).isEqualTo("query-1");
        assertThat(receipt.getExecutionOwner()).isEqualTo(successor);
        assertThat(receipt.getRevocationGeneration()).isEqualTo(scope("query-1").generation)
                .isEqualTo(owner().getFencingToken());
        assertThat(receipt.getScopeConvergedAtEpochMillis()).isPositive();
        assertThat(receipt.getUncertainWriteHandoff()).isFalse();
        assertThat(restarted.engine.cleanup(cleanupRequest)).isEqualTo(receipt);
        restarted.engine.close();
    }

    @Test
    void completedCleanupCanOnlyBeRecoveredByTheLiveExecutionOwner() throws Exception {
        String query = "completed-cleanup-handoff";
        seedAnchor(query);
        var renewal = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                .setQueryId(query).setExecutionOwner(owner()).build();
        CleanupRequest first;
        CleanupResponse receipt;
        try (var engine = openHarness().engine) {
            // The no-scope decision belongs to the terminal seal, never to a missing service row.
            assertThatThrownBy(() -> engine.renewAccess(renewal, true)).isInstanceOf(SecurityException.class);
            var registration = engine.register(registrationFor(query));
            first = CleanupRequest.newBuilder().setQueryId(query).setExecutionOwner(owner())
                    .setAccessCapability(registration.getCleanupCapability()).build();
            receipt = engine.cleanup(first);
            assertThat(receipt.getRevocationGeneration()).isEqualTo(owner().getFencingToken());
            assertThatThrownBy(() -> engine.renewAccess(renewal.toBuilder().setExecutionOwner(owner()
                    .toBuilder().setOwnerIncarnation("other-process")).build(), true))
                    .isInstanceOf(SecurityException.class);
        }
        long originalRevision = revision(query);
        var successor = takeOver(query);
        try (var engine = openHarness().engine) {
            assertThatThrownBy(() -> engine.cleanup(first)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> engine.renewAccess(renewal, true)).isInstanceOf(SecurityException.class);
            var renew = renewal.toBuilder().setExecutionOwner(successor).build();
            var access = engine.renewAccess(renew, true).getAccessCapability();
            var recover = first.toBuilder().setExecutionOwner(successor).setAccessCapability(access).build();
            var expected = receipt.toBuilder().setExecutionOwner(successor).build();
            assertThat(engine.cleanup(recover)).isEqualTo(expected);
            assertThat(engine.cleanup(recover)).isEqualTo(expected);
            assertThat(revision(query)).isEqualTo(originalRevision);
        }
    }

    @Test
    void publishedManifestResumesAfterRestartWithoutBatchMetadataQueries() throws Exception {
        String query = "remote-manifest-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var first = openHarness();
        int pageSize = ShufflePartitionManifest.INLINE_BATCHES;
        int count = pageSize + 5;
        int lastPartition = 16;
        ReadPartitionRequest readRequest;
        byte[] publishedDigest;
        try (var engine = first.engine) {
            var registrationRequest = registration().toBuilder()
                    .setQueryId(query).setShuffleId(shuffle).setNumPartitions(lastPartition + 1)
                    .setExpectedProducerSetChecksum(
                            ShuffleChecksums.protocol(ShuffleProducerSetChecksum.forContiguousPartitions(
                                    query, 1, 2, 1))).build();
            var registration = engine.register(registrationRequest);
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(first, registration, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            var checksum = ShufflePartitionManifestChecksum.accumulator();
            byte[] lastPayload = sequencePayload(lastPartition);
            byte[] lastDigest = ShuffleChecksums.sha256(lastPayload);
            try (var writer = engine.writeSession(() -> false)) {
                for (int sequence = 0; sequence < count; sequence++) {
                    byte[] payload = sequencePayload(sequence);
                    byte[] digest = ShuffleChecksums.sha256(payload);
                    writer.accept(new CompleteWriteBatch(shuffle, 0, sequence, 1, producer, grant,
                            ByteString.copyFrom(payload), digest));
                    checksum.add(sequence, Long.BYTES, 1, digest);
                }
                writer.accept(new CompleteWriteBatch(shuffle, lastPartition, 0, 1, producer, grant,
                        ByteString.copyFrom(lastPayload), lastDigest));
                writer.finish();
            }
            engine.commit(CommitProducerAttemptRequest.newBuilder().setShuffleId(shuffle)
                    .setProducerAttempt(producer).setAccessCapability(grant)
                    .addPartitions(PartitionCommitSummary.newBuilder().setPartitionId(0)
                            .setExpectedLastSequence(count - 1L).setTotalRows(count)
                            .setTotalBytes((long) count * Long.BYTES).setTotalBatches(count)
                            .setOutputChecksum(ShuffleChecksums.protocol(checksum.finishNonEmpty())))
                    .addPartitions(PartitionCommitSummary.newBuilder().setPartitionId(lastPartition)
                            .setExpectedLastSequence(0).setTotalRows(1)
                            .setTotalBytes(Long.BYTES).setTotalBatches(1)
                            .setOutputChecksum(ShuffleChecksums.protocol(
                                    ShufflePartitionManifestChecksum.accumulator()
                                            .add(0, Long.BYTES, 1, lastDigest).finishNonEmpty()))).build());
            var finalize = FinalizeShuffleRequest.newBuilder().setShuffleId(shuffle).setPlanEpoch(2)
                    .setExecutionOwner(owner()).setExpectedProducerPartitions(1)
                    .setExpectedProducerSetChecksum(registrationRequest.getExpectedProducerSetChecksum())
                    .setAccessCapability(registration.getFinalizeCapability()).build();
            long beforePublish = revision(query);
            var finalized = engine.finalizeShuffle(finalize);
            assertThat(finalized.getPartitions(0).getCommittedLastSequence()).isEqualTo(count - 1L);
            assertThat(finalized.getPartitions(1).getCommittedLastSequence()).isEqualTo(-1);
            assertThat(finalized.getPartitions(lastPartition).getCommittedLastSequence()).isZero();
            publishedDigest = finalized.getPartitions(0).getOutputChecksum().getDigest().toByteArray();
            long published = revision(query);
            assertThat(published).isGreaterThan(beforePublish);
            assertThat(engine.finalizeShuffle(finalize)).isEqualTo(finalized);
            assertThat(revision(query)).isEqualTo(published);
            var consumer = consumerAttempt().toBuilder().setQueryOrJobId(query).build();
            readRequest = ReadPartitionRequest.newBuilder().setShuffleId(shuffle).setPartitionId(0)
                    .setStartSequence(1).setConsumerAttempt(consumer)
                    .setDeadlineEpochMs(System.currentTimeMillis() + 60_000)
                    .setAccessCapability(taskGrant(first, registration, consumer, org.pangrova.protocol.v2.shuffle
                            .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ)).build();
        }

        try (S3Client client = s3Client(); var engine = openHarness().engine) {
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + shuffle + "/manifest/").build()).contents()).hasSize(1);
            try (var read = engine.read(readRequest)) {
                long before = revision(query);
                var firstPage = engine.readPage(read, read.startSequence());
                assertThat(firstPage).hasSize(pageSize);
                assertThat(engine.readPayload(read, firstPage.get(pageSize - 1))).isEqualTo(sequencePayload(pageSize));
                var page = engine.readPage(read, read.startSequence() + firstPage.size());
                assertThat(page).hasSize(4);
                assertThat(engine.readPayload(read, page.get(page.size() - 1))).isEqualTo(sequencePayload(count - 1L));
                assertThat(revision(query)).isEqualTo(before);
            }
            assertResumedFrames(engine, readRequest, count, publishedDigest);
            assertIndexAdmissionReleasesPin(engine, readRequest, query);
            var cleanup = engine.renewAccess(org.pangrova.protocol.v2.shuffle.RenewAccessRequest.newBuilder()
                    .setOperation(org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                    .setQueryId(query).setExecutionOwner(owner()).build(), true);
            long beforeCleanup = revision(query);
            engine.cleanup(CleanupRequest.newBuilder().setQueryId(query).setExecutionOwner(owner())
                    .setAccessCapability(cleanup.getAccessCapability()).build());
            assertThat(revision(query)).isGreaterThan(beforeCleanup);
            assertThat(scope(query).retiredAt).isPositive();
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + shuffle + "/").build()).contents()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cleanupRemovesHiddenVersionsAndMarkersInsideOnlyTheSealedPrefix(boolean suspend) throws Exception {
        String bucket = "versions-" + UUID.randomUUID();
        String query = "versions-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        String key = "integration/" + shuffle + "/batch";
        String neighbor = "integration/" + shuffle + "-other/batch";
        seedAnchor(query);
        try (var client = s3Client(); var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 300_000));
            client.createBucket(request -> request.bucket(bucket));
            client.putBucketVersioning(request -> request.bucket(bucket)
                    .versioningConfiguration(config -> config.status(BucketVersioningStatus.ENABLED)));
            for (String value : List.of("first", "second")) {
                client.putObject(request -> request.bucket(bucket).key(key), RequestBody.fromString(value));
            }
            client.deleteObject(request -> request.bucket(bucket).key(key));
            var hidden = client.listObjectVersions(request -> request.bucket(bucket).prefix(key));
            assertThat(hidden.versions()).hasSize(2);
            assertThat(hidden.deleteMarkers()).hasSize(1);
            assertThat(client.listObjectsV2(request -> request.bucket(bucket).prefix(key)).contents()).isEmpty();
            if (suspend) {
                client.putBucketVersioning(request -> request.bucket(bucket)
                        .versioningConfiguration(config -> config.status(BucketVersioningStatus.SUSPENDED)));
                client.putObject(request -> request.bucket(bucket).key(key + "-null"), RequestBody.fromString("null"));
            }
            client.putObject(request -> request.bucket(bucket).key(neighbor), RequestBody.fromString("neighbor"));

            var storage = ShuffleStorageFixture.open(client, bucket, "integration");
            var cleanup = new ShuffleCleanupCoordinator(store, storage, Clock.systemUTC());
            assertThat(cleanup.cleanup(new CleanupCommand(query, owner())).uncertainWriteHandoff()).isFalse();

            var remaining = client.listObjectVersions(request -> request.bucket(bucket)
                    .prefix("integration/" + shuffle + "/"));
            assertThat(remaining.versions()).isEmpty();
            assertThat(remaining.deleteMarkers()).isEmpty();
            assertThat(client.getObjectAsBytes(request -> request.bucket(bucket).key(neighbor)).asUtf8String())
                    .isEqualTo("neighbor");
        }
    }

    @Test
    void deletesBoundedPagesOfVersionsOfTheSameKey() {
        String bucket = "paged-" + UUID.randomUUID();
        String key = "integration/one/key";
        try (var client = s3Client()) {
            client.createBucket(request -> request.bucket(bucket));
            client.putBucketVersioning(request -> request.bucket(bucket)
                    .versioningConfiguration(config -> config.status(BucketVersioningStatus.ENABLED)));
            for (int index = 0; index < 5; index++) {
                client.putObject(request -> request.bucket(bucket).key(key), RequestBody.fromString("version-" + index));
            }
            client.deleteObject(request -> request.bucket(bucket).key(key));
            var storage = ShuffleStorageFixture.open(client, bucket, "integration");
            for (int index = 0; index < 3; index++) {
                var page = storage.listVersions("one/", 2);
                assertThat(page.versions()).hasSize(2);
                if (index < 2) assertThat(page.truncated()).isTrue();
                storage.deleteVersions("one/", page.versions());
            }
            var empty = client.listObjectVersions(request -> request.bucket(bucket).prefix(key));
            assertThat(empty.versions()).isEmpty();
            assertThat(empty.deleteMarkers()).isEmpty();
        }
    }

    @Test
    void partialVersionDeleteKeepsCleanupPendingUntilTheRetainedVersionCanBeRemoved() throws Exception {
        String bucket = "hold-" + UUID.randomUUID();
        String query = "hold-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        String prefix = "integration/" + shuffle + "/";
        seedAnchor(query);
        try (var client = s3Client(); var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 300_000));
            client.createBucket(request -> request.bucket(bucket).objectLockEnabledForBucket(true));
            String held = client.putObject(request -> request.bucket(bucket).key(prefix + "held")
                    .objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON), RequestBody.fromString("held")).versionId();
            client.putObject(request -> request.bucket(bucket).key(prefix + "released"), RequestBody.fromString("free"));
            var storage = ShuffleStorageFixture.open(client, bucket, "integration");
            var cleanup = new ShuffleCleanupCoordinator(store, storage, Clock.systemUTC());

            assertThatThrownBy(() -> cleanup.cleanup(new CleanupCommand(query, owner())))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining(held);
            assertThat(cleanupConvergedAt(query)).isNull();
            assertThat(client.listObjectVersions(request -> request.bucket(bucket).prefix(prefix)).versions())
                    .singleElement().satisfies(version -> assertThat(version.versionId()).isEqualTo(held));

            client.putObjectLegalHold(request -> request.bucket(bucket).key(prefix + "held").versionId(held)
                    .overrideConfiguration(config -> config.addPlugin(LegacyMd5Plugin.create()))
                    .legalHold(hold -> hold.status(ObjectLockLegalHoldStatus.OFF)));
            expireCleanupLease(store, query);
            var recovered = new ShuffleCleanupCoordinator(store, storage, Clock.systemUTC());
            assertThat(recovered.recoverInterrupted(1)).isOne();
            assertThat(cleanupConvergedAt(query)).isNotNull();
            var empty = client.listObjectVersions(request -> request.bucket(bucket).prefix(prefix));
            assertThat(empty.versions()).isEmpty();
            assertThat(empty.deleteMarkers()).isEmpty();
        }
    }

    @Test
    void reconcilesOnlyTheReservationRecordedOnAHiddenManifestVersion() throws Exception {
        String bucket = "manifest-" + UUID.randomUUID();
        String query = "version-receipt-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        byte[] bytes = {7};
        byte[] digest = ShuffleChecksums.sha256(bytes);
        String key = ShufflePartitionManifest.objectKey(shuffle, digest);
        seedAnchor(query);
        try (var client = s3Client(); var store = MetaShuffleStore.create(config())) {
            var allocation = store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 300_000));
            UUID written = UUID.fromString(store.beginManifestWrite(allocation, key, 50));
            UUID wrongKey = UUID.fromString(store.beginManifestWrite(allocation, key, 50));
            byte[] other = {8};
            byte[] otherDigest = ShuffleChecksums.sha256(other);
            String otherKey = ShufflePartitionManifest.objectKey(shuffle, otherDigest);
            UUID wrongId = UUID.fromString(store.beginManifestWrite(allocation, otherKey, 50));
            client.createBucket(request -> request.bucket(bucket));
            client.putBucketVersioning(request -> request.bucket(bucket)
                    .versioningConfiguration(config -> config.status(BucketVersioningStatus.ENABLED)));
            var storage = ShuffleStorageFixture.open(client, bucket, "integration");
            storage.putManifestNode(key, bytes, digest, written);
            client.deleteObject(request -> request.bucket(bucket).key("integration/" + key));
            // An exact key with an unknown reservation and a known reservation
            // on a foreign key cannot settle either pending write.
            storage.putManifestNode(otherKey, other, otherDigest, UUID.randomUUID());
            byte[] foreign = {9};
            byte[] foreignDigest = ShuffleChecksums.sha256(foreign);
            storage.putManifestNode(ShufflePartitionManifest.objectKey(shuffle, foreignDigest),
                    foreign, foreignDigest, wrongKey);
            expireWriteReservations(shuffle, 3);
            var cleanup = new ShuffleCleanupCoordinator(store, storage, Clock.systemUTC());
            assertThat(cleanup.cleanup(new CleanupCommand(query, owner())).uncertainWriteHandoff()).isTrue();
            assertThat(MetaShuffleBatches.inventory(store.readRetiring(shuffle)).windows)
                    .containsOnlyKeys(wrongKey, wrongId);
            assertThat(cleanup.sweepUncertainPrefixes(1)).isOne();
            assertThat(MetaShuffleBatches.inventory(store.readRetiring(shuffle)).windows)
                    .containsOnlyKeys(wrongKey, wrongId);
            assertThat(isUncertainSweepScheduled(shuffle)).isTrue();
            assertThat(storage.listVersions(shuffle + "/", 10).versions()).isEmpty();
        } finally {
            assertRetiredSweepState(shuffle);
        }
    }

    @Test
    void drainsUnversionedPagesAndKeepsAnAdjacentPrefix() {
        String prefix = "paged-cleanup-" + UUID.randomUUID();
        var payload = RequestBody.fromBytes(new byte[] {1});
        try (S3Client client = s3Client()) {
            var storage = ShuffleStorageFixture.open(client, BUCKET, "integration");
            var keys = List.of("0/part/0", "0/part/1", "1/part/0", "manifest/a", "manifest/b");
            for (String key : keys) {
                client.putObject(PutObjectRequest.builder().bucket(BUCKET)
                        .key("integration/" + prefix + "/" + key).build(), payload);
            }
            String other = prefix + "-other/0/part/0";
            client.putObject(PutObjectRequest.builder().bucket(BUCKET).key("integration/" + other).build(), payload);

            var first = storage.listVersions(prefix + "/", 2);
            assertThat(first.truncated()).isTrue();
            storage.deleteVersions(prefix + "/", first.versions());
            var second = storage.listVersions(prefix + "/", 2);
            assertThat(second.truncated()).isTrue();
            storage.deleteVersions(prefix + "/", second.versions());
            var last = storage.listVersions(prefix + "/", 2);
            assertThat(last.truncated()).isFalse();
            storage.deleteVersions(prefix + "/", last.versions());
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + prefix).build()).contents())
                    .singleElement().satisfies(object -> assertThat(object.key()).isEqualTo("integration/" + other));
            client.deleteObject(request -> request.bucket(BUCKET).key("integration/" + other));
        }
    }

    private static void assertResumedFrames(
            ShuffleServiceEngine engine, ReadPartitionRequest request, int count, byte[] digest) throws Exception {
        try (var transport = new CanonicalShuffleGrpcServer(engine, config().limits())) {
            var server = io.grpc.ServerBuilder.forPort(0).addService(transport).build().start();
            var channel = io.grpc.ManagedChannelBuilder.forAddress("localhost", server.getPort())
                    .usePlaintext().build();
            try {
                var frames = org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(10, TimeUnit.SECONDS).readPartition(request);
                for (long sequence = request.getStartSequence(); sequence < count; sequence++) {
                    var chunk = frames.next().getChunk();
                    assertThat(chunk.getBatchSequence()).isEqualTo(sequence);
                    assertThat(chunk.getData().toByteArray()).isEqualTo(sequencePayload(sequence));
                }
                var terminal = frames.next().getTerminal();
                assertThat(terminal.getCommittedLastSequence()).isEqualTo(count - 1L);
                assertThat(terminal.getOutputChecksum().getDigest().toByteArray()).isEqualTo(digest);
                assertThat(frames.hasNext()).isFalse();
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void readsOnlyAnExactFinalizedRangeAndRetainsItsProofAfterResume() throws Exception {
        String query = "certified-range-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var first = openHarness();
        ReadPartitionRequest request;
        FinalizeShuffleRequest finalize;
        try (var engine = first.engine; var store = MetaShuffleStore.create(config())) {
            var cohort = ShuffleChecksums.protocol(ShuffleProducerSetChecksum.forContiguousPartitions(query, 1, 2, 1));
            var registered = engine.register(registration().toBuilder()
                    .setQueryId(query).setShuffleId(shuffle).setNumPartitions(1)
                    .setExpectedProducerSetChecksum(cohort).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(first, registered, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            var checksum = ShufflePartitionManifestChecksum.accumulator();
            try (var writer = engine.writeSession(() -> false)) {
                for (int sequence = 0; sequence < 6; sequence++) {
                    byte[] payload = sequencePayload(sequence);
                    byte[] digest = ShuffleChecksums.sha256(payload);
                    writer.accept(new CompleteWriteBatch(shuffle, 0, sequence, 1, producer, grant,
                            ByteString.copyFrom(payload), digest));
                    checksum.add(sequence, Long.BYTES, 1, digest);
                }
                writer.finish();
            }
            engine.commit(CommitProducerAttemptRequest.newBuilder().setShuffleId(shuffle).setProducerAttempt(producer)
                    .setAccessCapability(grant).addPartitions(PartitionCommitSummary.newBuilder().setPartitionId(0)
                            .setExpectedLastSequence(5).setTotalBytes(6 * Long.BYTES).setTotalRows(6).setTotalBatches(6)
                            .setOutputChecksum(ShuffleChecksums.protocol(checksum.finishNonEmpty()))).build());
            var allocation = store.findAllocation(shuffle).orElseThrow();
            var manifest = new ShufflePartitionManifest.Writer((digest, bytes) -> {
                throw new AssertionError("Inline publication should not write an object");
            }, 2L * Long.BYTES);
            store.batchStore().readCommittedPage(allocation, null, 8).forEach(manifest::add);
            var fence = new ShuffleServiceModel.FinalizeFence(2, owner(), 1,
                    cohort.getDigest().toByteArray(), allocation.metadataVersion());
            store.finalizeShuffle(new ShuffleServiceModel.FinalizeCommand(shuffle, fence, List.of(manifest.finish(0))));
            finalize = FinalizeShuffleRequest.newBuilder().setShuffleId(shuffle).setPlanEpoch(2).setExecutionOwner(owner())
                    .setExpectedProducerPartitions(1).setExpectedProducerSetChecksum(cohort)
                    .setAccessCapability(registered.getFinalizeCapability()).build();
            var consumer = consumerAttempt().toBuilder().setQueryOrJobId(query).build();
            request = ReadPartitionRequest.newBuilder().setShuffleId(shuffle).setPartitionId(0)
                    .setConsumerAttempt(consumer).setDeadlineEpochMs(System.currentTimeMillis() + 60_000)
                    .setAccessCapability(taskGrant(first, registered, consumer, org.pangrova.protocol.v2.shuffle
                            .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ)).build();
        }
        try (var engine = openHarness().engine) {
            var published = engine.finalizeShuffle(finalize).getPartitions(0);
            assertThat(published.getReadRangesList()).hasSize(3);
            var range = published.getReadRanges(1);
            var middle = request.toBuilder().setReadRange(range).setStartSequence(2).build();
            assertRangeFrames(engine, middle);
            long grants = revision(query);
            assertThatThrownBy(() -> engine.read(middle.toBuilder().setStartSequence(1).build()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("published range");
            assertThatThrownBy(() -> engine.read(middle.toBuilder()
                    .setReadRange(range.toBuilder().setManifestSha256(ByteString.copyFrom(new byte[32])))
                    .build())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("published range");
            assertThat(revision(query)).isEqualTo(grants);
        }
    }

    private static void assertRangeFrames(ShuffleServiceEngine engine, ReadPartitionRequest request) throws Exception {
        try (var transport = new CanonicalShuffleGrpcServer(engine, config().limits())) {
            var server = ServerBuilder.forPort(0).addService(transport).build().start();
            var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
            try {
                var stub = ShuffleServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
                for (long start : List.of(2L, 3L, 4L)) {
                    var frames = stub.readPartition(request.toBuilder().setStartSequence(start).build());
                    for (long sequence = start; sequence < 4; sequence++) {
                        var frame = frames.next();
                        assertThat(frame.getChunk().getBatchSequence()).isEqualTo(sequence);
                        assertThat(frame.getChunk().getData().toByteArray()).isEqualTo(sequencePayload(sequence));
                    }
                    var terminal = frames.next().getTerminal();
                    assertThat(terminal.hasCertifiedStartSequence()).isTrue();
                    assertThat(terminal.getCertifiedStartSequence()).isEqualTo(2);
                    assertThat(terminal.getCommittedLastSequence()).isEqualTo(3);
                    assertThat(terminal.getTotalBytes()).isEqualTo(2 * Long.BYTES);
                    assertThat(terminal.getTotalRows()).isEqualTo(2);
                    assertThat(terminal.getOutputChecksum().getDigest()).isEqualTo(request.getReadRange().getManifestSha256());
                    assertThat(frames.hasNext()).isFalse();
                }
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void assertIndexAdmissionReleasesPin(
            ShuffleServiceEngine engine, ReadPartitionRequest request, String query) throws Exception {
        var limits = new ShuffleServiceConfig.Limits(1024, 1024, 3 * 1024, 1, 1, 1);
        try (var transport = new CanonicalShuffleGrpcServer(engine, limits)) {
            var server = io.grpc.ServerBuilder.forPort(0).addService(transport).build().start();
            var channel = io.grpc.ManagedChannelBuilder.forAddress("localhost", server.getPort())
                    .usePlaintext().build();
            try {
                var frames = org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(10, TimeUnit.SECONDS).readPartition(request);
                assertThatThrownBy(frames::hasNext).isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode()).isEqualTo(
                                io.grpc.Status.Code.RESOURCE_EXHAUSTED));
                assertThat(protectedReaders(query)).isZero();
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void winnerChangeFencesAStaleManifestUploadAndPublication() throws Exception {
        String query = "manifest-version-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 60_000));
            var first = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var batch = new BatchIdentity(shuffle, 0, 0, 0, 0);
            permit(store, shuffle, first);
            var write = store.batchStore().openWriteWindow(shuffle, first, 60_000);
            store.batchStore().publishWriteWindow(write, shuffle, first,
                    List.of(new StoredBatch(batch, first, batch.objectKey(), 16, 2, new byte[32])));
            var initialPartition = new ShuffleServiceModel.PartitionExpectation(0, 0, 16, 1, 2,
                    ShufflePartitionManifestChecksum.accumulator().add(0, 16, 2, new byte[32]).finishNonEmpty());
            store.batchStore().commitAttempt(new ShuffleServiceModel.CommitCommand(
                    shuffle, first, List.of(initialPartition)));
            var selected = store.findAllocation(shuffle).orElseThrow();
            var newer = attempt(1, 2).toBuilder().setQueryOrJobId(query).build();
            permit(store, shuffle, newer);
            store.batchStore().commitAttempt(new ShuffleServiceModel.CommitCommand(shuffle, newer, List.of()));

            String key = ShufflePartitionManifest.objectKey(shuffle, new byte[32]);
            assertThatThrownBy(() -> store.beginManifestWrite(selected, key, 30_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("winner set changed");
            var fence = new ShuffleServiceModel.FinalizeFence(2, owner(), 1,
                    selected.shape().producerSetChecksum(), selected.metadataVersion());
            assertThatThrownBy(() -> store.finalizeShuffle(
                    new ShuffleServiceModel.FinalizeCommand(shuffle, fence, List.of())))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("publication is incomplete or stale");
            assertThat(store.batchStore().readAttemptPage(shuffle, first, 0, -1, 2)).hasSize(1);
            publishEmptyManifest(store, shuffle);
        }
    }

    @Test
    void manifestUploadReservationProtectsCleanupAndSettlesByExactObject() throws Exception {
        String query = "manifest-writer-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            var allocation = store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 60_000));
            String key = ShufflePartitionManifest.objectKey(shuffle, new byte[32]);
            String reservation = store.beginManifestWrite(allocation, key, 60_000);
            var command = new CleanupCommand(query, owner());
            var lease = lease("manifest-cleaner");
            assertThatThrownBy(() -> store.beginCleanup(command, lease))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("still protected");
            assertThatThrownBy(() -> store.settleManifestWrite(reservation, shuffle, key + ".other"))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("reservation");
            assertThatThrownBy(() -> store.beginManifestWrite(allocation, key, 60_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("not active");
            store.settleManifestWrite(reservation, shuffle, key);
            store.completeCleanup(claimCleanup(store, command, lease));
            assertThat(store.findAllocation(shuffle)).isEmpty();
        }
    }

    @Test
    void rejectedConditionalPutReleasesTheWindowWhenExistingBytesDiffer() throws Exception {
        String query = "conditional-rejection-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var harness = openHarness();
        var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
        byte[] original = {4, 3, 2, 1};
        var key = "integration/" + new BatchIdentity(shuffle, 0, producer.getAttemptId(), 0, 0).objectKey();
        try (var engine = harness.engine; var client = s3Client();
                var store = MetaShuffleStore.create(config())) {
            var registration = engine.register(registrationFor(query));
            client.putObject(PutObjectRequest.builder().bucket(BUCKET).key(key).build(),
                    RequestBody.fromBytes(original));
            assertThatThrownBy(() -> accept(harness, registration, producer, new byte[] {1, 2, 3, 4}))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("conflicts with existing content");
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).isEmpty();
            assertThat(client.getObjectAsBytes(request -> request.bucket(BUCKET).key(key)).asByteArray())
                    .containsExactly(original);
            assertThat(writeReservations(shuffle)).isZero();
            accept(harness, registration, producer, original);
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).hasSize(1);
            assertThat(writeReservations(shuffle)).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "409, ConditionalRequestConflict, missing",
        "409, ConditionalRequestConflict, different",
        "409, ConditionalRequestConflict, exact",
        "409, OtherConflict, exact",
        "412, OtherPrecondition, exact",
        "400, ConditionalRequestConflict, exact"
    })
    void settlesOnlyExplicitConditionalConflictsBeforeVerifyingTheExistingBatch(
            int status, String code, String existing) throws Exception {
        String query = "conditional-conflict-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        byte[] original = {1, 2, 3, 4};
        byte[] stored = switch (existing) {
            case "missing" -> null;
            case "different" -> new byte[] {4, 3, 2, 1};
            case "exact" -> original;
            default -> throw new AssertionError(existing);
        };
        seedAnchor(query);
        try (var response = new ConditionalPutResponseServer(status, code, stored);
                var store = MetaShuffleStore.create(config());
                var engine = engineWithConditionalResponse(store, response)) {
            var harness = new Harness(engine);
            var registration = engine.register(registrationFor(query));
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            boolean rejected = status == 409 && code.equals("ConditionalRequestConflict");
            boolean published = rejected && existing.equals("exact");
            if (published) {
                accept(harness, registration, producer, original);
            } else if (rejected && existing.equals("different")) {
                assertThatThrownBy(() -> accept(harness, registration, producer, original))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("conflicts with existing content");
            } else {
                assertThatThrownBy(() -> accept(harness, registration, producer, original))
                        .isInstanceOfSatisfying(S3Exception.class, failure -> assertThat(failure.awsErrorDetails().errorCode())
                                .isEqualTo(rejected ? "NoSuchKey" : code));
            }
            assertThat(response.puts()).isOne();
            assertThat(response.reads()).isEqualTo(rejected ? 1 : 0);
            assertThat(writeReservations(shuffle)).isEqualTo(rejected ? 0 : 1);
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).hasSize(published ? 1 : 0);
        }
    }

    private static ShuffleServiceEngine engineWithConditionalResponse(
            MetaShuffleStore store, ConditionalPutResponseServer response) {
        var client = s3ClientBuilder().endpointOverride(response.endpoint())
                .overrideConfiguration(configuration -> configuration.retryPolicy(org.pangrova.filesystem.s3.object.S3VersionedObjectNamespace.requestSafeRetries())).build();
        return new ShuffleServiceEngine(config(), store, store.batchStore(),
                ShuffleStorageFixture.open(client, BUCKET, "integration"),
                ShuffleCapabilityAuthority.testing(SECRET), Clock.systemUTC());
    }

    @Test
    void missingBucketRejectionSettlesTheProducerWindowAndManifestPut() throws Exception {
        String query = "rejected-put-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var healthy = openHarness();
        var store = MetaShuffleStore.create(config());
        var putAttempts = new AtomicInteger();
        var client = s3ClientBuilder().overrideConfiguration(configuration ->
                configuration.retryPolicy(org.pangrova.filesystem.s3.object.S3VersionedObjectNamespace.requestSafeRetries())
                        .addExecutionInterceptor(new ExecutionInterceptor() {
                            @Override
                            public void beforeTransmission(BeforeTransmission context, ExecutionAttributes attributes) {
                                if (context.request() instanceof PutObjectRequest) putAttempts.incrementAndGet();
                            }
                        })).build();
        var missing = ShuffleStorageFixture.open(client, "missing-" + UUID.randomUUID(), "integration");
        try (var engine = healthy.engine;
             var unavailable = new ShuffleServiceEngine(config(), store, store.batchStore(), missing,
                     ShuffleCapabilityAuthority.testing(SECRET), Clock.systemUTC());
             var rpc = WriteRpc.open(unavailable)) {
            var registrationRequest = registrationFor(query);
            var registered = engine.register(registrationRequest);
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(healthy, registered, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            ByteString payload = ByteString.copyFrom(new byte[] {1, 2, 3, 4});
            byte[] digest = ShuffleChecksums.sha256(payload.toByteArray());
            rpc.send(new CompleteWriteBatch(shuffle, 0, 0, 1, producer, grant, payload, digest));
            assertThatThrownBy(rpc::finish).hasRootCauseMessage("INTERNAL: Shuffle object bucket does not exist");
            assertThat(putAttempts.get()).isOne();
            awaitCondition(() -> writeReservations(shuffle) == 0);
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).isEmpty();

            var finalize = prepareExternalManifest(healthy, registered, producer);
            assertThatThrownBy(() -> unavailable.finalizeShuffle(finalize))
                    .isInstanceOf(RejectedPutException.class)
                    .hasMessage("Shuffle object bucket does not exist");
            assertThat(putAttempts.get()).isEqualTo(2);
            assertThat(writeReservations(shuffle)).isZero();
            assertThat(store.findAllocation(shuffle).orElseThrow().state()).isEqualTo(ShuffleAllocationState.REGISTERED);
            assertThat(engine.finalizeShuffle(finalize).getTotalRows()).isEqualTo(ShufflePartitionManifest.INLINE_BATCHES + 1);

            var receipt = engine.cleanup(CleanupRequest.newBuilder().setQueryId(query).setExecutionOwner(owner())
                    .setAccessCapability(registered.getCleanupCapability()).build());
            assertThat(receipt.getUncertainWriteHandoff()).isFalse();
            assertThat(writeReservations(shuffle)).isZero();
            assertThat(hasTombstone(shuffle)).isFalse();
        }
    }

    @Test
    void settlesAnExplicitlyRejectedManifestWhenTheConflictingObjectIsGone() throws Exception {
        String query = "manifest-conflict-" + UUID.randomUUID();
        seedAnchor(query);
        var healthy = openHarness();
        try (var coordinator = healthy.engine;
                var response = new ConditionalPutResponseServer(409, "ConditionalRequestConflict", null);
                var store = MetaShuffleStore.create(config());
                var conflicting = engineWithConditionalResponse(store, response)) {
            var registration = coordinator.register(registrationFor(query));
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var finalize = prepareExternalManifest(healthy, registration, producer);
            assertThatThrownBy(() -> conflicting.finalizeShuffle(finalize))
                    .isInstanceOfSatisfying(S3Exception.class, failure ->
                            assertThat(failure.awsErrorDetails().errorCode()).isEqualTo("NoSuchKey"));
            assertThat(response.puts()).isOne();
            assertThat(response.reads()).isOne();
            assertThat(writeReservations(registration.getShuffleId())).isZero();
            assertThat(coordinator.finalizeShuffle(finalize).getTotalRows()).isEqualTo(ShufflePartitionManifest.INLINE_BATCHES + 1);
        }
    }

    private static FinalizeShuffleRequest prepareExternalManifest(Harness healthy,
            org.pangrova.protocol.v2.shuffle.RegisterShuffleResponse registered, TaskAttemptId producer) {
        String shuffle = registered.getShuffleId();
        var grant = taskGrant(healthy, registered, producer,
                org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
        ByteString payload = ByteString.copyFrom(new byte[] {1, 2, 3, 4});
        byte[] digest = ShuffleChecksums.sha256(payload.toByteArray());
        int batches = ShufflePartitionManifest.INLINE_BATCHES + 1;
        var checksum = ShufflePartitionManifestChecksum.accumulator();
        try (var writer = healthy.engine.writeSession(() -> false)) {
            for (long sequence = 0; sequence < batches; sequence++) {
                writer.accept(new CompleteWriteBatch(shuffle, 0, sequence, 1, producer, grant, payload, digest));
                checksum.add(sequence, payload.size(), 1, digest);
            }
            writer.finish();
        }
        healthy.engine.commit(CommitProducerAttemptRequest.newBuilder().setShuffleId(shuffle)
                .setProducerAttempt(producer).setAccessCapability(grant)
                .addPartitions(PartitionCommitSummary.newBuilder().setPartitionId(0)
                        .setExpectedLastSequence(batches - 1L).setTotalRows(batches)
                        .setTotalBytes((long) batches * payload.size()).setTotalBatches(batches)
                        .setOutputChecksum(ShuffleChecksums.protocol(checksum.finishNonEmpty()))).build());
        return FinalizeShuffleRequest.newBuilder().setShuffleId(shuffle).setPlanEpoch(2)
                .setExecutionOwner(owner()).setExpectedProducerPartitions(1)
                .setExpectedProducerSetChecksum(registrationFor(producer.getQueryOrJobId()).getExpectedProducerSetChecksum())
                .setAccessCapability(registered.getFinalizeCapability()).build();
    }

    @Test
    void renewsTheExactReadWindowInOneRevision() throws Exception {
        String query = "reader-renew-budget-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        long until = System.currentTimeMillis() + 60_000;
        try (var store = MetaShuffleStore.create(config())) {
            finalizeEmptyShuffle(store, query, shuffle, until);
            UUID pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin().id();
            try {
                long before = revision(query);
                assertThat(store.grantReadWindow(query, owner(), pin)).isPositive();
                assertThat(revision(query)).isEqualTo(before + 2);
                assertThat(protectedReaders(query)).isOne();
            } finally {
                store.releaseRead(pin);
            }
        }
    }

    @Test
    void staleReadRenewalCannotOvertakeTerminalOwner() throws Exception {
        String query = "read-seal-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        long until = System.currentTimeMillis() + 60_000;
        try (var store = MetaShuffleStore.create(config())) {
            finalizeEmptyShuffle(store, query, shuffle, until);
            var pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            var cut = store.scope(query);
            assertThat(authority.seal(query, owner().getFencingToken())).isTrue();
            assertThatThrownBy(() -> cut.publish(store.client, 1, owner(), until))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> store.grantReadWindow(query, owner(), pin.id()))
                    .isInstanceOf(SecurityException.class);
            assertThat(scope(query).pins).containsOnlyKeys(pin.id());
            store.releaseRead(pin.id());
            assertThat(protectedReaders(query)).isZero();
        }
    }

    @Test
    void closeOnlyRemovesTheExactReadWindow() throws Exception {
        String query = "read-seal-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        long until = System.currentTimeMillis() + 60_000;
        try (var store = MetaShuffleStore.create(config())) {
            finalizeEmptyShuffle(store, query, shuffle, until);
            var pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            var second = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            var beforeClose = revision(query);
            store.releaseRead(pin.id());
            store.releaseRead(pin.id());
            assertThat(revision(query)).isEqualTo(beforeClose + 2);
            assertThat(scope(query).pins).containsOnlyKeys(second.id());
            assertThatThrownBy(() -> store.grantReadWindow(query, owner(), pin.id()))
                    .isInstanceOf(SecurityException.class);
            assertThat(store.grantReadWindow(query, owner(), second.id())).isPositive();
            store.releaseRead(second.id());
            assertThat(protectedReaders(query)).isZero();
        }
    }

    @Test
    void delayedReadRenewalCannotResurrectAClosedPin() throws Exception {
        String query = "read-seal-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        long until = System.currentTimeMillis() + 60_000;
        try (var store = MetaShuffleStore.create(config())) {
            finalizeEmptyShuffle(store, query, shuffle, until);
            var pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            var stale = store.scope(query);
            store.releaseRead(pin.id());
            assertThatThrownBy(() -> stale.publish(store.client, 1, owner(), until))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(protectedReaders(query)).isZero();
        }
    }

    @Test
    void abandonedReaderBlocksCleanupAcrossRestartOnlyUntilItsDrainWindowEnds() throws Exception {
        String query = "reader-crash-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            finalizeEmptyShuffle(store, query, shuffle, System.currentTimeMillis() + 60_000);
            store.openRead(query, owner(), shuffle, 0, 0, System.currentTimeMillis() + 900, 600);
        }
        try (var successor = MetaShuffleStore.create(config())) {
            var command = new CleanupCommand(query, owner());
            var lease = lease("reader-test");
            assertThatThrownBy(() -> successor.beginCleanup(command, lease))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(protectedReaders(query)).isOne();
            awaitCondition(() -> {
                var scope = successor.scope(query);
                scope.dropExpired();
                return scope.pins.isEmpty();
            });
            var plan = claimCleanup(successor, command, lease);
            assertThatThrownBy(() -> successor.openRead(query, owner(), shuffle, 0, 0,
                    System.currentTimeMillis() + 60_000, 30_000)).isInstanceOf(SecurityException.class);
            successor.completeCleanup(plan);
            assertThat(successor.findAllocation(shuffle)).isEmpty();
        }
    }

    @Test
    void wallElapsedTimeEndsLocalAdmissionAfterEarlyOwnerRevocation() throws Exception {
        String query = "read-clock-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            var clock = java.time.Clock.systemUTC();
            long now = clock.millis();
            long until = now + 60_000;
            finalizeEmptyShuffle(store, query, shuffle, until);
            long started = System.nanoTime();
            var pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            try (var lease = new ShuffleReadLease(store, query, owner(), pin, clock, started, now)) {
                assertThat(authority.seal(query, owner().getFencingToken())).isTrue();
                assertThatThrownBy(() -> lease.requireLive(now + ShuffleReadLease.WINDOW_MILLIS))
                        .isInstanceOf(SecurityException.class);
            }
            assertThat(protectedReaders(query)).isZero();
        }
    }

    @Test
    void terminalIntentFencesNewWritersAndReadWindowsBeforeCleanupIsDispatched() throws Exception {
        String query = "read-terminal-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        String writableShuffle = "writer-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            long until = System.currentTimeMillis() + 60_000;
            finalizeEmptyShuffle(store, query, shuffle, until);
            store.register(registerCommand(query, writableShuffle, 2, until));
            var writer = attempt(0, 1).toBuilder().setQueryOrJobId(query).setStageId(2).build();
            permit(store, writableShuffle, writer);
            var pending = store.batchStore().openWriteWindow(writableShuffle, writer, 30_000);
            var pin = store.openRead(query, owner(), shuffle, 0, 0, until, 30_000).pin();
            assertThat(authority.seal(query, owner().getFencingToken())).isTrue();
            assertThatThrownBy(() -> store.grantReadWindow(query, owner(), pin.id()))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            assertThatThrownBy(() -> store.openRead(query, owner(), shuffle, 0, 0, until, 30_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            assertThatThrownBy(() -> permit(store, writableShuffle, writer))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            assertThatThrownBy(() -> store.batchStore().openWriteWindow(writableShuffle, writer, 30_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            store.batchStore().settleWriteWindow(pending, writableShuffle, writer);
            assertThat(writeReservations(writableShuffle)).isZero();
            store.releaseRead(pin.id());
            assertThat(protectedReaders(query)).isZero();
            assertThatThrownBy(() -> store.requireLiveOwner(query, owner())).isInstanceOf(SecurityException.class);
            try (var engine = openHarness().engine) {
                long sealedRevision = revision(query);
                var access = engine.renewAccess(RenewAccessRequest.newBuilder()
                        .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                        .setQueryId(query).setExecutionOwner(owner()).build(), true);
                assertThat(revision(query)).isEqualTo(sealedRevision);
                var command = CleanupRequest.newBuilder().setQueryId(query).setExecutionOwner(owner())
                        .setAccessCapability(access.getAccessCapability()).build();
                var receipt = engine.cleanup(command);
                assertThat(receipt.getRevocationGeneration()).isEqualTo(owner().getFencingToken());
                assertThat(engine.cleanup(command)).isEqualTo(receipt);
                retire(query);
                assertThatThrownBy(() -> engine.cleanup(command)).isInstanceOf(SecurityException.class);
            }
        }
    }

    @Test
    void exactTaskGrantChecksTheDurableAllocationAndOwnerOnce() throws Exception {
        String query = "task-grant-revisions-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var harness = openHarness();
        try (var engine = harness.engine) {
            var registration = engine.register(registration().toBuilder().setQueryId(query).setShuffleId(shuffle)
                    .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                            ShuffleProducerSetChecksum.forContiguousPartitions(query, 1, 2, 1))).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var consumer = consumerAttempt().toBuilder().setQueryOrJobId(query).build();
            var write = org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE;
            var read = org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ;

            long before = revision(query);
            var writeGrant = taskGrant(harness, registration, producer, write);
            assertThat(revision(query)).isEqualTo(before + 2);
            assertThat(writeGrant.getToken()).isNotEmpty();
            var readGrant = taskGrant(harness, registration, consumer, read);
            before = revision(query);
            var renewal = org.pangrova.protocol.v2.shuffle.RenewAccessRequest.newBuilder()
                    .setOperation(read).setShuffleId(shuffle).setExecutionOwner(owner()).setTaskAttempt(consumer)
                    .setPreviousCapability(readGrant).build();
            var renewed = engine.renewAccess(renewal, false);
            assertThat(revision(query)).isEqualTo(before + 2);
            assertThat(renewed.getAccessCapability().getToken()).isNotEmpty();
            before = revision(query);
            assertThatThrownBy(() -> engine.renewAccess(renewal.toBuilder()
                    .setTaskAttempt(consumer.toBuilder().setTaskId("different-consumer")).build(), false))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("capability scope");
            assertThat(revision(query)).isEqualTo(before);
            assertThatThrownBy(() -> taskGrant(harness, registration, producer.toBuilder().setPlanEpoch(1).build(), write))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("producer attempt");
        }
    }

    @ParameterizedTest
    @CsvSource({"1,1", "32,1", "32,4"})
    void windowRevisionCountDoesNotGrowWithBatchesOrChunks(int batchCount, int chunkCount) throws Exception {
        String query = "batch-revisions-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var harness = openHarness();
        try (var engine = harness.engine) {
            var registration = engine.register(registration().toBuilder()
                    .setQueryId(query).setShuffleId(shuffle).setExpectedProducerSetChecksum(
                            ShuffleChecksums.protocol(ShuffleProducerSetChecksum.forContiguousPartitions(
                                    query, 1, 2, 1))).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(harness, registration, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            byte[] payload = {1, 2, 3, 4};
            byte[] checksum = ShuffleChecksums.sha256(payload);
            ByteString canonical = ByteString.copyFrom(payload);
            long before = revision(query);
            try (var rpc = WriteRpc.open(engine)) {
                for (int sequence = 0; sequence < batchCount; sequence++) {
                    rpc.send(new CompleteWriteBatch(shuffle, 0, sequence, 1, producer, grant, canonical, checksum),
                            chunkCount);
                }
                var acknowledgement = rpc.finish();
                assertThat(acknowledgement.getTotalBatchesAccepted()).isEqualTo(batchCount);
                assertThat(acknowledgement.getTotalBytesAccepted()).isEqualTo((long) batchCount * payload.length);
                assertThat(acknowledgement.getPartitions(0).getLastPartitionSequence()).isEqualTo(batchCount - 1L);
            }
            assertThat(revision(query)).isEqualTo(before + 4);

            var manifest = ShufflePartitionManifestChecksum.accumulator();
            for (int sequence = 0; sequence < batchCount; sequence++) {
                manifest.add(sequence, payload.length, 1, checksum);
            }
            try (var store = MetaShuffleStore.create(config())) {
                assertThat(store.findAllocation(shuffle).orElseThrow().metadataVersion()).isZero();
                var commit = new ShuffleServiceModel.CommitCommand(shuffle, producer,
                        List.of(new ShuffleServiceModel.PartitionExpectation(0, batchCount - 1,
                                batchCount * payload.length, batchCount, batchCount, manifest.finishNonEmpty())));
                store.batchStore().commitAttempt(commit);
                store.batchStore().commitAttempt(commit);
                assertThat(store.findAllocation(shuffle).orElseThrow().metadataVersion()).isEqualTo(1);
                var replay = new CompleteWriteBatch(shuffle, 0, 0, 1, producer, grant, canonical, checksum);
                acceptSingle(engine, replay);
                assertThatThrownBy(() -> acceptSingle(engine, new CompleteWriteBatch(
                        shuffle, 0, 0, 2, producer, grant, canonical, checksum)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Conflicting replay of shuffle batch");
                assertThatThrownBy(() -> acceptSingle(engine, new CompleteWriteBatch(
                        shuffle, 0, batchCount, 1, producer, grant, canonical, checksum)))
                        .isInstanceOf(SecurityException.class)
                        .hasMessageContaining("fenced by committed winner");
                var challenger = attempt(1, 2).toBuilder().setQueryOrJobId(query).build();
                var challengerGrant = taskGrant(harness, registration, challenger, org.pangrova.protocol.v2.shuffle
                        .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
                assertThatThrownBy(() -> acceptSingle(engine, new CompleteWriteBatch(
                        shuffle, 0, 1, 1, challenger, challengerGrant, canonical, checksum)))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("Noncontiguous shuffle batches");
                acceptSingle(engine, new CompleteWriteBatch(
                        shuffle, 0, 0, 1, challenger, challengerGrant, canonical, checksum));
                assertThat(store.batchStore().readCommittedPage(
                        store.findAllocation(shuffle).orElseThrow(), null, batchCount + 1))
                        .hasSize(batchCount);
                assertThat(store.findAllocation(shuffle).orElseThrow().metadataVersion()).isEqualTo(1);
            }
        }
    }

    @Test
    void cancelsKnownUploadedObjectsWithoutPublishingOrLeavingTheReservation() throws Exception {
        String query = "cancel-write-window-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var harness = openHarness();
        try (var engine = harness.engine; var objects = s3Client();
             var store = MetaShuffleStore.create(config()); var rpc = WriteRpc.open(engine)) {
            var registration = engine.register(registration().toBuilder()
                    .setQueryId(query).setShuffleId(shuffle).setExpectedProducerSetChecksum(
                            ShuffleChecksums.protocol(ShuffleProducerSetChecksum.forContiguousPartitions(
                                    query, 1, 2, 1))).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(harness, registration, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            byte[] payload = {1, 2, 3, 4};
            rpc.send(new CompleteWriteBatch(shuffle, 0, 0, 1, producer, grant,
                    ByteString.copyFrom(payload), ShuffleChecksums.sha256(payload)));
            var prefix = ListObjectsV2Request.builder().bucket(BUCKET).prefix("integration/" + shuffle + "/").build();
            awaitCondition(() -> objects.listObjectsV2(prefix).contents().size() == 1);
            assertThat(writeReservations(shuffle)).isEqualTo(1);
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).isEmpty();

            rpc.cancel();
            awaitCondition(() -> writeReservations(shuffle) == 0);
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).isEmpty();
            engine.cleanup(CleanupRequest.newBuilder().setQueryId(query).setExecutionOwner(owner())
                    .setAccessCapability(registration.getCleanupCapability()).build());
            assertThat(objects.listObjectsV2(prefix).contents()).isEmpty();
        }
    }

    @Test
    void rejectsTheWholeWindowWhenOneNewBatchSkipsItsPartitionFrontier() throws Exception {
        String query = "gap-write-window-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var harness = openHarness();
        try (var engine = harness.engine;
             var store = MetaShuffleStore.create(config()); var rpc = WriteRpc.open(engine)) {
            var registration = engine.register(registration().toBuilder()
                    .setQueryId(query).setShuffleId(shuffle).setExpectedProducerSetChecksum(
                            ShuffleChecksums.protocol(ShuffleProducerSetChecksum.forContiguousPartitions(
                                    query, 1, 2, 1))).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var grant = taskGrant(harness, registration, producer, org.pangrova.protocol.v2.shuffle
                    .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE);
            byte[] payload = {1, 2, 3, 4};
            for (long sequence : List.of(0L, 2L)) {
                rpc.send(new CompleteWriteBatch(shuffle, 0, sequence, 1, producer, grant,
                        ByteString.copyFrom(payload), ShuffleChecksums.sha256(payload)));
            }
            assertThatThrownBy(rpc::finish).hasRootCauseMessage(
                    "FAILED_PRECONDITION: partition batch Noncontiguous shuffle batches");
            assertThat(store.batchStore().readAttemptPage(shuffle, producer, 0, -1, 4)).isEmpty();
            awaitCondition(() -> writeReservations(shuffle) == 0);
        }
    }

    @Test
    void blockedAllocationDoesNotSerializeWritesToAnotherStageOfTheQuery() throws Exception {
        String query = "parallel-stage-writes-" + UUID.randomUUID();
        String firstShuffle = "first-" + query;
        String secondShuffle = "second-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            long until = System.currentTimeMillis() + 60_000;
            store.register(registerCommand(query, firstShuffle, 1, until));
            store.register(registerCommand(query, secondShuffle, 2, until));
            var first = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            var second = first.toBuilder().setStageId(2).setTaskId("second-stage-producer").build();
            var firstIdentity = new BatchIdentity(firstShuffle, 0, 0, 0, 0);
            var secondIdentity = new BatchIdentity(secondShuffle, 0, 0, 0, 0);
            var firstBatch = new StoredBatch(firstIdentity, first, firstIdentity.objectKey(), 4, 1, new byte[32]);
            var secondBatch = new StoredBatch(secondIdentity, second, secondIdentity.objectKey(), 4, 1, new byte[32]);
            permit(store, firstShuffle, first);
            permit(store, secondShuffle, second);
            var pending = store.batchStore().openWriteWindow(firstShuffle, first, 60_000);
            var parallel = store.batchStore().openWriteWindow(secondShuffle, second, 60_000);
            store.batchStore().publishWriteWindow(parallel, secondShuffle, second, List.of(secondBatch));
            assertThat(writeReservations(firstShuffle)).isOne();
            store.batchStore().publishWriteWindow(pending, firstShuffle, first, List.of(firstBatch));
            assertThat(store.batchStore().readAttemptPage(firstShuffle, first, 0, -1, 1)).hasSize(1);
            assertThat(store.batchStore().readAttemptPage(secondShuffle, second, 0, -1, 1)).hasSize(1);
        }
    }

    @Test
    void persistsExactWorkerAttemptAndRejectsOtherIncarnationAfterRestart() throws Exception {
        String queryId = "worker-identity-query";
        String shuffleId = "worker-identity-shuffle";
        seedAnchor(queryId);
        var producer = attempt(0, 1).toBuilder().setQueryOrJobId(queryId).build();
        var other = producer.toBuilder().setWorkerExecutionIdentity(
                producer.getWorkerExecutionIdentity().toBuilder()
                        .setIncarnationId("00000000-0000-0000-0000-000000000003")).build();
        var identity = new BatchIdentity(shuffleId, 0, 0, 0, 0);
        var batch = new StoredBatch(identity, producer, identity.objectKey(), 4, 1, new byte[32]);
        var summary = new ShuffleServiceModel.PartitionExpectation(0, 0, 4, 1, 1,
                ShufflePartitionManifestChecksum.accumulator().add(0, 4, 1, new byte[32]).finishNonEmpty());
        try (var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(queryId, shuffleId, 1, System.currentTimeMillis() + 60_000));
            permit(store, shuffleId, producer);
            var reservation = store.batchStore().openWriteWindow(shuffleId, producer, 60_000);
            assertThatThrownBy(() -> store.batchStore().openWriteWindow(shuffleId, other, 60_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("no current exact grant");
            store.batchStore().publishWriteWindow(reservation, shuffleId, producer, List.of(batch));
            store.batchStore().commitAttempt(new ShuffleServiceModel.CommitCommand(
                    shuffleId, producer, List.of(summary)));
        }
        try (var restarted = MetaShuffleStore.create(config())) {
            assertThat(restarted.batchStore().readCommittedPage(
                    restarted.findAllocation(shuffleId).orElseThrow(), null, 10))
                    .singleElement().extracting(StoredBatch::producerAttempt).isEqualTo(producer);
            assertThatThrownBy(() -> restarted.batchStore().readAttemptPage(shuffleId, other, 0, -1, 10))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("no current exact grant");
            assertThatThrownBy(() -> restarted.batchStore().commitAttempt(
                    new ShuffleServiceModel.CommitCommand(shuffleId, other, List.of(summary))))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("no current exact grant");
            var selected = restarted.read(shuffleId);
            byte[] encoded = selected.batches();
            assertThatThrownBy(() -> ShuffleInventoryCodec.decode(
                    java.util.Arrays.copyOf(encoded, encoded.length - 1)))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(restarted.read(shuffleId).batches()).isEqualTo(encoded);
            var cleanup = claimCleanup(restarted, new CleanupCommand(queryId, owner()),
                    lease("legacy-cleaner"));
            restarted.completeCleanup(cleanup);
        }
    }

    @Test
    void renewsQueryCleanupExpiryWhenANewStageRegisters() throws Exception {
        seedAnchor("ttl-query");
        long firstExpiry = System.currentTimeMillis() + 60_000;
        long secondExpiry = firstExpiry + 5000;
        try (MetaShuffleStore store = MetaShuffleStore.create(config())) {
            var first = store.register(registerCommand(
                    "ttl-query", "ttl-stage-1", 1, firstExpiry));
            var second = store.register(registerCommand(
                    "ttl-query", "ttl-stage-2", 2, secondExpiry));

            assertThat(second.cleanupExpiresAtMs()).isEqualTo(secondExpiry);
            assertThat(store.findAllocation(first.identity().shuffleId()).orElseThrow()
                    .cleanupExpiresAtMs()).isEqualTo(secondExpiry);

            var plan = claimCleanup(store, new CleanupCommand("ttl-query", owner()),
                    lease("ttl-cleaner"));
            store.completeCleanup(plan);
        }
    }

    @Test
    void blockedCleanupListingLeavesTheSingleRpcIoThreadAvailable() throws Exception {
        String cleanupQuery = "held-cleanup-" + UUID.randomUUID();
        String liveQuery = "live-registration-" + UUID.randomUUID();
        seedAnchor(cleanupQuery);
        var held = registrationFor(cleanupQuery);
        seedAnchor(liveQuery);
        var live = registrationFor(liveQuery);
        var listStarted = new CountDownLatch(1);
        var releaseList = new CountDownLatch(1);
        var client = s3ClientBuilder().overrideConfiguration(builder -> builder.addExecutionInterceptor(
                new ExecutionInterceptor() {
                    @Override
                    public void beforeExecution(BeforeExecution context, ExecutionAttributes attributes) {
                        if (context.request() instanceof ListObjectVersionsRequest request
                                && ("integration/" + held.getShuffleId() + "/").equals(request.prefix())) {
                            listStarted.countDown();
                            try {
                                if (!releaseList.await(30, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("cleanup test did not release the listing");
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException("cleanup listing interrupted", interrupted);
                            }
                        }
                    }
                })).build();
        var config = config();
        var store = MetaShuffleStore.create(config);
        var limits = new ShuffleServiceConfig.Limits(1024, 1024, 3072, 1, 1, 1);
        try (var engine = new ShuffleServiceEngine(config, store, store.batchStore(),
                ShuffleStorageFixture.open(client, BUCKET, "integration"),
                ShuffleCapabilityAuthority.testing(SECRET), Clock.systemUTC());
                var transport = new CanonicalShuffleGrpcServer(engine, limits)) {
            var heldAllocation = engine.register(held);
            var server = ServerBuilder.forPort(0).addService(transport).build().start();
            var channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
            try {
                var cleanup = ShuffleServiceGrpc.newFutureStub(channel).withDeadlineAfter(20, TimeUnit.SECONDS)
                        .cleanup(CleanupRequest.newBuilder().setQueryId(cleanupQuery).setExecutionOwner(held.getExecutionOwner())
                                .setAccessCapability(heldAllocation.getCleanupCapability()).build());
                assertThat(listStarted.await(5, TimeUnit.SECONDS)).isTrue();

                var admitted = ShuffleServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                        .registerShuffle(live);

                assertThat(admitted.getShuffleId()).isEqualTo(live.getShuffleId());
                assertThat(cleanup.isDone()).isFalse();
                releaseList.countDown();
                assertThat(cleanup.get(5, TimeUnit.SECONDS).getScopeConvergedAtEpochMillis()).isPositive();
                engine.cleanup(CleanupRequest.newBuilder().setQueryId(liveQuery).setExecutionOwner(owner())
                        .setAccessCapability(admitted.getCleanupCapability()).build());
            } finally {
                releaseList.countDown();
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    private static RegisterShuffleRequest registrationFor(String queryId) {
        return registration().toBuilder().setQueryId(queryId).setShuffleId("shuffle-" + queryId)
                .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                        ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 1, 2, 1))).build();
    }

    @Test
    void largeCleanupRecoversOnlyAfterLeaseExpiry() throws Exception {
        String queryId = "large-cleanup-query";
        String shuffleId = "large-cleanup-shuffle";
        seedAnchor(queryId);
        try (var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(queryId, shuffleId, 1, System.currentTimeMillis() + 60_000));
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(queryId).build();
            permit(store, shuffleId, producer);
            for (int start = 0; start < 2505; start += ShuffleWriteSession.MAX_BATCHES) {
                var grant = store.batchStore().openWriteWindow(shuffleId, producer, 60_000);
                var rows = new ArrayList<StoredBatch>();
                for (int n = start; n < Math.min(2505, start + ShuffleWriteSession.MAX_BATCHES); n++) {
                    var key = new BatchIdentity(shuffleId, 0, 0, n % 4, n / 4);
                    rows.add(new StoredBatch(key, producer, key.objectKey(), 1, 1, new byte[32]));
                }
                store.batchStore().publishWriteWindow(grant, shuffleId, producer, rows);
            }
            var command = new CleanupCommand(queryId, owner());
            var firstPlan = claimCleanup(store, command, lease("first-cleaner"));
            assertThat(store.beginExpiredCleanup(lease("recovery-cleaner"))).isEmpty();
            assertThatThrownBy(() -> store.beginCleanup(command, lease("recovery-cleaner")))
                    .isInstanceOf(IllegalStateException.class);
            expireCleanupLease(store, queryId);
            var renewed = lease("recovery-cleaner");
            var recovered = store.beginExpiredCleanup(renewed).orElseThrow();
            assertThat(store.cleanupShuffles(recovered, null, 1000, renewed)).containsExactly(shuffleId);
            assertThat(store.cleanupShuffles(recovered, shuffleId, 1000, renewed)).isEmpty();
            assertThatThrownBy(() -> store.cleanupShuffles(firstPlan, null, 1000, lease("first-cleaner")))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> store.completeCleanup(firstPlan)).isInstanceOf(SecurityException.class);
            var receipt = store.completeCleanup(recovered);
            assertThat(store.findAllocation(shuffleId)).isEmpty();
            assertThat(receipt.convergedAtMs()).isEqualTo(scope(queryId).retiredAt);
            assertThat(receipt.uncertainWriteHandoff()).isFalse();
            try (var restarted = MetaShuffleStore.create(config())) {
                assertThatThrownBy(() -> restarted.register(registerCommand(
                        queryId, "late-after-object-cleanup", 2, System.currentTimeMillis() + 60_000)))
                        .isInstanceOf(SecurityException.class);
                assertThat(restarted.beginCleanup(command, renewed)).isEqualTo(receipt);
            }
        }
    }

    @Test
    void takesOverOnlyWithTheLiveDurableAnchorAndFencesTheOldOwner() throws Exception {
        String queryId = "anchor-takeover-query";
        seedAnchor(queryId);
        ExecutionOwnerIdentity forged = ExecutionOwnerIdentity.newBuilder()
                .setOwnerId("coordinator-2").setOwnerIncarnation("boot-2")
                .setFencingToken(2).build();
        try (MetaShuffleStore store = MetaShuffleStore.create(config())) {
            RegisterCommand original = registerCommand(queryId, "anchor-takeover-shuffle", 1,
                    System.currentTimeMillis() + 60_000);
            store.register(original);

            assertThatThrownBy(() -> store.register(new RegisterCommand(
                    original.requestedShuffleId(), queryId, 2, 2, forged,
                    new AllocationShape(4, 1, ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 2, 2, 1)),
                    System.currentTimeMillis() + 60_000)))
                    .isInstanceOf(SecurityException.class)
                    .hasMessageContaining("shuffle authority denied");

            var successor = takeOver(queryId);
            assertThatThrownBy(() -> store.requireLiveOwner(queryId, owner()))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> store.read(original.requestedShuffleId()))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> store.register(original))
                    .isInstanceOf(SecurityException.class);

            store.recoverCleanupAccess(queryId, successor,
                    System.currentTimeMillis() + 60_000);
            assertThat(store.readRetiring(original.requestedShuffleId()).allocation().owner())
                    .isEqualTo(owner());
            assertThatThrownBy(() -> store.beginCleanup(
                    new CleanupCommand(queryId, owner()),
                    lease("old-cleaner")))
                    .isInstanceOf(SecurityException.class);
            var plan = claimCleanup(store, new CleanupCommand(queryId, successor),
                    lease("new-cleaner"));
            store.completeCleanup(plan);
        }
    }

    @Test
    void writeReservationFencesCleanupUntilObjectWriteHasSettled() throws Exception {
        String queryId = "write-intent-query";
        String shuffleId = "write-intent-shuffle";
        seedAnchor(queryId);
        try (MetaShuffleStore store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(queryId, shuffleId, 1, System.currentTimeMillis() + 60_000));
            TaskAttemptId producer = TaskAttemptId.newBuilder()
                    .setQueryOrJobId(queryId).setStageId(1).setPlanEpoch(2)
                    .setPartitionId(0).setAttemptId(0).setFencingToken(1)
                    .setTaskId("write-intent-producer").setControlEpoch(1)
                    .setExecutionOwner(owner()).setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
            permit(store, shuffleId, producer);
            var reservation = store.batchStore().openWriteWindow(shuffleId, producer, 300_000);
            assertThatThrownBy(() -> store.beginCleanup(
                    new CleanupCommand(queryId, owner()),
                    lease("first-cleaner")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("still protected");
            assertThatThrownBy(() -> store.batchStore().openWriteWindow(shuffleId, producer, 300_000))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("not writable");
            var successor = takeOver(queryId);
            long renewedUntil = System.currentTimeMillis() + 60_000;
            store.recoverCleanupAccess(queryId, successor, renewedUntil);
            store.renewAccess(queryId, "", successor, renewedUntil);
            assertThatThrownBy(() -> store.renewAccess(queryId, shuffleId, successor, renewedUntil))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("not active");
            assertThatThrownBy(() -> store.beginCleanup(new CleanupCommand(queryId, successor),
                    lease("waiting-successor")))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("still protected");
            store.batchStore().settleWriteWindow(reservation, shuffleId, producer);
            var plan = claimCleanup(store, new CleanupCommand(queryId, successor),
                    lease("second-cleaner"));
            store.completeCleanup(plan);
        }
    }

    @Test
    void cleanupDefersTombstoningAnExpiredWindowWhileAnotherUploadIsProtected() throws Exception {
        String query = "mixed-write-reservations-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 60_000));
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
            permit(store, shuffle, producer);
            var expired = store.batchStore().openWriteWindow(shuffle, producer, 50);
            var active = store.batchStore().openWriteWindow(shuffle, producer, 120_000);
            expireWindow(store, shuffle, UUID.fromString(expired.reservation()));

            var cleanup = new CleanupCommand(query, owner());
            var lease = lease("mixed-reservation-cleaner");
            assertThatThrownBy(() -> store.beginCleanup(cleanup, lease))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("still protected");
            assertThat(hasTombstone(shuffle)).isFalse();

            store.batchStore().settleWriteWindow(active, shuffle, producer);
            var plan = claimCleanup(store, cleanup, lease);
            assertThat(hasTombstone(shuffle)).isTrue();
            assertThat(store.claimUncertainSweep(UUID.randomUUID().toString(), 300_000)).isEmpty();
            store.completeCleanup(plan);
            assertRetiredSweepState(shuffle);
        }
    }

    @Test
    void terminalIntentFencesLateRegistrationEvenWithoutShuffleScope() throws Exception {
        String queryId = "terminal-before-register-query";
        seedAnchor(queryId);
        assertThat(authority.seal(queryId, owner().getFencingToken())).isFalse();
        try (var store = MetaShuffleStore.create(config())) {
            assertThatThrownBy(() -> store.register(registerCommand(
                    queryId, "terminal-before-register-shuffle", 1, System.currentTimeMillis() + 60_000)))
                    .isInstanceOf(SecurityException.class)
                    .hasMessageContaining("shuffle authority denied");
            try (var restarted = MetaShuffleStore.create(config())) {
                assertThatThrownBy(() -> restarted.register(registerCommand(
                        queryId, "late-after-cleanup-shuffle", 1, System.currentTimeMillis() + 60_000)))
                        .isInstanceOf(SecurityException.class);
                assertThat(restarted.findAllocation("terminal-before-register-shuffle")).isEmpty();
            }
            retire(queryId);
        }
    }

    private static CleanupPlan claimCleanup(MetaShuffleStore store, CleanupCommand command, CleanupLease lease) {
        var start = store.beginCleanup(command, lease);
        assertThat(start).isInstanceOf(CleanupPlan.class);
        return (CleanupPlan) start;
    }

    private static Long cleanupConvergedAt(String query) throws Exception {
        long retired = scope(query).retiredAt;
        return retired == 0 ? null : retired;
    }

    @Test
    void crashExpiredWriteIsTombstonedAndLateObjectsAreSweptAfterRestart() throws Exception {
        String queryId = "uncertain-write-query";
        String shuffleId = "uncertain-write-shuffle";
        String objectKey = shuffleId + "/late.bin";
        byte[] late = "late".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] manifestDigest = ShuffleChecksums.sha256(late);
        String manifestKey = ShufflePartitionManifest.objectKey(shuffleId, manifestDigest);
        seedAnchor(queryId);
        Harness first = openHarness();
        var registration = first.engine.register(RegisterShuffleRequest.newBuilder()
                .setQueryId(queryId).setShuffleId(shuffleId).setStageId(1)
                .setNumPartitions(1).setProtocol(CanonicalProtocolIdentity.current())
                .setPlanEpoch(2).setExecutionOwner(owner())
                .setExpectedProducerPartitions(1)
                .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                        ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 1, 2, 1)))
                .build());
        TaskAttemptId producer = TaskAttemptId.newBuilder()
                .setQueryOrJobId(queryId).setStageId(1).setPlanEpoch(2)
                .setPartitionId(0).setAttemptId(0).setFencingToken(1)
                .setTaskId("uncertain-producer").setControlEpoch(1)
                .setExecutionOwner(owner()).setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        UUID manifestReservation;
        try (MetaShuffleStore store = MetaShuffleStore.create(config())) {
            permit(store, shuffleId, producer);
            store.batchStore().openWriteWindow(shuffleId, producer, 50);
            manifestReservation = UUID.fromString(store.beginManifestWrite(
                    store.findAllocation(shuffleId).orElseThrow(), manifestKey, 50));
            assertThatThrownBy(() -> first.engine.cleanup(CleanupRequest.newBuilder()
                    .setQueryId(queryId).setExecutionOwner(owner())
                    .setAccessCapability(registration.getCleanupCapability()).build()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("still protected");
        }
        first.engine.close();
        expireWriteReservations(shuffleId, 2);
        Harness restarted = openHarness();
        var cleanupRequest = CleanupRequest.newBuilder()
                .setQueryId(queryId).setExecutionOwner(owner())
                .setAccessCapability(registration.getCleanupCapability()).build();
        var receipt = restarted.engine.cleanup(cleanupRequest);
        assertThat(receipt.getUncertainWriteHandoff()).isTrue();
        assertThat(writeReservations(shuffleId))
                .as("scope removal preserves both unresolved write participants")
                .isEqualTo(2);
        assertThat(restarted.engine.cleanup(cleanupRequest)).isEqualTo(receipt);
        assertThat(restarted.engine.sweepUncertainWritePrefixes(1)).isEqualTo(1);
        try (S3Client client = s3Client()) {
            client.putObject(PutObjectRequest.builder().bucket(BUCKET).key("integration/" + objectKey).build(),
                    RequestBody.fromBytes(late));
            ShuffleStorageFixture.open(client, BUCKET, "integration")
                    .putManifestNode(manifestKey, late, manifestDigest, manifestReservation);
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + shuffleId + "/").build()).contents()).hasSize(2);
        }
        makeUncertainSweepDue(shuffleId);
        assertThat(restarted.engine.sweepUncertainWritePrefixes(1)).isEqualTo(1);
        assertThat(writeReservations(shuffleId))
                .as("the listed exact manifest settles, while a producer window still has an unknown outcome")
                .isOne();
        try (S3Client client = s3Client()) {
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + shuffleId + "/").build()).contents()).isEmpty();
        }
        restarted.engine.close();
        String freshQueryId = "uncertain-write-new-query";
        seedAnchor(freshQueryId);
        try (MetaShuffleStore store = MetaShuffleStore.create(config())) {
            assertThatThrownBy(() -> store.register(registerCommand(
                    freshQueryId, shuffleId, 1, System.currentTimeMillis() + 60_000)))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            assertThat(store.findAllocation(shuffleId)).isEmpty();
        }
        assertRetiredSweepState(shuffleId);
    }

    @Test
    void exactLateWriteAcknowledgementsRequireOneMorePhysicalSweep() throws Exception {
        String queryId = "uncertain-ack-" + UUID.randomUUID();
        String shuffleId = "shuffle-" + queryId;
        String manifestKey = ShufflePartitionManifest.objectKey(shuffleId, new byte[32]);
        seedAnchor(queryId);
        try (var engine = openHarness().engine;
                var store = MetaShuffleStore.create(config());
                var client = s3Client()) {
            var registered = engine.register(registration().toBuilder()
                    .setQueryId(queryId).setShuffleId(shuffleId)
                    .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                            ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 1, 2, 1))).build());
            var producer = attempt(0, 1).toBuilder().setQueryOrJobId(queryId).build();
            permit(store, shuffleId, producer);
            var grant = store.batchStore().openWriteWindow(shuffleId, producer, 50);
            var manifest = store.beginManifestWrite(
                    store.findAllocation(shuffleId).orElseThrow(), manifestKey, 50);
            expireWriteReservations(shuffleId, 2);
            var cleanup = CleanupRequest.newBuilder().setQueryId(queryId)
                    .setExecutionOwner(owner()).setAccessCapability(registered.getCleanupCapability()).build();
            var receipt = engine.cleanup(cleanup);
            assertThat(receipt.getUncertainWriteHandoff()).isTrue();
            assertThat(writeReservations(shuffleId)).isEqualTo(2);

            long beforeClaim = revision(queryId);
            String sweeper = UUID.randomUUID().toString();
            assertThat(store.claimUncertainSweep(sweeper, 300_000)).contains(shuffleId);
            assertThat(revision(queryId)).isEqualTo(beforeClaim + 2);
            var objectStorage = ShuffleStorageFixture.open(client, BUCKET, "integration");
            var page = objectStorage.listVersions(shuffleId + "/", 100);
            assertThat(page.truncated()).isFalse();
            assertThat(page.versions()).isEmpty();
            String batchKey = new BatchIdentity(shuffleId, 0, producer.getAttemptId(), 0, 0).objectKey();
            for (String key : List.of(batchKey, manifestKey)) {
                client.putObject(PutObjectRequest.builder().bucket(BUCKET).key("integration/" + key).build(),
                        RequestBody.fromBytes(new byte[] {1, 2, 3}));
            }

            assertThatThrownBy(() -> store.batchStore().settleWriteWindow(
                    grant, shuffleId, producer.toBuilder().setAttemptId(1).build()))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> store.settleManifestWrite(manifest, shuffleId, manifestKey + ".wrong"))
                    .isInstanceOf(SecurityException.class);
            assertThat(writeReservations(shuffleId)).isEqualTo(2);

            store.batchStore().settleWriteWindow(grant, shuffleId, producer);
            assertThatThrownBy(() -> store.settleManifestWrite(manifest, shuffleId, manifestKey))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("expired");
            assertThat(writeReservations(shuffleId)).isZero();
            store.completeUncertainSweep(shuffleId, sweeper, 30_000);
            // Both acknowledgements arrived after this sweep had already listed the prefix.
            assertThat(isUncertainSweepScheduled(shuffleId)).isTrue();
            makeUncertainSweepDue(shuffleId);
            assertThat(engine.sweepUncertainWritePrefixes(1)).isOne();
            assertThat(client.listObjectsV2(ListObjectsV2Request.builder().bucket(BUCKET)
                    .prefix("integration/" + shuffleId + "/").build()).contents()).isEmpty();
            assertThat(isUncertainSweepScheduled(shuffleId)).isFalse();
            assertThat(engine.sweepUncertainWritePrefixes(1)).isZero();
            assertThat(engine.cleanup(cleanup)).isEqualTo(receipt);

            String nextQuery = "after-final-sweep-" + UUID.randomUUID();
            seedAnchor(nextQuery);
            assertThatThrownBy(() -> store.register(registerCommand(nextQuery, shuffleId, 1, System.currentTimeMillis() + 60_000)))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("shuffle authority denied");
            assertThat(store.findAllocation(shuffleId)).isEmpty();
        } finally {
            assertRetiredSweepState(shuffleId);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void visibleManifestWriteSettlesOnlyItsOwnReservation(boolean beforeScopeRemoval) throws Exception {
        String queryId = "visible-manifest-" + UUID.randomUUID();
        String shuffleId = "shuffle-" + queryId;
        byte[] content = queryId.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] digest = ShuffleChecksums.sha256(content);
        String key = ShufflePartitionManifest.objectKey(shuffleId, digest);
        seedAnchor(queryId);
        try (var engine = openHarness().engine;
                var store = MetaShuffleStore.create(config());
                var client = s3Client()) {
            var registered = engine.register(registration().toBuilder()
                    .setQueryId(queryId).setShuffleId(shuffleId)
                    .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                            ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 1, 2, 1))).build());
            var allocation = store.findAllocation(shuffleId).orElseThrow();
            UUID first = UUID.fromString(store.beginManifestWrite(allocation, key, 50));
            UUID second = UUID.fromString(store.beginManifestWrite(allocation, key, 50));
            expireWriteReservations(shuffleId, 2);
            var objects = ShuffleStorageFixture.open(client, BUCKET, "integration");
            if (beforeScopeRemoval) {
                objects.putManifestNode(key, content, digest, first);
            }
            var receipt = engine.cleanup(CleanupRequest.newBuilder().setQueryId(queryId)
                    .setExecutionOwner(owner()).setAccessCapability(registered.getCleanupCapability()).build());
            assertThat(receipt.getUncertainWriteHandoff()).isTrue();
            if (!beforeScopeRemoval) {
                assertThat(writeReservations(shuffleId)).isEqualTo(2);
                objects.putManifestNode(key, content, digest, first);
                assertThat(engine.sweepUncertainWritePrefixes(1)).isOne();
            }
            assertThat(writeReservations(shuffleId)).isOne();
            assertThat(objects.listVersions(shuffleId + "/", 10).versions()).isEmpty();
            assertThat(isUncertainSweepScheduled(shuffleId)).isTrue();

            // A second PUT for the same content-addressed key can arrive after the first version was deleted.
            objects.putManifestNode(key, content, digest, second);
            makeUncertainSweepDue(shuffleId);
            assertThat(engine.sweepUncertainWritePrefixes(1)).isOne();
            assertThat(writeReservations(shuffleId)).isZero();
            assertThat(objects.listVersions(shuffleId + "/", 10).versions()).isEmpty();
            assertThat(isUncertainSweepScheduled(shuffleId)).isTrue();
            makeUncertainSweepDue(shuffleId);
            assertThat(engine.sweepUncertainWritePrefixes(1)).isOne();
            assertThat(isUncertainSweepScheduled(shuffleId)).isFalse();
        } finally {
            assertRetiredSweepState(shuffleId);
        }
    }

    private static void expireWriteReservations(String shuffle, int expected) throws Exception {
        try (var store = MetaShuffleStore.create(config())) {
            var selected = store.readRetiring(shuffle);
            assertThat(MetaShuffleBatches.inventory(selected).windows).hasSize(expected);
            long deadline = MetaShuffleBatches.recoveryAfter(selected.batches());
            awaitCondition(() -> store.readRetiring(shuffle).nowMs() >= deadline);
        }
    }

    private static void expireWindow(MetaShuffleStore store, String shuffle, UUID id) throws Exception {
        var original = MetaShuffleBatches.inventory(store.read(shuffle)).windows.get(id);
        awaitCondition(() -> store.read(shuffle).nowMs() >= original.recoveryAfter());
    }

    private static void makeUncertainSweepDue(String shuffle) throws Exception {
        try (var store = MetaShuffleStore.create(config())) {
            var cut = store.scope(store.readRetired(shuffle).allocation().identity().queryId());
            var item = cut.items.get(shuffle);
            assertThat(item.sweepDue).isPositive();
            item.sweepDue = cut.now - 1;
            cut.publish(store.client, 6, null, cut.now + 60_000);
        }
    }

    private static boolean isUncertainSweepScheduled(String shuffle) throws Exception {
        var cut = scopeFor(shuffle);
        return cut.uncertain && cut.items.get(shuffle).sweepDue > 0;
    }

    @Test
    void uncertainSweepLeaseFencesCompetingServiceInstances() throws Exception {
        String shuffleId = "uncertain-lease-" + UUID.randomUUID();
        String query = "uncertain-sweep-" + UUID.randomUUID();
        seedAnchor(query);
        try (var store = MetaShuffleStore.create(config())) {
            var allocation = store.register(registerCommand(query, shuffleId, 1, System.currentTimeMillis() + 60_000));
            // A sibling without a pending write must not consume the first sweep lease.
            store.register(registerCommand(query, "confirmed-" + shuffleId, 2, System.currentTimeMillis() + 60_000));
            store.beginManifestWrite(allocation, ShufflePartitionManifest.objectKey(shuffleId, new byte[32]), 50);
            expireWriteReservations(shuffleId, 1);
            var plan = claimCleanup(store, new CleanupCommand(query, owner()), lease("lease-test"));
            assertThat(store.completeCleanup(plan).uncertainWriteHandoff()).isTrue();
        }
        String firstOwner = UUID.randomUUID().toString();
        String secondOwner = UUID.randomUUID().toString();
        try (MetaShuffleStore first = MetaShuffleStore.create(config());
                MetaShuffleStore second = MetaShuffleStore.create(config())) {
            assertThat(first.claimUncertainSweep(firstOwner, 300_000))
                    .contains(shuffleId);
            assertThat(second.claimUncertainSweep(secondOwner, 300_000)).isEmpty();
            makeUncertainSweepDue(shuffleId);
            assertThat(second.claimUncertainSweep(secondOwner, 300_000))
                    .contains(shuffleId);
            assertThatThrownBy(() -> first.renewUncertainSweep(
                    shuffleId, firstOwner, 300_000))
                    .isInstanceOf(SecurityException.class);
            second.completeUncertainSweep(shuffleId, secondOwner, 30_000);
            assertThat(isUncertainSweepScheduled(shuffleId)).isTrue();
            assertThat(first.claimUncertainSweep(firstOwner, 300_000)).isEmpty();
        }
        assertRetiredSweepState(shuffleId);
    }

    @Test
    void rejectsShuffleServiceWithDifferentObjectNamespace() throws Exception {
        try (MetaShuffleStore first = MetaShuffleStore.create(config());
                MetaShuffleStore second = MetaShuffleStore.create(config())) {
            first.requireObjectNamespace(config().objectStorage());
            second.requireObjectNamespace(config().objectStorage());
            var configured = config().objectStorage();
            var wrong = new ShuffleServiceConfig.ObjectStorage(
                    configured.bucket(), "different-prefix", configured.region(),
                    configured.endpoint(), configured.pathStyleAccess(),
                    configured.replicationEnabled());
            var originalConfig = config();
            var different = new ShuffleServiceConfig(originalConfig.server(), originalConfig.meta(),
                    wrong, originalConfig.security(), originalConfig.limits());
            try (var foreign = MetaShuffleStore.create(different)) {
                assertThatThrownBy(() -> foreign.requireObjectNamespace(wrong))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("metadata conflict");
            }
            second.requireObjectNamespace(configured);
        }
    }

    @Test
    void originalReservationIdentityAndRecoveryFenceSurviveReopen() throws Exception {
        String query = "reservation-restart-" + UUID.randomUUID();
        String shuffle = "shuffle-" + query;
        seedAnchor(query);
        var task = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
        MetaShuffleLedger.Snapshot originalState;
        ShuffleBatchStore.WriteGrant reservation;
        try (var store = MetaShuffleStore.create(config())) {
            store.register(registerCommand(query, shuffle, 1, System.currentTimeMillis() + 60_000));
            permit(store, shuffle, task);
            reservation = store.batchStore().openWriteWindow(shuffle, task, 60_000);
            originalState = store.read(shuffle);
        }
        try (var reopened = MetaShuffleStore.create(config())) {
            var recovered = reopened.read(shuffle);
            assertThat(recovered.batches()).isEqualTo(originalState.batches());
            assertThat(MetaShuffleBatches.recoveryAfter(recovered.batches())).isGreaterThan(recovered.nowMs());
            assertThatThrownBy(() -> reopened.batchStore().settleWriteWindow(
                    reservation, shuffle, task.toBuilder().setControlEpoch(17).build()))
                    .isInstanceOf(SecurityException.class);
            assertThat(writeReservations(shuffle)).isOne();
            reopened.batchStore().settleWriteWindow(reservation, shuffle, task);
            assertThat(writeReservations(shuffle)).isZero();
        }
    }

    private static void assertRetiredSweepState(String shuffle) throws Exception {
        var scope = scopeFor(shuffle);
        assertThat(scope.retiredAt).isPositive();
        if (!scope.uncertain || scope.items.get(shuffle).sweepDue == 0) return;
        makeUncertainSweepDue(shuffle);
        try (var store = MetaShuffleStore.create(config())) {
            assertThat(store.claimUncertainSweep(UUID.randomUUID().toString(), 300_000)).contains(shuffle);
        }
    }

    private static RegisterCommand registerCommand(
            String queryId,
            String shuffleId,
            int stageId,
            long expiresAtMs) {
        return new RegisterCommand(shuffleId, queryId, stageId, 2, owner(),
                new AllocationShape(4, 1, ShuffleProducerSetChecksum.forContiguousPartitions(queryId, stageId, 2, 1)), expiresAtMs);
    }

    private static void finalizeEmptyShuffle(
            MetaShuffleStore store, String query, String shuffle, long expiresAt) {
        var registration = registerCommand(query, shuffle, 1, expiresAt);
        store.register(registration);
        var producer = attempt(0, 1).toBuilder().setQueryOrJobId(query).build();
        permit(store, shuffle, producer);
        store.batchStore().commitAttempt(new ShuffleServiceModel.CommitCommand(shuffle, producer, List.of()));
        publishEmptyManifest(store, shuffle);
    }

    private static void publishEmptyManifest(MetaShuffleStore store, String shuffle) {
        var current = store.findAllocation(shuffle).orElseThrow();
        var fence = new ShuffleServiceModel.FinalizeFence(current.identity().planEpoch(), current.owner(),
                current.shape().expectedProducerCount(), current.shape().producerSetChecksum(),
                current.metadataVersion());
        List<ShuffleServiceModel.PartitionPublication> partitions = new ArrayList<>();
        for (int partition = 0; partition < current.shape().partitionCount(); partition++) {
            var summary = new ShuffleServiceModel.FinalizedPartition(partition, 0, 0, -1,
                    ShufflePartitionManifestChecksum.accumulator().finish());
            partitions.add(new ShuffleServiceModel.PartitionPublication(summary, new byte[0]));
        }
        store.finalizeShuffle(new ShuffleServiceModel.FinalizeCommand(shuffle, fence, partitions));
    }

    private static ShuffleCustodyState scope(String query) throws Exception {
        try (var store = MetaShuffleStore.create(config())) {
            return store.scope(query);
        }
    }

    private static long revision(String query) throws Exception {
        return scope(query).scope.getRevision();
    }

    private static long protectedReaders(String query) throws Exception {
        return scope(query).pins.size();
    }

    private static long writeReservations(String shuffle) throws Exception {
        try (var store = MetaShuffleStore.create(config())) {
            return MetaShuffleBatches.inventory(store.readRetiring(shuffle)).windows.size();
        }
    }

    private static ShuffleCustodyState scopeFor(String shuffle) throws Exception {
        try (var store = MetaShuffleStore.create(config())) {
            return store.scope(store.readRetiring(shuffle).allocation().identity().queryId());
        }
    }

    private static boolean hasTombstone(String shuffle) throws Exception {
        return scopeFor(shuffle).uncertain;
    }

    private static void awaitCondition(Callable<Boolean> condition) throws Exception {
        var poller = Executors.newSingleThreadScheduledExecutor();
        var observed = new CompletableFuture<Void>();
        poller.scheduleWithFixedDelay(() -> {
            try {
                if (condition.call()) {
                    observed.complete(null);
                }
            } catch (Exception failure) {
                observed.completeExceptionally(failure);
            }
        }, 0, 20, TimeUnit.MILLISECONDS);
        try {
            observed.get(5, TimeUnit.SECONDS);
        } finally {
            poller.shutdownNow();
        }
    }

    private static byte[] sequencePayload(long sequence) {
        return ByteBuffer.allocate(Long.BYTES).putLong(sequence).array();
    }

    private static ExecutionOwnerIdentity identity(MetaShuffleAuthority.Owner selected) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(selected.ownerId())
                .setOwnerIncarnation(selected.ownerIncarnation()).setFencingToken(selected.fencingToken()).build();
    }

    private static void seedAnchor(String query) {
        original = identity(authority.acquire(query, Duration.ofSeconds(60)));
        assertThat(identity(authority.current(query))).isEqualTo(original);
    }

    private static ExecutionOwnerIdentity takeOver(String query) {
        return identity(authority.successor(query));
    }

    private static void retire(String query) {
        var retired = identity(authority.retire(query, owner().getFencingToken()));
        assertThat(retired).isEqualTo(owner());
    }

    private static CleanupLease lease(String actor) {
        long now = System.currentTimeMillis();
        return new CleanupLease(actor, now, now + 60_000);
    }

    private static void expireCleanupLease(MetaShuffleStore store, String query) {
        var cut = store.scope(query);
        assertThat(cut.leaseUntil).isGreaterThan(cut.now);
        long deadline = cut.leaseUntil;
        cut.leaseUntil = cut.now - 1;
        cut.publish(store.client, 4, null, deadline);
    }

    private static void permit(MetaShuffleStore store, String id, TaskAttemptId task) {
        store.renewTaskAccess(id, owner(), System.currentTimeMillis() + 60_000, task,
                org.pangrova.shuffle.security.enums.CapabilityOperation.WRITE, true);
    }

    private static void acceptAndCommit(
            Harness harness,
            org.pangrova.protocol.v2.shuffle.RegisterShuffleResponse registration,
            TaskAttemptId attempt,
            byte[] payload) {
        accept(harness, registration, attempt, payload);
        harness.engine.commit(commitRequest(harness, registration, attempt, payload, 7));
    }

    private static void accept(
            Harness harness,
            org.pangrova.protocol.v2.shuffle.RegisterShuffleResponse registration,
            TaskAttemptId attempt,
            byte[] payload) {
        byte[] checksum = ShuffleChecksums.sha256(payload);
        acceptSingle(harness.engine, new CompleteWriteBatch(registration.getShuffleId(), 0, 0,
                7, attempt, taskGrant(harness, registration, attempt,
                        org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation
                                .SHUFFLE_ACCESS_OPERATION_WRITE), ByteString.copyFrom(payload), checksum));
    }

    private static void acceptSingle(ShuffleServiceEngine engine, CompleteWriteBatch batch) {
        try (var writer = engine.writeSession(() -> false)) {
            writer.accept(batch);
            writer.finish();
        }
    }

    private static CommitProducerAttemptRequest commitRequest(
            Harness harness,
            org.pangrova.protocol.v2.shuffle.RegisterShuffleResponse registration,
            TaskAttemptId attempt,
            byte[] payload,
            long rows) {
        byte[] manifest = manifest(payload, rows);
        var summary = PartitionCommitSummary.newBuilder().setPartitionId(0)
                .setExpectedLastSequence(0).setTotalBytes(payload.length)
                .setTotalBatches(1).setTotalRows(rows)
                .setOutputChecksum(ShuffleChecksums.protocol(manifest)).build();
        return CommitProducerAttemptRequest.newBuilder()
                .setShuffleId(registration.getShuffleId()).setProducerAttempt(attempt)
                .addPartitions(summary).setAccessCapability(taskGrant(harness,
                        registration, attempt, org.pangrova.protocol.v2.shuffle
                                .ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE))
                .build();
    }

    private static org.pangrova.protocol.v2.ShuffleAccessCapability taskGrant(
            Harness harness,
            org.pangrova.protocol.v2.shuffle.RegisterShuffleResponse registration,
            TaskAttemptId attempt,
            org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation operation) {
        return harness.engine.renewAccess(org.pangrova.protocol.v2.shuffle
                .RenewAccessRequest.newBuilder()
                .setOperation(operation).setShuffleId(registration.getShuffleId())
                .setExecutionOwner(owner()).setTaskAttempt(attempt).build(), true)
                .getAccessCapability();
    }

    private static byte[] manifest(byte[] payload, long rows) {
        return ShufflePartitionManifestChecksum.accumulator()
                .add(0, payload.length, rows, ShuffleChecksums.sha256(payload))
                .finishNonEmpty();
    }

    private static RegisterShuffleRequest registration() {
        return RegisterShuffleRequest.newBuilder().setQueryId("query-1").setStageId(1)
                .setNumPartitions(1).setShuffleId("restart-fence-shuffle")
                .setProtocol(CanonicalProtocolIdentity.current()).setPlanEpoch(2)
                .setExecutionOwner(owner()).setExpectedProducerPartitions(1)
                .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(producerChecksum()))
                .build();
    }

    private static TaskAttemptId attempt(int attemptId, long fence) {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query-1").setStageId(1)
                .setPartitionId(0).setPlanEpoch(2).setAttemptId(attemptId)
                .setFencingToken(fence).setTaskId("producer-" + attemptId)
                .setControlEpoch(fence).setExecutionOwner(owner()).setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
    }

    private static TaskAttemptId consumerAttempt() {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query-1").setStageId(2)
                .setPartitionId(0).setPlanEpoch(2).setAttemptId(0).setFencingToken(30)
                .setTaskId("consumer").setControlEpoch(30).setExecutionOwner(owner()).setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
    }

    private static ExecutionOwnerIdentity owner() {
        return java.util.Objects.requireNonNull(original);
    }

    private static byte[] producerChecksum() {
        return ShuffleProducerSetChecksum.forContiguousPartitions("query-1", 1, 2, 1);
    }

    private static Harness openHarness() {
        try {
            ShuffleServiceConfig config = config();
            MetaShuffleStore store = MetaShuffleStore.create(config);
            FilesystemShuffleStorage objects = ShuffleStorageFixture.open(
                    s3Client(), BUCKET, "integration");
            ShuffleServiceEngine engine = new ShuffleServiceEngine(config, store,
                    store.batchStore(), objects,
                    ShuffleCapabilityAuthority.testing(SECRET), Clock.systemUTC());
            return new Harness(engine);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static ShuffleServiceConfig config() {
        return new ShuffleServiceConfig(
                new ShuffleServiceConfig.Server(7443, "shuffle", "shuffle",
                        List.of(new ShuffleServiceConfig.Endpoint(
                                "shuffle", 7443, "shuffle", 0, -1))),
                ShuffleMetaDeployment.config(authority.deployment()),
                new ShuffleServiceConfig.ObjectStorage(BUCKET, "integration", "us-east-1",
                        minioEndpoint(), true, false),
                new ShuffleServiceConfig.Security(leaf.certificateChain(), leaf.privateKey(),
                        authority.trust(), Path.of("secret"), List.of("coordinator"),
                        Duration.ofHours(1)),
                new ShuffleServiceConfig.Limits(1024, 1024 * 1024,
                        3 * 1024 * 1024, 4, 4, 16));
    }

    private static S3Client s3Client() {
        return s3ClientBuilder().build();
    }

    private static S3ClientBuilder s3ClientBuilder() {
        return S3Client.builder().endpointOverride(minioEndpoint())
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true).build());
    }

    private static URI minioEndpoint() {
        return URI.create("http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000));
    }

    private static final class WriteRpc implements AutoCloseable {
        private final CanonicalShuffleGrpcServer transport;
        private final Server server;
        private final ManagedChannel channel;
        private final CompletableFuture<WriteBatchResponse> terminal = new CompletableFuture<>();
        private ClientCallStreamObserver<WriteBatchRequest> requests;
        private long nextSequence;

        private WriteRpc(ShuffleServiceEngine engine) throws Exception {
            transport = new CanonicalShuffleGrpcServer(engine, config().limits());
            server = ServerBuilder.forPort(0).addService(transport).build().start();
            channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
            ShuffleServiceGrpc.newStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS).writeBatch(
                    new ClientResponseObserver<WriteBatchRequest, WriteBatchResponse>() {
                        private WriteBatchResponse acknowledgement;

                        @Override
                        public void beforeStart(ClientCallStreamObserver<WriteBatchRequest> stream) {
                            requests = stream;
                        }

                        @Override
                        public void onNext(WriteBatchResponse response) {
                            if (acknowledgement != null) {
                                terminal.completeExceptionally(new AssertionError("duplicate write acknowledgement"));
                            }
                            acknowledgement = response;
                        }

                        @Override
                        public void onError(Throwable failure) {
                            terminal.completeExceptionally(failure);
                        }

                        @Override
                        public void onCompleted() {
                            if (acknowledgement == null) {
                                terminal.completeExceptionally(new AssertionError("missing write acknowledgement"));
                            } else {
                                terminal.complete(acknowledgement);
                            }
                        }
                    });
        }

        static WriteRpc open(ShuffleServiceEngine engine) throws Exception {
            return new WriteRpc(engine);
        }

        void send(CompleteWriteBatch batch) {
            send(batch, 1);
        }

        void send(CompleteWriteBatch batch, int chunkCount) {
            var batchChecksum = ShuffleChecksums.protocol(batch.checksum());
            var bytes = batch.canonicalBytes();
            for (int index = 0; index < chunkCount; index++) {
                var chunk = bytes.substring(bytes.size() * index / chunkCount, bytes.size() * (index + 1) / chunkCount);
                var chunkChecksum = ShuffleChecksums.protocol(ShuffleChecksums.sha256(chunk.toByteArray()));
                requests.onNext(WriteBatchRequest.newBuilder().setShuffleId(batch.shuffleId())
                        .setProducerAttempt(batch.attempt()).setPartitionId(batch.outputPartitionId())
                        .setStreamSequence(nextSequence++).setRowCount(batch.rowCount())
                        .setCodec(CompressionCodec.COMPRESSION_CODEC_NONE).setUncompressedSize(batch.canonicalSize())
                        .setAccessCapability(batch.capability())
                        .setChunk(BatchChunk.newBuilder().setBatchSequence(batch.batchSequence()).setChunkIndex(index)
                                .setChunkCount(chunkCount).setBatchSizeBytes(batch.canonicalSize()).setData(chunk)
                                .setBatchChecksum(batchChecksum).setChunkChecksum(chunkChecksum)).build());
            }
        }

        WriteBatchResponse finish() throws Exception {
            requests.onCompleted();
            return terminal.get(10, TimeUnit.SECONDS);
        }

        void cancel() {
            requests.cancel("test consumer cancelled the producer RPC", null);
        }

        @Override
        public void close() throws InterruptedException {
            try {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            } finally {
                transport.close();
            }
        }
    }

    private record Harness(ShuffleServiceEngine engine) {}
}
