package org.pangrova.shuffle.server;

import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.shuffle.checksum.ShuffleChecksums;

import java.net.URI;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.shuffle.RegisterShuffleRequest;
import org.pangrova.protocol.v2.shuffle.RenewAccessRequest;
import org.pangrova.protocol.v2.shuffle.ShuffleAccessOperation;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.security.CapabilityScope;
import org.pangrova.shuffle.security.ShuffleCapabilityAuthority;
import org.pangrova.shuffle.security.enums.CapabilityOperation;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Authenticated MetaServer authority coverage for canonical v2 capability renewal. */
@Tag("integration")
class ShuffleAccessRenewalIntegrationTest {
    private static final byte[] SECRET = new byte[32];
    private static ShuffleOwnerFixture fixture;
    private ExecutionOwnerIdentity owner;
    private ExecutionOwnerIdentity successor;
    private String queryId;
    private String shuffleId;
    private MetaShuffleStore store;
    private ShuffleServiceEngine engine;
    private ShuffleCapabilityAuthority authority;

    @BeforeAll
    static void deploy(@TempDir Path work) throws Exception {
        fixture = new ShuffleOwnerFixture(work);
    }

    @AfterAll
    static void release() throws Exception {
        if (fixture != null) fixture.close();
    }

    @BeforeEach
    void setUp() throws Exception {
        successor = null;
        String identity = UUID.randomUUID().toString();
        queryId = "renew-" + identity;
        shuffleId = "shuffle-" + identity;
        owner = fixture.acquire(queryId);
        store = fixture.connect();
        authority = ShuffleCapabilityAuthority.testing(SECRET);
        engine = new ShuffleServiceEngine(fixture.config, store, store.batchStore(),
                ShuffleStorageFixture.open(s3Client(), "unused", "renewal"),
                authority, Clock.systemUTC());
        engine.register(registration());
    }

    @AfterEach
    void tearDown() {
        if (engine != null) engine.close();
    }

    @Test
    void renewsBeforeExpiryOnlyForMatchingAttemptAndLiveOwner() throws Exception {
        RenewAccessRequest grant = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE)
                .setShuffleId(shuffleId).setExecutionOwner(owner())
                .setTaskAttempt(attempt()).build();
        assertThatThrownBy(() -> engine.renewAccess(grant, false))
                .isInstanceOf(SecurityException.class);
        var granted = engine.renewAccess(grant, true).getAccessCapability();
        authority.verify(granted, CapabilityScope.forTask(
                CapabilityOperation.WRITE, shuffleId, owner(), attempt()),
                System.currentTimeMillis());
        var previous = authority.issue(CapabilityScope.forTask(
                CapabilityOperation.WRITE, shuffleId, owner(), attempt()),
                System.currentTimeMillis() + 10_000L);
        RenewAccessRequest request = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE)
                .setShuffleId(shuffleId).setExecutionOwner(owner())
                .setTaskAttempt(attempt()).setPreviousCapability(previous).build();

        var renewed = engine.renewAccess(request, false).getAccessCapability();
        assertThat(renewed.getExpiresAtEpochMs())
                .isGreaterThan(previous.getExpiresAtEpochMs());
        authority.verify(renewed, CapabilityScope.forTask(
                CapabilityOperation.WRITE, shuffleId, owner(), attempt()),
                System.currentTimeMillis());
        assertThat(store.findAllocation(shuffleId).orElseThrow().capabilityExpiresAtMs())
                .isGreaterThanOrEqualTo(renewed.getExpiresAtEpochMs());

        var stagePrevious = authority.issue(CapabilityScope.forShuffle(
                CapabilityOperation.WRITE, shuffleId, owner()),
                System.currentTimeMillis() + 10_000L);
        RenewAccessRequest coordinatorReissue = request.toBuilder()
                .clearTaskAttempt().setPreviousCapability(stagePrevious).build();
        assertThatThrownBy(() -> engine.renewAccess(coordinatorReissue, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(engine.renewAccess(coordinatorReissue, true)
                .getAccessCapability().getExpiresAtEpochMs())
                .isGreaterThan(previous.getExpiresAtEpochMs());
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setPreviousCapability(stagePrevious).build(), false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(grant.toBuilder()
                .setPreviousCapability(stagePrevious).build(), true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ)
                .build(), false)).isInstanceOf(SecurityException.class)
                .hasMessageContaining("scope");
        String otherShuffle = shuffleId + "-other";
        engine.register(registration().toBuilder().setStageId(2)
                .setShuffleId(otherShuffle)
                .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                        ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 2, 2, 1)))
                .build());
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setShuffleId(otherShuffle)
                .setTaskAttempt(attempt().toBuilder().setStageId(2))
                .build(), false)).isInstanceOf(SecurityException.class)
                .hasMessageContaining("scope");

        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setTaskAttempt(attempt().toBuilder().setTaskId("other-task"))
                .build(), false)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setTaskAttempt(attempt().toBuilder().setControlEpoch(99))
                .build(), false)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setTaskAttempt(attempt().toBuilder().setQueryOrJobId("other"))
                .build(), false)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setExecutionOwner(successor()).build(), false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> engine.renewAccess(request.toBuilder()
                .setPreviousCapability(previous.toBuilder()
                        .setToken(com.google.protobuf.ByteString.copyFromUtf8("forged")))
                .build(), false)).isInstanceOf(SecurityException.class);

        successor = ShuffleOwnerFixture.identity(fixture.authority.successor(queryId));
        assertThatThrownBy(() -> engine.renewAccess(request, false))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("shuffle authority denied");
    }

    @Test
    void rejectsMalformedShuffleIdsBeforeAccessLookup() {
        RenewAccessRequest request = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_WRITE)
                .setShuffleId("../other-shuffle").setExecutionOwner(owner())
                .setTaskAttempt(attempt()).build();
        assertThatThrownBy(() -> engine.renewAccess(request, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shuffle id is invalid");
    }

    @Test
    void rejectsExpiredPreviousCapabilityAndWorkerControlRenewal() throws Exception {
        var previous = authority.issue(CapabilityScope.forTask(
                CapabilityOperation.READ, shuffleId, owner(), attempt()),
                System.currentTimeMillis() + 1_000L);
        RenewAccessRequest read = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ)
                .setShuffleId(shuffleId).setExecutionOwner(owner())
                .setTaskAttempt(attempt()).setPreviousCapability(previous).build();
        MetaShuffleStore futureStore = fixture.connect();
        try (ShuffleServiceEngine future = new ShuffleServiceEngine(fixture.config, futureStore,
                futureStore.batchStore(), ShuffleStorageFixture.open(s3Client(),
                        "unused", "renewal"), authority,
                Clock.offset(Clock.systemUTC(), Duration.ofSeconds(2)))) {
            assertThatThrownBy(() -> future.renewAccess(read, false))
                    .isInstanceOf(SecurityException.class)
                    .hasMessageContaining("expired");
        }
        assertThatThrownBy(() -> engine.renewAccess(RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_FINALIZE)
                .setShuffleId(shuffleId).setExecutionOwner(owner()).build(), false))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("Coordinator mTLS");
    }

    @Test
    void grantsConsumerFromAnotherStageAndEpochButNotAnotherTask() {
        TaskAttemptId consumer = attempt().toBuilder().setStageId(9)
                .setPlanEpoch(12).setTaskId("consumer-task").build();
        RenewAccessRequest grant = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_READ)
                .setShuffleId(shuffleId).setExecutionOwner(owner())
                .setTaskAttempt(consumer).build();
        var capability = engine.renewAccess(grant, true).getAccessCapability();
        authority.verify(capability, CapabilityScope.forTask(
                CapabilityOperation.READ, shuffleId, owner(), consumer),
                System.currentTimeMillis());
        assertThatThrownBy(() -> engine.renewAccess(grant.toBuilder()
                .setPreviousCapability(capability)
                .setTaskAttempt(consumer.toBuilder().setTaskId("other"))
                .build(), false)).isInstanceOf(SecurityException.class);
    }

    @Test
    void coordinatorRecoversControlCapabilitiesAfterFencedTakeover() throws Exception {
        successor = ShuffleOwnerFixture.identity(fixture.authority.successor(queryId));
        RenewAccessRequest finalize = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_FINALIZE)
                .setShuffleId(shuffleId).setExecutionOwner(successor()).build();
        assertThatThrownBy(() -> engine.renewAccess(finalize, false))
                .isInstanceOf(SecurityException.class);
        var renewed = engine.renewAccess(finalize, true).getAccessCapability();
        authority.verify(renewed, CapabilityScope.forShuffle(
                CapabilityOperation.FINALIZE, shuffleId, successor()),
                System.currentTimeMillis());
        assertThat(store.findAllocation(shuffleId).orElseThrow().owner())
                .isEqualTo(successor());

        RenewAccessRequest cleanup = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                .setQueryId(queryId).setExecutionOwner(successor()).build();
        var cleanupCapability = engine.renewAccess(cleanup, true).getAccessCapability();
        authority.verify(cleanupCapability, CapabilityScope.forQuery(queryId, successor()),
                System.currentTimeMillis());
    }

    @Test
    void cleanupCapabilityWaitsForTheCurrentSuccessorsPredecessorExitProof() throws Exception {
        fixture.authority.yieldOwner(queryId);
        var cleanup = RenewAccessRequest.newBuilder()
                .setOperation(ShuffleAccessOperation.SHUFFLE_ACCESS_OPERATION_CLEANUP)
                .setQueryId(queryId).setExecutionOwner(successor()).build();
        assertThatThrownBy(() -> engine.renewAccess(cleanup, true)).isInstanceOf(SecurityException.class);
        assertThat(store.activeIds(queryId)).containsExactly(shuffleId);
        successor = ShuffleOwnerFixture.identity(fixture.authority.successor(queryId));
        var afterDrain = cleanup.toBuilder().setExecutionOwner(successor).build();
        var capability = engine.renewAccess(afterDrain, true).getAccessCapability();
        authority.verify(capability, CapabilityScope.forQuery(queryId, successor()), System.currentTimeMillis());
    }

    @Test
    void stopsAnAlreadyOpenedReadAtTheNextBatchBoundaryAfterCapabilityExpiry() {
        long now = System.currentTimeMillis();
        var allocation = store.findAllocation(shuffleId).orElseThrow();
        var partition = new ShuffleServiceModel.FinalizedPartition(0, 0, 0, -1, new byte[32]);
        var pin = new ShuffleLifecycleStore.ReadPin(java.util.UUID.randomUUID(), 0);
        var lease = new ShuffleReadLease(store, queryId, allocation.owner(), pin, java.time.Clock.systemUTC(),
                System.nanoTime(), now);
        var read = new ShuffleServiceEngine.ReadResult(shuffleId,
                new ShuffleServiceModel.PublishedPartition(
                        allocation.identity().planEpoch(), 1, new byte[32],
                        new ShuffleServiceModel.PartitionPublication(partition, new byte[0])),
                0, now + 60_000L, now - 1L, lease);

        assertThatThrownBy(() -> engine.readPage(read, 0))
                .isInstanceOf(SecurityException.class)
                .hasMessageContaining("batch boundary");
    }

    private RegisterShuffleRequest registration() {
        return RegisterShuffleRequest.newBuilder().setQueryId(queryId).setStageId(1)
                .setNumPartitions(1).setShuffleId(shuffleId)
                .setProtocol(CanonicalProtocolIdentity.current()).setPlanEpoch(2)
                .setExecutionOwner(owner()).setExpectedProducerPartitions(1)
                .setExpectedProducerSetChecksum(ShuffleChecksums.protocol(
                        ShuffleProducerSetChecksum.forContiguousPartitions(queryId, 1, 2, 1)))
                .build();
    }

    private TaskAttemptId attempt() {
        return TaskAttemptId.newBuilder().setQueryOrJobId(queryId).setStageId(1)
                .setPartitionId(0).setPlanEpoch(2).setAttemptId(1)
                .setFencingToken(1).setControlEpoch(1).setTaskId("producer")
                .setExecutionOwner(owner()).setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
    }

    private static S3Client s3Client() {
        return S3Client.builder().endpointOverride(URI.create("http://127.0.0.1:1"))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("unused", "unused"))).build();
    }

    private ExecutionOwnerIdentity owner() {
        return owner;
    }

    private ExecutionOwnerIdentity successor() {
        if (successor != null) return successor;
        return owner.toBuilder().setOwnerId("not-current").setFencingToken(owner.getFencingToken() + 1).build();
    }
}
