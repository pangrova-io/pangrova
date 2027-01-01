package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Control evidence from the original task gates release of the recovered tenant slot. */
class MetaRecoveredOwnerTest {
    private static final Duration LEASE = Duration.ofMinutes(1);

    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path directory;

    @Test
    void queryRecoveryReleasesAnEmptyClaimAndRetainsActivePeers() throws Exception {
        try (var deployment = new MetaElectionFixture(directory)) {
            var origin = deployment.anchors("coordinator-1");
            var successor = deployment.anchors("coordinator-2");
            var live = origin.tryAcquireLimitedQuery("active", "coordinator-1", "incarnation-1", LEASE,
                    "active-tenant", 1).orElseThrow().anchor();
            var empty = origin.tryAcquireLimitedQuery("empty", "coordinator-1", "incarnation-1", LEASE,
                    "empty-tenant", 1).orElseThrow().anchor();
            assertThat(origin.yield(empty)).isTrue();
            var claims = successor.claimExpired("coordinator-2", "incarnation-2", LEASE, 8);
            assertThat(claims).hasSize(1);
            var claim = claims.get(0);
            assertThat(claim.executionId()).isEqualTo(empty.executionId());
            assertThat(claim.fencingToken()).isGreaterThan(empty.fencingToken());
            assertThat(origin.releaseLocallyDrainedQuery(empty)).isFalse();
            assertThat(successor.releaseDrainedQuery(claim, false)).isTrue();
            assertThat(origin.isQueryRetired(empty.executionId())).isTrue();
            assertThat(origin.tryAcquireLimitedQuery("another", "coordinator-1", "incarnation-1", LEASE,
                    "empty-tenant", 1)).isPresent();
            assertThat(successor.current("active")).contains(live);
            assertThat(successor.tryAcquireLimitedQuery("blocked", "coordinator-2", "incarnation-2", LEASE,
                    "active-tenant", 1)).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"FAILED", "RUNNING"})
    void recoveredPredecessorRetainsItsSlotUntilTheExactWorkerExitReceipt(String priorState) throws Exception {
        try (var deployment = new MetaElectionFixture(directory);
             var remote = new org.pangrova.coordinator.scheduler.RemoteTaskDispatcher(
                     org.pangrova.common.resilience.CircuitBreakerPolicy.noOp(),
                     new org.pangrova.observability.noop.NoOpTracingProvider())) {
            var origin = deployment.anchors("coordinator-1");
            var successor = deployment.anchors("coordinator-2");
            var prior = origin.tryAcquireLimitedQuery("original-" + priorState, "coordinator-1", "incarnation-1",
                    LEASE, "recovery-slot", 1).orElseThrow().anchor();
            var live = origin.tryAcquireLimitedQuery("active-peer-query", "coordinator-1", "incarnation-1",
                    LEASE, "live-peer-slot", 1).orElseThrow().anchor();
            var seal = recoverySeal(prior);
            var receipt = CanonicalTaskAdmissionSeals.closedWithoutOwner(seal);
            byte[] exactReceipt = receipt.toByteArray();
            var wrongWorker = seal.getAttempt().getWorkerExecutionIdentity().toBuilder()
                    .setIncarnationId(UUID.randomUUID().toString());
            byte[] wrongReceipt = receipt.toBuilder()
                    .setAttempt(seal.getAttempt().toBuilder().setWorkerExecutionIdentity(wrongWorker))
                    .build().toByteArray();
            var firstRequest = new CompletableFuture<TaskAdmissionSealRequest>();
            var subsequentRequest = new CompletableFuture<TaskAdmissionSealRequest>();
            var requests = new AtomicInteger();
            var allowExactReceipt = new AtomicBoolean();
            var peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            peer.createContext("/v1/task/recovery-attempt", exchange -> {
                try (exchange) {
                    if (!"DELETE".equals(exchange.getRequestMethod())) {
                        exchange.sendResponseHeaders(405, -1);
                        return;
                    }
                    var request = TaskAdmissionSealRequest.parseFrom(exchange.getRequestBody().readAllBytes());
                    firstRequest.complete(request);
                    int requestNumber = requests.incrementAndGet();
                    if (requestNumber > 2) subsequentRequest.complete(request);
                    if (requestNumber != 2 && !allowExactReceipt.get()) {
                        exchange.sendResponseHeaders(202, -1);
                        return;
                    }
                    byte[] response = requestNumber == 2 ? wrongReceipt : exactReceipt;
                    exchange.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                }
            });
            peer.start();
            try {
                var context = JournalEventContext.create(System.currentTimeMillis(), prior.ownerId());
                var issuance = new TaskIssuance("127.0.0.1", peer.getAddress().getPort(), prior.ownerIncarnation(),
                        prior.fencingToken(), seal.toByteArray());
                var event = new TaskStateEvent(context, prior.executionId(), "recovery-attempt", "prior-worker",
                        priorState, 0, 0, issuance);
                assertThat(origin.yield(prior)).isTrue();
                var claim = successor.claimExpired("coordinator-2", "incarnation-2", LEASE, 8).get(0);
                assertThat(claim.executionId()).isEqualTo(prior.executionId());
                for (int attempt = 1; attempt <= 3; attempt++) {
                    var result = remote.recoverTaskDrain(event).get(5, TimeUnit.SECONDS);
                    assertThat(result.isSuccess()).isFalse();
                    assertThat(successor.current(prior.executionId())).contains(claim);
                    assertThat(origin.tryAcquireLimitedQuery("blocked-" + attempt, "coordinator-1", "incarnation-1",
                            LEASE, "recovery-slot", 1)).isEmpty();
                }
                assertThat(firstRequest.get(5, TimeUnit.SECONDS)).isEqualTo(seal);
                assertThat(subsequentRequest.get(5, TimeUnit.SECONDS)).isEqualTo(seal);
                allowExactReceipt.set(true);
                var closed = remote.recoverTaskDrain(event).get(5, TimeUnit.SECONDS);
                assertThat(closed.isSuccess()).isTrue();
                assertThat(closed.executionDrainReceipt()).isEqualTo(receipt);
                assertThat(successor.releaseDrainedQuery(claim, false)).isTrue();
                assertThat(origin.isQueryRetired(prior.executionId())).isTrue();
                assertThat(origin.tryAcquireLimitedQuery("free", "coordinator-1", "incarnation-1",
                        LEASE, "recovery-slot", 1)).isPresent();
                assertThat(successor.current(live.executionId())).contains(live);
            } finally {
                peer.stop(0);
            }
        }
    }

    private static TaskAdmissionSealRequest recoverySeal(ExecutionAnchor prior) {
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(prior.ownerId())
                .setOwnerIncarnation(prior.ownerIncarnation()).setFencingToken(prior.fencingToken());
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString());
        return TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setTaskId("recovery-attempt")
                        .setQueryOrJobId(prior.executionId()).setPlanEpoch(1).setFencingToken(1)
                        .setControlEpoch(1).setExecutionOwner(owner).setWorkerExecutionIdentity(worker))
                .setDeadlineEpochMs(prior.expiresAt().toEpochMilli())
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[] {1})).build();
    }

}
