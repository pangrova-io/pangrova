package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Production Shuffle JVMs sharing PostgreSQL and object storage during a held result stream. */
@E2ETest
@ResourceLock("pangrova-shuffle-acceptance-aws-properties")
class IndependentShuffleServicePressureE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(IndependentShuffleServicePressureE2ETest.class);
    private static final int ROWS = 8192;
    private static final int PAYLOAD_BYTES = 9216;
    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final String TABLE = "spec_catalog.default.shuffle_pressure";

    @Test
    void twoServicesCompleteConcurrentWorkWhileALargeFlightReadIsPaused() throws Exception {
        try (var processes = IndependentLocalProcesses.pairedRemoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                seedInputs(processes);
                processes.startSecondWorker();
                verifyPressure(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Independent Shuffle diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void seedInputs(IndependentLocalProcesses processes) throws Exception {
        var flight = ResultProtocol.GRPC_TLS;
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT)", flight);
        for (int first = 0; first < ROWS; first += ROWS / 4) {
            processes.command("INSERT INTO " + TABLE + " SELECT n FROM GENERATE_SERIES("
                    + first + ", " + (first + ROWS / 4 - 1) + ") AS s(n)", flight);
        }
    }

    private static void verifyPressure(IndependentLocalProcesses processes) throws Exception {
        var observedQueryId = new AtomicReference<String>();
        try (var slow = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var fast = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var release = processes.reports().holdReports(report -> "OUTPUT".equals(report.taskType())
                        && report.terminalEvidence() != null
                        && report.terminalEvidence().report().getExecutionDrainState()
                                == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                        && (observedQueryId.get() == null || report.queryId().equals(observedQueryId.get())))) {
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            String widePayload = "CAST('" + "x".repeat(PAYLOAD_BYTES) + "' AS VARCHAR)";
            var held = slow.beginQuery("SELECT id, " + widePayload + " FROM " + TABLE
                    + " GROUP BY id ORDER BY id", Map.of());
            String heldId = held.submission().queryId();
            observedQueryId.set(heldId);
            var endpoint = ProcessQueryResults.awaitResult(held, deadline);
            var serviceSlots = new HashSet<Integer>();
            serviceSlots.add(Math.floorMod(heldId.hashCode(), 2));
            try (var cursor = slow.openResult(endpoint, deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(processes.remoteShuffleObjectsReleased()).isFalse();
                assertThat(processes.status(heldId).drained()).isFalse();
                assertThat(processes.activeTenantReservations()).isOne();
                for (int index = 0; index < 20; index++) {
                    var live = fast.beginQuery("SELECT COUNT(*) FROM (SELECT id FROM " + TABLE
                            + " GROUP BY id) AS keys", Map.of());
                    serviceSlots.add(Math.floorMod(live.submission().queryId().hashCode(), 2));
                    ProcessQueryResults.consumeAndDrain(fast, live, ProcessQueryResults.awaitResult(live, deadline),
                            List.of((long) ROWS), deadline);
                }
                assertThat(serviceSlots).containsExactlyInAnyOrder(0, 1);
                assertThat(processes.status(heldId).drained()).isFalse();
                assertThat(processes.activeTenantReservations()).isOne();
                int row = 0;
                do {
                    assertThat(((Number) cursor.value(0)).intValue()).isEqualTo(row++);
                    assertThat(cursor.value(1).toString()).hasSize(PAYLOAD_BYTES);
                } while (cursor.next());
                assertThat(row).isEqualTo(ROWS);
            }
            release.close();
            var status = held.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            while (!Boolean.TRUE.equals(status.drained())) {
                assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
                status = held.awaitStatus(QueryWaitTarget.DRAINED, deadline);
            }
            assertThat(status.state()).isEqualTo("FINISHED");
            await("both Shuffle services have cleared their shared object storage")
                    .atMost(TIMEOUT).untilAsserted(() -> {
                        assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                        assertThat(processes.activeTenantReservations()).isZero();
                    });
            assertThat(processes.reports().forwardingFailures()).isEmpty();
            LOG.info("event=independent_shuffle_pressure routes={} drainedQueries={} heldRows={} payloadBytes={}",
                    serviceSlots, 21, ROWS, (long) ROWS * PAYLOAD_BYTES);
        }
    }
}
