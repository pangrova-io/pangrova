package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Public clients cancel Coordinator-owned queries while an authenticated Worker terminal report is held. */
@E2ETest
class IndependentClientCancellationE2ETest extends ContainerTestBase {
    @Test void jdbcCancelAndCliDeadlineCancelTheirExactQueries() throws Exception {
        try (var cluster = new IndependentLocalProcesses(false)) {
            cluster.startCoordinatorAndFirstWorker();
            cluster.startSecondWorker();
            var executor = Executors.newFixedThreadPool(2);
            try {
                try (var connection = cluster.openJdbc(); var statement = connection.createStatement()) {
                    var first = new CompletableFuture<String>();
                    try (var hold = holdNewQuery(cluster, first, false)) {
                        var running = executor.submit(() -> {
                            try (var rows = statement.executeQuery("SELECT 41 + 1")) {
                                int rowCount = 0;
                                while (rows.next()) {
                                    rowCount++;
                                }
                                return rowCount;
                            }
                        });
                        String id = first.get(60, TimeUnit.SECONDS);
                        assertThat(cluster.status(id).state()).isEqualTo("RUNNING");
                        assertHeldTask(cluster, id);
                        var cancel = executor.submit(() -> {
                            statement.cancel();
                            return null;
                        });
                        assertCancelled(cluster, id);
                        hold.close();
                        cancel.get(60, TimeUnit.SECONDS);
                        assertCancellationAudit(cluster, id, "SELECT 41 + 1");
                        assertThatThrownBy(() -> running.get(60, TimeUnit.SECONDS))
                                .hasRootCauseInstanceOf(SQLException.class).hasStackTraceContaining(id);
                    }
                    try (var rows = statement.executeQuery("SELECT 42")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(1)).isEqualTo(42);
                        assertThat(rows.next()).isFalse();
                    }
                }
                var second = new CompletableFuture<String>();
                try (var hold = holdNewQuery(cluster, second, true)) {
                    var deadline = executor.submit(() -> cluster.executeSql(
                            "SELECT 40 + 2", ResultProtocol.GRPC_TLS, Duration.ofSeconds(15)));
                    String id = second.get(60, TimeUnit.SECONDS);
                    assertHeldTask(cluster, id);
                    assertThat(cluster.activeTenantReservations()).isPositive();
                    assertCancelled(cluster, id);
                    // Hold the original FINISHED delivery while the Worker retries through the real endpoint.
                    await().atMost(Duration.ofSeconds(80)).until(() -> cluster.reports().deliveries().stream()
                            .filter(delivery -> id.equals(delivery.report().queryId())
                                    && "FINISHED".equals(delivery.report().state()))
                            .count() >= 2);
                    // Wait for the actual Worker retry, seal and physical release before forwarding the late packet.
                    await().atMost(Duration.ofSeconds(80)).until(() -> cluster.activeTenantReservations() == 0);
                    hold.close();
                    awaitRetiredResultDelivery(cluster, id);
                    var outcome = deadline.get(60, TimeUnit.SECONDS);
                    assertThat(outcome.exitCode()).isNotZero();
                    assertThat(outcome.receipt()).isNull();
                    assertCancellationAudit(cluster, id, "SELECT 40 + 2");
                    assertThat(outcome.errors()).contains(id).containsIgnoringCase("timed out");
                }
            } finally {
                executor.shutdownNow();
            }
            assertThat(cluster.query("SELECT 42", ResultProtocol.GRPC_TLS).output()).contains("42");
        }
    }

    @Test
    void installedClientCancelsAcceptedCliQueryAndConfirmsPhysicalDrain(
            @org.junit.jupiter.api.io.TempDir Path directory) throws Exception {
        try (var cluster = new IndependentLocalProcesses(false)) {
            cluster.startCoordinatorAndFirstWorker();
            cluster.startSecondWorker();
            var executor = Executors.newSingleThreadExecutor();
            var terminal = new CompletableFuture<String>();
            String sql = "SELECT 39 + 3";
            var source = Files.writeString(directory.resolve("query.sql"), sql);
            var receipt = directory.resolve("accepted.json");
            try (var hold = holdNewQuery(cluster, terminal, false)) {
                var accepted = cluster.cliReceipt(List.of("--query-job-action", "submit",
                        "--file", source.toString(), "--query-job-receipt", receipt.toString()), false);
                String id = accepted.path("query_id").asText();
                // A detached submit does not open Flight. Let the Worker finish delivery
                // before holding its terminal acknowledgement for the cancellation race.
                var mapper = JsonMapperFactory.shared();
                var submitted = mapper.treeToValue(mapper.readTree(Files.readString(receipt)).get("submission"),
                        SubmitQueryResponse.class);
                assertThat(submitted.queryId()).isEqualTo(id);
                try (var http = cluster.coordinatorClientBuilder().build()) {
                    var query = http.resumeQuery(submitted);
                    long deadline = System.currentTimeMillis() + Duration.ofSeconds(60).toMillis();
                    var endpoint = ProcessQueryResults.awaitResult(query, deadline);
                    try (var cursor = http.openResult(endpoint, deadline)) {
                        assertThat(cursor.next()).isTrue();
                        assertThat(cursor.value(0)).isEqualTo(42);
                        assertThat(cursor.next()).isFalse();
                    }
                }
                assertThat(terminal.get(60, TimeUnit.SECONDS)).isEqualTo(id);
                assertHeldTask(cluster, id);
                var cancellation = executor.submit(() -> {
                    cluster.cancelAcceptedSubmission(receipt, id);
                    return null;
                });
                await().atMost(Duration.ofSeconds(90)).until(() -> {
                    if (cancellation.isDone()) cancellation.get();
                    return "CANCELLED".equals(cluster.status(id).state());
                });
                hold.close();
                cancellation.get(60, TimeUnit.SECONDS);
                var observed = cluster.cliReceipt(List.of("--query-job-action", "await",
                        "--query-job-target", "drained", "--query-job-timeout", "30s",
                        "--query-job-receipt", receipt.toString()), false);
                assertThat(observed.path("query_id").asText()).isEqualTo(id);
                assertThat(observed.path("state").asText()).isEqualTo("CANCELLED");
                assertThat(observed.path("drained").asBoolean()).isTrue();
                assertThat(cluster.activeTenantReservations()).isZero();
                assertCancellationAudit(cluster, id, sql);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Cancellation diagnostics at " + cluster.retainDiagnostics()));
                throw failure;
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private static ProcessStatusReportRelay.ReportHold holdNewQuery(IndependentLocalProcesses cluster,
                                                                    CompletableFuture<String> selected,
                                                                    boolean holdFirstDeliveryOnly) {
        // Previous Worker receipts may be retried while the following client submits its SQL.
        var held = new java.util.concurrent.atomic.AtomicBoolean();
        var previous = new HashSet<String>();
        cluster.reports().deliveries().forEach(delivery -> previous.add(delivery.report().queryId()));
        return cluster.reports().holdReports(report -> {
            if (!"FINISHED".equals(report.state()) || previous.contains(report.queryId())) return false;
            selected.complete(report.queryId());
            return report.queryId().equals(selected.getNow(null))
                    && (!holdFirstDeliveryOnly || held.compareAndSet(false, true));
        });
    }

    private static void awaitRetiredResultDelivery(IndependentLocalProcesses cluster, String id) {
        await().atMost(Duration.ofSeconds(65)).untilAsserted(() -> {
            var receipts = new java.util.ArrayList<String>();
            for (var observed : cluster.reports().deliveries()) {
                var report = observed.report();
                var response = observed.response().get();
                if (!id.equals(report.queryId()) || !"FINISHED".equals(report.state())
                        || response == null || response.statusCode() != 200) continue;
                var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
                var ack = org.pangrova.protocol.http.TaskStatusAck.parseFrom(response.body());
                assertThat(ack.getTaskId()).isEqualTo(report.taskId());
                assertThat(ack.getSequence()).isEqualTo(report.reportSequence());
                receipts.add(canonical.getExecutionDrainState().name() + "/" + ack.getDirective().name());
            }
            assertThat(receipts).as("terminal acknowledgements for %s", id).contains(
                    "EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED/CONTINUE",
                    "EXECUTION_DRAIN_STATE_UNSPECIFIED/" + org.pangrova.protocol.http.TaskStatusAck.Directive.RETIRED_RESULT_NOTICE.name());
        });
    }

    private static void assertHeldTask(IndependentLocalProcesses cluster, String id) throws Exception {
        for (var observed : cluster.reports().deliveries()) {
            var report = observed.report();
            if (!id.equals(report.queryId()) || !"FINISHED".equals(report.state())) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            assertThat(canonical.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(canonical.getAttempt().getQueryOrJobId()).isEqualTo(id);
            assertThat(observed.response().get()).isNull();
            return;
        }
        throw new AssertionError("Expected a held authenticated terminal report for " + id);
    }

    private static void assertCancellationAudit(IndependentLocalProcesses cluster, String id, String sql) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var query = cluster.history(id);
            var audited = cluster.audit(id);
            assertThat(query.state()).isEqualTo("CANCELLED");
            assertThat(query.retired()).contains(true);
            assertThat(audited.admission()).isEqualTo(query.admission());
            assertThat(audited.state()).isEqualTo("CANCELLED");
            assertThat(audited.completed()).isEqualTo(query.completed())
                    .isGreaterThanOrEqualTo(query.admission().timestamp());

            var events = cluster.securityEvents(id).stream()
                    .filter(row -> row.eventType().name().startsWith("QUERY_")).toList();
            assertThat(events).extracting(row -> row.eventType().name())
                    .containsExactly("QUERY_SUBMITTED", "QUERY_CANCELLED");
            assertThat(events).allSatisfy(row -> {
                assertThat(row.principal()).isEqualTo(ProcessSecurityAuthority.USER);
                assertThat(row.timestamp()).isNotNull();
            });
            assertThat(events.get(0).sql()).isEqualTo(sql);
            assertThat(events.get(0).success()).isTrue();
            var terminal = events.get(1);
            assertThat(terminal.properties()).containsEntry("tenant_id", ProcessSecurityAuthority.TENANT);
            assertThat(terminal.success()).isFalse();
            assertThat(terminal.durationMs()).isNotNegative();
        });
    }

    private static void assertCancelled(IndependentLocalProcesses cluster, String id) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var status = cluster.status(id);
            assertThat(status.queryId()).isEqualTo(id);
            assertThat(status.state()).isEqualTo("CANCELLED");
        });
    }
}
