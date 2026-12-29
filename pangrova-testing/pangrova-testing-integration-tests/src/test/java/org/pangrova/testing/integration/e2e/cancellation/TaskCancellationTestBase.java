package org.pangrova.testing.integration.e2e.cancellation;

import org.junit.jupiter.api.BeforeEach;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Owns actual SQL and transparent task transport to the registered Worker. */
abstract class TaskCancellationTestBase extends SqlE2ETestBase {
    private static final String CATALOG = "task_admission_cancellation";
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30)).build();
    private String table;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, "default",
                icebergWarehouse().resolve("task-admission-cancellation").toString()));
    }

    @BeforeEach
    void createActualSource() throws Exception {
        registerTestConnectors(connectorConfigs());
        table = CATALOG + ".default.admission_" + UUID.randomUUID().toString().replace("-", "");
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT)");
        var inserted = submitQueryViaHttp("INSERT INTO " + table + " VALUES (7), (9)");
        assertThat(pollUntilTerminal(inserted.queryId())).contains("\"FINISHED\"");
    }

    protected Scenario scenario() throws Exception { return new Scenario("SELECT id FROM " + table); }

    protected static HttpResponse<byte[]> cancelQuery(String queryId) throws Exception {
        return CLIENT.send(authenticatedHttpRequest(URI.create("http://localhost:"
                        + coordinatorHttpServer.getPort() + "/v1/query/" + queryId + "/cancel"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    protected static HttpResponse<byte[]> replay(byte[] body, java.util.Map<String, List<String>> headers)
            throws Exception {
        var request = HttpRequest.newBuilder(workerUri().resolve("/v1/task")).timeout(Duration.ofSeconds(30));
        headers.forEach((name, values) -> {
            if (name.equalsIgnoreCase("X-Internal-Auth") || name.equalsIgnoreCase("Content-Type")) {
                values.forEach(value -> request.header(name, value));
            }
        });
        return CLIENT.send(request.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    protected static HttpResponse<byte[]> seal(SubmitTaskRequest request) throws Exception {
        return sealAt(request, workerUri());
    }

    protected static HttpResponse<byte[]> sealAt(SubmitTaskRequest request, URI endpoint) throws Exception {
        byte[] body = CanonicalTaskAdmissionSeals.create(request.taskRequest()).toByteArray();
        return CLIENT.send(HttpRequest.newBuilder(endpoint.resolve(
                        "/v1/task/" + request.taskRequest().getAttempt().getTaskId()))
                .timeout(Duration.ofSeconds(30)).header("X-Internal-Auth", E2E_INTERNAL_AUTH_SECRET)
                .header("Authorization", "Bearer " + E2E_INTERNAL_AUTH_SECRET)
                .header("Content-Type", "application/x-protobuf").header("Accept", "application/x-protobuf")
                .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(body)).build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    protected static TaskReport receipt(HttpResponse<byte[]> response, SubmitTaskRequest expected) {
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/x-protobuf");
        return CanonicalExecutionDrainReports.decode(
                response.body(), expected.taskRequest().getAttempt());
    }

    protected static URI workerUri() {
        return URI.create("http://" + workerAdvertisedHost() + ":" + workerHttpServer.getPort());
    }

    protected final class Scenario implements AutoCloseable {
        private AutoCloseable route;
        final TaskHttpTransport transport = new TaskHttpTransport(workerUri());
        private final ExecutorService submitter = Executors.newSingleThreadExecutor();
        private Future<SubmitQueryResponse> submittedQuery;
        private String queryId;
        TaskHttpTransport.Submission submission;

        private Scenario(String sql) throws Exception {
            try {
                route = interceptTaskRequests(workerUri(), transport.port());
                submittedQuery = submitter.submit(() -> submitQueryViaHttp(sql));
                submission = transport.awaitSubmission();
                queryId = submission.request().taskRequest().getAttempt().getQueryOrJobId();
            } catch (Exception | Error failure) {
                try { close(); } catch (Throwable cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        String queryId() { return queryId; }

        SubmitQueryResponse awaitSubmittedQuery() throws Exception {
            SubmitQueryResponse query = submittedQuery.get(30, TimeUnit.SECONDS);
            assertThat(query.queryId()).isEqualTo(queryId);
            return query;
        }

        @Override
        public void close() throws Exception {
            transport.reconnectAllDeletes();
            Throwable failure = null;
            if (queryId != null) {
                try {
                    assertThat(cancelQuery(queryId).statusCode()).isIn(200, 202);
                } catch (Throwable cleanup) { failure = cleanup; }
            }
            transport.releasePost();
            if (queryId != null) {
                try { pollUntilTerminal(queryId); }
                catch (Throwable cleanup) {
                    if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
                }
            }
            submitter.shutdown();
            try {
                if (!submitter.awaitTermination(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Actual query submission has not drained");
                }
            } catch (Throwable cleanup) {
                if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
            }
            try { if (route != null) route.close(); }
            catch (Throwable cleanup) {
                if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
            }
            try { transport.close(); }
            catch (Throwable cleanup) {
                if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
            }
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            if (failure instanceof Error error) throw error;
            if (failure instanceof Exception exception) throw exception;
        }
    }
}
