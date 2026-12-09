package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.query.QueryHistoryStatus;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliQueryDiagnosticsTest {
    private static final String ACTION = "--query-diagnostics-action";
    private static final String ID_OPTION = "--query-id";
    private static final String SOURCE = "--query-profile-source";
    private static final String ID = "query profile 样本";
    private static final String ID_PATH = "query%20profile%20%E6%A0%B7%E6%9C%AC";
    private static final String HISTORY = "/v1/query/" + ID_PATH + "/state?history=true";
    private static final String PROFILE = "/v1/query/profile/" + ID_PATH + "/json";
    private static final long LARGE = 9_007_199_254_740_993L;
    private static final String TOKEN = "fixture-cli-profile";
    private static final String PASSWORD = "fixture-trust-password";
    private static final String SQL = "SELECT id FROM fixture";

    @TempDir
    Path directory;

    @Test
    void actualTlsProcessesObserveHistoryAndBothProfileSourcesWithoutOriginalSql() throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("query-cli-profile", "localhost", false);
            var store = directory.resolve("query-profile.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), PASSWORD.toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            try (var fixture = new Fixture(server)) {
                var history = tls(fixture, store, "history");
                var result = process(history);
                assertThat(result.exit()).isZero();
                assertThat(JsonMapperFactory.create().readValue(result.stdout(), QueryHistoryStatus.class))
                        .isEqualTo(new QueryHistoryStatus(ID, "FAILED"));

                for (String source : List.of("current", "history")) {
                    var args = tls(fixture, store, "profile");
                    args.addAll(List.of(SOURCE, source));
                    var observed = process(args);
                    assertThat(observed.exit()).isZero();
                    var expected = profile();
                    expected.remove("sql");
                    var json = JsonMapperFactory.create().readTree(observed.stdout());
                    assertThat(json).isEqualTo(JsonMapperFactory.create().readTree(
                            JsonMapperFactory.writer().writeValueAsString(expected)));
                    assertThat(json.path("timing").path("inputRows").longValue()).isEqualTo(LARGE);
                    assertThat(json.path("memory").path("shuffleReadBytes").longValue()).isEqualTo(Long.MAX_VALUE);
                    assertThat(json.has("sql")).isFalse();
                    assertThat(observed.stdout()).doesNotContain(SQL, TOKEN);
                }
                assertThat(fixture.received).containsExactly(
                        new Received("GET", HISTORY, "Bearer " + TOKEN, null, 0),
                        new Received("GET", PROFILE, "Bearer " + TOKEN, null, 0),
                        new Received("GET", PROFILE + "?history=true", "Bearer " + TOKEN, null, 0));
            }
        }
    }

    @Test
    void missingAndMalformedDiagnosticsFailWithoutSuccessOutputOrReplay() throws Exception {
        try (var fixture = new Fixture(plainServer())) {
            fixture.override.set(new Reply(404, Map.of("error_code", "REST_NOT_FOUND", "message", "Profile unavailable")));
            var missing = process(arguments(fixture, "127.0.0.1", "profile", SOURCE, "current"));
            assertThat(missing.exit()).isNotZero();
            assertThat(missing.stdout()).isEmpty();
            assertThat(missing.stderr()).contains("Profile unavailable");
            var bad = profile();
            bad.remove("attempts");
            fixture.override.set(new Reply(200, bad));
            var malformed = process(arguments(fixture, "127.0.0.1", "profile", SOURCE, "history"));
            assertThat(malformed.exit()).isNotZero();
            assertThat(malformed.stdout()).isEmpty();
            assertThat(fixture.received).containsExactly(
                    new Received("GET", PROFILE, "Bearer " + TOKEN, null, 0),
                    new Received("GET", PROFILE + "?history=true", "Bearer " + TOKEN, null, 0));
        }
    }

    @Test
    void invalidAndCompetingActionsRejectBeforeRequestsAndSessionReceiptRetainsItsQueryId() throws Exception {
        try (var fixture = new Fixture(plainServer())) {
            var valid = arguments(fixture, "127.0.0.1", "history");
            for (var addition : List.of(
                    List.of(SOURCE, "current"),
                    List.of("--file", "query.sql"),
                    List.of("--query-timeout", "5s"),
                    List.of("--query-job-action", "status"),
                    List.of("--file-action", "metadata"),
                    List.of("--dataset-action", "status"),
                    List.of("--stage-import-action", "status"),
                    List.of("--sql-session-action", "head"),
                    List.of("--result-tls-root-ca", "trust.pem"))) {
                var invalid = new ArrayList<>(valid);
                invalid.addAll(addition);
                assertThatThrownBy(() -> PangrovaCli.parseArgs(invalid.toArray(String[]::new)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var missingSource = process(arguments(fixture, "127.0.0.1", "profile"));
            assertThat(missingSource.exit()).isNotZero();
            assertThat(missingSource.stdout()).isEmpty();
            var unknown = arguments(fixture, "127.0.0.1", "profile", SOURCE, "automatic");
            assertThatThrownBy(() -> PangrovaCli.parseArgs(unknown.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{SOURCE, "history"}))
                    .isInstanceOf(IllegalArgumentException.class);

            var session = PangrovaCli.parseArgs(new String[]{"--sql-session-action", "receipt",
                    "--sql-session-id", UUID.randomUUID().toString(), ID_OPTION, UUID.randomUUID().toString()});
            assertThat(session.execution).isInstanceOf(PangrovaCli.SessionRun.class);
            assertThat(fixture.received).isEmpty();
        }
    }

    private static Map<String, Object> profile() {
        var result = new LinkedHashMap<String, Object>();
        result.put("queryId", ID);
        result.put("sql", SQL);
        result.put("success", false);
        result.put("attempts", List.of(Map.of("taskId", "attempt-1", "reportSequence", LARGE,
                "operators", List.of(Map.of("operatorType", "Scan", "inputRows", LARGE)),
                "nativeObjectReads", Map.of("returnedBytes", LARGE))));
        result.put("timing", Map.of("totalWallMs", 1000L, "totalCpuMs", 100L, "inputRows", LARGE, "outputRows", 0L));
        result.put("memory", Map.of("peakMemoryBytes", 100L, "spilledBytes", 0L, "inputBytes", LARGE,
                "outputBytes", 0L, "shuffleReadBytes", Long.MAX_VALUE, "shuffleWriteBytes", 0L));
        result.put("telemetryAvailable", true);
        result.put("executionGraph", Map.of("stages", List.of(Map.of("stageId", 1, "plannedParallelism", 2)),
                "exchanges", List.of(), "transitions", List.of(), "selectedAttempts", List.of(),
                "downstreamPreparations", List.of(), "stageDispatchWork", List.of(), "runtimeFilterWaits", List.of()));
        return result;
    }

    private static HttpServer plainServer() throws IOException {
        return HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    }

    private static List<String> arguments(Fixture fixture, String host, String action, String... extra) {
        var args = new ArrayList<>(List.of("--host", host, "--port",
                Integer.toString(fixture.server.getAddress().getPort()), "--token", TOKEN,
                ACTION, action, ID_OPTION, ID));
        args.addAll(List.of(extra));
        return args;
    }

    private static List<String> tls(Fixture fixture, Path store, String action) {
        var args = arguments(fixture, "localhost", action);
        args.addAll(List.of("--ssl", "true", "--ssl-trust-store", store.toString(),
                "--ssl-trust-store-password", PASSWORD));
        return args;
    }

    private ProcessReceipt process(List<String> args) throws Exception {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        String runtime = Arrays.stream(System.getProperty("java.class.path")
                .split(java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", runtime, PangrovaCli.class.getName()));
        command.addAll(args);
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        if (!child.waitFor(15, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI query diagnostics process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout), Files.readString(stderr));
    }

    private record ProcessReceipt(int exit, String stdout, String stderr) {}

    private record Received(String method, String path, String authorization, String routeTicket, int bodyBytes) {}

    private record Reply(int status, Object body) {}

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final List<Received> received = new CopyOnWriteArrayList<>();
        private final AtomicReference<Reply> override = new AtomicReference<>();

        Fixture(HttpServer server) {
            this.server = server;
            server.createContext("/v1/query", this::handle);
            server.start();
        }

        private void handle(HttpExchange exchange) throws IOException {
            received.add(new Received(exchange.getRequestMethod(), exchange.getRequestURI().toASCIIString(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst(QueryOwnerEndpoint.ROUTE_HEADER),
                    exchange.getRequestBody().readAllBytes().length));
            var response = override.get();
            if (response == null) {
                response = new Reply(200, exchange.getRequestURI().getPath().endsWith("/state")
                        ? QueryStatusResponse.historical(ID, "FAILED") : profile());
            }
            byte[] body = JsonMapperFactory.writer().writeValueAsBytes(response.body());
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(response.status(), body.length);
            try (exchange) {
                exchange.getResponseBody().write(body);
            }
        }

        @Override public void close() {
            server.stop(0);
        }
    }
}
