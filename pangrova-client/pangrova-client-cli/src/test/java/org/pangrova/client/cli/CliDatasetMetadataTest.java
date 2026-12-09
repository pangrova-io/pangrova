package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.client.metadata.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliDatasetMetadataTest {
    private static final String ACTION = "--dataset-action";
    private static final String CATALOG = "--dataset-catalog";
    private static final String SCHEMA = "--dataset-schema";
    private static final String NAME = "--dataset-name";
    private static final String VERSION = "--dataset-version";
    private static final long LARGE = 9_007_199_254_740_993L;
    private static final DatasetVersionId ID = new DatasetVersionId("lake data", "training", "样本", LARGE);
    private static final String PATH = "/v1/training-datasets/lake%20data/training/%E6%A0%B7%E6%9C%AC/versions/" + LARGE;
    private static final String DIGEST = "a".repeat(64);
    private static final String TOKEN = "dataset-cli-fixture";
    private static final String PASSWORD = "fixture-trust-store-password";

    @TempDir
    Path directory;

    @Test
    void actualTlsProcessObservesExactSnapshotWithoutOpeningRead() throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("dataset-cli-rest", "localhost", false);
            var store = directory.resolve("dataset-cli.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), PASSWORD.toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            try (var fixture = new Fixture(server, snapshot("DEFINED"))) {
                var args = arguments(fixture, "localhost");
                args.addAll(List.of("--ssl", "true", "--ssl-trust-store", store.toString(),
                        "--ssl-trust-store-password", PASSWORD));
                var result = process(args);
                assertThat(result.exit()).isZero();
                var status = status(result.stdout());
                assertThat(status.id()).isEqualTo(ID);
                assertThat(status.state()).isEqualTo(DatasetVersionState.DEFINED);
                assertThat(status.readStrategy()).isEqualTo(DatasetReadStrategy.SNAPSHOT);
                assertThat(status.readCapability()).isEqualTo(DatasetReadCapability.SNAPSHOT_SQL);
                assertThat(status.manifestSha256()).isNull();
                assertThat(status.rowCount()).isNull();
                assertThat(status.columns()).containsExactly("id", "媒体");
                assertThat(status.sourceVersions()).containsExactly(new SourceVersion("lake.raw.records", "ICEBERG", "8"));
                assertThat(result.stdout()).contains("\"id\"").doesNotContain(TOKEN);
                assertThat(fixture.received).containsExactly(new Received("GET", PATH, "Bearer " + TOKEN, 0));
            }
        }
    }

    @Test
    void actualProcessPreservesMaterializedAndRetiredMetadataAndLargeIntegers() throws Exception {
        var published = materialized("PUBLISHED");
        try (var fixture = new Fixture(plainServer(), published)) {
            var result = process(arguments(fixture, "127.0.0.1"));
            assertThat(result.exit()).isZero();
            var status = status(result.stdout());
            assertThat(status.id().version()).isEqualTo(LARGE);
            assertThat(status.state()).isEqualTo(DatasetVersionState.PUBLISHED);
            assertThat(status.readCapability()).isEqualTo(DatasetReadCapability.MATERIALIZED_RANGE);
            assertThat(status.rowCount()).isEqualTo(LARGE);
            assertThat(status.manifestSha256()).isEqualTo(DIGEST);
            assertThat(status.generation()).isEqualTo("generation-1");
            assertThat(status.jobId()).isEqualTo("job-1");
            fixture.reply.set(new Reply(200, materialized("RETIRED")));
            var retired = process(arguments(fixture, "127.0.0.1"));
            assertThat(retired.exit()).isZero();
            assertThat(status(retired.stdout()).state()).isEqualTo(DatasetVersionState.RETIRED);
            assertThat(fixture.received).containsExactly(new Received("GET", PATH, "Bearer " + TOKEN, 0),
                    new Received("GET", PATH, "Bearer " + TOKEN, 0));
        }
    }

    @Test
    void failedOrInvalidObservationHasNoReceiptAndIsNotRepeated() throws Exception {
        try (var fixture = new Fixture(plainServer(), snapshot("PUBLISHED"))) {
            fixture.reply.set(new Reply(404, Map.of("error_code", "REST_NOT_FOUND", "message", "Dataset version not found")));
            var missing = process(arguments(fixture, "127.0.0.1"));
            assertThat(missing.exit()).isNotZero();
            assertThat(missing.stdout()).isEmpty();
            assertThat(missing.stderr()).contains("Dataset version not found");
            var invalid = snapshot("PUBLISHED");
            invalid.remove("sourceVersions");
            fixture.reply.set(new Reply(200, invalid));
            var malformed = process(arguments(fixture, "127.0.0.1"));
            assertThat(malformed.exit()).isNotZero();
            assertThat(malformed.stdout()).isEmpty();
            assertThat(fixture.received).hasSize(2).allSatisfy(received -> {
                assertThat(received.method()).isEqualTo("GET");
                assertThat(received.path()).isEqualTo(PATH);
            });
        }
    }

    @Test
    void incompleteAndCompetingActionsAreRejectedBeforeCoordinatorRequests() throws Exception {
        try (var fixture = new Fixture(plainServer(), snapshot("PUBLISHED"))) {
            var valid = arguments(fixture, "127.0.0.1");
            for (var addition : List.of(
                    List.of("--file", "query.sql"),
                    List.of("--catalog", "another"),
                    List.of("--query-timeout", "5s"),
                    List.of("--stage-import-action", "status"),
                    List.of("--file-action", "metadata"),
                    List.of("--query-job-action", "status"),
                    List.of("--sql-session-action", "head"),
                    List.of("--result-tls-root-ca", "trust.pem"))) {
                var invalid = new ArrayList<>(valid);
                invalid.addAll(addition);
                assertThatThrownBy(() -> PangrovaCli.parseArgs(invalid.toArray(String[]::new)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (String version : List.of("0", "01", "-1", "9223372036854775808", "1.0")) {
                var bad = new ArrayList<>(valid);
                bad.set(bad.indexOf(VERSION) + 1, version);
                assertThatThrownBy(() -> PangrovaCli.parseArgs(bad.toArray(String[]::new)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var noVersion = new ArrayList<>(valid);
            noVersion.remove(noVersion.indexOf(VERSION) + 1);
            noVersion.remove(VERSION);
            var missing = process(noVersion);
            assertThat(missing.exit()).isNotZero();
            assertThat(missing.stdout()).isEmpty();
            var noAction = new ArrayList<>(valid);
            noAction.remove(noAction.indexOf(ACTION) + 1);
            noAction.remove(ACTION);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(noAction.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.received).isEmpty();
        }
    }

    private static Map<String, Object> snapshot(String state) {
        var body = common(state);
        body.put("readStrategy", "SNAPSHOT");
        body.put("readCapability", "SNAPSHOT_SQL");
        body.put("manifestSha256", "PUBLISHED".equals(state) ? DIGEST : null);
        return body;
    }

    private static Map<String, Object> materialized(String state) {
        var body = common(state);
        body.put("readStrategy", "MATERIALIZED");
        body.put("readCapability", "MATERIALIZED_RANGE");
        body.put("manifestSha256", DIGEST);
        body.put("orderVersion", DatasetVersionStatus.MATERIALIZED_ORDER_VERSION);
        body.put("epoch", 0);
        body.put("generation", "generation-1");
        body.put("jobId", "job-1");
        body.put("splitRowCounts", Map.of("all", LARGE));
        return body;
    }

    private static Map<String, Object> common(String state) {
        var body = new HashMap<String, Object>();
        body.put("catalog", ID.catalog());
        body.put("schema", ID.schema());
        body.put("name", ID.name());
        body.put("version", ID.version());
        body.put("state", state);
        body.put("schemaSha256", DIGEST);
        body.put("columns", List.of("id", "媒体"));
        body.put("retentionUntilEpochMs", 1L);
        body.put("generation", null);
        body.put("manifestSha256", null);
        body.put("splitRowCounts", null);
        body.put("orderVersion", null);
        body.put("epoch", null);
        body.put("jobId", null);
        body.put("sourceVersions", List.of(Map.of("sourceId", "lake.raw.records", "format", "ICEBERG", "snapshot", "8")));
        return body;
    }

    private static DatasetVersionStatus status(String json) throws IOException {
        return JsonMapperFactory.create().readValue(json, DatasetVersionStatus.class);
    }

    private static HttpServer plainServer() throws IOException {
        return HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    }

    private static List<String> arguments(Fixture fixture, String host) {
        return new ArrayList<>(List.of("--host", host, "--port",
                Integer.toString(fixture.server.getAddress().getPort()), "--token", TOKEN,
                ACTION, "status", CATALOG, ID.catalog(), SCHEMA, ID.schema(), NAME, ID.name(),
                VERSION, Long.toString(ID.version())));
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
            throw new IllegalStateException("CLI Dataset process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout), Files.readString(stderr));
    }

    private record ProcessReceipt(int exit, String stdout, String stderr) {}

    private record Received(String method, String path, String authorization, int bodyBytes) {}

    private record Reply(int status, Map<String, Object> body) {}

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final List<Received> received = new CopyOnWriteArrayList<>();
        private final AtomicReference<Reply> reply;

        Fixture(HttpServer server, Map<String, Object> body) {
            this.server = server;
            this.reply = new AtomicReference<>(new Reply(200, body));
            server.createContext("/v1/training-datasets", this::handle);
            server.start();
        }

        private void handle(HttpExchange exchange) throws IOException {
            received.add(new Received(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(),
                    exchange.getRequestHeaders().getFirst("Authorization"), exchange.getRequestBody().readAllBytes().length));
            var response = reply.get();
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
