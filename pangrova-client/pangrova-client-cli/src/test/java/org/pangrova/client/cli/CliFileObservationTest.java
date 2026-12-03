package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.net.UriComponents;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliFileObservationTest {
    private static final String ACTION = "--file-action";
    private static final String PATH = "--file-path";
    private static final String OBJECT = "images/a.png";
    private static final String VERSION = "observed-version";
    private static final String STABLE_ID = "00000000-0000-0000-0000-000000000001";
    private static final String SYNTHETIC_URL = "https://store.example.test/object?signature=opaque-fixture";
    private static final String PAGE_TOKEN = "--opaque+token";

    @Test
    void actualMetadataStatAndSinglePagesPreserveProviderEvidenceAndOpaqueContinuation() throws Exception {
        try (var fixture = new Fixture()) {
            var metadata = parse(run(fixture, ACTION, "metadata", PATH, "images/unknown.bin"));
            assertThat(metadata.get("path").textValue()).isEqualTo("images/unknown.bin");
            assertThat(metadata.get("providerVersion").isNull()).isTrue();
            assertThat(metadata.get("md5").isNull()).isTrue();
            assertThatThrownBy(() -> run(fixture, ACTION, "stat", PATH, "images/unknown.bin"))
                    .isInstanceOf(RuntimeException.class);
            var version = parse(run(fixture, ACTION, "stat", PATH, OBJECT));
            assertThat(version.get("version").textValue()).isEqualTo(VERSION);
            assertThat(version.get("size").longValue()).isEqualTo(8);
            assertThat(version.get("location").get("path").textValue()).isEqualTo(OBJECT);
            var first = parse(run(fixture, ACTION, "list", "--file-prefix", "images", "--file-page-size", "1"));
            assertThat(first.get("files").size()).isEqualTo(1);
            assertThat(first.get("nextPageToken").textValue()).isEqualTo(PAGE_TOKEN);
            var last = parse(run(fixture, ACTION, "list", "--file-prefix", "images", "--file-page-size", "1",
                    "--file-page-token=" + PAGE_TOKEN));
            assertThat(last.get("files").size()).isZero();
            assertThat(last.get("nextPageToken").isNull()).isTrue();
            assertThat(fixture.operations).containsExactly("head", "head", "head", "list", "list");
            assertThat(fixture.workerCalls).hasValue(5);
        }
    }

    @Test
    void actualProcessDeletesOnlyObservedReceiptAndRejectsUnknownOutcome(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture()) {
            var stat = process(fixture, directory, ACTION, "stat", PATH, OBJECT);
            assertThat(stat.exit()).isZero();
            var observed = FileVersion.fromJson(stat.stdout());
            Path receipt = directory.resolve("observed.json");
            Files.writeString(receipt, stat.stdout());
            var success = process(fixture, directory, ACTION, "delete", PATH, OBJECT,
                    "--file-version-receipt", receipt.toString());
            assertThat(success.exit()).isZero();
            var result = parse(success.stdout());
            assertThat(result.get("deleted").booleanValue()).isTrue();
            assertThat(FileVersion.fromJson(result.get("file").toString())).isEqualTo(observed);
            var missing = process(fixture, directory, ACTION, "delete", PATH, OBJECT,
                    "--file-version-receipt", receipt.toString());
            assertThat(missing.exit()).isNotZero();
            assertThat(missing.stdout()).isEmpty();
            assertThat(fixture.operations).containsExactly("head", "delete", "delete");
            assertThat(fixture.workerCalls).hasValue(3);
            assertThat(Files.readString(receipt)).isEqualTo(stat.stdout());
            assertThat(Files.exists(directory.resolve("observed.json.lock"))).isFalse();
        }
    }

    @Test
    void invalidExactReceiptCannotIssueARequest(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture()) {
            var observed = FileVersion.fromJson(run(fixture, ACTION, "stat", PATH, OBJECT));
            Path receipt = directory.resolve("observed.json");
            Files.writeString(receipt, observed.toJson());
            assertThatThrownBy(() -> run(fixture, ACTION, "delete", PATH, "images/other.png",
                    "--file-version-receipt", receipt.toString())).isInstanceOf(IllegalArgumentException.class);
            for (String malformed : List.of(observed.toJson().replace("\"content_type\"", "\"contentType\""),
                    " ".repeat(FileVersion.MAX_JSON_BYTES + 1))) {
                Files.writeString(receipt, malformed);
                assertThatThrownBy(() -> run(fixture, ACTION, "delete", PATH, OBJECT,
                        "--file-version-receipt", receipt.toString())).isInstanceOf(RuntimeException.class);
            }
            assertThat(fixture.operations).containsExactly("head");
            assertThat(fixture.workerCalls).hasValue(1);
        }
    }

    @Test
    void actualProcessReturnsOnlyExplicitDeliveryLinksAndNeverFollowsThem(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture()) {
            var read = process(fixture, directory, ACTION, "presign", PATH, OBJECT,
                    "--file-url-mode", "read", "--file-url-ttl", "30");
            assertThat(read.exit()).isZero();
            assertThat(parse(read.stdout()).get("uri").textValue()).isEqualTo(SYNTHETIC_URL);
            assertThat(parse(read.stdout()).get("mode").textValue()).isEqualTo("READ");
            var write = process(fixture, directory, ACTION, "presign", PATH, OBJECT,
                    "--file-url-mode", "write", "--file-url-ttl", "30");
            assertThat(write.exit()).isZero();
            assertThat(parse(write.stdout()).get("mode").textValue()).isEqualTo("WRITE");
            String path = "音频/a+b & c.wav";
            var stable = process(fixture, directory, ACTION, "stage-url", PATH, path);
            assertThat(stable.exit()).isZero();
            assertThat(parse(stable.stdout()).get("url").textValue()).isEqualTo(fixture.stageUrl(path));
            var unsupported = process(fixture, directory, ACTION, "presign", PATH, "unsupported.wav",
                    "--file-url-mode", "read");
            assertThat(unsupported.exit()).isNotZero();
            assertThat(unsupported.stdout()).isEmpty();
            assertThat(fixture.operations).containsExactly("presigned-read:30", "presigned-write:30",
                    "stage-url", "presigned-read:120");
            assertThat(fixture.workerCalls).hasValue(0);
        }
    }

    @Test
    void invalidArgumentsFailBeforeAnyCoordinatorOrWorkerRequest() throws Exception {
        try (var fixture = new Fixture()) {
            for (String[] flags : List.of(new String[]{PATH, OBJECT},
                    new String[]{ACTION, "metadata"},
                    new String[]{ACTION, "metadata", PATH, "images/../other"},
                    new String[]{ACTION, "list", PATH, OBJECT},
                    new String[]{ACTION, "list", "--file-page-size", "1001"},
                    new String[]{ACTION, "list", "--file-page-size", "0"},
                    new String[]{ACTION, "list", "--file-chunk-bytes", "999999999"},
                    new String[]{ACTION, "list", "--query-timeout", "2s"},
                    new String[]{ACTION, "list", "--stage-import-action", "status"},
                    new String[]{ACTION, "list", "--file", "q.sql"},
                    new String[]{ACTION, "delete", PATH, OBJECT},
                    new String[]{ACTION, "presign", PATH, OBJECT, "--file-url-mode", "unknown"},
                    new String[]{ACTION, "presign", PATH, OBJECT, "--file-url-mode", "read", "--file-url-ttl", "604801"},
                    new String[]{ACTION, "stage-url", PATH, OBJECT, "--file-url-mode", "read"})) {
                assertThatThrownBy(() -> run(fixture, flags)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThat(fixture.operations).isEmpty();
            assertThat(fixture.workerCalls).hasValue(0);
        }
    }

    @Test
    void actualProcessEmitsOnlySuccessfulReceiptAndUsesIndependentWorkerPemTrust(@TempDir Path directory)
            throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("worker", "localhost", false);
            var worker = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            worker.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            try (var fixture = new Fixture(worker, "https://localhost:", false, authority.root())) {
                var success = process(fixture, directory, ACTION, "stat", PATH, OBJECT);
                assertThat(success.exit()).isZero();
                assertThat(parse(success.stdout()).get("version").textValue()).isEqualTo(VERSION);
                var failure = process(fixture, directory, ACTION, "stat", PATH, "images/unknown.bin");
                assertThat(failure.exit()).isNotZero();
                assertThat(failure.stdout()).isEmpty();
                var untrusted = processWithoutCa(fixture, directory, ACTION, "metadata", PATH, OBJECT);
                assertThat(untrusted.exit()).isNotZero();
                assertThat(untrusted.stdout()).isEmpty();
                assertThat(fixture.workerCalls).hasValue(2);
                assertThat(fixture.operations).containsExactly("head", "head", "head");
            }
        }
    }

    private static com.fasterxml.jackson.databind.JsonNode parse(String json) throws IOException {
        return JsonMapperFactory.reader().readTree(json);
    }

    private static String run(Fixture fixture, String... flags) {
        var output = new ByteArrayOutputStream();
        try (var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            PangrovaCli.run(arguments(fixture, true, flags), new BufferedReader(new StringReader("")), out);
        }
        return output.toString(StandardCharsets.UTF_8);
    }

    private static String[] arguments(Fixture fixture, boolean useCa, String... flags) {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(fixture.coordinator.getAddress().getPort()), "--token", "file-fixture",
                "--file-kind", "stages", "--file-catalog", "lake", "--file-schema", "raw", "--file-space", "media",
                "--file-worker-origins", fixture.origin, "--file-allow-plain-http", Boolean.toString(fixture.plain)));
        if (useCa && fixture.ca != null) args.addAll(List.of("--file-worker-ca", fixture.ca.toString()));
        args.addAll(List.of(flags));
        return args.toArray(String[]::new);
    }

    private static ProcessReceipt process(Fixture fixture, Path directory, String... flags) throws Exception {
        return process(fixture, directory, true, flags);
    }

    private static ProcessReceipt processWithoutCa(Fixture fixture, Path directory, String... flags) throws Exception {
        return process(fixture, directory, false, flags);
    }

    private static ProcessReceipt process(Fixture fixture, Path directory, boolean useCa, String... flags) throws Exception {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        String runtime = Arrays.stream(System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", runtime, PangrovaCli.class.getName()));
        command.addAll(List.of(arguments(fixture, useCa, flags)));
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        if (!child.waitFor(20, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI FILE process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout));
    }

    private record ProcessReceipt(int exit, String stdout) {}

    private static final class Fixture implements AutoCloseable {
        private final HttpServer coordinator;
        private final HttpServer worker;
        private final String origin;
        private final boolean plain;
        private final Path ca;
        private final List<String> operations = new CopyOnWriteArrayList<>();
        private final AtomicInteger workerCalls = new AtomicInteger();
        private final AtomicInteger deletes = new AtomicInteger();
        private final Map<String, String> descriptors = new java.util.concurrent.ConcurrentHashMap<>();

        Fixture() throws IOException {
            this(HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0), "http://127.0.0.1:", true, null);
        }

        Fixture(HttpServer worker, String prefix, boolean plain, Path ca) throws IOException {
            this.worker = worker;
            this.origin = prefix + worker.getAddress().getPort();
            this.plain = plain;
            this.ca = ca;
            worker.createContext("/v1/file-space/", this::worker);
            worker.start();
            coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            coordinator.createContext("/v1/stages/lake/raw/media/files/access", exchange -> {
                assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer file-fixture");
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                String operation = body.get("operation").textValue();
                String path = body.get("path").textValue();
                operations.add(operation);
                String descriptor = "grant-" + operations.size();
                descriptors.put(descriptor, path);
                json(exchange, Map.of("path", path, "operation", operation, "workerUrl", origin,
                        "descriptor", descriptor, "signature", "fixture-signature",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(60).toEpochMilli()));
            });
            coordinator.createContext("/v1/stages/lake/raw/media/files/presign", this::presign);
            coordinator.createContext("/v1/stages/lake/raw/media/files/stage-url", exchange -> {
                assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer file-fixture");
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                operations.add("stage-url");
                json(exchange, Map.of("url", stageUrl(body.get("path").textValue())));
            });
            coordinator.start();
        }

        private String stageUrl(String path) {
            return "http://127.0.0.1:" + coordinator.getAddress().getPort()
                    + "/v1/stage-files/" + STABLE_ID + "?path=" + UriComponents.encode(path);
        }

        private void presign(HttpExchange exchange) throws IOException {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer file-fixture");
            var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            String mode = body.get("read").booleanValue() ? "presigned-read" : "presigned-write";
            String path = body.get("path").textValue();
            operations.add(mode + ":" + body.get("ttlSeconds").longValue());
            if ("unsupported.wav".equals(path)) {
                json(exchange, 503, Map.of("error", "provider URL unsupported"));
            } else {
                json(exchange, Map.of("url", SYNTHETIC_URL, "path", path, "mode", mode,
                        "expiresAtEpochMillis", Instant.now().plusSeconds(20).toEpochMilli()));
            }
        }

        private void worker(HttpExchange exchange) throws IOException {
            workerCalls.incrementAndGet();
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isNull();
            if ("DELETE".equals(exchange.getRequestMethod())) {
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                assertThat(body.size()).isEqualTo(1);
                assertThat(body.get("expectedVersion").textValue()).isEqualTo(VERSION);
                if (deletes.incrementAndGet() == 1) {
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                } else {
                    json(exchange, 404, Map.of("error", "not found"));
                }
            } else if (exchange.getRequestURI().getPath().endsWith("/head")) {
                String query = exchange.getRequestURI().getRawQuery();
                String descriptor = query.substring("descriptor=".length(), query.indexOf('&'));
                json(exchange, metadata(descriptors.get(descriptor)));
            } else {
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                boolean first = body.get("pageToken").isNull();
                if (!first) assertThat(body.get("pageToken").textValue()).isEqualTo(PAGE_TOKEN);
                var fields = new LinkedHashMap<String, Object>();
                fields.put("files", first ? List.of(metadata(OBJECT)) : List.of());
                fields.put("nextPageToken", first ? PAGE_TOKEN : null);
                json(exchange, fields);
            }
        }

        @Override public void close() {
            coordinator.stop(0);
            worker.stop(0);
        }
    }

    private static Map<String, Object> metadata(String path) {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("path", path);
        fields.put("size", 8);
        fields.put("lastModified", Instant.EPOCH.toString());
        fields.put("etag", null);
        fields.put("contentType", "image/png");
        fields.put("providerVersion", OBJECT.equals(path) ? VERSION : null);
        fields.put("md5", null);
        fields.put("immutableVersionId", OBJECT.equals(path) ? VERSION : null);
        return fields;
    }

    private static void json(HttpExchange exchange, Object value) throws IOException {
        json(exchange, 200, value);
    }

    private static void json(HttpExchange exchange, int status, Object value) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }
}
