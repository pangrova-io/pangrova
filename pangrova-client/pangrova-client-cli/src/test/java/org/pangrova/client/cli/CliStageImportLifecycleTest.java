package org.pangrova.client.cli;

import org.pangrova.common.enums.StageImportState;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportSourcePage;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliStageImportLifecycleTest {
    private static final String ACTION = "--stage-import-action";
    private static final String ID = "--stage-import-id";
    private static final String REQUEST = "--stage-import-request";
    private static final String PATH = "/v1/stage-imports";
    private static final UUID IMPORT = UUID.randomUUID();
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID TABLE = UUID.randomUUID();
    private static final String SHA = "a".repeat(64);

    @Test
    void exactSubmitStatusBoundedSourcesCancelAndTerminalReceipt(@TempDir Path directory) throws Exception {
        var request = exactRequest();
        Path file = directory.resolve("intent.json");
        Files.writeString(file, JsonMapperFactory.writer().writeValueAsString(request));
        try (var fixture = new Fixture()) {
            var submitted = status(run(fixture, ACTION, "submit", REQUEST, file.toString()));
            assertThat(submitted.importId()).isEqualTo(IMPORT);
            assertThat(submitted.state()).isEqualTo(StageImportState.DISCOVERING);
            assertThat(status(run(fixture, ACTION, "submit", REQUEST, file.toString()))).isEqualTo(submitted);
            assertThat(status(run(fixture, ACTION, "status", ID, IMPORT.toString()))).isEqualTo(submitted);

            var first = page(run(fixture, ACTION, "sources", ID, IMPORT.toString(),
                    "--stage-source-limit", "1"));
            assertThat(first.offset()).isZero();
            assertThat(first.nextOffset()).isEqualTo(1);
            assertThat(first.sources().get(0).relativePath()).isEqualTo("a.jpg");
            var last = page(run(fixture, ACTION, "sources", ID, IMPORT.toString(),
                    "--stage-source-offset", "1", "--stage-source-limit", "1"));
            assertThat(last.nextOffset()).isNull();
            assertThat(last.sources().get(0).relativePath()).isEqualTo("z.pdf");

            var cancel = status(run(fixture, ACTION, "cancel", ID, IMPORT.toString()));
            assertThat(cancel.state()).isEqualTo(StageImportState.CANCEL_REQUESTED);
            assertThat(cancel.terminal()).isFalse();
            fixture.state.set("ABORTED");
            var output = new ByteArrayOutputStream();
            try (var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
                assertThatThrownBy(() -> PangrovaCli.run(arguments(fixture, ACTION, "await", ID,
                        IMPORT.toString(), "--stage-import-timeout", "2s"), reader(), out))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("ABORTED");
            }
            assertThat(status(output.toString(StandardCharsets.UTF_8)).state()).isEqualTo(StageImportState.ABORTED);
            assertThat(fixture.requests).hasSize(7);
            assertThat(fixture.requests).allSatisfy(received ->
                    assertThat(received.authorization()).isEqualTo("Bearer stage-fixture"));
            assertThat(fixture.requests.subList(0, 2)).allSatisfy(received -> {
                assertThat(received.method()).isEqualTo("POST");
                assertThat(JsonMapperFactory.create().readValue(received.body(), StageImportRequest.class))
                        .isEqualTo(request);
            });
            assertThat(fixture.requests.get(3).path()).endsWith("/sources?offset=0&limit=1");
            assertThat(fixture.requests.get(4).path()).endsWith("/sources?offset=1&limit=1");
            assertThat(fixture.requests.get(5).method()).isEqualTo("DELETE");
        }
    }

    @Test
    void invalidAndIncompatibleCommandsNeverReachCoordinator(@TempDir Path directory) throws Exception {
        Path malformed = directory.resolve("malformed.json");
        Files.writeString(malformed, "{\"paths\":[\"a.jpg\"]}");
        Path huge = directory.resolve("huge.json");
        try (var file = new java.io.RandomAccessFile(huge.toFile(), "rw")) {
            file.setLength(StageImportCommand.MAX_REQUEST_BYTES + 1);
        }
        try (var fixture = new Fixture()) {
            for (String[] invalid : List.of(
                    new String[]{ID, IMPORT.toString()},
                    new String[]{ACTION, "submit"},
                    new String[]{ACTION, "submit", REQUEST, malformed.toString()},
                    new String[]{ACTION, "submit", REQUEST, huge.toString()},
                    new String[]{ACTION, "status", ID, "1-1-1-1-1"},
                    new String[]{ACTION, "sources", ID, IMPORT.toString(), "--stage-source-limit", "129"},
                    new String[]{ACTION, "sources", ID, IMPORT.toString(), "--stage-source-offset", "4097"},
                    new String[]{ACTION, "await", ID, IMPORT.toString()},
                    new String[]{ACTION, "await", ID, IMPORT.toString(), "--stage-import-timeout", "999999999999999999h"},
                    new String[]{ACTION, "status", ID, IMPORT.toString(), "--catalog", "lake"},
                    new String[]{ACTION, "status", ID, IMPORT.toString(), "--sql-session-action", "head"},
                    new String[]{ACTION, "cancel", ID, IMPORT.toString(), "--file", "q.sql"},
                    new String[]{ACTION, "status", ID, IMPORT.toString(), "--result-tls-root-ca", "trust.pem"})) {
                assertThatThrownBy(() -> run(fixture, invalid)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThat(fixture.requests).isEmpty();
        }
    }

    @Test
    void actualCliProcessExitCodesAndReceipts(@TempDir Path directory) throws Exception {
        try (var fixture = new Fixture()) {
            fixture.state.set("PUBLISHED");
            var published = process(fixture, directory, ACTION, "await", ID, IMPORT.toString(),
                    "--stage-import-timeout", "2s");
            assertThat(published.exit()).isZero();
            assertThat(status(published.stdout()).state()).isEqualTo(StageImportState.PUBLISHED);

            fixture.state.set("FAILED");
            var failure = process(fixture, directory, ACTION, "await", ID, IMPORT.toString(),
                    "--stage-import-timeout", "2s");
            assertThat(failure.exit()).isNotZero();
            assertThat(status(failure.stdout()).state()).isEqualTo(StageImportState.FAILED);
            assertThat(failure.stderr()).contains("Stage import ended in FAILED");

            var observation = process(fixture, directory, ACTION, "status", ID, IMPORT.toString());
            assertThat(observation.exit()).isZero();
            assertThat(status(observation.stdout()).failureCode()).isEqualTo("STAGE_SOURCE_VERSION_CHANGED");

            int before = fixture.requests.size();
            var invalid = process(fixture, directory, ACTION, "sources", ID, IMPORT.toString(),
                    "--stage-source-limit", "0");
            assertThat(invalid.exit()).isNotZero();
            assertThat(invalid.stdout()).isEmpty();
            assertThat(fixture.requests).hasSize(before);
        }
    }

    @Test
    void transportFailureProducesNoReceiptAndAwaitDoesNotCancel() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.state.set("HTTP_ERROR");
            var output = new ByteArrayOutputStream();
            try (var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
                assertThatThrownBy(() -> PangrovaCli.run(arguments(fixture, ACTION, "status", ID,
                        IMPORT.toString()), reader(), out)).isInstanceOf(RuntimeException.class);
                assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
            }
            fixture.state.set("DISCOVERING");
            try (var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
                assertThatThrownBy(() -> PangrovaCli.run(arguments(fixture, ACTION, "await", ID,
                        IMPORT.toString(), "--stage-import-timeout", "1s"), reader(), out))
                        .isInstanceOf(RuntimeException.class);
            }
            assertThat(fixture.requests).allSatisfy(received -> assertThat(received.method()).isEqualTo("GET"));
            assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
        }
    }

    private static StageImportRequest exactRequest() {
        return new StageImportRequest(IMPORT, STAGE, TABLE, StageSourceSelection.expectedExact(List.of(
                new StageSourceSelection.Source("z.pdf", "v-z", 9L),
                new StageSourceSelection.Source("a.jpg", "v-a", 7L))));
    }

    private static StageImportStatus status(String json) throws IOException {
        return JsonMapperFactory.create().readValue(json, StageImportStatus.class);
    }

    private static StageImportSourcePage page(String json) throws IOException {
        return JsonMapperFactory.create().readValue(json, StageImportSourcePage.class);
    }

    private static BufferedReader reader() {
        return new BufferedReader(new StringReader(""));
    }

    private static String run(Fixture fixture, String... flags) {
        var output = new ByteArrayOutputStream();
        try (var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            PangrovaCli.run(arguments(fixture, flags), reader(), out);
        }
        return output.toString(StandardCharsets.UTF_8);
    }

    private static String[] arguments(Fixture fixture, String... flags) {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(fixture.server.getAddress().getPort()), "--token", "stage-fixture"));
        args.addAll(List.of(flags));
        return args.toArray(String[]::new);
    }

    private static ProcessReceipt process(Fixture fixture, Path directory, String... flags) throws Exception {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        // CLI runtime has no test-only Logback binding; keep the actual main process receipt stream separate.
        String runtime = Arrays.stream(System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", runtime, PangrovaCli.class.getName()));
        command.addAll(List.of(arguments(fixture, flags)));
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        if (!child.waitFor(15, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout), Files.readString(stderr));
    }

    private record ProcessReceipt(int exit, String stdout, String stderr) {}

    private record Received(String method, String path, String body, String authorization) {}

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final List<Received> requests = new CopyOnWriteArrayList<>();
        private final AtomicReference<String> state = new AtomicReference<>("DISCOVERING");

        Fixture() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(PATH, this::handle);
            server.start();
        }

        private void handle(HttpExchange exchange) throws IOException {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().toString();
            requests.add(new Received(method, path, new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8), exchange.getRequestHeaders().getFirst("Authorization")));
            if (state.get().equals("HTTP_ERROR")) {
                send(exchange, 503, Map.of("error_code", "SERVICE_UNAVAILABLE", "message", "Fixture unavailable"));
                return;
            }
            if (method.equals("DELETE")) {
                state.set("CANCEL_REQUESTED");
                send(exchange, 202, statusWire(state.get()));
            } else if (method.equals("POST")) {
                send(exchange, 202, statusWire(state.get()));
            } else if (path.contains("/sources")) {
                int offset = path.contains("offset=1&") ? 1 : 0;
                var page = new HashMap<String, Object>();
                page.put("status", statusWire(state.get()));
                page.put("offset", offset);
                page.put("nextOffset", offset == 0 ? 1 : null);
                page.put("sources", List.of(source(offset)));
                send(exchange, 200, page);
            } else {
                send(exchange, 200, statusWire(state.get()));
            }
        }

        private static Map<String, Object> statusWire(String state) {
            var fields = new HashMap<String, Object>();
            fields.put("importId", IMPORT.toString());
            fields.put("state", state);
            fields.put("requestedSources", 2);
            fields.put("discoveredSources", state.equals("PUBLISHED") ? 2 : 1);
            fields.put("manifestSha256", state.equals("PUBLISHED") ? SHA : null);
            fields.put("failureCode", state.equals("FAILED") ? "STAGE_SOURCE_VERSION_CHANGED" : null);
            return fields;
        }

        private static Map<String, Object> source(int ordinal) {
            var fields = new HashMap<String, Object>();
            fields.put("ordinal", ordinal);
            fields.put("relativePath", ordinal == 0 ? "a.jpg" : "z.pdf");
            fields.put("phase", ordinal == 0 ? "DISCOVERED" : "DISCOVERY_PENDING");
            fields.put("sourceSha256", ordinal == 0 ? SHA : null);
            fields.put("sizeBytes", ordinal == 0 ? 7 : null);
            fields.put("contentSha256", null);
            fields.put("mimeType", null);
            fields.put("discoveryFailureCode", null);
            return fields;
        }

        private static void send(HttpExchange exchange, int code, Object body) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(body);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(code, bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
        }

        @Override public void close() { server.stop(0); }
    }
}
