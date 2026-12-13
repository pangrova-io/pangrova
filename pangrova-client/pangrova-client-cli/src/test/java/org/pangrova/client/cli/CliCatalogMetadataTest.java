package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliCatalogMetadataTest {
    private static final String TOKEN = "catalog-cli-fixture";

    @Test
    void serverDiscoveryReportsTheExactCompatibleVersionAndRefusesMixedActions() throws Exception {
        var received = new CopyOnWriteArrayList<String>();
        try (var fixture = new Fixture(plainServer(received, "/v1/server/info", Map.of(
                "server_name", "Pangrova", "api_version", 4, "min_api_version", 2, "server_version", "5.7.2")))) {
            var result = runInProcess(baseArgs(fixture, "--server-action", "info"));
            assertThat(result.exit()).as(result.stderr()).isZero();
            assertThat(result.stdout()).contains("\"api_version\":4", "\"server_version\":\"5.7.2\"");
            assertThat(received).containsExactly("/v1/server/info");
        }
        for (var extra : List.of("--file", "--session-property", "--catalog-action")) {
            assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                    "--server-action", "info", extra, "x=y"})).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void listCatalogsReturnsNamesFromCoordinator() throws Exception {
        var received = new CopyOnWriteArrayList<String>();
        Map<String, Object> body = new HashMap<>();
        body.put("namespaces", List.of(List.of("lakehouse"), List.of("staging")));
        try (var fixture = new Fixture(plainServer(received, "/v1/namespaces", body))) {
            var args = baseArgs(fixture, "--catalog-action", "list");
            var result = runInProcess(args);
            assertThat(result.exit()).isZero();
            assertThat(result.stdout()).contains("lakehouse").contains("staging");
            assertThat(received).containsExactly("/v1/namespaces");
        }
    }

    @Test
    void listSchemasRequiresCatalogName() throws Exception {
        try (var fixture = new Fixture(plainServer(new CopyOnWriteArrayList<>(), "/v1/namespaces", Map.of()))) {
            var args = baseArgs(fixture, "--catalog-action", "schemas");
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("--catalog-name");
        }
    }

    @Test
    void listSchemasReturnsNamesForCatalog() throws Exception {
        var received = new CopyOnWriteArrayList<String>();
        Map<String, Object> body = new HashMap<>();
        body.put("namespaces", List.of(List.of("lakehouse", "default"), List.of("lakehouse", "analytics")));
        try (var fixture = new Fixture(plainServer(received, "/v1/namespaces", body))) {
            var args = baseArgs(fixture, "--catalog-action", "schemas", "--catalog-name", "lakehouse");
            var result = runInProcess(args);
            assertThat(result.exit()).isZero();
            assertThat(result.stdout()).contains("default").contains("analytics");
            assertThat(received).singleElement().satisfies(path ->
                    assertThat(path).contains("/v1/namespaces").contains("parent="));
        }
    }

    @Test
    void listTablesRequiresSchemaName() throws Exception {
        try (var fixture = new Fixture(plainServer(new CopyOnWriteArrayList<>(), "/v1/namespaces", Map.of()))) {
            var args = baseArgs(fixture, "--catalog-action", "tables", "--catalog-name", "lakehouse");
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("--schema-name");
        }
    }

    @Test
    void listTablesReturnsTablesForSchema() throws Exception {
        var received = new CopyOnWriteArrayList<String>();
        Map<String, Object> body = new HashMap<>();
        body.put("identifiers", List.of(
                Map.of("namespace", List.of("lakehouse", "default"), "name", "events"),
                Map.of("namespace", List.of("lakehouse", "default"), "name", "users")));
        try (var fixture = new Fixture(plainServer(received, "/v1/namespaces", body))) {
            var args = baseArgs(fixture, "--catalog-action", "tables",
                    "--catalog-name", "lakehouse", "--schema-name", "default");
            var result = runInProcess(args);
            assertThat(result.exit()).isZero();
            assertThat(result.stdout()).contains("events").contains("users");
        }
    }

    @Test
    void nativeMetadataUsesExplicitTablePartsAndRejectsMixedCommands() {
        for (String action : List.of("branches", "tags", "snapshots", "files", "manifests", "partitions", "indexes")) {
            var args = new ArrayList<>(List.of("--catalog-action", action, "--catalog-name", "my catalog",
                    "--schema-name", "a.b", "--query-timeout", "45s"));
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("--table-name");
            args.addAll(List.of("--table-name", "items"));
            var mode = (PangrovaCli.CatalogRun) PangrovaCli.parseArgs(args.toArray(String[]::new)).execution;
            var command = (NativeCatalogCommand) mode.command();
            assertThat(command.table().namespace()).containsExactly("my catalog", "a.b");
            assertThat(command.table().name()).isEqualTo("items");
            args.addAll(List.of("--file", "other.sql"));
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void unknownCatalogActionIsRejected() {
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                "--host", "localhost", "--catalog-action", "drop"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown catalog action");
    }

    @Test
    void catalogActionWithoutActionButWithOptionsIsRejected() {
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                "--host", "localhost", "--catalog-name", "lakehouse"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--catalog-action");
    }

    @Test
    void catalogListRejectsUnrelatedOptions() {
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                "--host", "localhost", "--catalog-action", "list", "--catalog-name", "lakehouse"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not accept");
    }

    private static HttpServer plainServer(CopyOnWriteArrayList<String> received, String contextPath,
            Map<String, Object> body) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(contextPath, exchange -> {
            received.add(exchange.getRequestURI().getRawPath()
                    + (exchange.getRequestURI().getRawQuery() != null
                    ? "?" + exchange.getRequestURI().getRawQuery() : ""));
            byte[] response = JsonMapperFactory.writer().writeValueAsBytes(body);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            try (exchange) {
                exchange.getResponseBody().write(response);
            }
        });
        server.start();
        return server;
    }

    private static List<String> baseArgs(Fixture fixture, String... extra) {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(fixture.server.getAddress().getPort()), "--token", TOKEN));
        for (String arg : extra) args.add(arg);
        return args;
    }

    private static ProcessReceipt runInProcess(List<String> args) throws Exception {
        var stdoutFile = java.nio.file.Files.createTempFile("catalog-stdout-", ".txt");
        var stderrFile = java.nio.file.Files.createTempFile("catalog-stderr-", ".txt");
        String classpath = java.util.Arrays.stream(System.getProperty("java.class.path")
                .split(java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(
                java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", classpath, PangrovaCli.class.getName()));
        command.addAll(args);
        var child = new ProcessBuilder(command)
                .redirectOutput(stdoutFile.toFile())
                .redirectError(stderrFile.toFile())
                .start();
        child.getOutputStream().close();
        if (!child.waitFor(15, java.util.concurrent.TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI catalog process did not exit");
        }
        return new ProcessReceipt(child.exitValue(),
                java.nio.file.Files.readString(stdoutFile),
                java.nio.file.Files.readString(stderrFile));
    }

    private record ProcessReceipt(int exit, String stdout, String stderr) {}

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;

        Fixture(HttpServer server) {
            this.server = server;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
