package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.nio.charset.StandardCharsets;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.json.JsonMapperFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliBatchArgsTest {
    @TempDir Path directory;

    @Test
    void repeatedSessionPropertiesAreBoundOnlyToSqlAndRejectAmbiguousMeaning() {
        var args = PangrovaCli.parseArgs(new String[] {"--session-property", "timezone=UTC",
                "--session-property", "locale=zh-CN", "--catalog", "lake"});
        assertThat(args.sessionProperties).isEqualTo(
                java.util.Map.of("catalog", "lake", "timezone", "UTC", "locale", "zh-CN"));
        for (String[] invalid : new String[][] {
                {"--session-property", "key"}, {"--session-property", " =value"},
                {"--session-property", "key= "}, {"--session-property", "x=1", "--session-property", "x=2"},
                {"--session-property", "schema=x", "--schema", "y"},
                {"--catalog", "lake", "--session-property", "catalog=lake"},
                {"--catalog-action", "list", "--session-property", "key=value"}}) {
            assertThatThrownBy(() -> PangrovaCli.parseArgs(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void retainsBatchPathsAndSchema() {
        var args = PangrovaCli.parseArgs(new String[]{"--file", "q01.sql", "--schema", "tpch",
                "--output", "result.txt", "--execution-receipt", "receipt.json"});
        assertThat(args.execution).isInstanceOf(PangrovaCli.BatchRun.class);
        var files = ((PangrovaCli.BatchRun) args.execution).files();
        assertThat(files.file()).isEqualTo(Path.of("q01.sql"));
        assertThat(args.sessionProperties).containsOnlyKeys("schema").containsEntry("schema", "tpch");
        assertThat(files.output()).isEqualTo(Path.of("result.txt"));
        assertThat(files.receipt()).isEqualTo(Path.of("receipt.json"));
    }

    @Test
    void rejectsUnknownDuplicateIncompleteAndMisplacedBatchOptions() {
        for (var args : new String[][]{{"--unknown", "value"}, {"--host", "a", "--host", "b"},
                {"--file"}, {"--file", "--schema", "tpch"}, {"q01.sql"}, {"--file", " "},
                {"--output", "result.txt"}, {"--execution-receipt", "receipt.json"},
                {"--file", "a.sql", "--output", "./a.sql"},
                {"--file", "a.sql", "--output", "result", "--execution-receipt", "result"}}) {
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void missingOrBlankFileFailsBeforeConnectingAndNeverWritesReceipt() throws Exception {
        var file = directory.resolve("query.sql");
        var receipt = directory.resolve("receipt.json");
        var args = new String[]{"--file", file.toString(), "--execution-receipt", receipt.toString()};
        assertThatThrownBy(() -> PangrovaCli.run(args, new BufferedReader(new StringReader("")), System.out))
                .isInstanceOf(java.io.UncheckedIOException.class);
        Files.writeString(file, " \n");
        assertThatThrownBy(() -> PangrovaCli.run(args, new BufferedReader(new StringReader("")), System.out))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("blank");
        assertThat(receipt).doesNotExist();
    }

    @Test
    void existingReceiptCannotBeReusedAsSuccess() throws Exception {
        var file = directory.resolve("query.sql");
        var receipt = directory.resolve("receipt.json");
        Files.writeString(file, "SELECT 1");
        Files.writeString(receipt, "prior execution");
        assertThatThrownBy(() -> PangrovaCli.run(new String[]{"--file", file.toString(),
                "--execution-receipt", receipt.toString()}, new BufferedReader(new StringReader("")), System.out))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("already exists");
        assertThat(Files.readString(receipt)).isEqualTo("prior execution");
    }
    @Test
    void selectedBatchSubmitsExactKeyAndRevisionThroughActualHttp() throws Exception {
        var id = UUID.randomUUID();
        var captured = new AtomicReference<SubmitQueryRequest>();
        var receivedKey = new AtomicReference<String>();
        var submissions = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            submissions.incrementAndGet();
            receivedKey.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            captured.set(JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class));
            byte[] response = """
                    {"query_id":"cli-selected","state":"FINISHED","result_disposition":"NONE"}
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var file = directory.resolve("selected.sql");
            var receipt = directory.resolve("selected-receipt.json");
            var output = directory.resolve("selected-result.txt");
            Files.writeString(file, "CREATE TABLE example (id INT)");
            String[] arguments = {"--host", "127.0.0.1", "--port", Integer.toString(server.getAddress().getPort()),
                    "--file", file.toString(), "--output", output.toString(), "--execution-receipt", receipt.toString(),
                    "--sql-session-id", id.toString(), "--sql-session-revision", "7", "--idempotency-key", "cli-exact",
                    "--schema", "explicit", "--session-property", "timezone=UTC",
                    "--session-property", "source.filter=id=1"};
            PangrovaCli.run(arguments, new BufferedReader(new StringReader("")), System.out);
            assertThat(submissions).hasValue(1);
            assertThat(receivedKey).hasValue("cli-exact");
            assertThat(captured.get().sqlSession()).isEqualTo(
                    new org.pangrova.common.client.query.SqlSessionSelection(id, 7));
            assertThat(captured.get().sessionProperties()).isEqualTo(java.util.Map.of(
                    "schema", "explicit", "timezone", "UTC", "source.filter", "id=1"));
            var accepted = JsonMapperFactory.create().readTree(receipt.toFile());
            assertThat(accepted.path("queryId").asText()).isEqualTo("cli-selected");
            assertThat(accepted.path("sqlSessionId").asText()).isEqualTo(id.toString());
            assertThat(accepted.path("sqlSessionRevision").asInt()).isEqualTo(7);
            assertThat(accepted.path("resultConsumed").asBoolean()).isTrue();
            assertThat(Files.readString(output)).contains("cli-selected");
            assertThatThrownBy(() -> PangrovaCli.run(arguments, new BufferedReader(new StringReader("")), System.out))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("already exists");
            assertThat(submissions).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void selectedBatchRejectsPartialOrInteractiveSelectionBeforeAnySubmission() {
        String id = UUID.randomUUID().toString();
        for (String[] args : new String[][]{
                {"--file", "a.sql", "--sql-session-id", id},
                {"--file", "a.sql", "--sql-session-id", id, "--sql-session-revision", "0"},
                {"--sql-session-id", id, "--sql-session-revision", "0", "--idempotency-key", "key"},
                {"--file", "a.sql", "--sql-session-id", id, "--sql-session-revision", "1.5",
                        "--idempotency-key", "key"},
                {"--file", "a.sql", "--sql-session-id", id, "--sql-session-revision", "01",
                        "--idempotency-key", "key"},
                {"--file", "a.sql", "--sql-session-id", id, "--sql-session-revision", "1",
                        "--idempotency-key", "a,b"}}) {
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class);
        }
    }

}
