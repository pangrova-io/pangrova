package org.pangrova.client.cli;

import org.pangrova.client.cli.display.TerminalStyle;

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.client.http.PangrovaRestClientConfig.TlsSettings;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Entry point for the Pangrova command-line SQL shell.
 *
 * <p>Usage:</p>
 * <pre>
 *   java -jar pangrova-client-cli-0.1.0-SNAPSHOT-exec.jar --host localhost --port 8080
 * </pre>
 */
public final class PangrovaCli {

    static final String DEFAULT_HOST = "localhost";
    static final int DEFAULT_PORT = 8080;
    static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofMinutes(30);
    static final java.util.Set<String> CONNECTION_OPTIONS = java.util.Set.of("--host", "--port", "--token",
            "--token-env", "--user", "--password", "--password-env", "--ssl", "--ssl-trust-store",
            "--ssl-trust-store-password", "--connect-timeout", "--request-timeout");

    /** Seconds in one hour, for structured timeout parsing. */
    private static final long SECONDS_PER_HOUR = 3600;
    /** Seconds in one minute, for structured timeout parsing. */
    private static final long SECONDS_PER_MINUTE = 60;
    /** Highest valid TCP port number. */
    private static final int MAX_PORT = 65535;

    private static final Pattern DURATION_PATTERN = Pattern.compile(
            "^(?:(\\d+)h)?(?:(\\d+)m)?(?:(\\d+)s)?$");

    private PangrovaCli() {}

    /** Runs the interactive SQL shell with connection settings parsed from {@code args}. */
    public static void main(String[] args) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            int status = execute(args, reader, System.out, System.err);
            if (status != 0) {
                System.exit(status);
            }
        }
    }

    /**
     * Runs the shell and returns the process status: 0 on success or usage, 2 for an invalid
     * invocation, and 1 for any other failure.
     */
    static int execute(String[] args, BufferedReader reader, java.io.PrintStream out,
            java.io.PrintStream err) {
        try {
            run(args, reader, out, TerminalStyle.detect());
            return 0;
        } catch (IllegalArgumentException usage) {
            err.println("error: " + usage.getMessage());
            return 2;
        } catch (RuntimeException failure) {
            err.println("error: " + failure.getMessage());
            return 1;
        }
    }

    /** Returns whether the caller asked for usage instead of a connection. */
    static boolean wantsHelp(String[] args) {
        for (String arg : args) {
            if ("--help".equals(arg) || "-h".equals(arg)) {
                return true;
            }
        }
        return false;
    }

    /** Prints the connection options this shell accepts. */
    static void printUsage(java.io.PrintStream out) {
        out.println("Usage: java -jar pangrova-client-cli-<version>-exec.jar [options]");
        out.println("Connection: --host --port (default " + DEFAULT_HOST + ":" + DEFAULT_PORT + ")");
        out.println("Authentication: --token | --token-env | --user with --password");
        out.println("Transport: --ssl --ssl-trust-store --ssl-trust-store-password");
        out.println("Detached SQL: --query-job-action submit|status|cancel|await|consume --query-job-receipt FILE");
        out.println("  consume --query-job-output FILE --query-job-timeout 10m [--result-tls-root-ca PEM]");
        out.println("  For mutual TLS add --result-tls-certificate-chain PEM --result-tls-private-key PEM");
        out.println("SQL defaults: --catalog --schema --session-property name=value (repeatable)");
        out.println("Server discovery: --server-action info");
        out.println("Catalog metadata: --catalog-action list|schemas|tables --catalog-name --schema-name");
        out.println("Batch: --file --parameters-file --output --execution-receipt");
        out.println("  --catalog-action branches|tags|snapshots|files|manifests|partitions|indexes");
        out.println("  --catalog-name NAME --schema-name NAME --table-name NAME (streaming JSON Lines)");
        out.println("Media: --media-action describe|read --media-catalog NAME --media-schema NAME");
        out.println("  --media-table NAME --media-column NAME --media-version N --media-row-id N");
        out.println("  read --media-manifest SHA256 --media-offset N --media-length N --media-output FILE");
        out.println("History: --dataset-action history-source|history-progress --dataset-stream NAME");
        out.println("  history-range --dataset-stream NAME --dataset-history-request FILE");
        out.println("  history-materialize --dataset-stream NAME --dataset-history-request FILE --dataset-output FILE");
        out.println("  history-head --dataset-stream NAME --dataset-history-request FILE");
        out.println("  history-enroll|history-export --dataset-history-request FILE");
        out.println("  history-export --dataset-output FILE [--dataset-checkpoint TOKEN]");
        out.println("  --query-job-action submit-history-merge --dataset-history-request ENROLLMENT");
        out.println("    --idempotency-key KEY --query-job-receipt FILE [--query-job-timeout 30s]");
        out.println("  --query-job-action await --query-job-receipt FILE --query-job-target drained");
        out.println("    --query-job-timeout 2m");
        out.println("Dataset: --dataset-action status|export|page (export and page require --dataset-output)");
        out.println("  page --dataset-start N --dataset-stop N [--dataset-columns JSON] [--dataset-page-rows N]");
        out.println("    --dataset-checkpoint-out FILE [--dataset-checkpoint-in FILE]");
        out.println("  physical-members --dataset-member-limit N [--dataset-member-after TOKEN]");
        out.println("  physical-page --dataset-member TOKEN --dataset-page-rows N --dataset-columns JSON");
        out.println("    --dataset-output FILE --dataset-checkpoint-out FILE [--dataset-checkpoint-in FILE]");
        out.println("See docs/getting-started/clients/cli.md for the remaining command options.");
    }

    /** Runs the same shell over caller-owned console streams, without replacing global process streams. */
    public static void run(String[] args, BufferedReader reader, java.io.PrintStream out) {
        run(args, reader, out, TerminalStyle.plain());
    }

    private static void run(String[] args, BufferedReader reader, java.io.PrintStream out, TerminalStyle style) {
        if (wantsHelp(args)) {
            printUsage(out);
            return;
        }
        CliArgs parsed = parseArgs(args);
        if (parsed.execution instanceof QueryJobRun job) {
            runQueryJob(parsed, job.command(), out);
            return;
        }
        if (parsed.execution instanceof FileRun file) {
            runFileOperation(parsed, file.invocation(), out);
            return;
        }
        if (parsed.execution instanceof StageRun stage) {
            runStageCommand(parsed, stage.command(), out);
            return;
        }
        if (parsed.execution instanceof MediaRun media) {
            try (var client = createClient(parsed)) {
                writeReceipt(media.command().execute(client, parsed.queryTimeout), "Media", out);
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException("Media export failed", failure);
            }
            return;
        }
        if (parsed.execution instanceof HistoryRun history) {
            Object receipt;
            try (var client = createClient(parsed)) {
                receipt = history.command().execute(client.trainingDatasets(), parsed.queryTimeout);
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException("Dataset history export failed", failure);
            }
            writeReceipt(receipt, "Dataset history", out);
            return;
        }
        if (parsed.execution instanceof PhysicalRun physical) {
            Object receipt;
            try (var client = createClient(parsed)) {
                receipt = physical.command().execute(client.trainingDatasets(), parsed.queryTimeout);
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException("Physical Dataset operation failed", failure);
            }
            writeReceipt(receipt, "Physical Dataset", out);
            return;
        }
        if (parsed.execution instanceof DatasetPageRun page) {
            Object receipt;
            try (var client = createClient(parsed)) {
                receipt = page.command().execute(client.trainingDatasets(), parsed.queryTimeout);
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException("Dataset page export failed", failure);
            }
            writeReceipt(receipt, "Dataset page", out);
            return;
        }
        if (parsed.execution instanceof DatasetExportRun export) {
            runDatasetExport(parsed, export.command(), out);
            return;
        }
        if (parsed.execution instanceof DatasetRun dataset) {
            runDatasetCommand(parsed, dataset.command(), out);
            return;
        }
        if (parsed.execution instanceof DiagnosticsRun diagnostics) {
            runDiagnostics(parsed, diagnostics.command(), out);
            return;
        }
        if (parsed.execution instanceof ServerInfoRun) {
            try (var client = createClient(parsed)) {
                writeReceipt(client.serverInfo(), "Server info", out);
            }
            return;
        }
        if (parsed.execution instanceof CatalogRun catalog) {
            runCatalog(parsed, catalog.command(), out);
            return;
        }
        if (parsed.execution instanceof LineageRun lineage) {
            runLineage(parsed, lineage.command(), out);
            return;
        }
        if (parsed.execution instanceof SessionRun session) {
            runSessionCommand(parsed, session.command(), out);
            return;
        }
        if (parsed.execution instanceof BatchRun batch) {
            runFile(parsed, batch, reader, out);
            return;
        }
        try (PangrovaRestClient client = createClient(parsed)) {
            new SqlShell(client, reader, out, parsed.queryTimeout,
                    parsed.sessionProperties, style).run();
        }
    }

    private static void runFileOperation(CliArgs parsed, FileOperationCommand.Invocation invocation,
            java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed);
                var files = client.files(invocation.transport())) {
            receipt = invocation.command().execute(files);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("FILE local operation failed", failure);
        }
        writeReceipt(receipt, "FILE operation", out);
    }

    private static void runQueryJob(CliArgs parsed, QueryJobCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Query job receipt operation failed", failure);
        }
        writeReceipt(receipt, "Query job", out);
        command.requireSuccess(receipt);
    }

    private static void runDatasetExport(CliArgs parsed, DatasetExportCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client.trainingDatasets(), parsed.queryTimeout);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Dataset local export failed", failure);
        }
        writeReceipt(receipt, "Dataset export", out);
    }

    private static void runDatasetCommand(CliArgs parsed, DatasetMetadataCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client.trainingDatasets());
        }
        writeReceipt(receipt, "Dataset observation", out);
    }

    private static void runDiagnostics(CliArgs parsed, QueryDiagnosticsCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client.queryDiagnostics());
        }
        writeReceipt(receipt, "Query diagnostics", out);
    }

    private static void runLineage(CliArgs parsed, LineageCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client.lineage());
        }
        writeReceipt(receipt, "Lineage lookup", out);
    }

    private static void runCatalog(CliArgs parsed, CatalogMetadataCommand command, java.io.PrintStream out) {
        try (PangrovaRestClient client = createClient(parsed)) {
            command.execute(client, parsed.queryTimeout, event -> writeReceipt(event, "Catalog metadata", out));
        }
    }

    private static void runSessionCommand(CliArgs parsed, SqlSessionCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client);
        }
        writeReceipt(receipt, "SQL session", out);
    }

    private static void runStageCommand(CliArgs parsed, StageImportCommand command, java.io.PrintStream out) {
        Object receipt;
        try (PangrovaRestClient client = createClient(parsed)) {
            receipt = command.execute(client.stageImports());
        }
        writeReceipt(receipt, "Stage import", out);
        command.requireSuccess(receipt);
    }

    private static void writeReceipt(Object receipt, String operation, java.io.PrintStream out) {
        try {
            out.println(org.pangrova.common.json.JsonMapperFactory.writer().writeValueAsString(receipt));
            if (out.checkError()) throw new IOException("Failed to write " + operation + " receipt");
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(operation + " output failed", failure);
        }
    }

    private static PangrovaRestClient createClient(CliArgs parsed) {
        var builder = PangrovaRestClient.builder()
                .coordinatorHost(parsed.host)
                .coordinatorPort(parsed.port)
                .useTls(parsed.tls.enabled())
                .trustStorePath(parsed.tls.storePath())
                .trustStorePassword(parsed.tls.storePassword())
                .resultTransportSecurity(parsed.resultTransportSecurity);
        if (parsed.connectTimeout != null) builder.connectTimeout(parsed.connectTimeout);
        if (parsed.requestTimeout != null) builder.requestTimeout(parsed.requestTimeout);
        if (parsed.authentication != null) builder.authentication(parsed.authentication);
        return builder.build();
    }

    private static void runFile(CliArgs parsed, BatchRun batch, BufferedReader reader, java.io.PrintStream out) {
        var files = batch.files();
        var selected = batch.selectedSession();
        try {
            String sql = SqlBatchInput.read(files.file(), files.parameters());
            if (files.receipt() != null && Files.exists(files.receipt())) {
                throw new IllegalArgumentException("Execution receipt already exists");
            }
            String queryId;
            try (PangrovaRestClient client = createClient(parsed)) {
                if (files.output() == null) {
                    queryId = executeBatch(selected, new SqlShell(client, reader, out, parsed.queryTimeout,
                            parsed.sessionProperties, TerminalStyle.plain()), sql);
                } else {
                    queryId = executeToFile(parsed, batch, client, reader, sql);
                }
            }
            if (files.receipt() != null) {
                var fields = new java.util.HashMap<String, Object>();
                fields.put("queryId", queryId);
                fields.put("state", "FINISHED");
                fields.put("sqlSha256", org.pangrova.common.crypto.Sha256Digests.sha256Hex(sql));
                fields.put("resultConsumed", true);
                if (selected != null) {
                    fields.put("sqlSessionId", selected.selection().sessionId());
                    fields.put("sqlSessionRevision", selected.selection().revision());
                }
                String receipt = org.pangrova.common.json.JsonMapperFactory.writer().writeValueAsString(fields);
                Files.writeString(files.receipt(), receipt, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            }
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Batch SQL file or result output failed", failure);
        }
    }

    private static String executeToFile(CliArgs parsed, BatchRun batch, PangrovaRestClient client,
                                       BufferedReader reader, String sql) throws IOException {
        var result = new java.io.PrintStream(Files.newOutputStream(batch.files().output(),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), false, StandardCharsets.UTF_8);
        String queryId;
        try (result) {
            queryId = executeBatch(batch.selectedSession(), new SqlShell(client, reader, result, parsed.queryTimeout,
                    parsed.sessionProperties, TerminalStyle.plain()), sql);
        }
        if (result.checkError()) throw new IOException("Failed to close query result output");
        return queryId;
    }

    private static String executeBatch(SelectedSession selected, SqlShell shell, String sql) {
        return selected == null ? shell.execute(sql)
                : shell.execute(sql, selected.selection(), selected.idempotencyKey());
    }

    /**
     * Parses command-line arguments: {@code --host}, {@code --port}, {@code --catalog},
     * {@code --query-timeout}.
     * Unknown, duplicate and incomplete options are rejected before submitting SQL.
     */
    static CliArgs parseArgs(String[] args) {
        var properties = new java.util.LinkedHashMap<String, String>();
        var params = extractParams(args, properties);
        boolean hasOverrides = !properties.isEmpty();
        for (String key : java.util.List.of("catalog", "schema")) {
            String value = params.get("--" + key);
            if (value != null && properties.putIfAbsent(key, value) != null) {
                throw new IllegalArgumentException("Duplicate session property for --" + key);
            }
        }
        var defaults = java.util.Map.copyOf(properties);
        var mode = parseExecution(params, defaults);
        if (hasOverrides && !(mode instanceof InteractiveRun || mode instanceof BatchRun
                || mode instanceof QueryJobRun job && job.command() instanceof QueryJobCommand.Submit)) {
            throw new IllegalArgumentException("--session-property requires SQL submission");
        }
        String host = params.getOrDefault("--host", DEFAULT_HOST);
        int port = params.containsKey("--port") ? parsePort(params.get("--port")) : DEFAULT_PORT;
        Duration queryTimeout = params.containsKey("--query-timeout")
                ? parseTimeout(params.get("--query-timeout"))
                : DEFAULT_QUERY_TIMEOUT;
        return new CliArgs(host, port, defaults, queryTimeout,
                params.containsKey("--connect-timeout") ? parseTimeout(params.get("--connect-timeout")) : null,
                params.containsKey("--request-timeout") ? parseTimeout(params.get("--request-timeout")) : null,
                parseAuthentication(params), parseTls(params),
                parseResultSecurity(params), mode);
    }

    private static CliRun parseExecution(java.util.Map<String, String> params, java.util.Map<String, String> defaults) {
        if (params.containsKey("--server-action")) {
            if (!"info".equals(params.get("--server-action")) || params.keySet().stream()
                    .anyMatch(key -> !key.equals("--server-action") && !CONNECTION_OPTIONS.contains(key))) {
                throw new IllegalArgumentException("--server-action info accepts only connection options");
            }
            return new ServerInfoRun();
        }
        var media = MediaCommand.parse(params);
        if (media != null) return new MediaRun(media);
        var job = QueryJobCommand.parse(params, defaults);
        if (job != null) return new QueryJobRun(job);
        var file = FileOperationCommand.parse(params);
        if (file != null) return new FileRun(file);
        var stage = StageImportCommand.parse(params);
        if (stage != null) return new StageRun(stage);
        var history = DatasetHistoryCommand.parse(params);
        if (history != null) return new HistoryRun(history);
        var physical = DatasetPhysicalCommand.parse(params);
        if (physical != null) return new PhysicalRun(physical);
        var page = DatasetPageCommand.parse(params);
        if (page != null) return new DatasetPageRun(page);
        var export = DatasetExportCommand.parse(params);
        if (export != null) return new DatasetExportRun(export);
        var dataset = DatasetMetadataCommand.parse(params);
        if (dataset != null) return new DatasetRun(dataset);
        var diagnostics = QueryDiagnosticsCommand.parse(params);
        if (diagnostics != null) return new DiagnosticsRun(diagnostics);
        var lineage = LineageCommand.parse(params);
        if (lineage != null) return new LineageRun(lineage);
        var catalog = CatalogMetadataCommand.parse(params);
        if (catalog != null) return new CatalogRun(catalog);
        var session = SqlSessionCommand.parse(params);
        if (session != null) return new SessionRun(session);
        var selected = parseSelectedSession(params);
        if (!params.containsKey("--file")) return new InteractiveRun();
        return new BatchRun(new BatchFiles(materialPath(params.get("--file")), materialPath(params.get("--output")),
                materialPath(params.get("--execution-receipt")), materialPath(params.get("--parameters-file"))),
                selected);
    }

    static SelectedSession parseSelectedSession(java.util.Map<String, String> params) {
        String id = params.get("--sql-session-id");
        String revision = params.get("--sql-session-revision");
        String key = params.get("--idempotency-key");
        if (id == null && revision == null && key == null) return null;
        if (!params.containsKey("--file") || id == null || revision == null || key == null) {
            throw new IllegalArgumentException(
                    "Selected SQL session requires --file, ID, revision and idempotency key");
        }
        if (!revision.matches("0|[1-9][0-9]*")) {
            throw new IllegalArgumentException("Invalid exact SQL session revision");
        }
        return new SelectedSession(new SqlSessionSelection(id, Long.parseLong(revision)),
                SqlSessionIdempotencyKeys.requireValid(key));
    }

    private static void addSessionProperty(java.util.Map<String, String> properties, String pair) {
        int separator = pair.indexOf('=');
        if (separator <= 0 || pair.substring(separator + 1).isBlank()) {
            throw new IllegalArgumentException("--session-property requires a nonempty name=value");
        }
        String key = pair.substring(0, separator);
        if (key.chars().anyMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c))) {
            throw new IllegalArgumentException("Invalid --session-property name");
        }
        if (properties.putIfAbsent(key, pair.substring(separator + 1)) != null) {
            throw new IllegalArgumentException("Duplicate --session-property name");
        }
    }

    private static ResultTransportSecurity parseResultSecurity(java.util.Map<String, String> params) {
        var allowed = java.util.Set.of(
                "--result-tls-root-ca", "--result-tls-certificate-chain", "--result-tls-private-key");
        for (String option : params.keySet()) {
            if (option.startsWith("--result-tls-") && !allowed.contains(option)) {
                throw new IllegalArgumentException("Unknown result transport security option: " + option);
            }
        }
        return new ResultTransportSecurity(false, materialPath(params.get("--result-tls-root-ca")),
                materialPath(params.get("--result-tls-certificate-chain")),
                materialPath(params.get("--result-tls-private-key")));
    }

    private static java.nio.file.Path materialPath(String value) {
        return value == null ? null : java.nio.file.Path.of(value);
    }

    private static TlsSettings parseTls(java.util.Map<String, String> params) {
        String enabled = params.getOrDefault("--ssl", "false");
        if (!"true".equalsIgnoreCase(enabled) && !"false".equalsIgnoreCase(enabled)) {
            throw new IllegalArgumentException("CLI --ssl must be true or false");
        }
        return new TlsSettings(Boolean.parseBoolean(enabled), params.get("--ssl-trust-store"),
                params.get("--ssl-trust-store-password"));
    }

    private static ClientAuthentication parseAuthentication(java.util.Map<String, String> params) {
        boolean basic = params.containsKey("--user") || params.containsKey("--password")
                || params.containsKey("--password-env");
        boolean token = params.containsKey("--token");
        boolean tokenEnvironment = params.containsKey("--token-env");
        if (token && tokenEnvironment) {
            throw new IllegalArgumentException("Bearer token sources are mutually exclusive");
        }
        if (basic && (token || tokenEnvironment)) {
            throw new IllegalArgumentException("Bearer token and Basic credentials are mutually exclusive");
        }
        if (basic) {
            boolean passwordEnvironment = params.containsKey("--password-env");
            if (params.containsKey("--password") && passwordEnvironment) {
                throw new IllegalArgumentException("Basic password sources are mutually exclusive");
            }
            if (!params.containsKey("--user") || (!params.containsKey("--password") && !passwordEnvironment)) {
                throw new IllegalArgumentException(
                        "Basic credentials require --user with --password or --password-env");
            }
            String password = passwordEnvironment
                    ? readSecretEnvironment(params.get("--password-env"), "Basic password")
                    : params.get("--password");
            return ClientAuthentication.basic(params.get("--user"), password);
        }
        if (tokenEnvironment) {
            return ClientAuthentication.bearer(
                    readSecretEnvironment(params.get("--token-env"), "Bearer token"));
        }
        return token ? ClientAuthentication.bearer(params.get("--token")) : null;
    }

    /** Reads a secret from the named environment variable without ever echoing its value. */
    private static String readSecretEnvironment(String name, String description) {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException(description + " environment variable name is invalid");
        }
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(description + " environment variable is unset or blank");
        }
        return value;
    }

    /**
     * Parses a human-readable duration string into a {@link Duration}.
     * Supported formats: bare seconds ({@code 90}), or combinations of hours, minutes, and
     * seconds ({@code 30s}, {@code 5m}, {@code 2h}, {@code 1h30m}, {@code 1h0m30s}).
     *
     * @throws IllegalArgumentException if the input is blank, negative, zero, or malformed
     */
    static Duration parseTimeout(String input) {
        return parseTimeout(input, "query");
    }

    static Duration parseTimeout(String input, String operation) {
        if (input == null || input.isBlank()) {
            throw new IllegalArgumentException(operation + " timeout must not be blank");
        }

        // Try bare number (interpreted as seconds)
        if (input.matches("^-?\\d+$")) {
            return parseBareSeconds(input, operation);
        }
        return parseStructuredTimeout(input, operation);
    }

    private static Duration parseBareSeconds(String input, String operation) {
        long seconds = Long.parseLong(input);
        if (seconds <= 0) {
            throw new IllegalArgumentException(
                    operation + " timeout must be positive, got " + seconds);
        }
        return Duration.ofSeconds(seconds);
    }

    /** Parses a structured duration such as {@code 1h30m45s}. */
    private static Duration parseStructuredTimeout(String input, String operation) {
        Matcher matcher = DURATION_PATTERN.matcher(input);
        if (!isStructuredMatch(matcher)) {
            throw new IllegalArgumentException(
                    "Invalid " + operation + " timeout format: " + input
                    + ". Use formats like 30s, 5m, 2h, 1h30m, or a plain number of seconds");
        }

        long hours = groupValue(matcher, 1);
        long minutes = groupValue(matcher, 2);
        long seconds = groupValue(matcher, 3);

        long totalSeconds;
        try {
            totalSeconds = Math.addExact(Math.addExact(Math.multiplyExact(hours, SECONDS_PER_HOUR),
                    Math.multiplyExact(minutes, SECONDS_PER_MINUTE)), seconds);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(operation + " timeout is too large");
        }
        if (totalSeconds <= 0) {
            throw new IllegalArgumentException(operation + " timeout must be positive");
        }
        return Duration.ofSeconds(totalSeconds);
    }

    /** True when the matcher matched and at least one duration component is present. */
    private static boolean isStructuredMatch(Matcher matcher) {
        return matcher.matches()
                && (matcher.group(1) != null
                    || matcher.group(2) != null
                    || matcher.group(3) != null);
    }

    /** Returns the numeric value of a matcher group, or zero when absent. */
    private static long groupValue(Matcher matcher, int group) {
        return matcher.group(group) != null ? Long.parseLong(matcher.group(group)) : 0;
    }

    private static java.util.Map<String, String> extractParams(String[] args,
            java.util.Map<String, String> properties) {
        java.util.Map<String, String> params = new java.util.HashMap<>();
        var allowed = new java.util.HashSet<>(java.util.Set.of(
                "--host", "--port", "--catalog", "--schema", "--query-timeout", "--session-property", "--server-action",
                "--token", "--token-env", "--user", "--password", "--password-env", "--ssl", "--ssl-trust-store",
                "--ssl-trust-store-password",
                "--result-tls-root-ca", "--result-tls-certificate-chain", "--result-tls-private-key",
                "--file", "--parameters-file", "--output", "--execution-receipt",
                "--sql-session-id", "--sql-session-revision",
                "--idempotency-key", "--sql-session-action", "--sql-session-lifetime-ms", "--query-id",
                "--timezone", "--locale", "--connect-timeout", "--request-timeout"));
        allowed.addAll(LineageCommand.OPTIONS);
        allowed.addAll(StageImportCommand.OPTIONS);
        allowed.addAll(DatasetMetadataCommand.OPTIONS);
        allowed.addAll(MediaCommand.OPTIONS);
        allowed.addAll(DatasetHistoryCommand.OPTIONS);
        allowed.addAll(DatasetPhysicalCommand.OPTIONS);
        allowed.addAll(DatasetPageCommand.OPTIONS);
        allowed.addAll(DatasetExportCommand.OPTIONS);
        allowed.addAll(QueryDiagnosticsCommand.OPTIONS);
        allowed.addAll(FileOperationCommand.OPTIONS);
        allowed.addAll(QueryJobCommand.OPTIONS);
        allowed.addAll(CatalogMetadataCommand.OPTIONS);
        for (int i = 0; i < args.length; i++) {
            String option = args[i];
            String value;
            int separator = option.indexOf('=');
            if (separator > 0 && FileOperationCommand.OPTIONS.contains(option.substring(0, separator))) {
                value = option.substring(separator + 1);
                option = option.substring(0, separator);
            } else {
                if (!allowed.contains(option)) throw new IllegalArgumentException("Unknown CLI option: " + option);
                if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                    throw new IllegalArgumentException("Missing value for CLI option " + option);
                }
                value = args[++i];
            }
            if (option.equals("--session-property")) {
                addSessionProperty(properties, value);
            } else if (params.putIfAbsent(option, value) != null) {
                throw new IllegalArgumentException("Duplicate CLI option: " + option);
            }
        }
        if (!params.containsKey("--file") && (params.containsKey("--output")
                || params.containsKey("--execution-receipt") || params.containsKey("--parameters-file"))) {
            throw new IllegalArgumentException("Batch parameters, output and receipt require --file");
        }
        for (String option : java.util.List.of("--file", "--parameters-file", "--output", "--execution-receipt",
                "--schema", "--catalog")) {
            if (params.containsKey(option) && params.get(option).isBlank()) {
                throw new IllegalArgumentException("CLI option must not be blank: " + option);
            }
        }
        return params;
    }

    private static int parsePort(String value) {
        try {
            int port = Integer.parseInt(value);
            if (port < 1 || port > MAX_PORT) {
                throw new IllegalArgumentException(
                        "Port must be between 1 and " + MAX_PORT + ", got " + port);
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid port number: " + value, e);
        }
    }

    /**
     * Parsed CLI arguments. Immutable value holder.
     */
    static final class CliArgs {
        final String host;
        final int port;
        final java.util.Map<String, String> sessionProperties;
        final Duration queryTimeout;
        final Duration connectTimeout;
        final Duration requestTimeout;
        final ClientAuthentication authentication;
        final TlsSettings tls;
        final ResultTransportSecurity resultTransportSecurity;
        final CliRun execution;

        CliArgs(String host, int port, java.util.Map<String, String> sessionProperties, Duration queryTimeout,
                Duration connectTimeout, Duration requestTimeout,
                ClientAuthentication authentication, TlsSettings tls, ResultTransportSecurity resultTransportSecurity,
                CliRun execution) {
            this.host = host;
            this.port = port;
            this.sessionProperties = sessionProperties;
            this.queryTimeout = queryTimeout;
            this.connectTimeout = connectTimeout;
            this.requestTimeout = requestTimeout;
            this.authentication = authentication;
            this.tls = tls;
            this.resultTransportSecurity = resultTransportSecurity;
            this.execution = java.util.Objects.requireNonNull(execution, "CLI execution mode");
        }
    }

    /** Each invocation owns exactly one execution mode. */
    sealed interface CliRun permits InteractiveRun, BatchRun, SessionRun, StageRun, FileRun, QueryJobRun,
            DatasetRun, DatasetExportRun, DatasetPageRun, HistoryRun, MediaRun, DiagnosticsRun, LineageRun,
            PhysicalRun, CatalogRun, ServerInfoRun {}

    record InteractiveRun() implements CliRun {}

    record BatchRun(BatchFiles files, SelectedSession selectedSession) implements CliRun {
        BatchRun {
            java.util.Objects.requireNonNull(files, "batch files");
        }
    }

    record SessionRun(SqlSessionCommand command) implements CliRun {
        SessionRun {
            java.util.Objects.requireNonNull(command, "SQL session command");
        }
    }

    record StageRun(StageImportCommand command) implements CliRun {
        StageRun {
            java.util.Objects.requireNonNull(command, "Stage import command");
        }
    }

    record FileRun(FileOperationCommand.Invocation invocation) implements CliRun {
        FileRun {
            java.util.Objects.requireNonNull(invocation, "FILE command");
        }
    }

    record MediaRun(MediaCommand command) implements CliRun {}

    record HistoryRun(DatasetHistoryCommand command) implements CliRun {}

    record PhysicalRun(DatasetPhysicalCommand command) implements CliRun {}

    record DatasetPageRun(DatasetPageCommand command) implements CliRun {}

    record DatasetExportRun(DatasetExportCommand command) implements CliRun {
        DatasetExportRun {
            java.util.Objects.requireNonNull(command, "Dataset export command");
        }
    }

    record DatasetRun(DatasetMetadataCommand command) implements CliRun {
        DatasetRun {
            java.util.Objects.requireNonNull(command, "Dataset observation command");
        }
    }

    record DiagnosticsRun(QueryDiagnosticsCommand command) implements CliRun {
        DiagnosticsRun {
            java.util.Objects.requireNonNull(command, "Query diagnostics command");
        }
    }

    record LineageRun(LineageCommand command) implements CliRun {
        LineageRun {
            java.util.Objects.requireNonNull(command, "Lineage command");
        }
    }

    record ServerInfoRun() implements CliRun {}

    record CatalogRun(CatalogMetadataCommand command) implements CliRun {
        CatalogRun {
            java.util.Objects.requireNonNull(command, "Catalog metadata command");
        }
    }

    record QueryJobRun(QueryJobCommand command) implements CliRun {
        QueryJobRun {
            java.util.Objects.requireNonNull(command, "Query job command");
        }
    }

    record SelectedSession(SqlSessionSelection selection, String idempotencyKey) {}

    /** File identities are checked before any SQL submission can have side effects. */
    record BatchFiles(Path file, Path output, Path receipt, Path parameters) {
        BatchFiles {
            java.util.Objects.requireNonNull(file, "SQL batch input");
            var paths = new java.util.HashSet<Path>();
            for (Path path : new Path[]{file, output, receipt, parameters}) {
                if (path != null && !paths.add(path.toAbsolutePath().normalize())) {
                    throw new IllegalArgumentException(
                            "SQL input, parameters, output and receipt must use distinct paths");
                }
            }
        }
    }
}
