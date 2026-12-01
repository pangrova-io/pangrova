package org.pangrova.client.cli;

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.QueryWaitTarget;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** One explicit owner-bound query lifecycle action; no implicit execution, result fetch or cancellation. */
sealed interface QueryJobCommand {
    String ACTION = "--query-job-action";
    String RECEIPT = "--query-job-receipt";
    String TARGET = "--query-job-target";
    String TIMEOUT = "--query-job-timeout";
    Set<String> OPTIONS = Set.of(ACTION, RECEIPT, TARGET, TIMEOUT);
    int MAX_SQL_BYTES = 8 * 1024 * 1024;
    Duration DEFAULT_STATUS_TIMEOUT = Duration.ofSeconds(30);
    long MIN_OBSERVATION_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

    Object execute(PangrovaRestClient client) throws IOException;

    default void requireSuccess(Object receipt) {}

    static QueryJobCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("Query job options require " + ACTION);
            }
            return null;
        }
        Path receipt = LocalReceiptStore.absoluteFile(Path.of(required(params, RECEIPT)));
        return switch (action) {
            case "submit" -> {
                requireOnly(params, "--file", "--catalog", "--schema", "--sql-session-id",
                        "--sql-session-revision", "--idempotency-key");
                var sql = LocalReceiptStore.absoluteFile(Path.of(required(params, "--file")));
                yield new Submit(sql, receipt, PangrovaCli.sessionProperties(params.get("--catalog"),
                        params.get("--schema")), PangrovaCli.parseSelectedSession(params));
            }
            case "status" -> {
                requireOnly(params, TIMEOUT);
                yield new Status(receipt, params.containsKey(TIMEOUT) ? timeout(params) : DEFAULT_STATUS_TIMEOUT);
            }
            case "cancel" -> {
                requireOnly(params);
                yield new Cancel(receipt);
            }
            case "await" -> {
                requireOnly(params, TARGET, TIMEOUT);
                var target = switch (required(params, TARGET)) {
                    case "terminal" -> QueryWaitTarget.TERMINAL;
                    case "drained" -> QueryWaitTarget.DRAINED;
                    default -> throw new IllegalArgumentException("Query wait target must be terminal or drained");
                };
                yield new Await(receipt, target, timeout(params));
            }
            default -> throw new IllegalArgumentException("Unknown query job action");
        };
    }

    private static void requireOnly(Map<String, String> params, String... actionOptions) {
        var allowed = new HashSet<>(PangrovaCli.CONNECTION_OPTIONS);
        allowed.add(ACTION);
        allowed.add(RECEIPT);
        allowed.addAll(Set.of(actionOptions));
        for (String option : params.keySet()) {
            if (!allowed.contains(option)) throw new IllegalArgumentException("Query job does not accept " + option);
        }
    }

    private static String required(Map<String, String> params, String name) {
        String value = params.get(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Query job requires " + name);
        return value;
    }

    private static Duration timeout(Map<String, String> params) {
        Duration timeout = PangrovaCli.parseTimeout(required(params, TIMEOUT), "Query job");
        try {
            if (timeout.toNanos() <= 0) throw new IllegalArgumentException("Query job timeout must be positive");
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Query job timeout is too large");
        }
        return timeout;
    }

    private static QueryExecution resume(PangrovaRestClient client, Path receipt) throws IOException {
        LocalReceiptStore.requirePrivate(receipt);
        return client.resumeQuery(QueryJobReceipt.readAccepted(LocalReceiptStore.readExact(receipt,
                QueryJobReceipt.MAX_BYTES)));
    }

    private static Map<String, Object> statusReceipt(QueryStatusResponse status) {
        // No private result endpoint, route ticket or credentials are emitted on stdout.
        var fields = new LinkedHashMap<String, Object>();
        fields.put("query_id", status.queryId());
        fields.put("state", status.state());
        fields.put("result_disposition", status.resultDisposition());
        fields.put("version", status.version());
        fields.put("drained", status.drained());
        fields.put("stats", status.stats());
        if (status.error() != null) {
            var error = new LinkedHashMap<String, Object>();
            error.put("error_code", status.error().errorCode());
            error.put("error_type", status.error().errorType());
            error.put("message", status.error().message());
            fields.put("error", error);
        } else {
            fields.put("error", null);
        }
        return fields;
    }

    private static boolean reached(QueryStatusResponse status, QueryWaitTarget target) {
        return switch (target) {
            case NEXT_VERSION -> true;
            case TERMINAL -> terminal(status);
            case DRAINED -> terminal(status) && Boolean.TRUE.equals(status.drained());
            case RESULT_OR_TERMINAL -> throw new IllegalArgumentException("Query job does not consume results");
        };
    }

    private static boolean terminal(QueryStatusResponse status) {
        return switch (status.state()) {
            case "FINISHED", "FAILED", "CANCELLED" -> true;
            default -> false;
        };
    }

    private static QueryStatusResponse observe(QueryExecution execution, QueryWaitTarget target, Duration timeout) {
        long budget = timeout.toNanos();
        long start = System.nanoTime();
        while (true) {
            long remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) throw waitExpired();
            long epochDeadline = System.currentTimeMillis() + Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
            var status = execution.awaitStatus(target, epochDeadline);
            remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) throw waitExpired();
            if (reached(status, target)) return status;
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining, MIN_OBSERVATION_INTERVAL_NANOS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Query job observation was interrupted", interrupted);
            }
        }
    }

    private static IllegalStateException waitExpired() {
        return new IllegalStateException("Query job observation deadline expired; no implicit cancellation");
    }

    record Submit(Path sqlFile, Path receipt, Map<String, String> properties,
            PangrovaCli.SelectedSession selected) implements QueryJobCommand {
        public Submit {
            properties = Map.copyOf(properties);
        }

        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            LocalReceiptStore.requireDistinct(sqlFile, receipt, LocalReceiptStore.lockPath(receipt));
            String sql = LocalReceiptStore.readExact(sqlFile, MAX_SQL_BYTES);
            if (sql.isBlank()) throw new IllegalArgumentException("SQL file must not be blank");
            try (var store = new LocalReceiptStore(receipt, QueryJobReceipt.MAX_BYTES)) {
                // Force an unconfirmed marker before the one-shot non-idempotent submission.
                // An existing name, even an unconfirmed marker, must never silently submit again.
                if (LocalReceiptStore.exists(receipt)) {
                    throw new IllegalStateException(
                            "Query job receipt already exists; reconcile the existing submission");
                }
                String key = selected == null ? UUID.randomUUID().toString() : selected.idempotencyKey();
                String sqlSha256 = Sha256Digests.sha256Hex(sql);
                store.persist(QueryJobReceipt.intent(key, sqlSha256));
                LocalReceiptStore.requirePrivate(receipt);
                SubmitQueryResponse response = selected == null ? client.submitQuery(sql, properties, key)
                        : client.submitSessionQuery(sql, properties, selected.selection(), key);
                store.persist(QueryJobReceipt.accepted(key, sqlSha256, response));
                LocalReceiptStore.requirePrivate(receipt);
                return Map.of("accepted", true, "query_id", response.queryId(), "state", response.state(),
                        "result_disposition", response.resultDisposition());
            }
        }
    }

    record Status(Path receipt, Duration timeout) implements QueryJobCommand {
        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            return statusReceipt(observe(resume(client, receipt), QueryWaitTarget.NEXT_VERSION, timeout));
        }
    }

    record Cancel(Path receipt) implements QueryJobCommand {
        @Override
        public Cancellation execute(PangrovaRestClient client) throws IOException {
            QueryExecution query = resume(client, receipt);
            return new Cancellation(query.submission().queryId(), query.cancel());
        }

        @Override
        public void requireSuccess(Object result) {
            if (((Cancellation) result).outcome() == CancelOutcome.NOT_FOUND) {
                throw new IllegalStateException("Query cancellation could not establish its outcome");
            }
        }
    }

    record Cancellation(@com.fasterxml.jackson.annotation.JsonProperty("query_id") String queryId,
            CancelOutcome outcome) {}

    record Await(Path receipt, QueryWaitTarget target, Duration timeout) implements QueryJobCommand {
        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            var fields = statusReceipt(observe(resume(client, receipt), target, timeout));
            fields.put("wait_target", target);
            return fields;
        }
    }
}
