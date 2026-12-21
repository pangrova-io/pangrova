package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.http.QueryObservation;
import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** One explicit owner-bound query lifecycle or result operation; no implicit resubmission or cancellation. */
sealed interface QueryJobCommand {
    String ACTION = "--query-job-action";
    String RECEIPT = "--query-job-receipt";
    String TARGET = "--query-job-target";
    String TIMEOUT = "--query-job-timeout";
    String OUTPUT = "--query-job-output";
    Set<String> OPTIONS = Set.of(ACTION, RECEIPT, TARGET, TIMEOUT, OUTPUT);
    Duration DEFAULT_STATUS_TIMEOUT = Duration.ofSeconds(30);

    Object execute(PangrovaRestClient client) throws IOException;

    default void requireSuccess(Object receipt) {}

    static QueryJobCommand parse(Map<String, String> params, Map<String, String> defaults) {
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
                requireOnly(params, "--file", "--parameters-file", "--catalog", "--schema", "--sql-session-id",
                        "--sql-session-revision", "--idempotency-key");
                var sql = LocalReceiptStore.absoluteFile(Path.of(required(params, "--file")));
                var values = params.containsKey("--parameters-file")
                        ? LocalReceiptStore.absoluteFile(Path.of(required(params, "--parameters-file"))) : null;
                yield new Submit(sql, values, receipt, defaults, PangrovaCli.parseSelectedSession(params));
            }
            case "submit-history-merge" -> {
                requireOnly(params, DatasetHistoryCommand.REQUEST, "--idempotency-key", TIMEOUT);
                var file = LocalReceiptStore.absoluteFile(Path.of(required(params, DatasetHistoryCommand.REQUEST)));
                String key = SqlSessionIdempotencyKeys.requireValid(required(params, "--idempotency-key"));
                yield new SubmitHistoryMerge(file, receipt, key,
                        params.containsKey(TIMEOUT) ? timeout(params) : DEFAULT_STATUS_TIMEOUT);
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
            case "consume" -> {
                requireOnly(params, OUTPUT, TIMEOUT, "--result-tls-root-ca", "--result-tls-certificate-chain",
                        "--result-tls-private-key");
                Path output = LocalReceiptStore.absoluteFile(Path.of(required(params, OUTPUT)));
                yield new Consume(receipt, output, timeout(params));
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

    private static QueryJobReceipt.Evidence readReceipt(Path receipt) throws IOException {
        LocalReceiptStore.requirePrivate(receipt);
        return QueryJobReceipt.readEvidence(LocalReceiptStore.readExact(receipt, QueryJobReceipt.MAX_BYTES));
    }

    private static Map<String, Object> observe(PangrovaRestClient client, Path receipt, Duration timeout,
            QueryWaitTarget target) throws IOException {
        var evidence = readReceipt(receipt);
        try {
            var query = client.resumeQuery(evidence.submission());
            var status = new QueryObservation(timeout).await(query, target);
            return statusReceipt(status, evidence.historyMerge());
        } catch (PangrovaClientException failure) {
            if (!evidence.historyMerge()) throw failure;
            throw new IllegalStateException("Merge status unconfirmed. Keep the original receipt");
        }
    }

    private static Map<String, Object> statusReceipt(QueryStatusResponse status, boolean historyMerge) {
        // No private result endpoint, route ticket or credentials are emitted on stdout.
        var fields = new LinkedHashMap<String, Object>();
        fields.put("query_id", status.queryId());
        fields.put("state", status.state());
        fields.put("result_disposition", status.resultDisposition());
        fields.put("version", status.version());
        fields.put("drained", status.drained());
        // A merge status exposes no arbitrary owner-supplied diagnostic text.
        if (historyMerge) return fields;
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

    private static QueryStatusResponse requireFinished(QueryStatusResponse status) {
        if (status.lifecycleState() == QueryLifecycleState.FINISHED) return status;
        var error = status.error();
        throw new PangrovaClientException(error != null && error.errorCode() != null ? error.errorCode()
                : status.lifecycleState() == QueryLifecycleState.CANCELLED ? "QUERY_CANCELLED" : "QUERY_FAILED",
                "Query did not finish successfully; no complete result is published", null);
    }

    private static QueryStatusResponse requireDrained(QueryExecution query, QueryObservation observation,
            QueryStatusResponse terminal) {
        var finished = requireFinished(terminal);
        return Boolean.TRUE.equals(finished.drained()) ? finished
                : requireFinished(observation.await(query, QueryWaitTarget.DRAINED));
    }

    record Submit(Path sqlFile, Path parameters, Path receipt, Map<String, String> properties,
            PangrovaCli.SelectedSession selected) implements QueryJobCommand {
        public Submit {
            properties = Map.copyOf(properties);
        }

        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            LocalReceiptStore.requireDistinct(sqlFile, receipt, LocalReceiptStore.lockPath(receipt));
            if (parameters != null) {
                LocalReceiptStore.requireDistinct(parameters, receipt, LocalReceiptStore.lockPath(receipt));
            }
            String sql = SqlBatchInput.read(sqlFile, parameters);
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

    record SubmitHistoryMerge(Path input, Path receipt, String key, Duration timeout) implements QueryJobCommand {
        @Override
        public String toString() { return "SubmitHistoryMerge"; }

        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            LocalReceiptStore.requireDistinct(input, receipt, LocalReceiptStore.lockPath(receipt));
            var history = readHistory();
            var digest = Sha256Digests.sha256Hex(JsonMapperFactory.writer().writeValueAsBytes(
                    java.util.List.of("merge-base", history.id(), history.manifestSha256())));
            try (var store = new LocalReceiptStore(receipt, QueryJobReceipt.MAX_BYTES)) {
                if (LocalReceiptStore.exists(receipt)) {
                    throw new IllegalStateException("Merge receipt already exists. Reconcile the original submission");
                }
                store.persist(QueryJobReceipt.merge(key, digest, null));
                LocalReceiptStore.requirePrivate(receipt);
                SubmitQueryResponse response;
                try {
                    response = client.trainingDatasets().submitRetainedHistoryBaseMerge(history, key, timeout);
                } catch (PangrovaClientException failure) {
                    throw new IllegalStateException("Background merge unconfirmed. Reconcile the original submission");
                }
                store.persist(QueryJobReceipt.merge(key, digest, response));
                LocalReceiptStore.requirePrivate(receipt);
                return Map.of("accepted", true, "query_id", response.queryId(), "state", response.state(),
                        "result_disposition", response.resultDisposition());
            }
        }

        private DatasetClient.RetainedHistory readHistory() {
            var node = BoundedRequestInput.parse(input, QueryJobReceipt.MAX_BYTES, JsonNode.class, "retained history");
            try {
                var mapper = JsonMapperFactory.create();
                var history = mapper.treeToValue(node, DatasetClient.RetainedHistory.class);
                if (history == null || history.baseSnapshotId() != 2
                        || history.retentionUntilEpochMs() <= System.currentTimeMillis()
                        || !node.equals(mapper.readTree(mapper.writeValueAsBytes(history)))) {
                    throw new IllegalArgumentException("Expected an unexpired version 2 enrollment");
                }
                return history;
            } catch (IOException | IllegalArgumentException malformed) {
                throw new IllegalArgumentException("Expected an exact unexpired version 2 history enrollment");
            }
        }
    }

    record Status(Path receipt, Duration timeout) implements QueryJobCommand {
        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            return observe(client, receipt, timeout, QueryWaitTarget.NEXT_VERSION);
        }
    }

    record Cancel(Path receipt) implements QueryJobCommand {
        @Override
        public Cancellation execute(PangrovaRestClient client) throws IOException {
            var evidence = readReceipt(receipt);
            try {
                var query = client.resumeQuery(evidence.submission());
                return new Cancellation(query.submission().queryId(), query.cancel());
            } catch (PangrovaClientException failure) {
                if (!evidence.historyMerge()) throw failure;
                throw new IllegalStateException("Merge cancellation unconfirmed. Observe the original query");
            }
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
            var fields = observe(client, receipt, timeout, target);
            fields.put("wait_target", target);
            return fields;
        }
    }

    record Consume(Path receipt, Path output, Duration timeout) implements QueryJobCommand {
        @Override
        public Map<String, Object> execute(PangrovaRestClient client) throws IOException {
            LocalReceiptStore.requireDistinct(output, receipt, LocalReceiptStore.lockPath(receipt));
            LocalReceiptStore.requirePrivate(receipt);
            if (LocalReceiptStore.exists(output)) throw new IOException("Query result output must be a new file");
            try (var store = new LocalReceiptStore(receipt, QueryJobReceipt.MAX_BYTES)) {
                var evidence = QueryJobReceipt.readEvidence(store.load());
                evidence.requireUnclaimed();
                var observation = new QueryObservation(timeout);
                QueryExecution query = client.resumeQuery(evidence.submission());
                var ready = observation.await(query, QueryWaitTarget.RESULT_OR_TERMINAL);
                if (ready.resultDisposition() == ResultDisposition.NONE) {
                    var terminal = requireDrained(query, observation, ready);
                    if (terminal.resultDisposition() != ResultDisposition.NONE) throw inconsistentResult();
                    var completed = evidence.noResult();
                    store.persist(completed.encode());
                    LocalReceiptStore.requirePrivate(receipt);
                    return consumptionReceipt(terminal, completed.consumption());
                }
                if (ready.lifecycleState().unsuccessful()) requireFinished(ready);
                if (ready.resultDisposition() != ResultDisposition.STREAM || ready.resultEndpoint() == null) {
                    throw new PangrovaClientException("RESULT_UNAVAILABLE",
                            "Query has no available result stream", null);
                }
                return consumeStream(client, store, evidence, query, observation, ready);
            }
        }

        private Map<String, Object> consumeStream(PangrovaRestClient client, LocalReceiptStore store,
                QueryJobReceipt.Evidence evidence, QueryExecution query, QueryObservation observation,
                QueryStatusResponse ready) throws IOException {
            try (var file = new PrivateResultFile(output)) {
                var claimed = evidence.claim(output, file.draftPath());
                observation.checkActive();
                store.persist(claimed.encode());
                LocalReceiptStore.requirePrivate(receipt);
                // From this durable intent onward, even an uncertain DoGet is never replayed.
                long rows = client.exportArrowIpc(ready.resultEndpoint(), observation.deadlineEpochMillis(), file);
                var terminal = requireDrained(query, observation, observation.await(query, QueryWaitTarget.TERMINAL));
                if (terminal.resultDisposition() != ResultDisposition.STREAM
                        && terminal.resultDisposition() != ResultDisposition.UNAVAILABLE) throw inconsistentResult();
                var integrity = file.seal();
                observation.checkActive();
                file.publish();
                var completed = claimed.complete(rows, integrity.bytes(), integrity.sha256());
                store.persist(completed.encode());
                LocalReceiptStore.requirePrivate(receipt);
                return consumptionReceipt(terminal, completed.consumption());
            }
        }

        private static PangrovaClientException inconsistentResult() {
            return new PangrovaClientException("INVALID_QUERY_RESULT_DISPOSITION",
                    "Query terminal result disposition contradicts the observed result", null);
        }

        private static Map<String, Object> consumptionReceipt(QueryStatusResponse status,
                QueryJobReceipt.Consumption result) {
            var fields = statusReceipt(status, false);
            fields.put("result_consumption", result.state().name());
            fields.put("result_rows", result.rows());
            fields.put("result_bytes", result.bytes());
            fields.put("result_sha256", result.sha256());
            return fields;
        }
    }
}
