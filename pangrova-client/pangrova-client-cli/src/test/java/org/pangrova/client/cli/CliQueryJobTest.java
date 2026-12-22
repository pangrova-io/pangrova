package org.pangrova.client.cli;

import org.pangrova.client.cli.enums.QueryJobResultState;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliQueryJobTest {
    private static final String QUERY_ID = "00000000-0000-0000-0000-000000000001";
    private static final String SESSION_ID = "00000000-0000-0000-0000-000000000002";
    private static final String ROUTE_TICKET = "synthetic-owner-fixture";
    private static final String TOKEN = "query-fixture";
    private static final String SQL = "SELECT 1";
    private static final String RESULT_TICKET = "fixture-result-ticket";
    private static final String LONG_VALUE = "warehouse".repeat(20);

    @Test
    void historyMergeAcceptsOnceAndReopensTheExactPrivateReceipt(@TempDir Path directory) throws Exception {
        var request = directory.resolve("enrollment.json");
        var receipt = directory.resolve("merge.json");
        var history = new org.pangrova.client.http.DatasetClient.RetainedHistory(
                new org.pangrova.common.client.dataset.DatasetVersionId("events", "raw", "orders", 1),
                "a".repeat(64), List.of("id"), "b".repeat(64), Long.MAX_VALUE, 2);
        var enrollment = JsonMapperFactory.create().valueToTree(history);
        String[] options = {"--dataset-history-request", request.toString(), "--idempotency-key", "merge-fixture"};
        try (var fixture = new Fixture(receipt)) {
            fixture.enableResult(ResultMode.NO_RESULT);
            Files.writeString(request, enrollment.toString());
            var submitted = process(fixture, directory, receipt, "submit-history-merge", options);
            assertThat(submitted.exit()).as(submitted.stderr()).isZero();
            assertThat(json(submitted.stdout()).get("query_id").textValue()).isEqualTo(QUERY_ID);
            assertThat(submitted.stdout() + submitted.stderr()).doesNotContain(ROUTE_TICKET, "merge-fixture", TOKEN);
            var privateReceipt = Files.readString(receipt);
            assertThat(json(privateReceipt).has("sql_sha256")).isFalse();
            assertThat(QueryJobReceipt.readEvidence(privateReceipt).historyMerge()).isTrue();
            assertThatThrownBy(() -> QueryJobReceipt.readEvidence(privateReceipt.replace(ROUTE_TICKET, "")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(consume(fixture, directory, receipt, directory.resolve("unused.arrow"), "5s").exit())
                    .isNotZero();
            assertThat(Files.getPosixFilePermissions(receipt))
                    .isEqualTo(PosixFilePermissions.fromString("rw-------"));
            assertThat(process(fixture, directory, receipt, "submit-history-merge", options).exit()).isNotZero();
            Files.delete(request);
            var observed = process(fixture, directory, receipt, "status");
            var drained = process(fixture, directory, receipt, "await", "--query-job-target", "drained",
                    "--query-job-timeout", "5s");
            assertThat(observed.exit()).as(observed.stderr()).isZero();
            assertThat(drained.exit()).as(drained.stderr()).isZero();
            assertThat(json(drained.stdout()).get("drained").booleanValue()).isTrue();
            assertThat(json(drained.stdout()).get("state").textValue()).isEqualTo("FINISHED");
            assertThat(observed.stdout() + drained.stdout()).doesNotContain(ROUTE_TICKET, "merge-fixture", TOKEN);
            assertThat(Files.readString(receipt)).isEqualTo(privateReceipt);
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.observations).hasSize(2);
        }
    }

    @Test
    void rejectedHistoryMergeRetainsTheUnknownMarkerAndNeverReplays(@TempDir Path directory) throws Exception {
        var request = directory.resolve("enrollment.json");
        var receipt = directory.resolve("merge.json");
        String[] options = {"--dataset-history-request", request.toString(), "--idempotency-key", "merge-fixture"};
        var history = new org.pangrova.client.http.DatasetClient.RetainedHistory(
                new org.pangrova.common.client.dataset.DatasetVersionId("events", "raw", "orders", 1),
                "a".repeat(64), List.of("id"), "b".repeat(64), Long.MAX_VALUE, 2);
        var enrollment = JsonMapperFactory.create().valueToTree(history);
        try (var fixture = new Fixture(receipt)) {
            Files.writeString(request, ((com.fasterxml.jackson.databind.node.ObjectNode) enrollment.deepCopy())
                    .put("baseSnapshotId", 3).toString());
            assertThat(process(fixture, directory, receipt, "submit-history-merge", options).exit()).isNotZero();
            assertThat(receipt).doesNotExist();
            assertThat(fixture.submitCalls).hasValue(0);
            Files.writeString(request, enrollment.toString());
            fixture.submitFailure = true;
            var failed = process(fixture, directory, receipt, "submit-history-merge", options);
            assertThat(failed.exit()).isNotZero();
            assertThat(failed.stdout() + failed.stderr()).doesNotContain(ROUTE_TICKET, "merge-fixture", TOKEN);
            assertThat(json(Files.readString(receipt)).get("phase").textValue()).isEqualTo("SUBMISSION_UNCONFIRMED");
            assertThat(process(fixture, directory, receipt, "status").exit()).isNotZero();
            assertThat(process(fixture, directory, receipt, "submit-history-merge", options).exit()).isNotZero();
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.observations).isEmpty();
        }
    }

    @Test
    void jobIntentAndRequestUseBoundValuesOnlyAfterSuccessfulValidation(@TempDir Path directory)
            throws Exception {
        Path template = Files.writeString(directory.resolve("template.sql"), "SELECT ?");
        Path values = Files.writeString(directory.resolve("values.json"), "[]");
        Path receipt = directory.resolve("job.json");
        try (var fixture = new Fixture(receipt)) {
            String[] options = {"--file", template.toString(), "--parameters-file", values.toString()};
            assertThat(process(fixture, directory, receipt, "submit", options).exit()).isNotZero();
            assertThat(receipt).doesNotExist();
            Files.writeString(values, "[1]");
            var submitted = process(fixture, directory, receipt, "submit", options);
            assertThat(submitted.exit()).as(submitted.stderr()).isZero();
            assertThat(json(Files.readString(receipt)).get("sql_sha256").textValue())
                    .isEqualTo(Sha256Digests.sha256Hex(SQL));
        }
    }

    @Test
    void crossProcessSubmitObservationCancelAndDrainRetainTheSameOwnerReceipt(@TempDir Path directory)
            throws Exception {
        Path sql = sql(directory);
        Path receipt = directory.resolve("job.json");
        try (var fixture = new Fixture(receipt)) {
            var submitted = process(fixture, directory, receipt, "submit", "--file", sql.toString());
            assertThat(submitted.exit()).as(submitted.stderr()).isZero();
            var accepted = json(submitted.stdout());
            assertThat(accepted.get("accepted").booleanValue()).isTrue();
            assertThat(accepted.get("query_id").textValue()).isEqualTo(QUERY_ID);
            assertThat(accepted.get("state").textValue()).isEqualTo("QUEUED");
            assertThat(submitted.stdout()).doesNotContain(ROUTE_TICKET);
            String retained = Files.readString(receipt);
            assertThat(QueryJobReceipt.readAccepted(retained)).isEqualTo(fixture.submission());
            assertThat(json(retained).get("idempotency_key").textValue()).isEqualTo(fixture.key);
            assertThat(json(retained).get("sql_sha256").textValue()).isEqualTo(Sha256Digests.sha256Hex(SQL));
            assertThat(submitted.stdout()).doesNotContain(fixture.key);
            assertThat(Files.getPosixFilePermissions(receipt))
                    .isEqualTo(PosixFilePermissions.fromString("rw-------"));
            var status = process(fixture, directory, receipt, "status");
            assertThat(status.exit()).as(status.stderr()).isZero();
            var observed = json(status.stdout());
            assertThat(observed.get("state").textValue()).isEqualTo("RUNNING");
            assertThat(observed.get("drained").booleanValue()).isFalse();
            var cancelled = process(fixture, directory, receipt, "cancel");
            assertThat(cancelled.exit()).as(cancelled.stderr()).isZero();
            assertThat(json(cancelled.stdout()).get("outcome").textValue()).isEqualTo("CANCEL_ACCEPTED");
            assertThat(json(cancelled.stdout()).has("state")).isFalse();
            var drained = process(fixture, directory, receipt, "await",
                    "--query-job-target", "drained", "--query-job-timeout", "5s");
            assertThat(drained.exit()).as(drained.stderr()).isZero();
            var completed = json(drained.stdout());
            assertThat(completed.get("state").textValue()).isEqualTo("CANCELLED");
            assertThat(completed.get("drained").booleanValue()).isTrue();
            assertThat(completed.get("wait_target").textValue()).isEqualTo("DRAINED");
            assertThat(status.stdout() + cancelled.stdout() + drained.stdout()).doesNotContain(ROUTE_TICKET);
            assertThat(Files.readString(receipt)).isEqualTo(retained);
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.cancelCalls).hasValue(1);
            assertThat(fixture.observations).hasSize(3);
            assertThat(fixture.observations.get(0)).contains("waitMs=0").doesNotContain("until=");
            assertThat(fixture.observations.subList(1, 3)).allMatch(query -> query.contains("until=DRAINED"));
        }
    }

    @Test
    void selectedExactSessionUsesTheExistingRequestContractAndNoReplay(@TempDir Path directory) throws Exception {
        Path sql = sql(directory);
        Path receipt = directory.resolve("selected.json");
        try (var fixture = new Fixture(receipt)) {
            fixture.selected = true;
            var submitted = process(fixture, directory, receipt, "submit", "--file", sql.toString(),
                    "--catalog", "lake", "--schema", "raw", "--session-property", "locale=zh-CN",
                    "--sql-session-id", SESSION_ID,
                    "--sql-session-revision", "3", "--idempotency-key", "retained-selected-key");
            assertThat(submitted.exit()).as(submitted.stderr()).isZero();
            var repeat = process(fixture, directory, receipt, "submit", "--file", sql.toString(),
                    "--catalog", "lake", "--schema", "raw", "--session-property", "locale=zh-CN",
                    "--sql-session-id", SESSION_ID,
                    "--sql-session-revision", "3", "--idempotency-key", "retained-selected-key");
            assertThat(repeat.exit()).isNotZero();
            assertThat(repeat.stdout()).isEmpty();
            assertThat(fixture.submitCalls).hasValue(1);
        }
    }

    @Test
    void unsuccessfulSubmissionLeavesDurableUnconfirmedMarkerAndCannotBeSilentlyReplayed(@TempDir Path directory)
            throws Exception {
        Path sql = sql(directory);
        Path receipt = directory.resolve("unconfirmed.json");
        try (var fixture = new Fixture(receipt)) {
            fixture.submitFailure = true;
            var failed = process(fixture, directory, receipt, "submit", "--file", sql.toString());
            assertThat(failed.exit()).isNotZero();
            assertThat(failed.stdout()).isEmpty();
            assertThat(Files.readString(receipt)).isEqualTo(QueryJobReceipt.intent(fixture.key, Sha256Digests.sha256Hex(SQL)));
            assertThat(fixture.submitCalls).hasValue(1);
            for (String action : List.of("status", "cancel")) {
                var refused = process(fixture, directory, receipt, action);
                assertThat(refused.exit()).isNotZero();
                assertThat(refused.stdout()).isEmpty();
            }
            var replay = process(fixture, directory, receipt, "submit", "--file", sql.toString());
            assertThat(replay.exit()).isNotZero();
            assertThat(replay.stdout()).isEmpty();
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.cancelCalls).hasValue(0);
            assertThat(fixture.observations).isEmpty();
        }
    }

    @Test
    void boundedAwaitDoesNotCancelAndPublicReceiptCannotBeRead(@TempDir Path directory) throws Exception {
        Path receipt = directory.resolve("job.json");
        try (var fixture = new Fixture(receipt)) {
            var submission = process(fixture, directory, receipt, "submit", "--file", sql(directory).toString());
            assertThat(submission.exit()).as(submission.stderr()).isZero();
            var expired = process(fixture, directory, receipt, "await",
                    "--query-job-target", "terminal", "--query-job-timeout", "1s");
            assertThat(expired.exit()).isNotZero();
            assertThat(expired.stdout()).isEmpty();
            assertThat(fixture.observations).isNotEmpty();
            assertThat(fixture.cancelCalls).hasValue(0);
            int calls = fixture.observations.size();
            Files.setPosixFilePermissions(receipt, PosixFilePermissions.fromString("rw-r--r--"));
            var publicFile = process(fixture, directory, receipt, "status");
            assertThat(publicFile.exit()).isNotZero();
            assertThat(publicFile.stdout()).isEmpty();
            assertThat(fixture.observations).hasSize(calls);
        }
    }

    @Test
    void strictLocalReceiptAndExclusivelySelectedActionAreValidatedBeforeNetwork(@TempDir Path directory)
            throws Exception {
        Path receipt = directory.resolve("job.json");
        try (var fixture = new Fixture(receipt)) {
            String accepted = QueryJobReceipt.accepted("synthetic-key", Sha256Digests.sha256Hex(SQL), fixture.submission());
            for (String malformed : List.of(accepted.replace("\"receipt_version\":1", "\"receipt_version\":2"),
                    accepted.replace("\"phase\":", "\"unexpected\":"), accepted + "{}",
                    accepted.replace("\"receipt_version\":1", "\"receipt_version\":1,\"receipt_version\":1"),
                    accepted.replace("\"submission\":{", "\"submission\":{\"unexpected\":1,"))) {
                assertThatThrownBy(() -> QueryJobReceipt.readAccepted(malformed))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "status",
                    "--sql-session-action", "head"))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "await",
                    "--query-job-target", "drained"))).isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.submitCalls).hasValue(0);
            assertThat(fixture.cancelCalls).hasValue(0);
            assertThat(fixture.observations).isEmpty();
        }
    }

    @Test
    void actualDetachedArrowExportPublishesOnlyAfterDurableClaimEofTerminalAndDrain(@TempDir Path directory)
            throws Exception {
        Path receipt = directory.resolve("job.json");
        Path output = directory.resolve("result.arrow");
        try (var fixture = new Fixture(receipt)) {
            fixture.enableResult(ResultMode.STREAM);
            assertThat(process(fixture, directory, receipt, "submit", "--file", sql(directory).toString()).exit())
                    .isZero();
            Files.writeString(output, "caller-existing");
            int observations = fixture.observations.size();
            var refused = consume(fixture, directory, receipt, output, "10s");
            assertThat(refused.exit()).isNotZero();
            assertThat(Files.readString(output)).isEqualTo("caller-existing");
            assertThat(fixture.observations).hasSize(observations);
            assertThat(fixture.resultCalls).hasValue(0);
            Files.delete(output); // This is the isolated test's own fixture file.
            var consumed = consume(fixture, directory, receipt, output, "10s");
            assertThat(consumed.exit()).as(consumed.stderr()).isZero();
            var result = json(consumed.stdout());
            assertThat(result.get("result_consumption").textValue()).isEqualTo("CONSUMED");
            assertThat(result.get("state").textValue()).isEqualTo("FINISHED");
            assertThat(result.get("drained").booleanValue()).isTrue();
            assertThat(result.get("result_rows").longValue()).isEqualTo(4L);
            assertThat(result.get("result_bytes").longValue()).isEqualTo(Files.size(output));
            String digest = Sha256Digests.sha256Hex(Files.readAllBytes(output));
            assertThat(result.get("result_sha256").textValue()).isEqualTo(digest);
            assertThat(consumed.stdout()).doesNotContain(ROUTE_TICKET, RESULT_TICKET, TOKEN);
            assertThat(Files.getPosixFilePermissions(output)).isEqualTo(PosixFilePermissions.fromString("rw-------"));
            var evidence = QueryJobReceipt.readEvidence(Files.readString(receipt));
            assertThat(evidence.submission()).isEqualTo(fixture.submission());
            assertThat(evidence.consumption().state()).isEqualTo(QueryJobResultState.CONSUMED);
            assertThat(evidence.consumption().sha256()).isEqualTo(digest);
            assertActualIpc(output, false);
            assertThat(fixture.resultCalls).hasValue(1);
            assertThat(fixture.cancelCalls).hasValue(0);
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.claimObserved).isTrue();
            int calls = fixture.observations.size();
            var duplicate = consume(fixture, directory, receipt, directory.resolve("another.arrow"), "10s");
            assertThat(duplicate.exit()).isNotZero();
            assertThat(duplicate.stdout()).isEmpty();
            assertThat(fixture.observations).hasSize(calls);
            assertThat(fixture.resultCalls).hasValue(1);
            // Existing status controls still use the exact accepted submission after consumption.
            assertThat(process(fixture, directory, receipt, "status").exit()).isZero();
            assertThat(noDrafts(directory)).isTrue();
        }
    }

    @Test
    void detachedJobUsesExplicitFlightMutualTlsOnlyForConsumption(@TempDir Path directory) throws Exception {
        var receipt = directory.resolve("job.json");
        var output = directory.resolve("result.arrow");
        try (var authority = new TestTlsAuthority(directory); var fixture = new Fixture(receipt)) {
            var client = authority.issue("job-consumer", "client", false);
            fixture.enableMutualTlsResult(authority);
            var accepted = process(fixture, directory, receipt, "submit", "--file", sql(directory).toString());
            assertThat(accepted.exit()).as(accepted.stderr()).isZero();
            var ca = authority.root().toString();
            var chain = client.certificateChain().toString();
            var key = client.privateKey().toString();
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "status",
                    "--result-tls-root-ca", ca))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "consume",
                    "--query-job-output", output.toString(), "--query-job-timeout", "10s",
                    "--result-tls-root-ca", ca, "--result-tls-certificate-chain", chain)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("supplied together");
            assertThat(fixture.resultCalls).hasValue(0);
            var consumed = process(fixture, directory, receipt, "consume",
                    "--query-job-output", output.toString(), "--query-job-timeout", "10s",
                    "--result-tls-root-ca", ca, "--result-tls-certificate-chain", chain,
                    "--result-tls-private-key", key);
            assertThat(consumed.exit()).as(consumed.stderr()).isZero();
            assertThat(consumed.stdout()).doesNotContain(ROUTE_TICKET, RESULT_TICKET, TOKEN, key);
            assertThat(json(consumed.stdout()).path("drained").booleanValue()).isTrue();
            assertThat(Files.readString(receipt)).doesNotContain(key, chain, ca);
            assertThat(fixture.submitCalls).hasValue(1);
            assertThat(fixture.resultCalls).hasValue(1);
            assertThat(fixture.claimObserved).isTrue();
            assertActualIpc(output, false);
        }
    }

    @Test
    void actualEmptyIpcAndResultlessOperationRemainDistinct(@TempDir Path directory) throws Exception {
        Path emptyReceipt = directory.resolve("empty.json");
        Path empty = directory.resolve("empty.arrow");
        try (var fixture = new Fixture(emptyReceipt)) {
            fixture.enableResult(ResultMode.EMPTY);
            assertThat(process(fixture, directory, emptyReceipt, "submit", "--file", sql(directory).toString())
                    .exit()).isZero();
            var consumed = consume(fixture, directory, emptyReceipt, empty, "10s");
            assertThat(consumed.exit()).as(consumed.stderr()).isZero();
            assertThat(json(consumed.stdout()).get("result_rows").longValue()).isZero();
            assertActualIpc(empty, true);
        }
        Path noneReceipt = directory.resolve("none.json");
        Path none = directory.resolve("none.arrow");
        try (var fixture = new Fixture(noneReceipt)) {
            fixture.enableResult(ResultMode.NO_RESULT);
            assertThat(process(fixture, directory, noneReceipt, "submit", "--file", sql(directory).toString())
                    .exit()).isZero();
            var consumed = consume(fixture, directory, noneReceipt, none, "10s");
            assertThat(consumed.exit()).as(consumed.stderr()).isZero();
            assertThat(json(consumed.stdout()).get("result_consumption").textValue()).isEqualTo("NO_RESULT");
            assertThat(json(consumed.stdout()).get("result_rows").isNull()).isTrue();
            assertThat(Files.exists(none)).isFalse();
            assertThat(fixture.resultCalls).hasValue(0);
            assertThat(QueryJobReceipt.readEvidence(Files.readString(noneReceipt)).consumption().state())
                    .isEqualTo(QueryJobResultState.NO_RESULT);
        }
    }

    @Test
    void partialFlightTerminalFailureAndDrainDeadlineNeverPublishOrReplay(@TempDir Path directory)
            throws Exception {
        for (ResultMode mode : List.of(ResultMode.PARTIAL, ResultMode.TERMINAL_FAILED,
                ResultMode.TERMINAL_MISMATCH, ResultMode.DRAIN_PENDING)) {
            Path receipt = directory.resolve(mode + ".json");
            Path output = directory.resolve(mode + ".arrow");
            try (var fixture = new Fixture(receipt)) {
                fixture.enableResult(mode);
                assertThat(process(fixture, directory, receipt, "submit", "--file", sql(directory).toString())
                        .exit()).isZero();
                var failed = consume(fixture, directory, receipt, output,
                        mode == ResultMode.DRAIN_PENDING ? "3s" : "10s");
                assertThat(failed.exit()).as(mode + " " + failed.stderr()).isNotZero();
                assertThat(failed.stdout()).isEmpty();
                assertThat(Files.exists(output)).isFalse();
                var evidence = QueryJobReceipt.readEvidence(Files.readString(receipt));
                assertThat(evidence.consumption().state()).isEqualTo(QueryJobResultState.CLAIM_UNCONFIRMED);
                assertThat(fixture.resultCalls).hasValue(1);
                assertThat(fixture.claimObserved).isTrue();
                assertThat(fixture.cancelCalls).hasValue(0);
                assertThat(noDrafts(directory)).isTrue();
                int observations = fixture.observations.size();
                var duplicate = consume(fixture, directory, receipt, directory.resolve("replay-" + mode + ".arrow"),
                        "10s");
                assertThat(duplicate.exit()).isNotZero();
                assertThat(fixture.observations).hasSize(observations);
                assertThat(fixture.resultCalls).hasValue(1);
                assertThat(fixture.submitCalls).hasValue(1);
            }
        }
    }

    @Test
    void preClaimTimeoutRemainsUnstartedAndInvalidConsumeOptionsAreLocal(@TempDir Path directory) throws Exception {
        Path receipt = directory.resolve("job.json");
        Path output = directory.resolve("result.arrow");
        try (var fixture = new Fixture(receipt)) {
            assertThat(process(fixture, directory, receipt, "submit", "--file", sql(directory).toString()).exit())
                    .isZero();
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "consume",
                    "--query-job-output", output.toString()))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "status",
                    "--query-job-output", output.toString()))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(arguments(fixture, receipt, "consume",
                    "--query-job-output", output.toString(), "--query-job-timeout", "1s", "--file",
                    sql(directory).toString()))).isInstanceOf(IllegalArgumentException.class);
            var timeout = consume(fixture, directory, receipt, output, "1s");
            assertThat(timeout.exit()).isNotZero();
            assertThat(timeout.stdout()).isEmpty();
            assertThat(Files.exists(output)).isFalse();
            assertThat(QueryJobReceipt.readEvidence(Files.readString(receipt)).consumption().state())
                    .isEqualTo(QueryJobResultState.NOT_STARTED);
            assertThat(fixture.resultCalls).hasValue(0);
            assertThat(fixture.cancelCalls).hasValue(0);
        }
    }

    private static ProcessReceipt consume(Fixture fixture, Path directory, Path receipt, Path output, String timeout)
            throws Exception {
        return process(fixture, directory, receipt, "consume", "--query-job-output", output.toString(),
                "--query-job-timeout", timeout);
    }

    private static boolean noDrafts(Path directory) throws IOException {
        try (var entries = Files.list(directory)) {
            return entries.noneMatch(path -> path.getFileName().toString().endsWith(".partial"));
        }
    }

    private static void assertActualIpc(Path output, boolean empty) throws IOException {
        try (var allocator = new RootAllocator(8L * 1024 * 1024); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getSchema().getFields()).extracting(field -> field.getName()).containsExactly("id", "text");
            assertThat(reader.loadNextBatch()).isEqualTo(!empty);
            if (empty) return;
            var ids = (IntVector) root.getVector("id");
            var text = (VarCharVector) root.getVector("text");
            assertThat(ids.get(0)).isEqualTo(1);
            assertThat(new String(text.get(0), StandardCharsets.UTF_8)).isEqualTo(LONG_VALUE);
            assertThat(text.isNull(1)).isTrue();
            assertThat(reader.loadNextBatch()).isTrue();
            assertThat(ids.get(0)).isEqualTo(3);
            assertThat(new String(text.get(1), StandardCharsets.UTF_8)).isEqualTo("湖");
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    private static Path sql(Path directory) throws IOException {
        Path sql = directory.resolve("sql.txt");
        Files.writeString(sql, SQL);
        return sql;
    }

    private static JsonNode json(String body) throws IOException {
        return JsonMapperFactory.reader().readTree(body);
    }

    private static String[] arguments(Fixture fixture, Path receipt, String action, String... flags) {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port", Integer.toString(fixture.port()),
                "--token", TOKEN, "--query-job-action", action, "--query-job-receipt", receipt.toString()));
        args.addAll(List.of(flags));
        return args.toArray(String[]::new);
    }

    private static ProcessReceipt process(Fixture fixture, Path directory, Path receipt, String action,
            String... flags) throws Exception {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        String runtime = Arrays.stream(System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", runtime, PangrovaCli.class.getName()));
        command.addAll(List.of(arguments(fixture, receipt, action, flags)));
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        if (!child.waitFor(20, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI query job process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout), Files.readString(stderr));
    }

    private record ProcessReceipt(int exit, String stdout, String stderr) {}

    private enum ResultMode {
        CONTROL_ONLY, STREAM, EMPTY, PARTIAL, TERMINAL_FAILED, TERMINAL_MISMATCH, DRAIN_PENDING, NO_RESULT
    }

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final Path receipt;
        private final AtomicInteger submitCalls = new AtomicInteger();
        private final AtomicInteger cancelCalls = new AtomicInteger();
        private final List<String> observations = new CopyOnWriteArrayList<>();
        private volatile boolean submitFailure;
        private volatile boolean selected;
        private volatile String key;
        private volatile ResultMode resultMode = ResultMode.CONTROL_ONLY;
        private RootAllocator allocator;
        private FlightServer flight;
        private volatile boolean mutualTls;
        private final AtomicInteger resultCalls = new AtomicInteger();
        private volatile boolean streamCompleted;
        private volatile boolean actualDrained;
        private volatile boolean claimObserved;

        Fixture(Path receipt) throws IOException {
            this.receipt = receipt;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/v1/query/submit", this::submit);
            server.createContext("/v1/training-datasets/events/raw/orders/versions/1/retained-history/merge-base",
                    this::merge);
            server.createContext("/v1/query/" + QUERY_ID + "/state", this::state);
            server.createContext("/v1/query/" + QUERY_ID + "/cancel", this::cancel);
            server.start();
        }

        int port() {
            return server.getAddress().getPort();
        }

        void enableResult(ResultMode mode) throws Exception {
            resultMode = mode;
            if (mode == ResultMode.NO_RESULT) return;
            allocator = new RootAllocator(32L * 1024 * 1024);
            flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                    new ResultProducer()).build().start();
        }

        void enableMutualTlsResult(TestTlsAuthority authority) throws Exception {
            var identity = authority.issueForMappedEndpoint("job-producer", "localhost",
                    java.net.InetAddress.getByName("127.0.0.1"));
            allocator = new RootAllocator(32L * 1024 * 1024);
            flight = FlightServer.builder(allocator, Location.forGrpcTls("127.0.0.1", 0), new ResultProducer())
                    .useTls(identity.certificateChain().toFile(), identity.privateKey().toFile())
                    .useMTlsClientVerification(authority.root().toFile()).build();
            flight.start();
            mutualTls = true;
            resultMode = ResultMode.STREAM;
        }

        SubmitQueryResponse submission() {
            return new SubmitQueryResponse(QUERY_ID, "QUEUED", ResultDisposition.PENDING, null, List.of(),
                    new QueryOwnerEndpoint("owner", "incarnation", "localhost", port(), ROUTE_TICKET));
        }

        private void merge(HttpExchange exchange) throws IOException {
            submitCalls.incrementAndGet();
            assertThat(exchange.getRequestMethod()).isEqualTo("POST");
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
            assertThat(exchange.getRequestHeaders().getFirst("Idempotency-Key")).isEqualTo("merge-fixture");
            assertThat(exchange.getRequestHeaders().getFirst("Prefer")).isEqualTo("respond-async");
            assertThat(json(Files.readString(receipt)).get("phase").textValue()).isEqualTo("SUBMISSION_UNCONFIRMED");
            JsonNode body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            assertThat(body.size()).isOne();
            assertThat(body.get("manifestSha256").textValue()).isEqualTo("a".repeat(64));
            if (submitFailure) {
                reply(exchange, 503, Map.of("error_code", "FIXTURE_UNAVAILABLE", "message", ROUTE_TICKET));
            } else {
                exchange.getResponseHeaders().set("Preference-Applied", "respond-async");
                reply(exchange, 202, submission());
            }
        }

        private void submit(HttpExchange exchange) throws IOException {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
            key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            assertThat(Files.readString(receipt)).isEqualTo(QueryJobReceipt.intent(key, Sha256Digests.sha256Hex(SQL)));
            assertThat(Files.getPosixFilePermissions(receipt))
                    .isEqualTo(PosixFilePermissions.fromString("rw-------"));
            submitCalls.incrementAndGet();
            JsonNode body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            assertThat(body.get("query").textValue()).isEqualTo(SQL);
            if (selected) {
                assertThat(body.at("/sql_session/session_id").textValue()).isEqualTo(SESSION_ID);
                assertThat(body.at("/sql_session/revision").longValue()).isEqualTo(3L);
                assertThat(body.at("/session_properties/catalog").textValue()).isEqualTo("lake");
                assertThat(body.at("/session_properties/schema").textValue()).isEqualTo("raw");
                assertThat(body.at("/session_properties/locale").textValue()).isEqualTo("zh-CN");
                assertThat(exchange.getRequestHeaders().getFirst("Idempotency-Key")).isEqualTo("retained-selected-key");
            } else {
                assertThat(UUID.fromString(key).toString()).isEqualTo(key);
                assertThat(body.has("sql_session")).isFalse();
            }
            if (submitFailure) {
                reply(exchange, 503, Map.of("error_code", "FIXTURE_UNAVAILABLE", "message", "fixture unavailable"));
            } else {
                reply(exchange, 200, submission());
            }
        }

        private void state(HttpExchange exchange) throws IOException {
            requireOwner(exchange);
            observations.add(exchange.getRequestURI().getRawQuery());
            if (resultMode != ResultMode.CONTROL_ONLY) {
                resultState(exchange);
                return;
            }
            boolean cancellation = cancelCalls.get() > 0;
            int version = cancellation ? observations.size() : 1;
            boolean drained = cancellation && observations.size() >= 3;
            reply(exchange, 200, Map.of("query_id", QUERY_ID, "state", cancellation ? "CANCELLED" : "RUNNING",
                    "result_disposition", cancellation ? "NONE" : "PENDING", "version", version, "drained", drained));
        }

        private void resultState(HttpExchange exchange) throws IOException {
            if (resultMode == ResultMode.NO_RESULT) {
                reply(exchange, 200, Map.of("query_id", QUERY_ID, "state", "FINISHED", "result_disposition", "NONE",
                        "version", 1, "drained", true));
                return;
            }
            if (streamCompleted && resultMode == ResultMode.TERMINAL_FAILED) {
                reply(exchange, 200, Map.of("query_id", QUERY_ID, "state", "FAILED", "result_disposition", "NONE",
                        "version", 2, "drained", false, "error", Map.of("error_code", "FIXTURE_TERMINAL_FAILED",
                                "message", "Ordinary fixture query failure")));
                return;
            }
            if (streamCompleted && resultMode == ResultMode.TERMINAL_MISMATCH) {
                reply(exchange, 200, Map.of("query_id", QUERY_ID, "state", "FINISHED", "result_disposition", "NONE",
                        "version", 2, "drained", true));
                return;
            }
            if (streamCompleted && resultMode != ResultMode.DRAIN_PENDING
                    && exchange.getRequestURI().getRawQuery().contains("until=DRAINED")) {
                actualDrained = true;
            }
            reply(exchange, 200, Map.of("query_id", QUERY_ID, "state", streamCompleted ? "FINISHED" : "RUNNING",
                    "result_disposition", "STREAM", "result_endpoint",
                    new ResultEndpoint("127.0.0.1", flight.getPort(), RESULT_TICKET, mutualTls ? "grpc+tls" : "grpc"),
                    "version", actualDrained ? 3 : streamCompleted ? 2 : 1, "drained", actualDrained));
        }

        private final class ResultProducer extends NoOpFlightProducer {
            @Override
            public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                resultCalls.incrementAndGet();
                try {
                    assertThat(new String(ticket.getBytes(), StandardCharsets.UTF_8)).isEqualTo(RESULT_TICKET);
                    var evidence = QueryJobReceipt.readEvidence(Files.readString(receipt));
                    assertThat(evidence.consumption().state()).isEqualTo(QueryJobResultState.CLAIM_UNCONFIRMED);
                    assertThat(Files.exists(Path.of(evidence.consumption().outputPath()))).isFalse();
                    assertThat(Files.getPosixFilePermissions(Path.of(evidence.consumption().draftPath())))
                            .isEqualTo(PosixFilePermissions.fromString("rw-------"));
                    claimObserved = true;
                    publish(listener);
                } catch (IOException | RuntimeException | AssertionError failure) {
                    listener.error(failure);
                }
            }

            private void publish(ServerStreamListener listener) {
                var ids = new IntVector("id", allocator);
                var text = new VarCharVector("text", allocator);
                try (var root = VectorSchemaRoot.of(ids, text)) {
                    root.allocateNew();
                    listener.start(root);
                    if (resultMode != ResultMode.EMPTY) {
                        ids.setSafe(0, 1);
                        ids.setSafe(1, 2);
                        text.setSafe(0, LONG_VALUE.getBytes(StandardCharsets.UTF_8));
                        text.setNull(1);
                        root.setRowCount(2);
                        listener.putNext();
                        if (resultMode == ResultMode.PARTIAL) {
                            listener.error(CallStatus.INTERNAL.withDescription("Ordinary partial fixture").toRuntimeException());
                            return;
                        }
                        ids.setSafe(0, 3);
                        ids.setSafe(1, 4);
                        text.setSafe(0, "second".getBytes(StandardCharsets.UTF_8));
                        text.setSafe(1, "湖".getBytes(StandardCharsets.UTF_8));
                        root.setRowCount(2);
                        listener.putNext();
                    }
                    streamCompleted = true;
                    listener.completed();
                }
            }
        }

        private void cancel(HttpExchange exchange) throws IOException {
            requireOwner(exchange);
            cancelCalls.incrementAndGet();
            reply(exchange, 202, Map.of("query_id", QUERY_ID, "cancelled", true, "outcome", "CANCEL_ACCEPTED"));
        }

        private static void requireOwner(HttpExchange exchange) {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
            assertThat(exchange.getRequestHeaders().getFirst(QueryOwnerEndpoint.ROUTE_HEADER)).isEqualTo(ROUTE_TICKET);
        }

        private static void reply(HttpExchange exchange, int status, Object value) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
        }

        @Override
        public void close() throws Exception {
            server.stop(0);
            try {
                if (flight != null) flight.close();
            } finally {
                if (allocator != null) allocator.close();
            }
        }
    }
}
