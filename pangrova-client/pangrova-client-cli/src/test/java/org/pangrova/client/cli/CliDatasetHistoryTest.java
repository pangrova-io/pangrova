package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.pangrova.client.http.DatasetClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetVersionId;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliDatasetHistoryTest {
    @TempDir Path directory;

    @Test
    void rangeReceiptOwnsAnImmutableBatchSnapshot() {
        var first = new DatasetClient.HistoryBatchCandidate(null, null, 1, 2, null);
        var second = new DatasetClient.HistoryBatchCandidate(null, null, 3, 4, null);
        var original = new ArrayList<>(List.of(first));
        var receipt = new DatasetHistoryCommand.RangeReceipt(original, 19, "sha");
        original.set(0, second);
        assertThat(receipt.batches()).containsExactly(first);
        assertThatThrownBy(() -> receipt.batches().add(second)).isInstanceOf(UnsupportedOperationException.class);
        assertThat(receipt.bytes()).isEqualTo(19);
        assertThat(receipt.sha256()).isEqualTo("sha");
    }

    @Test
    void progressAcceptsOnlyTheStreamSelector() {
        var options = List.of("--dataset-action", "history-progress", "--dataset-stream", "orders");
        assertThat(PangrovaCli.parseArgs(options.toArray(String[]::new)).execution)
                .isEqualTo(new PangrovaCli.HistoryRun(new DatasetHistoryCommand.Progress("orders")));
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{"--dataset-action", "history-progress"}))
                .isInstanceOf(IllegalArgumentException.class);
        for (String option : List.of("--dataset-history-request", "--dataset-output", "--dataset-version")) {
            var invalid = new ArrayList<>(options);
            invalid.addAll(List.of(option, "1"));
            assertThatThrownBy(() -> PangrovaCli.parseArgs(invalid.toArray(String[]::new)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void sourceAndEnrollmentAreExplicitAndNeverFollowTheStreamOnExport() throws Exception {
        var source = PangrovaCli.parseArgs(new String[]{"--dataset-action", "history-source", "--dataset-stream", "s"});
        assertThat(source.execution).isEqualTo(new PangrovaCli.HistoryRun(new DatasetHistoryCommand.Source("s")));
        var request = Files.writeString(directory.resolve("request.json"),
                "{\"originalCommitExecutionId\":\"frozen\",\"definition\":{\"lineage\":[\"lake.orders\"]}}");
        var start = new DatasetPhysicalCheckpoint("2".repeat(64), "3".repeat(64), -1, false);
        var args = parse(request, "--dataset-output", "rows.arrow", "--dataset-checkpoint", start.token());
        var command = (DatasetHistoryCommand.Export) ((PangrovaCli.HistoryRun) args.execution).command();
        assertThat(command.enrollment().execution()).isEqualTo("frozen");
        assertThat(command.start()).contains(start);
        assertThatThrownBy(() -> parse(request, "--dataset-output", "x", "--dataset-stream", "head"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> parse(request, "--dataset-output", "x", "--dataset-stop", "4"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rangeRequiresExactEndpointsAndNoDatasetOverride() throws Exception {
        var request = Files.writeString(directory.resolve("range.json"),
                "{\"firstExecutionId\":\"z\",\"lastExecutionId\":\"a\"}");
        var args = new String[]{"--dataset-action", "history-range", "--dataset-stream", "orders",
                "--dataset-history-request", request.toString()};
        var run = (PangrovaCli.HistoryRun) PangrovaCli.parseArgs(args).execution;
        assertThat(run.command()).isEqualTo(new DatasetHistoryCommand.Range("orders", java.util.Optional.of("z"), "a"));
        Files.writeString(request, "{\"lastExecutionId\":\"a\",\"offset\":5}");
        assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void materializationRequiresADraftAndExcludesEverySourceOverride() throws Exception {
        var request = Files.writeString(directory.resolve("range.json"),
                "{\"lastExecutionId\":\"a\",\"definition\":{}}");
        var args = new String[]{"--dataset-action", "history-materialize", "--dataset-catalog", "lake",
                "--dataset-schema", "raw", "--dataset-name", "events", "--dataset-version", "7",
                "--dataset-history-request", request.toString(), "--dataset-stream", "orders",
                "--dataset-output", directory.resolve("draft.arrow").toString()};
        var run = (PangrovaCli.HistoryRun) PangrovaCli.parseArgs(args).execution;
        var command = (DatasetHistoryCommand.Materialize) run.command();
        assertThat(command.id().version()).isEqualTo(7);
        assertThat(command.range()).isEqualTo(new DatasetHistoryCommand.Range("orders", java.util.Optional.empty(), "a"));
        assertThatThrownBy(() -> PangrovaCli.parseArgs(java.util.Arrays.copyOf(args, args.length - 2)))
                .isInstanceOf(IllegalArgumentException.class);
        for (String key : List.of("source_snapshots", "source_event_history")) {
            Files.writeString(request, "{\"lastExecutionId\":\"a\",\"definition\":{\"" + key + "\":{}}}");
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(command.output()).doesNotExist();
    }

    @Test
    void discoveryAndMaterializationNeverAcceptStageReplayOptions() throws Exception {
        var request = Files.writeString(directory.resolve("range.json"),
                "{\"lastExecutionId\":\"a\",\"definition\":{}}");
        for (String action : List.of("history-range", "history-materialize", "history-head", "history-enroll")) {
            var args = new String[]{"--dataset-action", action, "--dataset-history-request", request.toString(),
                    "--dataset-checkpoint", "invalid"};
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("--dataset-checkpoint");
        }
        Files.writeString(request, "{\"originalCommitExecutionId\":\" z\",\"definition\":{}}");
        assertThatThrownBy(() -> parse(request, "--dataset-output", "draft.arrow"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("execution ID");
    }

    @Test
    void headRequiresAStreamAndExcludesAllCallerSelectors() throws Exception {
        var request = Files.writeString(directory.resolve("head.json"), "{\"definition\":{}}");
        var args = new String[]{"--dataset-action", "history-head", "--dataset-catalog", "lake",
                "--dataset-schema", "raw", "--dataset-name", "head", "--dataset-version", "1",
                "--dataset-history-request", request.toString(), "--dataset-stream", "orders"};
        var run = (PangrovaCli.HistoryRun) PangrovaCli.parseArgs(args).execution;
        assertThat(((DatasetHistoryCommand.Head) run.command()).stream()).isEqualTo("orders");
        assertThatThrownBy(() -> PangrovaCli.parseArgs(java.util.Arrays.copyOf(args, args.length - 2)))
                .isInstanceOf(IllegalArgumentException.class);
        for (String invalid : List.of("{\"definition\":{},\"originalCommitExecutionId\":\"older\"}",
                "{\"definition\":{\"source_snapshots\":{}}}")) {
            Files.writeString(request, invalid);
            assertThatThrownBy(() -> PangrovaCli.parseArgs(args)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void historyEnrollmentDoesNotExposeNestedDefinitionState() {
        var supplied = JsonNodeFactory.instance.arrayNode().add("lake.orders");
        var enrollment = new DatasetHistoryCommand.Enrollment(new DatasetVersionId("lake", "raw", "frozen", 1),
                "original", Map.of("lineage", supplied));
        supplied.add("changed-after-construction");
        var returned = (com.fasterxml.jackson.databind.node.ArrayNode) enrollment.definition().get("lineage");
        returned.add("changed-after-access");
        assertThat(enrollment.definition().get("lineage").toString()).isEqualTo("[\"lake.orders\"]");
    }

    @Test
    void rejectsPartialAndCompletedCheckpointsBeforeOpeningOutput() throws Exception {
        var request = Files.writeString(directory.resolve("request.json"),
                "{\"originalCommitExecutionId\":\"frozen\",\"definition\":{}}");
        for (var position : List.of(new DatasetPhysicalCheckpoint("1".repeat(64), "2".repeat(64), 0, false),
                new DatasetPhysicalCheckpoint("1".repeat(64), "2".repeat(64), -1, true))) {
            assertThatThrownBy(() -> parse(request, "--dataset-output", "out", "--dataset-checkpoint", position.token()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("whole history stage");
        }
        assertThatThrownBy(() -> parse(request)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsAmbiguousOrOversizedRequestsWithoutEchoingTheDefinition() throws Exception {
        var request = directory.resolve("request.json");
        String prefix = "{\"originalCommitExecutionId\":\"private-value\",\"definition\":{}";
        for (var invalid : List.of(prefix + ",\"definition\":{}}", prefix + "} {}", prefix + ",\"selector\":1}")) {
            Files.writeString(request, invalid);
            assertThatThrownBy(() -> parse(request, "--dataset-output", "out"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageNotContaining("private-value");
        }
        try (var sparse = new java.io.RandomAccessFile(request.toFile(), "rw")) {
            sparse.setLength(DatasetHistoryCommand.MAX_REQUEST_BYTES + 1);
        }
        assertThatThrownBy(() -> parse(request, "--dataset-output", "out"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static PangrovaCli.CliArgs parse(Path request, String... extra) {
        var args = new ArrayList<>(List.of("--dataset-action", "history-export", "--dataset-catalog", "lake",
                "--dataset-schema", "raw", "--dataset-name", "frozen", "--dataset-version", "1",
                "--dataset-history-request", request.toString()));
        args.addAll(List.of(extra));
        return PangrovaCli.parseArgs(args.toArray(String[]::new));
    }
}
