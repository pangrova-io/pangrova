package org.pangrova.client.cli;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.client.http.DatasetRangeCheckpointCodec;
import org.pangrova.common.client.dataset.DatasetRangeCheckpoint;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One independently readable Arrow stream and a detached candidate for the consumer to confirm. */
record DatasetPageCommand(DatasetExportCommand selection, long maxRows, Path input, Path candidate) {
    static final String LIMIT = "--dataset-page-rows";
    static final String INPUT = "--dataset-checkpoint-in";
    static final String OUTPUT = "--dataset-checkpoint-out";
    static final int MAX_CHECKPOINT_BYTES = 16 * 1024 * 1024;
    static final Set<String> OPTIONS = Set.of(LIMIT, INPUT, OUTPUT);

    DatasetPageCommand {
        if (selection.start() == null || maxRows <= 0) {
            throw new IllegalArgumentException("Dataset page requires an explicit range and positive row limit");
        }
        if (input != null) input = LocalReceiptStore.absoluteFile(input);
        candidate = LocalReceiptStore.absoluteFile(candidate);
        requireDistinct(selection.output(), input, candidate);
    }

    static void requireDistinct(Path data, Path input, Path candidate) {
        Path output = LocalReceiptStore.absoluteFile(data);
        if (candidate.equals(output) || candidate.equals(input) || output.equals(input)) {
            throw new IllegalArgumentException("Dataset page and checkpoints require distinct files");
        }
    }

    record Receipt(DatasetVersionId id, String manifestSha256, String schemaSha256, List<String> columns,
            long start, long stop, long observedRows, long fullObjectBytes, int objectCount, long bytes,
            String sha256, long nextPosition, boolean complete, String checkpointSha256) {
        Receipt {
            columns = List.copyOf(columns);
        }
    }

    Receipt execute(DatasetClient datasets, Duration timeout) throws IOException {
        var version = datasets.versionStatus(selection.id());
        var original = new DatasetRangeRequest(version, selection.start(), selection.stop(),
                selection.columns().isEmpty() ? version.columns() : selection.columns());
        var checkpoint = restore(original);
        var remaining = checkpoint.remainingRequest(original).orElseThrow(
                () -> new IllegalArgumentException("Dataset range checkpoint is already complete"));
        long rows = Math.min(remaining.stop() - remaining.start(), maxRows);
        var bounded = new DatasetRangeRequest(version, remaining.start(), remaining.start() + rows, original.columns());
        try (var data = new PrivateResultFile(selection.output()); var cursor = new PrivateResultFile(candidate)) {
            var page = datasets.exportNextPageArrowIpc(bounded, data, timeout);
            var exact = page.request();
            var next = checkpoint.advance(exact.start(), exact.stop());
            var file = data.seal();
            var progress = writeCandidate(cursor, DatasetRangeCheckpointCodec.encode(next));
            var receipt = new Receipt(version.id(), version.manifestSha256(), version.schemaSha256(), exact.columns(),
                    exact.start(), exact.stop(), exact.stop() - exact.start(),
                    page.fullObjectBytes(), page.objectCount(),
                    file.bytes(), file.sha256(), next.nextPosition(), next.complete(), progress.sha256());
            // Never make a cursor visible ahead of its complete file. Neither name replaces earlier progress.
            data.publish();
            cursor.publish();
            return receipt;
        }
    }

    private DatasetRangeCheckpoint restore(DatasetRangeRequest original) throws IOException {
        if (input == null) return DatasetRangeCheckpoint.begin(original);
        LocalReceiptStore.requirePrivate(input);
        return DatasetRangeCheckpointCodec.decode(LocalReceiptStore.readExact(input, MAX_CHECKPOINT_BYTES), original);
    }

    static PrivateResultFile.Integrity writeCandidate(PrivateResultFile cursor, String json) throws IOException {
        var bytes = ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8));
        if (bytes.remaining() > MAX_CHECKPOINT_BYTES) throw new IOException("Dataset checkpoint is too large");
        while (bytes.hasRemaining()) {
            if (cursor.write(bytes) <= 0) throw new IOException("Incomplete Dataset checkpoint write");
        }
        return cursor.seal();
    }

    static DatasetPageCommand parse(Map<String, String> params) {
        if (!"page".equals(params.get("--dataset-action"))) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("Dataset page options require --dataset-action page");
            }
            return null;
        }
        var selection = DatasetExportCommand.selection(params, OPTIONS);
        var limit = DatasetExportCommand.ordinal(params.get(LIMIT));
        return new DatasetPageCommand(selection, limit == null ? Long.MAX_VALUE : limit,
                params.containsKey(INPUT) ? path(params, INPUT) : null, path(params, OUTPUT));
    }

    static Path path(Map<String, String> params, String option) {
        String value = params.get(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Dataset page requires a path for " + option);
        }
        return Path.of(value);
    }
}
