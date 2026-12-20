package org.pangrova.client.cli;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Exact retained Dataset export; the SDK owns reads and the existing local writer owns publication. */
record DatasetExportCommand(DatasetVersionId id, Path output, Long start, Long stop, List<String> columns) {
    private static final String ACTION = "--dataset-action";
    private static final String OUTPUT = "--dataset-output";
    private static final String START = "--dataset-start";
    private static final String STOP = "--dataset-stop";
    private static final String COLUMNS = "--dataset-columns";
    static final Set<String> OPTIONS = Set.of(OUTPUT, START, STOP, COLUMNS);
    static final Set<String> READ_OPTIONS = Set.of("--query-timeout", "--result-tls-root-ca",
            "--result-tls-certificate-chain", "--result-tls-private-key");

    DatasetExportCommand {
        Objects.requireNonNull(id, "Dataset version ID");
        Objects.requireNonNull(output, "Dataset output");
        columns = List.copyOf(columns);
        if ((start == null) != (stop == null) || (start != null && (start < 0 || stop <= start))
                || (start == null && !columns.isEmpty())) {
            throw new IllegalArgumentException("Dataset export requires a nonempty range or full logical snapshot");
        }
    }

    record Receipt(DatasetVersionId id, DatasetReadStrategy strategy, String manifestSha256, String schemaSha256,
            List<String> columns, List<SourceVersion> sourceVersions, Long start, Long stop, long observedRows,
            long bytes, String sha256) {
        Receipt {
            columns = List.copyOf(columns);
            sourceVersions = List.copyOf(sourceVersions);
        }
    }

    Receipt execute(DatasetClient datasets, Duration timeout) throws IOException {
        var status = datasets.versionStatus(id);
        if (status.state() != DatasetVersionState.PUBLISHED) {
            throw new IllegalArgumentException("Dataset version must be published before export");
        }
        DatasetRangeRequest range = null;
        if (status.readStrategy() == DatasetReadStrategy.SNAPSHOT) {
            if (start != null) {
                throw new IllegalArgumentException("Logical snapshot export has no ordinal range");
            }
        } else {
            if (start == null) {
                throw new IllegalArgumentException("Materialized Dataset export requires explicit start and stop");
            }
            range = new DatasetRangeRequest(status, start, stop, columns.isEmpty() ? status.columns() : columns);
        }
        List<String> projection = range == null ? status.columns() : range.columns();
        try (var file = new PrivateResultFile(output)) {
            long rows = range == null ? datasets.exportSnapshotArrowIpc(status, file, timeout)
                    : datasets.exportLogicalRangeArrowIpc(range, file, timeout);
            var integrity = file.seal();
            file.publish();
            return new Receipt(id, status.readStrategy(), status.manifestSha256(), status.schemaSha256(),
                    projection, status.sourceVersions(), start, stop, rows, integrity.bytes(), integrity.sha256());
        }
    }

    static DatasetExportCommand parse(Map<String, String> params) {
        if (!"export".equals(params.get(ACTION))) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("Dataset export options require --dataset-action export");
            }
            return null;
        }
        return selection(params, Set.of());
    }

    static DatasetExportCommand selection(Map<String, String> params, Set<String> pageOptions) {
        for (String option : params.keySet()) {
            if (!OPTIONS.contains(option) && !pageOptions.contains(option)
                    && !DatasetMetadataCommand.OPTIONS.contains(option)
                    && !READ_OPTIONS.contains(option) && !PangrovaCli.CONNECTION_OPTIONS.contains(option)) {
                throw new IllegalArgumentException("Dataset export does not accept " + option);
            }
        }
        String output = params.get(OUTPUT);
        if (output == null || output.isBlank()) {
            throw new IllegalArgumentException("Dataset export requires " + OUTPUT);
        }
        return new DatasetExportCommand(DatasetMetadataCommand.parseId(params), Path.of(output),
                ordinal(params.get(START)), ordinal(params.get(STOP)), projection(params.get(COLUMNS)));
    }

    static Long ordinal(String value) {
        if (value == null) {
            return null;
        }
        if (!value.matches("0|[1-9][0-9]*")) {
            throw new IllegalArgumentException("Dataset ordinal must be a nonnegative decimal integer");
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException overflow) {
            throw new IllegalArgumentException("Dataset ordinal must fit a signed 64-bit integer");
        }
    }

    static List<String> projection(String value) {
        if (value == null) {
            return List.of();
        }
        try {
            var parsed = JsonMapperFactory.reader()
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(value);
            if (parsed == null || !parsed.isArray() || parsed.isEmpty()) {
                throw new IllegalArgumentException("Dataset columns must be a nonempty JSON string array");
            }
            var columns = new ArrayList<String>();
            for (var column : parsed) {
                if (!column.isTextual() || column.textValue().isBlank()) {
                    throw new IllegalArgumentException("Dataset columns must be a nonempty JSON string array");
                }
                columns.add(column.textValue());
            }
            return List.copyOf(columns);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Dataset columns must be a nonempty JSON string array", invalid);
        }
    }
}
