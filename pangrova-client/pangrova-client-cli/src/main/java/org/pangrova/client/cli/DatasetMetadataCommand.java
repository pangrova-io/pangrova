package org.pangrova.client.cli;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** One exact, detached Dataset version observation; not a read grant or SQL submission. */
record DatasetMetadataCommand(DatasetVersionId id) {
    private static final String ACTION = "--dataset-action";
    private static final String CATALOG = "--dataset-catalog";
    private static final String SCHEMA = "--dataset-schema";
    private static final String NAME = "--dataset-name";
    private static final String VERSION = "--dataset-version";
    static final Set<String> OPTIONS = Set.of(ACTION, CATALOG, SCHEMA, NAME, VERSION);

    DatasetMetadataCommand {
        Objects.requireNonNull(id, "Dataset version ID");
    }

    DatasetVersionStatus execute(DatasetClient datasets) {
        return datasets.versionStatus(id);
    }

    static DatasetMetadataCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("Dataset options require " + ACTION);
            }
            return null;
        }
        if (!"status".equals(action)) {
            throw new IllegalArgumentException("Unknown Dataset action");
        }
        for (String option : params.keySet()) {
            if (!OPTIONS.contains(option) && !PangrovaCli.CONNECTION_OPTIONS.contains(option)) {
                throw new IllegalArgumentException("Dataset observation does not accept " + option);
            }
        }
        return new DatasetMetadataCommand(parseId(params));
    }

    static DatasetVersionId parseId(Map<String, String> params) {
        return new DatasetVersionId(required(params, CATALOG), required(params, SCHEMA),
                required(params, NAME), version(required(params, VERSION)));
    }

    private static String required(Map<String, String> params, String option) {
        String value = params.get(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Dataset observation requires " + option);
        }
        return value;
    }

    private static long version(String text) {
        if (!text.matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("Dataset version must be a positive decimal integer");
        }
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException overflow) {
            throw new IllegalArgumentException("Dataset version must fit a signed 64-bit integer");
        }
    }
}
