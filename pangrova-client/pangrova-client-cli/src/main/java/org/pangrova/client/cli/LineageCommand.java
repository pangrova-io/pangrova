package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.LineageClient;

import java.util.Map;
import java.util.Set;

/** CLI lineage lookup against the Coordinator's durable outbox. */
sealed interface LineageCommand {
    String ACTION = "--lineage-action";
    String QUERY_ID = "--query-id";
    String DATASET = "--lineage-dataset";
    String LIMIT = "--lineage-limit";
    int DEFAULT_LIMIT = 20;
    Set<String> OPTIONS = Set.of(ACTION, DATASET, LIMIT);

    Object execute(LineageClient lineage);

    static LineageCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.containsKey(DATASET) || params.containsKey(LIMIT)) {
                throw new IllegalArgumentException(ACTION + " is required for lineage lookups");
            }
            return null;
        }
        return switch (action) {
            case "query" -> {
                requireOnly(params, Set.of(ACTION, QUERY_ID));
                String queryId = params.get(QUERY_ID);
                if (queryId == null || queryId.isBlank()) {
                    throw new IllegalArgumentException(QUERY_ID + " is required for lineage query lookup");
                }
                yield new ByQuery(queryId);
            }
            case "source" -> {
                requireOnly(params, Set.of(ACTION, DATASET, LIMIT));
                yield new BySource(requireDataset(params), requireLimit(params));
            }
            case "target" -> {
                requireOnly(params, Set.of(ACTION, DATASET, LIMIT));
                yield new ByTarget(requireDataset(params), requireLimit(params));
            }
            default -> throw new IllegalArgumentException("Unknown lineage action: " + action);
        };
    }

    private static void requireOnly(Map<String, String> params, Set<String> allowed) {
        for (String option : params.keySet()) {
            if (!allowed.contains(option) && !PangrovaCli.CONNECTION_OPTIONS.contains(option)
                    && !QUERY_ID.equals(option)) {
                throw new IllegalArgumentException("Lineage does not accept " + option);
            }
        }
    }

    private static String requireDataset(Map<String, String> params) {
        String dataset = params.get(DATASET);
        if (dataset == null || dataset.isBlank()) {
            throw new IllegalArgumentException(DATASET + " is required for lineage dataset lookup");
        }
        return dataset;
    }

    private static int requireLimit(Map<String, String> params) {
        String limit = params.get(LIMIT);
        return limit == null ? DEFAULT_LIMIT : Integer.parseInt(limit);
    }

    record ByQuery(String queryId) implements LineageCommand {
        @Override public JsonNode execute(LineageClient lineage) {
            return lineage.findByQueryId(queryId);
        }
    }

    record BySource(String dataset, int limit) implements LineageCommand {
        @Override public JsonNode execute(LineageClient lineage) {
            return lineage.findBySourceDataset(dataset, limit);
        }
    }

    record ByTarget(String dataset, int limit) implements LineageCommand {
        @Override public JsonNode execute(LineageClient lineage) {
            return lineage.findByTargetDataset(dataset, limit);
        }
    }
}
