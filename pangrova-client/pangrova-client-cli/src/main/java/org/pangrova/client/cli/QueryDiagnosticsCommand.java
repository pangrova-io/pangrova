package org.pangrova.client.cli;

import org.pangrova.client.http.QueryDiagnosticsClient;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.common.client.query.QueryHistoryStatus;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** A standalone detached history or profile observation, without a live query receipt. */
sealed interface QueryDiagnosticsCommand {
    String ACTION = "--query-diagnostics-action";
    String ID = "--query-id";
    String SOURCE = "--query-profile-source";
    // The query ID option is also used by an exact SQL session receipt; its action determines ownership.
    Set<String> OPTIONS = Set.of(ACTION, SOURCE);

    Object execute(QueryDiagnosticsClient diagnostics);

    static QueryDiagnosticsCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.containsKey(SOURCE)) throw new IllegalArgumentException(SOURCE + " requires " + ACTION);
            return null;
        }
        return switch (action) {
            case "history" -> {
                requireOnly(params, Set.of(ACTION, ID));
                yield new History(QueryHistoryStatus.requireQueryId(params.get(ID)));
            }
            case "profile" -> {
                requireOnly(params, Set.of(ACTION, ID, SOURCE));
                yield new Profile(QueryHistoryStatus.requireQueryId(params.get(ID)), profileSource(params.get(SOURCE)));
            }
            default -> throw new IllegalArgumentException("Unknown query diagnostics action");
        };
    }

    private static void requireOnly(Map<String, String> params, Set<String> actionOptions) {
        for (String option : params.keySet()) {
            if (!actionOptions.contains(option) && !PangrovaCli.CONNECTION_OPTIONS.contains(option)) {
                throw new IllegalArgumentException("Query diagnostics does not accept " + option);
            }
        }
    }

    private static QueryProfileSource profileSource(String source) {
        if ("current".equals(source)) return QueryProfileSource.CURRENT_COORDINATOR;
        if ("history".equals(source)) return QueryProfileSource.DURABLE_HISTORY;
        throw new IllegalArgumentException("Query profile requires --query-profile-source current or history");
    }

    record History(String queryId) implements QueryDiagnosticsCommand {
        @Override public QueryHistoryStatus execute(QueryDiagnosticsClient diagnostics) {
            return diagnostics.history(queryId);
        }
    }

    record Profile(String queryId, QueryProfileSource source) implements QueryDiagnosticsCommand {
        @Override public Map<String, Object> execute(QueryDiagnosticsClient diagnostics) {
            var fields = new LinkedHashMap<>(diagnostics.profile(queryId, source).document());
            // Stdout is frequently captured by operational logging; metrics do not require the original SQL text.
            fields.remove("sql");
            return Collections.unmodifiableMap(fields);
        }
    }
}
