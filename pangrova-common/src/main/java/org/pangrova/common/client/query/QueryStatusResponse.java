package org.pangrova.common.client.query;

import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Immutable response body for querying the status of a submitted query.
 *
 * <p>The version and drain evidence describe the live owner projection.
 * Diagnostic history has neither fact. A recovered terminal receipt has durable drain evidence
 * and no live version or stream endpoint.</p>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record QueryStatusResponse(
    @JsonProperty("query_id") String queryId,
    @JsonProperty("state") String state,
    @JsonProperty("error") ErrorDetail error,
    @JsonProperty("stats") QueryStats stats,
    @JsonProperty("result_disposition") ResultDisposition resultDisposition,
    @JsonProperty("result_endpoint") ResultEndpoint resultEndpoint,
    @JsonProperty("version") Long version,
    @JsonProperty("drained") Boolean drained,
    @JsonProperty("branch_selection") BranchSelection branchSelection
) {
    public static final long MAX_WAIT_MILLIS = 5_000;

    public QueryStatusResponse(String queryId, String state, ErrorDetail error, QueryStats stats,
                               ResultDisposition resultDisposition, ResultEndpoint resultEndpoint) {
        this(queryId, state, error, stats, requireLiveDisposition(resultDisposition), resultEndpoint, null, null, null);
    }

    /** Compact constructor enforcing the result disposition and endpoint invariant. */
    public QueryStatusResponse {
        if (queryId == null || queryId.isBlank()) {
            throw new IllegalArgumentException("queryId must not be null or blank");
        }
        QueryLifecycleState lifecycle = canonicalState(state);
        if (branchSelection != null && (lifecycle != QueryLifecycleState.FINISHED
                || resultDisposition != ResultDisposition.NONE)) {
            throw new IllegalArgumentException("Branch selection requires successful resultless completion");
        }
        if (resultDisposition == null) {
            if (error != null || stats != null || version != null || drained != null || resultEndpoint != null) {
                throw new IllegalArgumentException("Historical status must contain only query_id and state");
            }
        } else {
            resultDisposition.validateEndpoint(resultEndpoint);
            boolean recovered = version == null && Boolean.TRUE.equals(drained);
            if ((recovered && (!lifecycle.terminal() || resultEndpoint != null
                            || resultDisposition == ResultDisposition.PENDING
                            || (error != null && lifecycle != QueryLifecycleState.FAILED)))
                    || (resultDisposition == ResultDisposition.UNAVAILABLE
                            && (!recovered || lifecycle != QueryLifecycleState.FINISHED))
                    || (version == null && Boolean.FALSE.equals(drained))) {
                throw new IllegalArgumentException("Recovered status requires a drained terminal outcome");
            }
            if (resultDisposition == ResultDisposition.PENDING && lifecycle.terminal()) {
                throw new IllegalArgumentException("PENDING must not survive terminal completion");
            }
        }
    }

    /** Factory for responses without version or drain evidence. */
    public static QueryStatusResponse of(
            String queryId, String state, ErrorDetail error,
            ResultDisposition resultDisposition, ResultEndpoint resultEndpoint) {
        return new QueryStatusResponse(queryId, state, error, null,
                requireLiveDisposition(resultDisposition), resultEndpoint);
    }

    /** Returns an immutable outcome after durable physical retirement. */
    public static QueryStatusResponse recovered(
            String queryId, String state, ErrorDetail error, ResultDisposition disposition,
            BranchSelection branchSelection) {
        return new QueryStatusResponse(queryId, state, error, null,
                requireLiveDisposition(disposition), null, null, true, branchSelection);
    }

    /** Whether the response proves durable retirement without a live projection version. */
    public boolean recovered() {
        return version == null && Boolean.TRUE.equals(drained);
    }

    /** Factory for durable diagnostic state without live result or drain authority. */
    public static QueryStatusResponse historical(String queryId, String state) {
        return new QueryStatusResponse(queryId, state, null, null, null, null, null, null, null);
    }

    /** Factory for status with statistics and an explicit result disposition. */
    public static QueryStatusResponse withoutEndpoint(
            String queryId, String state, ErrorDetail error, QueryStats stats,
            ResultDisposition resultDisposition) {
        return new QueryStatusResponse(queryId, state, error, stats,
                requireLiveDisposition(resultDisposition), null);
    }

    private static ResultDisposition requireLiveDisposition(ResultDisposition disposition) {
        if (disposition == null) {
            throw new IllegalArgumentException("Live status requires a result disposition");
        }
        return disposition;
    }

    /**
     * The lifecycle state a reported value denotes, refusing one outside the contract.
     *
     * @throws IllegalArgumentException when the value is absent, blank, or unknown
     */
    static QueryLifecycleState canonicalState(String state) {
        if (state == null || state.isBlank()) {
            throw new IllegalArgumentException("state must not be null or blank");
        }
        return QueryLifecycleState.find(state)
                .orElseThrow(() -> new IllegalArgumentException("Unknown query state: " + state));
    }

    /** The canonical state, so a client switches on the contract instead of a spelling. */
    public QueryLifecycleState lifecycleState() {
        return canonicalState(state);
    }

    static boolean isTerminalState(String state) {
        return canonicalState(state).terminal();
    }
}
