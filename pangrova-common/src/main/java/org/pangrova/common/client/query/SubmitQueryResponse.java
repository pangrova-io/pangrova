package org.pangrova.common.client.query;

import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/** Submission receipt with an explicit pending, streaming, or resultless outcome. */
public record SubmitQueryResponse(
    @JsonProperty("query_id") String queryId,
    @JsonProperty("state") String state,
    @JsonProperty("result_disposition") ResultDisposition resultDisposition,
    @JsonProperty("result_endpoint") ResultEndpoint resultEndpoint,
    @JsonProperty("column_names") List<String> columnNames,
    @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("owner_endpoint") QueryOwnerEndpoint ownerEndpoint
) {

    public SubmitQueryResponse(String queryId, String state, ResultDisposition resultDisposition,
            ResultEndpoint resultEndpoint, List<String> columnNames) {
        this(queryId, state, resultDisposition, resultEndpoint, columnNames, null);
    }

    public SubmitQueryResponse {
        if (queryId == null || queryId.isBlank()) {
            throw new IllegalArgumentException("queryId must not be null or blank");
        }
        QueryLifecycleState lifecycle = QueryStatusResponse.canonicalState(state);
        state = lifecycle.wireValue();
        if (resultDisposition == null) {
            throw new IllegalArgumentException("resultDisposition must not be null");
        }
        if (resultDisposition == ResultDisposition.UNAVAILABLE) {
            throw new IllegalArgumentException("Submission cannot contain a recovered disposition");
        }
        resultDisposition.validateEndpoint(resultEndpoint);
        if (resultDisposition == ResultDisposition.PENDING && lifecycle.terminal()) {
            throw new IllegalArgumentException("PENDING must not survive terminal completion");
        }
        columnNames = columnNames == null ? List.of() : List.copyOf(columnNames);
    }

    /** The canonical state, so a client switches on the contract instead of a spelling. */
    public QueryLifecycleState lifecycleState() {
        return QueryLifecycleState.require(state);
    }

}
