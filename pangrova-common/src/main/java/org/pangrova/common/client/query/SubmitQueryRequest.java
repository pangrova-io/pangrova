package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.Map;

/**
 * Request body for submitting a new query via REST API.
 */
public record SubmitQueryRequest(
    @JsonProperty("query") String query,
    @JsonProperty("session_properties") Map<String, String> sessionProperties,
    @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("sql_session") SqlSessionSelection sqlSession
) {

    public SubmitQueryRequest(String query, Map<String, String> sessionProperties) {
        this(query, sessionProperties, null);
    }

    public SubmitQueryRequest {
        sessionProperties = sessionProperties == null ? Map.of() : Map.copyOf(sessionProperties);
    }
}
