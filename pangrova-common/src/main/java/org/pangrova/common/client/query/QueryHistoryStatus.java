package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonProperty;

/** The exact recorded query state, without live result, version or physical drain authority. */
public record QueryHistoryStatus(@JsonProperty("query_id") String queryId, String state) {
    private static final int ASCII_FIRST_PRINTABLE = 32;
    private static final int ASCII_DELETE = 127;

    public QueryHistoryStatus {
        queryId = requireQueryId(queryId);
        state = QueryStatusResponse.canonicalState(state).wireValue();
    }

    /** Validates one opaque query ID before using it as a URI path component. */
    public static String requireQueryId(String value) {
        if (value == null || value.isBlank() || ".".equals(value) || "..".equals(value)
                || value.codePoints().anyMatch(QueryHistoryStatus::invalidCodePoint)) {
            throw new IllegalArgumentException("Query ID must be one nonempty path component");
        }
        return value;
    }

    private static boolean invalidCodePoint(int value) {
        return value < ASCII_FIRST_PRINTABLE || value == ASCII_DELETE || value == '/'
                || value == '\\' || value == '?' || value == '#'
                || (value >= Character.MIN_SURROGATE && value <= Character.MAX_SURROGATE);
    }
}
