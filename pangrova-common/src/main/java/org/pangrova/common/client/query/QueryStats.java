package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Query execution statistics for REST API responses.
 *
 * <p>Every field is a count the engine can prove for this query, and {@code null} means the engine cannot
 * prove one — rather than zero, which a caller would read as evidence that nothing was read, written or
 * matched. A driver that needs a numeric answer for an unprovable count must say so (JDBC's
 * {@code Statement.EXECUTE_FAILED} contract and its {@code getWarnings()} are that mechanism).</p>
 *
 * <p>The keys are serialized even when null so that a reader can tell "this query reports statistics, and this
 * one is not provable" apart from "this response reports no statistics at all", regardless of the mapper an
 * endpoint configures.</p>
 *
 * @param elapsedTimeMs wall time from admission to the terminal state, once frozen
 * @param queuedTimeMs time spent before dispatch, or null when the query records none
 * @param rowsReturned rows the engine proved it delivered, or null while delivery is not counted
 * @param rowsWritten rows a committed write published, or null for a query that committed nothing
 * @param affectedRows rows a DML statement affected, or null when the engine cannot prove it
 */
@JsonInclude(JsonInclude.Include.ALWAYS)
public record QueryStats(
    @JsonProperty("elapsed_time_ms") Long elapsedTimeMs,
    @JsonProperty("queued_time_ms") Long queuedTimeMs,
    @JsonProperty("rows_returned") Long rowsReturned,
    @JsonProperty("rows_written") Long rowsWritten,
    @JsonProperty("affected_rows") Long affectedRows
) {}
