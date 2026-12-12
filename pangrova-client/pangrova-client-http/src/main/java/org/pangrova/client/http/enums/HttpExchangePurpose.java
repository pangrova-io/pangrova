package org.pangrova.client.http.enums;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

/** Product-specific error semantics over the same bounded HTTP owner. */
public enum HttpExchangePurpose {
    FILE(ClientFailureCode.INVALID_FILE_RESPONSE, "FILE"),
    DATASET_METADATA(ClientFailureCode.INVALID_DATASET_METADATA_RESPONSE, "Dataset metadata"),
    DATASET_READ(ClientFailureCode.INVALID_DATASET_READ_RESPONSE, "Dataset read"),
    QUERY_DIAGNOSTICS(ClientFailureCode.INVALID_QUERY_DIAGNOSTICS_RESPONSE, "Query diagnostics"),
    LINEAGE(ClientFailureCode.INVALID_LINEAGE_RESPONSE, "Lineage");

    private final ClientFailureCode invalidCode;
    private final String label;

    HttpExchangePurpose(ClientFailureCode invalidCode, String label) {
        this.invalidCode = invalidCode;
        this.label = label;
    }

    public String label() { return label; }

    /**
     * Reports a connection-level exchange failure under the shared client failure catalog.
     *
     * <p>The code stays a {@link ClientFailureCode} member and the channel is carried in the message.
     * A purpose-prefixed code would be unresolvable, which silently opts the channel out of endpoint
     * fail-over, query-deadline attribution and the JDBC SQLSTATE family its condition belongs to.</p>
     */
    public PangrovaConnectionException connection(ClientFailureCode code, String detail, Throwable cause) {
        return new PangrovaConnectionException(code.code(), label + " request " + detail, cause);
    }

    /**
     * Reports a response-contract failure under the shared client failure catalog.
     *
     * <p>A purpose-prefixed or ad-hoc code is unresolvable, so it silently opts the exchange out of the
     * JDBC SQLSTATE family its condition belongs to and leaves callers parsing message text to tell one
     * broken contract from another.</p>
     */
    public PangrovaProtocolException invalid(String message, int status) {
        return new PangrovaProtocolException(invalidCode.code(), message, status);
    }

    /**
     * Reports a response that was complete but larger than the bound the client admitted.
     *
     * <p>This is the caller's budget being reached rather than the peer contradicting its contract, so it
     * carries its own code: a caller raises the limit for one and reports a defect for the other, and both
     * conditions previously arrived as the same {@code INVALID_*_RESPONSE} value.</p>
     */
    public PangrovaProtocolException limitExceeded() {
        return new PangrovaProtocolException(ClientFailureCode.CONTROL_RESPONSE_LIMIT_EXCEEDED.code(),
                label + " response exceeds its byte limit", -1);
    }
}
