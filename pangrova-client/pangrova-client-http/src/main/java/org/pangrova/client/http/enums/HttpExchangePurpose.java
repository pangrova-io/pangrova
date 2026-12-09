package org.pangrova.client.http.enums;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

/** Product-specific error semantics over the same bounded HTTP owner. */
public enum HttpExchangePurpose {
    FILE("INVALID_FILE_RESPONSE", "FILE"),
    DATASET_METADATA("INVALID_DATASET_METADATA_RESPONSE", "Dataset metadata"),
    DATASET_READ("INVALID_DATASET_READ_RESPONSE", "Dataset read"),
    QUERY_DIAGNOSTICS("INVALID_QUERY_DIAGNOSTICS_RESPONSE", "Query diagnostics");

    private final String invalidCode;
    private final String label;

    HttpExchangePurpose(String invalidCode, String label) {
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

    public PangrovaProtocolException invalid(String message, int status) {
        return new PangrovaProtocolException(invalidCode, message, status);
    }
}
