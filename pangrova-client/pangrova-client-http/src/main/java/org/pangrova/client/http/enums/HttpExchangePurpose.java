package org.pangrova.client.http.enums;

import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

/** Product-specific error semantics over the same bounded HTTP owner. */
public enum HttpExchangePurpose {
    FILE("FILE", "INVALID_FILE_RESPONSE", "FILE"),
    DATASET_METADATA("DATASET_METADATA", "INVALID_DATASET_METADATA_RESPONSE", "Dataset metadata"),
    DATASET_READ("DATASET_READ", "INVALID_DATASET_READ_RESPONSE", "Dataset read"),
    QUERY_DIAGNOSTICS("QUERY_DIAGNOSTICS", "INVALID_QUERY_DIAGNOSTICS_RESPONSE", "Query diagnostics");

    private final String prefix;
    private final String invalidCode;
    private final String label;

    HttpExchangePurpose(String prefix, String invalidCode, String label) {
        this.prefix = prefix;
        this.invalidCode = invalidCode;
        this.label = label;
    }

    public String label() { return label; }

    public PangrovaConnectionException connection(String suffix, String detail) {
        return new PangrovaConnectionException(prefix + "_REQUEST_" + suffix, label + " request " + detail);
    }

    public PangrovaProtocolException invalid(String message, int status) {
        return new PangrovaProtocolException(invalidCode, message, status);
    }
}
