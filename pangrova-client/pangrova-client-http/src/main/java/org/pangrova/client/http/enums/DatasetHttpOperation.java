package org.pangrova.client.http.enums;

import org.pangrova.client.http.constants.HttpStatusCodes;

/** HTTP method, response status and failure contract for Dataset operations. */
public enum DatasetHttpOperation {
    VERSION("GET", HttpExchangePurpose.DATASET_METADATA, HttpStatusCodes.OK),
    PAGE("POST", HttpExchangePurpose.DATASET_METADATA, HttpStatusCodes.OK),
    SUBMIT_MERGE("POST", HttpExchangePurpose.DATASET_READ, HttpStatusCodes.ACCEPTED),
    OPEN("POST", HttpExchangePurpose.DATASET_READ, HttpStatusCodes.OK),
    CLOSE("DELETE", HttpExchangePurpose.DATASET_READ, HttpStatusCodes.NO_CONTENT);

    private final String method;
    private final HttpExchangePurpose purpose;
    private final int expected;

    DatasetHttpOperation(String method, HttpExchangePurpose purpose, int expected) {
        this.method = method;
        this.purpose = purpose;
        this.expected = expected;
    }

    public String method() { return method; }
    public HttpExchangePurpose purpose() { return purpose; }
    public int expected() { return expected; }
}
