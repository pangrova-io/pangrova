package org.pangrova.client.http.enums;

import org.pangrova.client.http.constants.HttpStatusCodes;

/** HTTP method and response status for Stage import lifecycle commands. */
public enum StageImportHttpOperation {
    SUBMIT("POST", HttpStatusCodes.ACCEPTED),
    RETIRE_DISPLACED("POST", HttpStatusCodes.OK),
    STATUS("GET", HttpStatusCodes.OK),
    SOURCES("GET", HttpStatusCodes.OK),
    CANCEL("DELETE", HttpStatusCodes.ACCEPTED);

    private final String method;
    private final int expectedStatus;

    StageImportHttpOperation(String method, int expectedStatus) {
        this.method = method;
        this.expectedStatus = expectedStatus;
    }

    public String method() { return method; }
    public int expectedStatus() { return expectedStatus; }
}
