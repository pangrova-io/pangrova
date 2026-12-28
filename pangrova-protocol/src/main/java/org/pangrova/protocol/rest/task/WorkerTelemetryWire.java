package org.pangrova.protocol.rest.task;

/** Private mTLS delivery of one original ReportWorkerSoftTelemetryRequest. */
public final class WorkerTelemetryWire {
    public static final String PATH = "/v1/task/worker-telemetry";
    public static final int MAX_BYTES = 128 * 1024;

    private WorkerTelemetryWire() {}
}
