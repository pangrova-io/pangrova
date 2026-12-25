package org.pangrova.metastore.client;

import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.WorkerMemoryPressure;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.pangrova.protocol.rest.worker.TenantUsageSnapshot;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Strict bounded Worker soft telemetry wire/sample validation and conversion. */
final class WorkerSoftTelemetryCodec {
    static final int MAX_CACHED_FILE_PATHS = 256;
    static final int MAX_TENANT_USAGE_ENTRIES = 256;
    static final int MAX_TEXT_CHARS = 1024;
    static final long MAX_SAMPLE_BYTES = 64L * 1024;
    private static final long SAMPLE_BASE_BYTES = 512L;
    private static final long PATH_OVERHEAD_BYTES = 96L;
    private static final long TENANT_OVERHEAD_BYTES = 160L;

    private WorkerSoftTelemetryCodec() {}

    static void requireSample(WorkerSoftTelemetry sample) {
        weight(sample);
    }

    /** Conservative retained weight; also rejects every invalid scalar, text and collection bound. */
    static long weight(WorkerSoftTelemetry sample) {
        if (sample == null) throw new IllegalArgumentException("missing Worker soft telemetry sample");
        pressure(sample.getMemoryPressureValue());
        double cpu = sample.getCpuUtilization();
        if (!Double.isFinite(cpu) || cpu < 0.0 || cpu > 1.0) {
            throw new IllegalArgumentException("invalid Worker telemetry cpu utilization");
        }
        if (Integer.toUnsignedLong(sample.getInFlightTaskCount()) > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("invalid Worker telemetry in-flight count");
        }
        if (sample.getAvailableMemoryBytes() < 0) {
            throw new IllegalArgumentException("invalid Worker telemetry available memory");
        }
        if (sample.getSampleSequence() <= 0) {
            throw new IllegalArgumentException("invalid Worker telemetry sample sequence");
        }
        if (sample.getCachedFilePathsCount() > MAX_CACHED_FILE_PATHS
                || sample.getTenantUsageCount() > MAX_TENANT_USAGE_ENTRIES) {
            throw new IllegalArgumentException("Worker telemetry exceeds collection bound");
        }
        long bytes = SAMPLE_BASE_BYTES;
        for (String path : sample.getCachedFilePathsList()) {
            requireText(path, "Worker cached file path");
            bytes += PATH_OVERHEAD_BYTES + 2L * path.codePointCount(0, path.length());
        }
        var tenants = new HashSet<String>();
        for (var tenant : sample.getTenantUsageList()) {
            requireText(tenant.getTenantId(), "Worker telemetry tenant");
            if (!tenants.add(tenant.getTenantId()) || tenant.getMemoryBytes() < 0
                    || Integer.toUnsignedLong(tenant.getActiveQueries()) > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("invalid Worker telemetry tenant usage");
            }
            bytes += TENANT_OVERHEAD_BYTES + 2L * tenant.getTenantId().codePointCount(0, tenant.getTenantId().length());
        }
        if (bytes > MAX_SAMPLE_BYTES) {
            throw new IllegalArgumentException("Worker telemetry sample exceeds size bound");
        }
        return bytes;
    }

    static MemoryPressure pressure(int value) {
        WorkerMemoryPressure pressure = WorkerMemoryPressure.forNumber(value);
        if (pressure == null) throw new IllegalArgumentException("invalid Worker memory pressure");
        return switch (pressure) {
            case WORKER_MEMORY_PRESSURE_NONE -> MemoryPressure.NONE;
            case WORKER_MEMORY_PRESSURE_LOW -> MemoryPressure.LOW;
            case WORKER_MEMORY_PRESSURE_MEDIUM -> MemoryPressure.MEDIUM;
            case WORKER_MEMORY_PRESSURE_HIGH -> MemoryPressure.HIGH;
            case WORKER_MEMORY_PRESSURE_CRITICAL -> MemoryPressure.CRITICAL;
            default -> throw new IllegalArgumentException("invalid Worker memory pressure");
        };
    }

    static HeartbeatRequest toHeartbeat(WorkerSoftTelemetry sample, String workerId,
                                        String admissionDomainId, String incarnationId) {
        weight(sample);
        var tenants = new ArrayList<TenantUsageSnapshot>(sample.getTenantUsageCount());
        for (var tenant : sample.getTenantUsageList()) {
            tenants.add(new TenantUsageSnapshot(tenant.getTenantId(), tenant.getMemoryBytes(),
                    Math.toIntExact(Integer.toUnsignedLong(tenant.getActiveQueries()))));
        }
        return new HeartbeatRequest(workerId, pressure(sample.getMemoryPressureValue()).name(),
                sample.getCpuUtilization(),
                Math.toIntExact(Integer.toUnsignedLong(sample.getInFlightTaskCount())),
                sample.getAvailableMemoryBytes(), List.copyOf(sample.getCachedFilePathsList()), tenants,
                new WorkerExecutionIdentity(admissionDomainId, incarnationId));
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0
                || value.codePointCount(0, value.length()) > MAX_TEXT_CHARS
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("invalid " + name);
        }
    }
}
