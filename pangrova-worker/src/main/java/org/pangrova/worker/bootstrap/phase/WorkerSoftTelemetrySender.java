package org.pangrova.worker.bootstrap.phase;

import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerMemoryPressure;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.meta.v1.WorkerTenantUsage;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.pangrova.protocol.rest.worker.TenantUsageSnapshot;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded Meta-channel soft telemetry sender. It samples only while the hard
 * membership exposes an exact current Ready lease, binds one monotonic sample
 * sequence, and treats every report failure as advisory: no fencing, lease
 * mutation, HTTP fallback or task-admission degradation is performed here.
 */
final class WorkerSoftTelemetrySender implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerSoftTelemetrySender.class);

    private final WorkerBootstrapConfig config;
    private final WorkerComponentRefs refs;
    private final WorkerMembership membership;
    private final ScheduledExecutorService executor;
    private final long intervalMs;
    private final AtomicLong sequence = new AtomicLong();
    private ScheduledFuture<?> task;
    private volatile boolean closed;

    WorkerSoftTelemetrySender(WorkerBootstrapConfig config, WorkerComponentRefs refs,
                              WorkerMembership membership, ScheduledExecutorService executor) {
        this.config = Objects.requireNonNull(config, "config");
        this.refs = Objects.requireNonNull(refs, "refs");
        this.membership = Objects.requireNonNull(membership, "membership");
        this.executor = Objects.requireNonNull(executor, "executor");
        if (config.heartbeatIntervalMs() <= 0) {
            throw new IllegalArgumentException("Worker soft telemetry interval must be positive");
        }
        this.intervalMs = config.heartbeatIntervalMs();
    }

    synchronized void start() {
        if (closed || task != null) {
            throw new IllegalStateException("Worker soft telemetry sender already used");
        }
        task = executor.scheduleWithFixedDelay(this::tick, 0, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        if (closed) return;
        try {
            if (!membership.admissionOpen()) return;
            WorkerLease lease = membership.currentReadyLease();
            if (lease == null || lease.getLifecycle() != WorkerLifecycle.WORKER_READY) return;
            HeartbeatRequest heartbeat = WorkerHeartbeatBootstrap.collectHeartbeatRequest(config, refs);
            var report = membership.reportSoftTelemetry(lease, sample(heartbeat, nextSequence()));
            if (membership.admissionOpen() && lease.equals(membership.currentReadyLease())) {
                refs.offerWorkerTelemetry(report);
            }
        } catch (RuntimeException advisoryFailure) {
            LOG.debug("event=worker_soft_telemetry_ignored workerId={} error={}",
                    config.workerId(), advisoryFailure.getMessage());
        }
    }

    private long nextSequence() {
        while (true) {
            long current = sequence.get();
            if (current == Long.MAX_VALUE) {
                throw new IllegalStateException("Worker soft telemetry sample sequence exhausted");
            }
            if (sequence.compareAndSet(current, current + 1)) {
                return current + 1;
            }
        }
    }

    static WorkerSoftTelemetry sample(HeartbeatRequest heartbeat, long sequence) {
        Objects.requireNonNull(heartbeat, "heartbeat");
        if (sequence <= 0) throw new IllegalArgumentException("Worker soft telemetry sequence must be positive");
        var builder = WorkerSoftTelemetry.newBuilder()
                .setMemoryPressure(pressure(heartbeat.memoryPressure()))
                .setCpuUtilization(heartbeat.cpuUtilization())
                .setInFlightTaskCount(heartbeat.inFlightTaskCount())
                .setAvailableMemoryBytes(heartbeat.availableMemoryBytes())
                .addAllCachedFilePaths(heartbeat.cachedFilePaths())
                .setSampleSequence(sequence);
        for (TenantUsageSnapshot tenant : heartbeat.tenantUsage()) {
            builder.addTenantUsage(WorkerTenantUsage.newBuilder()
                    .setTenantId(tenant.tenantId())
                    .setMemoryBytes(tenant.memoryBytes())
                    .setActiveQueries(tenant.activeQueries())
                    .build());
        }
        return builder.build();
    }

    private static WorkerMemoryPressure pressure(String value) {
        if (value == null) throw new IllegalArgumentException("missing Worker memory pressure");
        return switch (value) {
            case "NONE" -> WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_NONE;
            case "LOW" -> WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_LOW;
            case "MEDIUM" -> WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_MEDIUM;
            case "HIGH" -> WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_HIGH;
            case "CRITICAL" -> WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_CRITICAL;
            default -> throw new IllegalArgumentException("unknown Worker memory pressure");
        };
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (task != null) {
            task.cancel(false);
            task = null;
        }
    }
}
