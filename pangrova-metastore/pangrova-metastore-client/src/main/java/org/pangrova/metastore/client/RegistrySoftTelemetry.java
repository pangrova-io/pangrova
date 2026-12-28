package org.pangrova.metastore.client;

import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cut;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lease;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lifecycle;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Snapshot;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

/** Per-Coordinator, bounded, advisory observations only; the owning discovery serializes mutation and close. */
final class RegistrySoftTelemetry {
    private static final int MAX_WORKERS = 8192;
    private static final long PATH_OVERHEAD_BYTES = 96L;
    private static final long TENANT_OVERHEAD_BYTES = 160L;
    private static final int MAX_ENTRIES_PER_FIELD = 256;
    private static final int MAX_TEXT_CHARS = 1024;
    private static final long MAX_SAMPLE_WEIGHT = 64L * 1024;
    private static final long MAX_TOTAL_WEIGHT = 8L * 1024 * 1024;
    private final int maxWorkers;
    private final Map<String, Sample> samples = new LinkedHashMap<>();
    private final Map<String, Latest> latest = new HashMap<>();
    private long generation;
    private long retainedWeight;

    // Worker-issued sequence survives sample expiry. Only a different process can reset it.
    private record Latest(WorkerRegistryWatchProjection.Fence fence, long sequence, boolean direct) {}

    private record Sample(HeartbeatRequest value, Cut cut, Lease lease,
                          MetaCallDeadline budget, long weight) {}

    RegistrySoftTelemetry(int maxWorkers) { this.maxWorkers = Math.min(maxWorkers, MAX_WORKERS); }

    // A completed reset discards an in-flight verification even when its roster looks identical.
    long generation() { return generation; }

    // Conservative retained weights, not a promise about a particular JVM object layout.
    static long weight(HeartbeatRequest sample) {
        long bytes = 512L + 2L * sample.workerId().length();
        if (sample.workerId().length() > MAX_TEXT_CHARS || sample.availableMemoryBytes() < 0
                || sample.cachedFilePaths().size() > MAX_ENTRIES_PER_FIELD
                || sample.tenantUsage().size() > MAX_ENTRIES_PER_FIELD) {
            throw new IllegalArgumentException("Worker telemetry exceeds per-member bounds");
        }
        MemoryPressure.valueOf(sample.memoryPressure());
        for (String path : sample.cachedFilePaths()) {
            if (path.isBlank() || path.length() > MAX_TEXT_CHARS) throw new IllegalArgumentException("Invalid path");
            bytes += PATH_OVERHEAD_BYTES + 2L * path.length();
        }
        var tenants = new HashSet<String>();
        for (var tenant : sample.tenantUsage()) {
            if (tenant.tenantId().length() > MAX_TEXT_CHARS || !tenants.add(tenant.tenantId())) {
                throw new IllegalArgumentException("Invalid Worker telemetry tenant");
            }
            bytes += TENANT_OVERHEAD_BYTES + 2L * tenant.tenantId().length();
        }
        if (bytes > MAX_SAMPLE_WEIGHT) throw new IllegalArgumentException("Worker telemetry sample exceeds size bound");
        return bytes;
    }

    private Latest latest(String id, Lease lease) {
        var previous = latest.get(id);
        return previous != null && previous.fence().equals(lease.fence()) ? previous : null;
    }

    void retain(Snapshot view) {
        latest.entrySet().removeIf(entry -> {
            var member = view.members().get(entry.getKey());
            return member == null || !member.lease().fence().equals(entry.getValue().fence());
        });
    }

    boolean pulled(String id, Lease lease, long workerSequence) {
        var previous = latest(id, lease);
        if (previous != null && previous.sequence() > workerSequence) return false;
        latest.put(id, new Latest(lease.fence(), workerSequence, false));
        var sample = samples.remove(id);
        if (sample != null) retainedWeight -= sample.weight();
        return true;
    }

    boolean supersedesPull(String id, Lease lease) {
        var selected = latest(id, lease);
        return selected != null && selected.direct();
    }

    boolean publish(HeartbeatRequest value, long originalGeneration, long workerSequence, long weight,
            Cut cut, Lease lease, Snapshot view,
            MetaCallDeadline budget) {
        if (originalGeneration != generation) return false;
        var candidate = new Sample(value, cut, lease, budget, weight);
        String id = value.workerId();
        if (!valid(id, candidate, view)) return false;
        var highest = latest(id, lease);
        if (workerSequence <= 0 || highest != null && workerSequence <= highest.sequence()) return false;
        var previous = samples.get(id);
        long delta = weight - (previous == null ? 0 : previous.weight());
        if ((previous == null && samples.size() >= maxWorkers) || retainedWeight + delta > MAX_TOTAL_WEIGHT) {
            // Bound lock hold on every request, even with a large selected roster.
            var survivors = new ArrayList<Map.Entry<String, Sample>>(32);
            var iterator = samples.entrySet().iterator();
            for (int scanned = 0; iterator.hasNext() && scanned < 32; scanned++) {
                var entry = iterator.next();
                if (entry.getKey().equals(id) || valid(entry.getKey(), entry.getValue(), view)) {
                    survivors.add(Map.entry(entry.getKey(), entry.getValue()));
                } else {
                    retainedWeight -= entry.getValue().weight();
                }
                iterator.remove();
            }
            // Rotate live entries, not their deadlines. A permanently fresh prefix must not starve later expiry.
            for (var entry : survivors) samples.put(entry.getKey(), entry.getValue());
            if ((previous == null && samples.size() >= maxWorkers) || retainedWeight + delta > MAX_TOTAL_WEIGHT) {
                return false;
            }
        }
        budget.requireLive();
        latest.put(id, new Latest(lease.fence(), workerSequence, true));
        samples.put(id, candidate);
        retainedWeight += delta;
        return true;
    }

    Optional<HeartbeatRequest> current(String id, Snapshot view) {
        var sample = samples.get(id);
        if (sample == null) return Optional.empty();
        if (valid(id, sample, view)) return Optional.of(sample.value());
        retainedWeight -= sample.weight();
        samples.remove(id);
        return Optional.empty();
    }

    void clear() {
        samples.clear();
        retainedWeight = 0;
        generation = Math.incrementExact(generation);
    }

    private static boolean valid(String id, Sample sample, Snapshot view) {
        try {
            sample.budget().requireLive();
        } catch (io.grpc.StatusRuntimeException expired) {
            return false;
        }
        var member = view.members().get(id);
        var current = member == null ? null : member.lease();
        var observed = sample.lease();
        var cut = sample.cut();
        var now = Instant.now();
        return now.isBefore(observed.expiresAt()) && now.isBefore(cut.expiresAt())
                && current != null && !member.transportFenced() && current.lifecycle() == Lifecycle.READY
                && observed.lifecycle() == Lifecycle.READY && current.fence().equals(observed.fence())
                && current.staticRevision() == observed.staticRevision()
                && current.staticSha256().equals(observed.staticSha256())
                && Long.compareUnsigned(current.revision(), observed.revision()) >= 0
                && view.cut().route().equals(cut.route()) && view.cut().generation() == cut.generation()
                && view.cut().activation() == cut.activation() && now.isBefore(current.expiresAt());
    }
}
