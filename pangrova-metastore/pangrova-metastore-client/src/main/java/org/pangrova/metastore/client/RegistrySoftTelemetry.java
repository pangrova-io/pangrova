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
                          MetaCallDeadline budget, long weight, boolean polled) {}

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
        // A member may disappear and reappear between two placement reads. Revoke on publication.
        samples.entrySet().removeIf(entry -> {
            if (valid(entry.getKey(), entry.getValue(), view)) return false;
            retainedWeight -= entry.getValue().weight();
            return true;
        });
        latest.entrySet().removeIf(entry -> {
            var member = view.members().get(entry.getKey());
            return member == null || !member.lease().fence().equals(entry.getValue().fence());
        });
    }

    boolean pulled(String id, Lease lease, long workerSequence) {
        var previous = latest(id, lease);
        if (previous != null && (previous.sequence() > workerSequence
                || previous.sequence() == workerSequence && previous.direct())) {
            return false;
        }
        latest.put(id, new Latest(lease.fence(), workerSequence, false));
        var sample = samples.remove(id);
        if (sample != null) retainedWeight -= sample.weight();
        return true;
    }

    boolean supersedesPull(String id, Lease lease) {
        var selected = latest(id, lease);
        return selected != null && selected.direct();
    }

    // One poll can only invalidate the exact observation it started with. The Worker may
    // legitimately return the same sequence on two distinct authenticated reads.
    record Pull(String id, long generation, Sample previous) {}

    Pull beginPull(String id) {
        return new Pull(id, generation, samples.get(id));
    }

    void discardPull(Pull poll) {
        String id = poll.id();
        var sample = samples.get(id);
        if (poll.generation() == generation && sample != null && sample == poll.previous() && sample.polled()) {
            retainedWeight -= sample.weight();
            samples.remove(id);
        }
    }

    boolean publishPull(HeartbeatRequest value, long originalGeneration, long workerSequence,
            Cut cut, Lease lease, Snapshot view, MetaCallDeadline budget) {
        if (originalGeneration != generation) return false;
        return store(value, workerSequence, new Sample(value, cut, lease, budget, weight(value), true), view);
    }

    boolean publish(HeartbeatRequest value, long originalGeneration, long workerSequence, long weight,
            Cut cut, Lease lease, Snapshot view,
            MetaCallDeadline budget) {
        if (originalGeneration != generation) return false;
        var candidate = new Sample(value, cut, lease, budget, weight, false);
        return store(value, workerSequence, candidate, view);
    }

    private boolean store(HeartbeatRequest value, long workerSequence, Sample candidate, Snapshot view) {
        Lease lease = candidate.lease();
        long weight = candidate.weight();
        String id = value.workerId();
        if (!valid(id, candidate, view)) return false;
        var highest = latest(id, lease);
        if (workerSequence <= 0 || !candidate.polled() && highest != null
                && workerSequence <= highest.sequence()) {
            return false;
        }
        var previous = samples.get(id);
        if (previous != null && previous.polled() && candidate.polled()
                && previous.lease().equals(lease)
                && (!WorkerRegistryWatchProjection.covers(previous.cut().applied(), candidate.cut().applied())
                || candidate.cut().observedAt().isBefore(previous.cut().observedAt()))) {
            return false;
        }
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
        candidate.budget().requireLive();
        // Do not remove a newer sample before the replacement has passed every validity and capacity check.
        if (candidate.polled()) {
            if (!pulled(id, lease, workerSequence)) return false;
            // pulled() already deducted the old sample's weight.
            retainedWeight += weight;
        } else {
            latest.put(id, new Latest(lease.fence(), workerSequence, true));
            retainedWeight += delta;
        }
        samples.put(id, candidate);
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
                && (!sample.polled() || current.equals(observed))
                && observed.lifecycle() == Lifecycle.READY && current.fence().equals(observed.fence())
                && current.staticRevision() == observed.staticRevision()
                && current.staticSha256().equals(observed.staticSha256())
                && Long.compareUnsigned(current.revision(), observed.revision()) >= 0
                && view.cut().route().equals(cut.route()) && view.cut().generation() == cut.generation()
                && view.cut().activation() == cut.activation() && now.isBefore(current.expiresAt());
    }
}
