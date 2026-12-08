package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.GcDomain;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * One unified GC pass. A domain with no completed observation must not be
 * interpreted as having scanned its resources and found zero eligible items.
 */
public record GcCoordinatorReport(Map<GcDomain, DomainObservation> observations,
        Instant startedAt, Instant finishedAt) {

    public GcCoordinatorReport {
        observations = Map.copyOf(observations);
        Objects.requireNonNull(startedAt, "startedAt");
        Objects.requireNonNull(finishedAt, "finishedAt");
        if (!observations.keySet().equals(EnumSet.allOf(GcDomain.class))) {
            throw new IllegalArgumentException("Every GC domain must have an observation");
        }
        observations.forEach((domain, observation) -> observation.result().ifPresent(result -> {
            if (domain != GcDomain.INDEX && result.purged() != 0) {
                throw new IllegalArgumentException("Only an index GC can report purged indexes");
            }
        }));
    }

    public enum DomainStatus {
        UNREGISTERED,
        NOT_SCHEDULED,
        NOT_RUN,
        COMPLETED,
        FAILED
    }

    /**
     * One domain observation; pass-level failure is distinct from known
     * resource-level failures returned by a completed pass.
     */
    public record DomainObservation(DomainStatus status, Optional<Result> result) {
        public DomainObservation {
            Objects.requireNonNull(status, "status");
            Objects.requireNonNull(result, "result");
            if ((status == DomainStatus.COMPLETED) != result.isPresent()) {
                throw new IllegalArgumentException("Only completed domains have observed counters");
            }
        }

        public static DomainObservation withoutResult(DomainStatus status) {
            return new DomainObservation(status, Optional.empty());
        }

        public static DomainObservation completed(Result result) {
            return new DomainObservation(DomainStatus.COMPLETED, Optional.of(result));
        }
    }

    private static final Result NO_WORK = new Result(0, 0, 0);

    private Result counts(GcDomain domain) {
        return observations.get(domain).result().orElse(NO_WORK);
    }

    public int indexOrphaned() {
        return counts(GcDomain.INDEX).collected();
    }

    public int indexPurged() {
        return counts(GcDomain.INDEX).purged();
    }

    public int materializationCollected() {
        return counts(GcDomain.MATERIALIZATION).collected();
    }

    public int materializationFailed() {
        return counts(GcDomain.MATERIALIZATION).failed();
    }

    public int filesReclaimed() {
        return counts(GcDomain.FILE).collected();
    }

    public int snapshotsExpired() {
        return counts(GcDomain.SNAPSHOT).collected();
    }

    /** Total work units reported collected by domain delegates, not object-byte counts. */
    public long totalReclaimed() {
        return (long) indexOrphaned() + indexPurged() + materializationCollected()
                + filesReclaimed() + snapshotsExpired();
    }

    public Duration duration() {
        return Duration.between(startedAt, finishedAt);
    }

    /** True when no delegate reported collected work or a failure. */
    public boolean isEmpty() {
        return totalReclaimed() == 0 && observations.values().stream().noneMatch(observation ->
                observation.status() == DomainStatus.FAILED
                        || observation.result().filter(result -> result.failed() > 0).isPresent());
    }
}
