package org.pangrova.coordinator.maintenance.contract;

import org.pangrova.coordinator.maintenance.enums.GcDomain;

import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.Function;
import java.util.function.LongPredicate;

/** Exact token of a particular domain's active scheduler or single authorized job. */
public record ScheduledFence(GcDomain domain, long epoch, LongPredicate stillOwns) {
    public ScheduledFence {
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(stillOwns, "stillOwns");
    }

    /** Reject this run when its captured domain epoch is no longer held. */
    public void requireCurrent() {
        if (epoch <= 0 || !stillOwns.test(epoch)) {
            throw new CancellationException("Original GC domain lease retired");
        }
    }

    /**
     * Snapshot expiry runs under the admitted table run, never a background leader's grant.
     * Keep the original cutoff across SDK planning. The connector owns the result, including
     * dry runs and metadata-only commits, none of which prove physical object reclamation.
     */
    public <T> T runSnapshotExpiration(UUID runId, Instant cutoff,
            Function<ExactGcContext, T> expire) {
        if (domain != GcDomain.SNAPSHOT) {
            throw new IllegalArgumentException("Snapshot expiration requires its table maintenance fence");
        }
        var context = new ExactGcContext(cutoff, OptionalLong.of(epoch),
                runId.toString(), this::requireCurrent);
        requireCurrent();
        T result = expire.apply(context);
        requireCurrent();
        return result;
    }
}
