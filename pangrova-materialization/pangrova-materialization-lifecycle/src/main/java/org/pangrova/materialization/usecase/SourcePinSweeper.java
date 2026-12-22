package org.pangrova.materialization.usecase;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.materialization.api.port.ReclaimableSourcePin;
import org.pangrova.materialization.api.port.SourceSnapshotPinner;
import org.pangrova.connector.api.materialization.PinnedSource;

/**
 * Reclaims only recovery-qualified original physical source snapshot holds.
 *
 * <p>Every physical hold is released before its durable pins leave
 * {@code ACQUIRED}, so a provider or database failure is retried on the next
 * maintenance tick instead of forgetting a live hold. Providers must make
 * {@link SourceSnapshotPinner#unpin} idempotent for the attempt-scoped pin owner
 * because a crash can leave a durable row without a matching physical hold.
 * No elapsed time or logical attempt state can establish eligibility. Until exact
 * acquisition and drain are recorded for ordinary source pins, the repository
 * returns no recovery-qualified holds.</p>
 */
public final class SourcePinSweeper {

    private final MaterializationRepository repository;
    private final SourceSnapshotPinner sourcePinning;
    private final Clock clock;

    /**
     * Creates a sweeper over durable source holds.
     *
     * @param repository durable repository
     * @param sourcePinning source pin release port
     * @param clock time source
     */
    public SourcePinSweeper(MaterializationRepository repository,
            SourceSnapshotPinner sourcePinning, Clock clock) {
        if (repository == null || sourcePinning == null || clock == null) {
            throw new IllegalArgumentException("repository, sourcePinning, and clock are required");
        }
        this.repository = repository;
        this.sourcePinning = sourcePinning;
        this.clock = clock;
    }

    /**
     * Releases every reclaimable hold that is visible to this tick.
     *
     * @param settledGrace minimum age of a settled attempt before its pins are reclaimed
     * @param attemptLimit maximum number of distinct attempts to examine
     * @return sweep counters
     */
    public SweepReport sweep(Duration settledGrace, int attemptLimit) {
        if (settledGrace == null || settledGrace.isNegative()) {
            throw new IllegalArgumentException("settledGrace must not be negative");
        }
        if (attemptLimit < 1) {
            throw new IllegalArgumentException("attemptLimit must be positive");
        }
        Instant now = clock.now();
        List<ReclaimableSourcePin> pins = repository.findReclaimableSourcePins(
                now, now.minus(settledGrace), attemptLimit);
        Map<AttemptId, List<ReclaimableSourcePin>> byAttempt = new LinkedHashMap<>();
        for (ReclaimableSourcePin pin : pins) {
            byAttempt.computeIfAbsent(pin.attempt(), key -> new ArrayList<>()).add(pin);
        }
        int examined = 0;
        int released = 0;
        int failed = 0;
        for (Map.Entry<AttemptId, List<ReclaimableSourcePin>> entry : byAttempt.entrySet()) {
            List<ReclaimableSourcePin> attemptPins = entry.getValue();
            examined += attemptPins.size();
            RuntimeException failure = null;
            for (ReclaimableSourcePin pin : attemptPins) {
                try {
                    sourcePinning.unpin(new PinnedSource(pin.tenant().value(), pin.source(),
                            pin.snapshot(), pin.pinOwner()));
                } catch (RuntimeException unpinFailure) {
                    if (failure == null) {
                        failure = unpinFailure;
                    } else {
                        failure.addSuppressed(unpinFailure);
                    }
                }
            }
            if (failure != null) {
                failed += attemptPins.size();
                continue;
            }
            try {
                repository.releaseSourcePins(entry.getKey(), now);
                released += attemptPins.size();
            } catch (RuntimeException releaseFailure) {
                failed += attemptPins.size();
            }
        }
        var ordinary = repository.ordinarySourceHoldEvidence();
        if (ordinary.isPresent()) {
            for (var pending : ordinary.orElseThrow().pendingReleases(attemptLimit)) {
                examined++;
                try {
                    sourcePinning.unpin(pending.selection().intended());
                    ordinary.orElseThrow().confirmRelease(pending,
                            sourcePinning.observeOrdinaryRelease(pending.selection()));
                    released++;
                } catch (RuntimeException releaseFailure) {
                    failed++;
                }
            }
        }
        return new SweepReport(examined, released, failed);
    }

    /**
     * Sweep counters.
     *
     * @param examined reclaimable pins seen
     * @param released pins whose physical hold and durable row were released
     * @param failed pins left acquired for the next sweep
     */
    public record SweepReport(int examined, int released, int failed) {
    }
}
