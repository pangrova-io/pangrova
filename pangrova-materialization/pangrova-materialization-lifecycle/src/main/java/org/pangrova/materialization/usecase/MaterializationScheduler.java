package org.pangrova.materialization.usecase;

import org.pangrova.materialization.usecase.enums.ScheduleSettlementStatus;
import java.time.Duration;
import java.util.Optional;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.enums.MaterializationAttemptAdmission;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;

/**
 * Durable target-lag scheduler.
 *
 * <p>Each tick claims at most one due schedule with a database lease, invokes
 * the refresh callback under a command id derived from the due deadline, and
 * attempts to settle the schedule with success or bounded exponential backoff. Deriving
 * the id from the incarnation and deadline makes a lease-expiry re-claim of the same window
 * replay the recorded command instead of refreshing twice.</p>
 */
public final class MaterializationScheduler {

    private static final int MAX_BACKOFF_EXPONENT = 20;
    private static final double JITTER_FLOOR = 0.9d;
    private static final long JITTER_HASH_MULTIPLIER = 31L;
    private static final int JITTER_PERCENT_RANGE = 21;
    private static final Duration DEFAULT_LEASE_DURATION = Duration.ofMinutes(5);
    private static final Duration DEFAULT_MAX_BACKOFF = Duration.ofHours(1);
    private static final Duration DEFAULT_BASE_BACKOFF = Duration.ofMinutes(2);
    private static final int DEFAULT_MAX_CONSECUTIVE_FAILURES = 8;

    private final MaterializationRepository repository;
    private final ScheduledRefresh refresher;
    private final Settings settings;

    /**
     * Creates a scheduler over the durable schedule records.
     *
     * @param repository durable repository
     * @param refresher refresh callback invoked under the claimed command id
     * @param settings scheduler configuration
     */
    public MaterializationScheduler(MaterializationRepository repository,
            ScheduledRefresh refresher, Settings settings) {
        if (repository == null || refresher == null || settings == null) {
            throw new IllegalArgumentException("scheduler collaborators must not be null");
        }
        this.repository = repository;
        this.refresher = refresher;
        this.settings = settings;
    }

    /**
     * Claims and runs at most one due schedule.
     *
     * @return completed run, or empty when no schedule is due
     */
    public Optional<Run> runOnce() {
        return runOnce(() -> true);
    }

    /** Checks the actual scheduling owner before claiming and before invoking the refresh callback. */
    public Optional<Run> runOnce(BooleanSupplier mayStart) {
        Objects.requireNonNull(mayStart, "mayStart");
        if (!mayStart.getAsBoolean()) return Optional.empty();
        Optional<ScheduleClaim> claimed = repository.claimDueSchedule(settings.owner(), settings.leaseDuration());
        if (claimed.isEmpty()) {
            return Optional.empty();
        }
        ScheduleClaim claim = claimed.orElseThrow();
        if (!mayStart.getAsBoolean()) {
            // Retain the original lease for normal expiry/reclaim. No absent callback can settle success or failure.
            return Optional.of(new Run(claim, false, false, null, ScheduleSettlementStatus.OWNER_INACTIVE));
        }
        try {
            refresher.refresh(claim);
        } catch (RuntimeException failure) {
            try {
                // A refresh may have physically published before a callback or its
                // terminal cleanup loses acknowledgement. Settle only the original
                // durable success, never infer success from the callback exception.
                if (hasPublishedOriginal(claim)) {
                    return Optional.of(settle(claim, new ScheduleSettlement.Success(), failure));
                }
            } catch (RuntimeException observationFailure) {
                // An unreadable or inconsistent receipt is not a failed refresh.
                // Keep the original due command/lease for normal recovery.
                if (observationFailure != failure) failure.addSuppressed(observationFailure);
                throw failure;
            }
            if (isConcurrentPublication(failure)) {
                return Optional.of(settle(claim, new ScheduleSettlement.Deferred(settings.baseBackoff()), failure));
            }
            int failures = Math.addExact(claim.schedule().consecutiveFailures(), 1);
            return Optional.of(settle(claim, new ScheduleSettlement.Failure(
                    backoff(claim.object(), failures), settings.maxConsecutiveFailures()), failure));
        }
        return Optional.of(settle(claim, new ScheduleSettlement.Success(), null));
    }

    private boolean hasPublishedOriginal(ScheduleClaim claim) {
        var original = repository.findAttemptCommand(claim.object().tenant(), claim.commandId());
        if (original.isEmpty()) return false;
        var receipt = original.orElseThrow();
        if (receipt.publication().isEmpty()) return false;
        receipt.requireIntent(MaterializationAttemptAdmission.RESERVED, TriggerKind.SCHEDULED);
        if (!receipt.commandId().equals(claim.commandId()) || !receipt.object().equals(claim.object())
                || !receipt.incarnation().equals(claim.incarnation())) {
            throw MaterializationException.evidenceMismatch("Scheduled publication does not match the original claim");
        }
        // Success settlement independently revalidates its exact durable publication
        // and live claim in the same database transaction.
        return true;
    }

    private Run settle(ScheduleClaim claim, ScheduleSettlement settlement, RuntimeException failure) {
        ScheduleSettlementStatus status = repository.settleScheduleClaim(claim, settlement)
                ? ScheduleSettlementStatus.SETTLED : ScheduleSettlementStatus.CLAIM_LOST;
        return new Run(claim, settlement instanceof ScheduleSettlement.Success,
                settlement instanceof ScheduleSettlement.Deferred, failure, status);
    }

    private static boolean isConcurrentPublication(RuntimeException failure) {
        return failure instanceof MaterializationException known
                && known.getErrorCode()
                        == org.pangrova.common.enums.PangrovaErrorCode
                                .MATERIALIZATION_CONCURRENT_PUBLICATION;
    }

    Duration backoff(MaterializationId object, int failures) {
        long base = settings.baseBackoff().toMillis();
        int exponent = Math.min(Math.max(failures - 1, 0), MAX_BACKOFF_EXPONENT);
        long scaled;
        if (base > (Long.MAX_VALUE >> exponent)) {
            scaled = Long.MAX_VALUE;
        } else {
            scaled = base << exponent;
        }
        double jitter = JITTER_FLOOR + Math.floorMod(
                JITTER_HASH_MULTIPLIER * object.canonicalName().hashCode() + failures,
                JITTER_PERCENT_RANGE) / 100.0d;
        long withJitter = Math.min(settings.maxBackoff().toMillis(),
                (long) Math.min(Long.MAX_VALUE / 2.0, scaled * jitter));
        return Duration.ofMillis(Math.max(1L, withJitter));
    }

    /**
     * Scheduler configuration.
     *
     * @param owner stable scheduler owner identity
     * @param leaseDuration claim lease duration
     * @param baseBackoff first retry delay
     * @param maxBackoff retry delay ceiling
     * @param maxConsecutiveFailures failures after which the schedule is suspended
     */
    public record Settings(
            String owner,
            Duration leaseDuration,
            Duration baseBackoff,
            Duration maxBackoff,
            int maxConsecutiveFailures) {

        public Settings {
            if (owner == null || owner.isBlank()) {
                throw new IllegalArgumentException("owner must not be blank");
            }
            if (leaseDuration == null || leaseDuration.isZero() || leaseDuration.isNegative()) {
                throw new IllegalArgumentException("leaseDuration must be positive");
            }
            if (baseBackoff == null || baseBackoff.isZero() || baseBackoff.isNegative()) {
                throw new IllegalArgumentException("baseBackoff must be positive");
            }
            if (maxBackoff == null || maxBackoff.compareTo(baseBackoff) < 0) {
                throw new IllegalArgumentException("maxBackoff must not be shorter than baseBackoff");
            }
            if (maxConsecutiveFailures < 1) {
                throw new IllegalArgumentException("maxConsecutiveFailures must be positive");
            }
        }

        /** Production defaults. */
        public static Settings defaults(String owner) {
            return new Settings(owner, DEFAULT_LEASE_DURATION, DEFAULT_BASE_BACKOFF,
                    DEFAULT_MAX_BACKOFF, DEFAULT_MAX_CONSECUTIVE_FAILURES);
        }
    }

    /**
     * Outcome of one claimed schedule. Callback completion does not establish
     * that the original claim was still current when the schedule was settled.
     *
     * @param claimed claimed schedule
     * @param succeeded whether the refresh completed or its original publication was positively recovered
     * @param deferred whether the refresh was skipped because another refresh
     *                 of the same object already held the execution slot
     * @param failure callback failure, including a lost acknowledgement after durable publication
     * @param settlementStatus whether the requested schedule transition was durably applied
     */
    public record Run(ScheduleClaim claimed, boolean succeeded, boolean deferred,
            RuntimeException failure, ScheduleSettlementStatus settlementStatus) {
    }

}
