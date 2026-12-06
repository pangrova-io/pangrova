package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Describes how a connector's governed snapshot-expiration procedure represents
 * retention. The coordinator supplies the authoritative policy values; a connector
 * only declares the semantics of its positional retention arguments.
 *
 * <p>The table name is always argument zero, followed by the retention arguments
 * in this descriptor and then the dry-run flag.</p>
 */
@Experimental
public record SnapshotExpirationArgumentPolicy(
        List<RetentionBound> retentionArguments, Optional<CountWindow> countWindow) {

    public SnapshotExpirationArgumentPolicy {
        retentionArguments = List.copyOf(retentionArguments);
        Objects.requireNonNull(countWindow, "countWindow");
        if (!retentionArguments.contains(RetentionBound.MINIMUM_RETAIN_COUNT)) {
            throw new IllegalArgumentException("Snapshot expiration requires a snapshot count floor");
        }
        if (countWindow.isPresent()) {
            CountWindow window = countWindow.orElseThrow();
            requireCount(retentionArguments, window.maximumPosition());
            requireCount(retentionArguments, window.minimumPosition());
        }
    }

    /** A procedure with a retained-snapshot count and an expiration cutoff. */
    public static SnapshotExpirationArgumentPolicy countAndCutoff() {
        return new SnapshotExpirationArgumentPolicy(
                List.of(RetentionBound.MINIMUM_RETAIN_COUNT, RetentionBound.MAXIMUM_EXPIRATION_CUTOFF),
                Optional.empty());
    }

    /** A procedure with maximum and minimum retained-snapshot counts, in that order. */
    public static SnapshotExpirationArgumentPolicy countRange() {
        return new SnapshotExpirationArgumentPolicy(
                List.of(RetentionBound.MINIMUM_RETAIN_COUNT, RetentionBound.MINIMUM_RETAIN_COUNT),
                Optional.of(new CountWindow(1, 2)));
    }

    private static void requireCount(List<RetentionBound> arguments, int position) {
        if (position > arguments.size() || arguments.get(position - 1) != RetentionBound.MINIMUM_RETAIN_COUNT) {
            throw new IllegalArgumentException("Count window must refer to count arguments");
        }
    }

    /** Semantic bounds independent of a particular connector or SDK. */
    public enum RetentionBound {
        MINIMUM_RETAIN_COUNT,
        MAXIMUM_EXPIRATION_CUTOFF;

        /** Tests whether the requested argument respects the coordinator's policy limit. */
        public boolean permits(long requested, long limit) {
            return switch (this) {
                case MINIMUM_RETAIN_COUNT -> requested >= limit && requested <= Integer.MAX_VALUE;
                case MAXIMUM_EXPIRATION_CUTOFF -> requested <= limit;
            };
        }
    }

    /**
     * Optional ordering constraint for count-window procedures.
     * Positions are one-based in the procedure arguments, excluding the table name.
     */
    public record CountWindow(int maximumPosition, int minimumPosition) {
        public CountWindow {
            if (maximumPosition <= 0 || minimumPosition <= 0 || maximumPosition == minimumPosition) {
                throw new IllegalArgumentException("Invalid count window argument positions");
            }
        }
    }
}
