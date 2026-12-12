package org.pangrova.connector.api.materialization;

import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.pangrova.common.api.annotation.Stable;

/**
 * Connector-produced plan describing how to derive one snapshot from another.
 *
 * <p>The plan is opaque to the kernel. Its fingerprint identifies the exact change interval and strategy version;
 * durable publication must bind the corresponding validated execution plan. A partition-replace plan additionally
 * names every partition whose rows changed; the kernel copies all other
 * partitions from the base generation.</p>
 *
 * @param source source table the plan applies to
 * @param fromSnapshot base snapshot
 * @param toSnapshot target snapshot
 * @param mode change-set mode used by the plan
 * @param planFingerprint canonical hash of the connector plan
 * @param plannedAt instant at which the plan was produced
 * @param changedPartitions partitions with changed rows; empty unless the mode is
 *         {@link ChangeSetMode#PARTITION_REPLACE}
 * @param affectedKeys typed grouping-key membership for AFFECTED_KEY or private snapshot CDC
 */
@Stable(since = "1.0")
public record ChangeSetPlan(
        SourceRef source,
        SourceSnapshotRef fromSnapshot,
        SourceSnapshotRef toSnapshot,
        ChangeSetMode mode,
        String planFingerprint,
        Instant plannedAt,
        List<PartitionChange> changedPartitions,
        Optional<AffectedKeyMembership> affectedKeys) {

    /** Retains the existing append and partition-replace constructor. */
    public ChangeSetPlan(SourceRef source, SourceSnapshotRef fromSnapshot, SourceSnapshotRef toSnapshot,
            ChangeSetMode mode, String planFingerprint, Instant plannedAt, List<PartitionChange> changedPartitions) {
        this(source, fromSnapshot, toSnapshot, mode, planFingerprint, plannedAt, changedPartitions, Optional.empty());
    }

    public ChangeSetPlan {
        if (source == null) {
            throw new IllegalArgumentException("source must not be null");
        }
        if (fromSnapshot == null || toSnapshot == null) {
            throw new IllegalArgumentException("fromSnapshot and toSnapshot must not be null");
        }
        if (mode == null) {
            throw new IllegalArgumentException("mode must not be null");
        }
        if (planFingerprint == null || planFingerprint.isBlank()) {
            throw new IllegalArgumentException("planFingerprint must not be blank");
        }
        if (plannedAt == null) {
            throw new IllegalArgumentException("plannedAt must not be null");
        }
        changedPartitions = changedPartitions == null ? List.of() : List.copyOf(changedPartitions);
        affectedKeys = affectedKeys == null ? Optional.empty() : affectedKeys;
        requireMembership(mode, changedPartitions, affectedKeys);
        if (!source.connectorId().equals(fromSnapshot.connectorId())
                || !source.connectorId().equals(toSnapshot.connectorId())) {
            throw new IllegalArgumentException("snapshot connector does not match source connector");
        }
        if (!fromSnapshot.hasSameShape(toSnapshot)) {
            throw new IllegalArgumentException(
                    "change-set endpoints must share schema and policy fingerprints");
        }
    }

    private static void requireMembership(ChangeSetMode mode, List<PartitionChange> partitions,
            Optional<AffectedKeyMembership> keys) {
        if (mode != ChangeSetMode.PARTITION_REPLACE && !partitions.isEmpty()) {
            throw new IllegalArgumentException("only a partition-replace plan may carry changed partitions");
        }
        // The old constructor could represent unsupported AFFECTED_KEY plans.
        // Retain that representation, but no strategy can admit it as complete.
        if (mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC && keys.isPresent()) {
            throw new IllegalArgumentException("only affected-key mode or snapshot CDC may carry typed membership");
        }
    }
    /** Requires the real two held endpoints to be the exact ones admitted by this plan. */
    public void requirePinnedEndpoints(PinnedSource from, PinnedSource to) {
        if (from == null || to == null || !source.equals(from.source()) || !source.equals(to.source())
                || !from.tenant().equals(to.tenant()) || !fromSnapshot.equals(from.snapshot())
                || !toSnapshot.equals(to.snapshot())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Change-set verification requires the original exact held endpoints");
        }
    }
}
