package org.pangrova.connector.api.compaction.codec;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

/** Canonical JSON boundary preserving exact compaction admission fields for durable replay. */
@Internal
public final class CompactionPlanPageCodec {

    private CompactionPlanPageCodec() {}

    public static String toJson(CompactionPlanPage page) {
        return CanonicalJsonMapper.writeValueAsStringUnchecked(new StoredPage(StoredCursor.from(page.cursor()),
                page.groups().stream().map(StoredGroup::from).toList(),
                page.next().map(StoredCursor::from).orElse(null)));
    }

    /** Rejects malformed JSON and nonintegral or out-of-range admission counters. */
    public static CompactionPlanPage fromJson(String json) {
        var stored = CanonicalJsonMapper.readExactValueUnchecked(json, StoredPage.class);
        var cursor = stored.cursor().toCursor();
        if (stored.groups().size() > cursor.plan().budget().maxGroupsPerPage()) {
            throw new IllegalArgumentException("Compaction page exceeds group limit");
        }
        return new CompactionPlanPage(cursor, stored.groups().stream().map(StoredGroup::toGroup).toList(),
                Optional.ofNullable(stored.next()).map(StoredCursor::toCursor));
    }

    private record StoredPage(StoredCursor cursor, List<StoredGroup> groups, StoredCursor next) {
        private StoredPage {
            Objects.requireNonNull(cursor, "cursor");
            groups = List.copyOf(groups);
        }
    }

    private record StoredCursor(CompactionPlan plan, long ordinal, String token) {
        private StoredCursor {
            Objects.requireNonNull(plan, "plan");
        }

        private static StoredCursor from(CompactionPlanPage.Cursor cursor) {
            return new StoredCursor(cursor.plan(), cursor.ordinal(), cursor.token().orElse(null));
        }

        private CompactionPlanPage.Cursor toCursor() {
            return new CompactionPlanPage.Cursor(plan, ordinal, Optional.ofNullable(token));
        }
    }

    private record StoredGroup(long ordinal, StoredScope scope, String inputInventorySha256, String inputReference,
            int inputFiles, long inputBytes, long workingSetBytes) {
        private StoredGroup {
            Objects.requireNonNull(scope, "scope");
        }

        private static StoredGroup from(CompactionPlan.Group group) {
            return new StoredGroup(group.ordinal(), StoredScope.from(group.scope()), group.inputInventorySha256(),
                    group.inputReference(), group.inputFiles(), group.inputBytes(), group.workingSetBytes());
        }

        private CompactionPlan.Group toGroup() {
            return new CompactionPlan.Group(ordinal, scope.toScope(), inputInventorySha256, inputReference,
                    inputFiles, inputBytes, workingSetBytes);
        }
    }

    private record StoredScope(String layoutFingerprint, String partitionFingerprint, Integer bucket) {
        private static StoredScope from(CompactionPlan.Scope scope) {
            return new StoredScope(scope.layoutFingerprint(), scope.partitionFingerprint(),
                    scope.bucket().isPresent() ? scope.bucket().getAsInt() : null);
        }

        private CompactionPlan.Scope toScope() {
            return new CompactionPlan.Scope(layoutFingerprint, partitionFingerprint,
                    bucket == null ? OptionalInt.empty() : OptionalInt.of(bucket));
        }
    }

    /** Reconstructs an attempt from a persisted attempt ID and its owning page's group. */
    public static CompactionStage.Attempt reconstructAttempt(CompactionPlan plan,
            CompactionPlan.Group group, UUID attemptId) {
        return new CompactionStage.Attempt(plan, group, attemptId);
    }

    /** Reconstructs a receipt from persisted output data and its attempt identity. */
    public static CompactionStage.Receipt reconstructReceipt(CompactionStage.Attempt attempt,
            String outputInventorySha256, String receiptReference, int outputFiles, long outputBytes) {
        return new CompactionStage.Receipt(attempt.identity(), outputInventorySha256, receiptReference,
                outputFiles, outputBytes);
    }
}
