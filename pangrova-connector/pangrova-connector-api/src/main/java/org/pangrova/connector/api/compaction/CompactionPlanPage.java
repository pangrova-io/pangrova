package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Bounded page of immutable compaction work. The caller must durably record the page and admitted
 * attempts before dispatching, and settle the page's exact receipts before advancing the cursor.
 * An empty terminal page is valid only at the initial cursor; a continuation always names work.
 * This value contains no data rows and does not authorize source deletion or publication.
 */
@Experimental
public record CompactionPlanPage(Cursor cursor, List<CompactionPlan.Group> groups, Optional<Cursor> next) {

    public CompactionPlanPage {
        Objects.requireNonNull(cursor, "requested cursor");
        Objects.requireNonNull(groups, "groups");
        Objects.requireNonNull(next, "next cursor");
        var plan = cursor.plan();
        if (groups.size() > plan.budget().maxGroupsPerPage()) {
            throw new IllegalArgumentException("Compaction page exceeds group limit");
        }
        groups = List.copyOf(groups);
        if (groups.isEmpty() && cursor.ordinal() != 0) {
            throw new IllegalArgumentException("Compaction continuation cannot end with an empty page");
        }
        long end = Math.addExact(cursor.ordinal(), groups.size());
        long metadata = cursor.metadataBytes();
        var inventories = new HashSet<String>();
        for (int i = 0; i < groups.size(); i++) {
            var group = groups.get(i);
            plan.requireGroup(group);
            if (group.ordinal() != cursor.ordinal() + i || !inventories.add(group.inputInventorySha256())) {
                throw new IllegalArgumentException("Compaction group order or inventory is not unique");
            }
            metadata += CompactionPlan.referenceBytes(group.inputReference(), "input reference");
        }
        if (next.isPresent()) {
            var continuation = next.orElseThrow();
            if (groups.isEmpty() || !plan.equals(continuation.plan()) || continuation.ordinal() != end
                    || continuation.token().isEmpty() || continuation.token().equals(cursor.token())) {
                throw new IllegalArgumentException("Compaction cursor did not advance in its admitted plan");
            }
            metadata += continuation.metadataBytes();
        }
        if (metadata > plan.budget().maxReferenceBytesPerPage()) {
            throw new IllegalArgumentException("Compaction page exceeds metadata byte limit");
        }
    }

    /** Exact plan and next expected ordinal, with provider-owned position in the immutable plan. */
    public record Cursor(CompactionPlan plan, long ordinal, Optional<String> token) {
        public Cursor {
            Objects.requireNonNull(plan, "plan");
            Objects.requireNonNull(token, "continuation token");
            if (ordinal < 0 || (ordinal == 0) != token.isEmpty()) {
                throw new IllegalArgumentException("Invalid compaction cursor position");
            }
            token.ifPresent(value -> CompactionPlan.referenceBytes(value, "continuation token"));
        }

        public static Cursor start(CompactionPlan plan) {
            return new Cursor(plan, 0, Optional.empty());
        }

        private int metadataBytes() {
            return token.map(value -> CompactionPlan.referenceBytes(value, "continuation token")).orElse(0);
        }
    }

    /** Verifies and returns the exact persisted attempts in canonical group order before dispatch. */
    public List<CompactionStage.Attempt> verifyIssued(List<CompactionStage.Attempt> issued) {
        if (issued.size() != groups.size()) {
            throw new IllegalArgumentException("Compaction page requires one issued attempt per group");
        }
        var attempts = new HashMap<Long, CompactionStage.Attempt>();
        var attemptIds = new HashSet<UUID>();
        for (var attempt : issued) {
            long offset = attempt.group().ordinal() - cursor.ordinal();
            if (!cursor.plan().equals(attempt.plan()) || offset < 0 || offset >= groups.size()
                    || !groups.get(Math.toIntExact(offset)).equals(attempt.group())
                    || attempts.putIfAbsent(attempt.group().ordinal(), attempt) != null
                    || !attemptIds.add(attempt.attemptId())) {
                throw new IllegalArgumentException("Issued compaction attempt differs from the admitted page");
            }
        }
        var ordered = new ArrayList<CompactionStage.Attempt>(groups.size());
        for (var group : groups) ordered.add(attempts.get(group.ordinal()));
        return List.copyOf(ordered);
    }

    /**
     * Matches exactly one issued attempt and receipt per group. Completion order is arbitrary; the
     * returned list is canonical group order. Format authorities still verify disjointness, actual
     * inventory content, durable ownership and publication fences before accepting a rewrite.
     */
    public List<CompactionStage.Receipt> verifyStaged(List<CompactionStage.Attempt> issued,
            List<CompactionStage.Receipt> receipts) {
        if (receipts.size() != groups.size()) {
            throw new IllegalArgumentException("Compaction page requires every group's issued attempt and receipt");
        }
        var orderedAttempts = verifyIssued(issued);
        var planIdentity = cursor.plan().identity();
        var accepted = new HashMap<Long, CompactionStage.Receipt>();
        var budget = cursor.plan().budget();
        long metadata = 0;
        for (var receipt : receipts) {
            var identity = receipt.identity();
            long offset = identity.ordinal() - cursor.ordinal();
            if (offset < 0 || offset >= groups.size()) {
                throw new IllegalArgumentException("Compaction receipt does not belong to the admitted page");
            }
            var attempt = orderedAttempts.get(Math.toIntExact(offset));
            var expected = new CompactionStage.Identity(planIdentity, attempt.group().ordinal(),
                    attempt.group().scope(), attempt.group().inputInventorySha256(), attempt.attemptId());
            if (!identity.equals(expected)
                    || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                    || receipt.outputBytes() > budget.maxOutputBytesPerGroup()
                    || accepted.putIfAbsent(identity.ordinal(), receipt) != null) {
                throw new IllegalArgumentException("Compaction receipt does not match an issued attempt");
            }
            metadata += CompactionPlan.referenceBytes(receipt.receiptReference(), "receipt reference");
        }
        if (metadata > cursor.plan().budget().maxReferenceBytesPerPage()) {
            throw new IllegalArgumentException("Compaction receipts exceed metadata byte limit");
        }
        var ordered = new ArrayList<CompactionStage.Receipt>(groups.size());
        for (var group : groups) ordered.add(accepted.get(group.ordinal()));
        return List.copyOf(ordered);
    }
}
