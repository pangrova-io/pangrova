package org.pangrova.connector.paimon;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.IntFunction;

/** One page envelope for the original retained append, fixed-key and MOW group references. */
final class PaimonCompactionPageWindow {
    private PaimonCompactionPageWindow() {}

    static CompactionPlanPage.Cursor cursor(CompactionPlan plan, long ordinal) {
        if (ordinal == 0) return CompactionPlanPage.Cursor.start(plan);
        var digest = Sha256Digests.sha256();
        String position = Long.toString(ordinal);
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-compaction-cursor-v1");
        Sha256Digests.updateUtf8Frame(digest, plan.fingerprint());
        Sha256Digests.updateUtf8Frame(digest, position);
        return new CompactionPlanPage.Cursor(plan, ordinal,
                Optional.of(position + "|" + HexFormat.of().formatHex(digest.digest())));
    }

    static CompactionPlanPage page(CompactionPlanPage.Cursor start, int totalGroups,
            IntFunction<CompactionPlan.Group> groupAt, Runnable requireActive) {
        // A nonempty plan's last emitted page has no continuation. On a reopened
        // inventory, an ordinal at or beyond its end is a stale position, not no work.
        if (totalGroups < 0 || (start.ordinal() != 0 && start.ordinal() >= totalGroups)) {
            throw new IllegalStateException("Paimon compaction cursor is outside the original group inventory");
        }
        var plan = start.plan();
        var budget = plan.budget();
        var selected = new ArrayList<CompactionPlan.Group>();
        Optional<CompactionPlanPage.Cursor> next = Optional.empty();
        long used = cursorBytes(start);
        for (int ordinal = Math.toIntExact(start.ordinal());
                ordinal < totalGroups && selected.size() < budget.maxGroupsPerPage(); ordinal++) {
            var group = groupAt.apply(ordinal);
            var continuation = ordinal + 1 < totalGroups
                    ? Optional.of(cursor(plan, ordinal + 1L)) : Optional.<CompactionPlanPage.Cursor>empty();
            // The SDK reference is either canonical Base64 or the typed ASCII MOW receipt.
            int bytes = group.inputReference().length();
            long tail = continuation.map(PaimonCompactionPageWindow::cursorBytes).orElse(0);
            if (bytes > budget.maxReferenceBytesPerGroup()
                    || used + bytes + tail > budget.maxReferenceBytesPerPage()) {
                if (selected.isEmpty()) throw new IllegalArgumentException(
                        "One Paimon compaction group and its cursors exceed the page budget");
                break;
            }
            selected.add(group);
            used += bytes;
            next = continuation;
        }
        requireActive.run();
        return new CompactionPlanPage(start, selected, next);
    }

    private static int cursorBytes(CompactionPlanPage.Cursor cursor) {
        return cursor.token().map(String::length).orElse(0);
    }
}
