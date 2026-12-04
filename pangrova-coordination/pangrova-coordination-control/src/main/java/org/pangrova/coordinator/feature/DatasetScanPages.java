package org.pangrova.coordinator.feature;

import java.util.Objects;
import java.util.Optional;
import org.pangrova.common.crypto.Sha256Digests;

/**
 * Metadata-only, single-object keyset pages over an immutable ordered member inventory. Nothing here
 * grants a read, starts execution or advances a durable checkpoint. After a clean, terminal page the
 * consumer may persist the next position together with its own output.
 */
final class DatasetScanPages {
    private final DatasetStableScanPlan splits;
    private final PhysicalLocatorPagePlan template;

    DatasetScanPages(DatasetStableScanPlan splits, PhysicalLocatorPagePlan template) {
        this.splits = Objects.requireNonNull(splits);
        this.template = Objects.requireNonNull(template);
    }

    /** Member ordinal is scoped to the full plan digest, never a global row ordinal. */
    record Position(String planSha256, int memberOrdinal, long afterExclusive) {
        Position {
            if (!Sha256Digests.isSha256Hex(planSha256) || memberOrdinal < 0
                    || afterExclusive < PhysicalLocatorPagePlan.BEFORE_FIRST) {
                throw new IllegalArgumentException("Invalid Dataset page position");
            }
        }
    }

    Position beginning() {
        return new Position(splits.sha256(), 0, PhysicalLocatorPagePlan.BEFORE_FIRST);
    }

    Optional<Page> prepare(Position position, int maxRows) {
        if (!splits.sha256().equals(position.planSha256()) || position.memberOrdinal() > splits.members().size()
                || maxRows < 1 || maxRows > PhysicalLocatorPagePlan.MAX_PAGE_ROWS) {
            throw new IllegalArgumentException("Invalid position or page size for this stable Dataset plan");
        }
        if (position.memberOrdinal() == splits.members().size()) {
            if (position.afterExclusive() != PhysicalLocatorPagePlan.BEFORE_FIRST) {
                throw new IllegalArgumentException("Terminal position has no physical row");
            }
            return Optional.empty();
        }
        return Optional.of(new Page(splits.members().get(position.memberOrdinal()), position, maxRows,
                template.page(position.afterExclusive(), maxRows)));
    }

    record Page(DatasetStableScanPlan.Member member, Position from, int maxRows, byte[] planBytes) {
        Page {
            planBytes = planBytes.clone();
        }

        @Override public byte[] planBytes() { return planBytes.clone(); }

        /**
         * Positions come from one complete, successful page in delivered order. A full page stays on
         * its member, even when it happened to end at EOF. Probing again distinguishes that case from
         * further sparse rows; a short or empty successful page advances exactly one member.
         */
        Position afterDelivery(long[] physicalPositions) {
            if (physicalPositions.length > maxRows) throw new IllegalArgumentException("Page exceeds row limit");
            long previous = from.afterExclusive();
            for (long position : physicalPositions) {
                if (position <= previous) throw new IllegalArgumentException("Page positions did not advance");
                previous = position;
            }
            return physicalPositions.length == maxRows
                    ? new Position(from.planSha256(), from.memberOrdinal(), previous)
                    : new Position(from.planSha256(), from.memberOrdinal() + 1, PhysicalLocatorPagePlan.BEFORE_FIRST);
        }
    }
}
