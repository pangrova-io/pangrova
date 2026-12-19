package org.pangrova.common.client.dataset;

import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Optional;

/** Bounded immutable metadata discovery; starts do not carry any read lease. */
public record DatasetPhysicalMemberPage(String planSha256, List<DatasetPhysicalCheckpoint> members,
                                        Optional<Cursor> next) {
    public static final int MAX_MEMBERS = 256;

    public record Cursor(String planSha256, String lastMemberId) {
        public Cursor {
            if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(lastMemberId)) {
                throw new IllegalArgumentException("Invalid physical Dataset member cursor");
            }
        }
    }

    public DatasetPhysicalMemberPage {
        members = List.copyOf(members);
        next = java.util.Objects.requireNonNull(next);
        if (!Sha256Digests.isSha256Hex(planSha256) || members.size() > MAX_MEMBERS) {
            throw new IllegalArgumentException("Invalid physical Dataset member page");
        }
        String previous = "";
        for (var member : members) {
            if (!Sha256Digests.equalSha256(planSha256, member.planSha256())
                    || member.confirmedPosition() != -1 || member.exhausted()
                    || member.memberId().compareTo(previous) <= 0) {
                throw new IllegalArgumentException("Physical Dataset member starts must advance in the same plan");
            }
            previous = member.memberId();
        }
        if (next.isPresent() && (members.isEmpty()
                || !Sha256Digests.equalSha256(planSha256, next.orElseThrow().planSha256())
                || !Sha256Digests.equalSha256(previous, next.orElseThrow().lastMemberId()))) {
            throw new IllegalArgumentException("Physical Dataset continuation differs from this immutable page");
        }
    }
}
