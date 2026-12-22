package org.pangrova.persistence.ai.postgresql.feature;

import java.util.Objects;

/**
 * Plans one ordered descriptor window from its lightweight member IDs and retained costs.
 * It never accumulates descriptor payloads or an unbounded inventory of page boundaries.
 */
final class DatasetPhysicalPageWindow {
    private final int maxMembers;
    private final long maxBytes;
    private String end;
    private int members;
    private long bytes;

    DatasetPhysicalPageWindow(String previous, int maxMembers, long maxBytes) {
        end = Objects.requireNonNull(previous);
        if (maxMembers <= 0 || maxBytes <= 0) {
            throw new IllegalArgumentException("Invalid physical Dataset page budget");
        }
        this.maxMembers = maxMembers;
        this.maxBytes = maxBytes;
    }

    /**
     * A valid member that would overflow this page belongs to the next window;
     * do not change the continuation or include it in this window.
     */
    boolean accept(String memberId, long retainedBytes) {
        if (memberId == null || memberId.compareTo(end) <= 0
                || retainedBytes <= 0 || retainedBytes > maxBytes) {
            throw new IllegalStateException("Invalid ordered physical Dataset member");
        }
        if (members == maxMembers || retainedBytes > maxBytes - bytes) {
            return false;
        }
        end = memberId;
        members++;
        bytes += retainedBytes;
        return true;
    }

    Bounds bounds() {
        return new Bounds(end, members, bytes);
    }

    record Bounds(String lastMemberId, int memberCount, long retainedBytes) {}
}
