package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetPhysicalPageWindowTest {
    @Test
    void byteBoundaryDoesNotConsumeTheFirstMemberOfTheNextPage() {
        var first = new DatasetPhysicalPageWindow("", 256, 1024);
        assertTrue(first.accept(id(1), 1000));
        assertTrue(first.accept(id(2), 24));
        assertFalse(first.accept(id(3), 3));
        assertEquals(new DatasetPhysicalPageWindow.Bounds(id(2), 2, 1024), first.bounds());

        var next = new DatasetPhysicalPageWindow(first.bounds().lastMemberId(), 256, 1024);
        assertTrue(next.accept(id(3), 3));
        assertEquals(new DatasetPhysicalPageWindow.Bounds(id(3), 1, 3), next.bounds());
    }

    @Test
    void memberLimitIsIndependentOfRetainedByteLimit() {
        var window = new DatasetPhysicalPageWindow("", 2, 1024);
        assertTrue(window.accept(id(1), 1));
        assertTrue(window.accept(id(2), 1));
        assertFalse(window.accept(id(3), 1));
        assertEquals(new DatasetPhysicalPageWindow.Bounds(id(2), 2, 2), window.bounds());
    }

    @Test
    void rejectsInvalidMembersAndPreservesAValidContinuation() {
        var window = new DatasetPhysicalPageWindow(id(10), 2, 1024);
        assertThrows(IllegalStateException.class, () -> window.accept(id(9), 1));
        assertThrows(IllegalStateException.class, () -> window.accept(id(10), 1));
        assertThrows(IllegalStateException.class, () -> window.accept(id(11), 0));
        assertThrows(IllegalStateException.class, () -> window.accept(id(11), 1025));
        assertEquals(new DatasetPhysicalPageWindow.Bounds(id(10), 0, 0), window.bounds());
    }

    @Test
    void walksHalfMillionSkinnyMembersWithoutExpandingAnyPage() {
        // This exercises the window algorithm beyond the current single-manifest limit.
        // It does not claim a 500K durable Dataset publication or expand its admission limit.
        final int count = 500_000;
        final int maxMembers = 256;
        final long maxBytes = 1024L * 1024;
        int consumed = 0;
        String previous = "";
        long totalBytes = 0;
        long referenceTotal = 0;
        while (consumed < count) {
            int begin = consumed;
            var window = new DatasetPhysicalPageWindow(previous, maxMembers, maxBytes);
            for (int index = begin; index < Math.min(count, begin + maxMembers); index++) {
                if (!window.accept(id(index), cost(index))) break;
                consumed++;
            }
            var bounds = window.bounds();
            assertTrue(bounds.memberCount() > 0);
            assertTrue(bounds.memberCount() <= maxMembers);
            assertTrue(bounds.retainedBytes() <= maxBytes);
            assertEquals(id(consumed - 1), bounds.lastMemberId());
            assertEquals(consumed - begin, bounds.memberCount());
            if (consumed < count && bounds.memberCount() < maxMembers) {
                assertTrue(cost(consumed) > maxBytes - bounds.retainedBytes());
            }
            for (int index = begin; index < consumed; index++) {
                referenceTotal += cost(index);
            }
            totalBytes += bounds.retainedBytes();
            previous = bounds.lastMemberId();
        }
        assertEquals(count, consumed);
        assertEquals(referenceTotal, totalBytes);
    }

    private static String id(int index) {
        String hex = Integer.toHexString(index);
        return "0".repeat(64 - hex.length()) + hex;
    }

    private static long cost(int index) {
        return index % 127 == 0 ? 800_000 : 1024 + (index % 257) * 100L;
    }
}
