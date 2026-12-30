package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Link;
import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Node;
import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Range;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetPhysicalDirectoryTest {
    private static final String A = "1".repeat(64);
    private static final String B = "2".repeat(64);
    private static final String C = "3".repeat(64);
    private static final String SHA = "a".repeat(64);

    @Test void keepsInclusiveMemberAndExactSuccessorDistinctAcrossIndexBoundaries() throws Exception {
        var first = new Link(0, 0, "", A, new Range(4, 12, SHA));
        var second = new Link(1, 1, A, C, new Range(16, 40, SHA));
        var node = new Node(0, List.of(first, second));
        var bytes = DatasetPhysicalDirectory.encode(node);
        var link = node.address(new Range(56, bytes.length, Sha256Digests.sha256Hex(bytes)));
        var reopened = DatasetPhysicalDirectory.open(link, 0, bytes);
        assertEquals(first, reopened.locate("", true).orElseThrow());
        assertEquals(first, reopened.locate(A, false).orElseThrow());
        assertEquals(second, reopened.locate(A, true).orElseThrow());
        assertEquals(second, reopened.locate(B, false).orElseThrow());
        assertTrue(reopened.locate(B, true).isEmpty());
        assertTrue(reopened.locate(C, true).isEmpty());
        bytes[0] ^= 1;
        assertThrows(IOException.class, () -> DatasetPhysicalDirectory.open(link, 0, bytes));
    }

    @Test void rejectsGapOverlapForwardChildAndWrongAuthenticatedParent() {
        var first = new Link(0, 0, "", A, new Range(4, 12, SHA));
        assertThrows(IllegalArgumentException.class, () -> new Node(0,
                List.of(first, new Link(1, 1, B, C, new Range(16, 20, SHA)))));
        assertThrows(IllegalArgumentException.class, () -> new Node(0,
                List.of(first, new Link(1, 1, A, C, new Range(15, 20, SHA)))));
        var node = new Node(0, List.of(first));
        assertThrows(IllegalArgumentException.class, () -> node.address(new Range(4, 12, SHA)));
        var bytes = DatasetPhysicalDirectory.encode(node);
        var range = new Range(16, bytes.length, Sha256Digests.sha256Hex(bytes));
        assertThrows(IOException.class, () -> DatasetPhysicalDirectory.open(new Link(0, 0, "", C, range), 0, bytes));
        assertThrows(IOException.class, () -> DatasetPhysicalDirectory.open(node.address(range), 1, bytes));
    }
}
