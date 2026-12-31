package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OriginalVersionQueryTest {
    @Test
    void matchesTheExactOpaqueValueAndIgnoresUnrelatedRequestFields() {
        assertTrue(OriginalVersionQuery.selects("x-id=GetObject&versionId=original-1", "original-1"));
        assertTrue(OriginalVersionQuery.selects("versionId=x%2Fy%2Bz%3D&x-id=GetObject", "x/y+z="));
        assertTrue(OriginalVersionQuery.selects("versionId=x+y", "x+y"));
    }

    @Test
    void aSuccessorPrefixOrValueInAnotherParameterIsNotAnOriginalRead() {
        assertFalse(OriginalVersionQuery.selects("versionId=original-11", "original-1"));
        assertFalse(OriginalVersionQuery.selects("annotation=versionId=original-1", "original-1"));
        assertFalse(OriginalVersionQuery.selects("versionId=x+y", "x y"));
        assertFalse(OriginalVersionQuery.selects(null, "original-1"));
    }

    @Test
    void aMissingValueDuplicateOrMalformedEchoIsNotEvidence() {
        assertFalse(OriginalVersionQuery.selects("versionId", "x"));
        assertFalse(OriginalVersionQuery.selects("versionId=", ""));
        assertFalse(OriginalVersionQuery.selects("versionId=x&versionId=x", "x"));
        assertFalse(OriginalVersionQuery.selects("versionId=x&%76ersionId=y", "x"));
        assertFalse(OriginalVersionQuery.selects("versionId=%zz", "x"));
    }
}
