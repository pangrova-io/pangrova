package org.pangrova.generation.api.output;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.enums.GenerationOutputScope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GenerationOutputTest {
    private GenerationOutput output(String uri, String version) {
        return new GenerationOutput("object", uri, "TABULAR_DATA", "work", 0,
                GenerationOutputScope.WORK_UNIT, 100, 0, "a".repeat(64), "", version);
    }

    @Test
    void oldOutputsRemainReadableButLackPhysicalReclaimProof() {
        var legacy = new GenerationOutput("object", "s3://bucket/root/object", "TABULAR_DATA", "work", 0,
                GenerationOutputScope.WORK_UNIT, 100, 0, "a".repeat(64), "");
        assertEquals("", legacy.s3VersionId());
        assertEquals("version-1", output("s3://bucket/root/object", "version-1").s3VersionId());
        assertThrows(IllegalArgumentException.class, () -> output("s3://bucket/root/object", "null"));
        assertThrows(IllegalArgumentException.class, () -> output("s3://bucket/root/object", " "));
        assertThrows(IllegalArgumentException.class, () -> output("s3://bucket/root/object", "x".repeat(1025)));
        assertThrows(IllegalArgumentException.class, () -> output("file:///root/object", "version-1"));
    }
}
