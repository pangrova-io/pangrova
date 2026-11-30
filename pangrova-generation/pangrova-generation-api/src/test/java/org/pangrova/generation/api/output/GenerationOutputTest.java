package org.pangrova.generation.api.output;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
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
    @Test
    void typedReceiptCannotBeAliasedOrSilentlyProjectedToLegacyNative() {
        String scope = "b".repeat(64);
        var legacy = output("s3://bucket/root/object", "version-1");
        var exact = new ExactObjectRevision(StorageType.S3, scope, "root/object", "version-1", 100);
        assertEquals(exact, legacy.withExactRevision(exact).exactRevision().orElseThrow());
        assertEquals("version-1", legacy.withExactRevision(exact).wireS3VersionId());
        assertThrows(IllegalArgumentException.class, () -> legacy.withExactRevision(
                new ExactObjectRevision(StorageType.S3, scope, "root/other", "version-1", 100)));
        assertThrows(IllegalArgumentException.class, () -> legacy.withExactRevision(
                new ExactObjectRevision(StorageType.S3, scope, "root/object", "wrong", 100)));
        var oss = output("oss://bucket/root/object", "").withExactRevision(
                new ExactObjectRevision(StorageType.OSS, scope, "root/object", "oss-version", 100));
        assertThrows(IllegalArgumentException.class, oss::wireS3VersionId);
        assertThrows(IllegalArgumentException.class, () -> ExactObjectRevision.restore(
                "S3", scope, "root/object", null, 100));
    }

}
