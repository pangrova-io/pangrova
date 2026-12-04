package org.pangrova.generation.codec.format;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive transcript regression for metadata from the generation output model. */
class GenerationRevisionDigestTest {
    @Test
    void projectedAndOrderedReceiptAppendsKeepOriginalMixedProviderIdentity() {
        var s3 = output("s3-object", "s3://fixture/root/s3.bin", "source-a", 123, "v1",
                Optional.of(new ExactObjectRevision(StorageType.S3, "a".repeat(64), "root/s3.bin", "v1", 123)));
        var oss = output("oss-object", "oss://fixture/root/oss.bin", "source-\uE000", 456, "",
                Optional.of(new ExactObjectRevision(StorageType.OSS, "b".repeat(64), "root/oss.bin", "oss-v", 456)));
        var local = output("local-object", "file:/fixture/root/local.bin", "source-\uD83D\uDE80", 99, "",
                Optional.empty());
        var ordered = List.of(s3, local, oss);
        assertThat(GenerationRevisionDigest.canonicalOrder(List.of(oss, local, s3))).isEqualTo(ordered);
        String expected = "832f38903f8213107881da34f5a0e529608517baf8a49c876faf1b469d42b298";
        var genericDigest = Sha256Digests.sha256();
        GenerationRevisionDigest.updateManifest(genericDigest, List.of(oss, s3, local));
        assertThat(HexFormat.of().formatHex(genericDigest.digest())).isEqualTo(expected);
        var orderedDigest = Sha256Digests.sha256();
        GenerationRevisionDigest.updateOrderedManifest(orderedDigest, ordered);
        assertThat(HexFormat.of().formatHex(orderedDigest.digest())).isEqualTo(expected);
    }

    private static GenerationOutput output(String id, String uri, String source, long size, String version,
            Optional<ExactObjectRevision> exact) {
        return new GenerationOutput(id, uri, "TABULAR_DATA", source, 0, GenerationOutputScope.WORK_UNIT,
                size, 1, "c".repeat(64), "", version, exact);
    }
}
