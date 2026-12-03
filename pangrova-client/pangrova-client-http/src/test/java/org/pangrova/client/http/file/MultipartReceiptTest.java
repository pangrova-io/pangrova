package org.pangrova.client.http.file;

import org.pangrova.client.http.constants.FileTime;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MultipartReceiptTest {
    private static final FileLocation LOCATION = new FileLocation(
            new FileSpace(FileSpaceKind.STAGE, "lake", "raw", "media"), "音频/track-\uD83C\uDFB5.wav");

    @Test
    void onlyCurrentBoundReceiptEncodingCanRestoreAcceptedPart() throws Exception {
        var opened = MultipartReceipt.begin(LOCATION, "private-token", 8, 4,
                Instant.now().plusSeconds(300).toEpochMilli(), "audio/wav");
        assertThat(MultipartReceipt.fromJson(opened.toJson())).isEqualTo(opened);
        var manifest = new MultipartSourceManifest(8, 4, Sha256Digests.sha256Hex("abcdefgh"),
                List.of(Sha256Digests.sha256Hex("abcd"), Sha256Digests.sha256Hex("efgh")));
        var accepted = opened.bound(manifest).acknowledge(new MultipartPart(1, "etag", 4,
                manifest.partSha256().get(0)));
        assertThat(MultipartReceipt.fromJson(accepted.toJson())).isEqualTo(accepted);
        assertThat(accepted.toString()).doesNotContain("private-token");
        var root = (com.fasterxml.jackson.databind.node.ObjectNode) JsonMapperFactory.reader().readTree(accepted.toJson());
        root.remove("sourceManifest");
        assertThatThrownBy(() -> MultipartReceipt.fromJson(root.toString())).isInstanceOf(IllegalArgumentException.class);
        var absent = (com.fasterxml.jackson.databind.node.ObjectNode) JsonMapperFactory.reader().readTree(accepted.toJson());
        absent.putNull("sourceManifest");
        assertThatThrownBy(() -> MultipartReceipt.fromJson(absent.toString())).isInstanceOf(IllegalArgumentException.class);
        var missingDigest = (com.fasterxml.jackson.databind.node.ObjectNode)
                JsonMapperFactory.reader().readTree(accepted.toJson());
        ((com.fasterxml.jackson.databind.node.ObjectNode) missingDigest.get("parts").get(0)).remove("sourceSha256");
        assertThatThrownBy(() -> MultipartReceipt.fromJson(missingDigest.toString()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MultipartReceipt.fromJson(accepted.toJson() + " {}"))
                .isInstanceOf(IllegalArgumentException.class);
        var uncertain = accepted.attemptingPart();
        assertThat(MultipartReceipt.fromJson(uncertain.toJson())).isEqualTo(uncertain);
        assertThatThrownBy(() -> uncertain.requireActive(false)).isInstanceOf(IllegalStateException.class);
        uncertain.requireActive(true);
    }

    @Test
    void boundsAreExactForLargeLogicalPartCountsAndSessionTimestamps() {
        assertThat(MultipartLimits.partCount(MultipartLimits.MAX_TOTAL_BYTES, MultipartLimits.MAX_PART_BYTES))
                .isEqualTo(MultipartLimits.MAX_PARTS);
        assertThatThrownBy(() -> MultipartLimits.partCount(MultipartLimits.MAX_TOTAL_BYTES + 1,
                MultipartLimits.MAX_PART_BYTES)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MultipartReceipt.begin(LOCATION, "token", 1, 1,
                FileTime.MAX_EPOCH_MILLIS + 1, "audio/wav")).isInstanceOf(IllegalArgumentException.class);
    }
}
