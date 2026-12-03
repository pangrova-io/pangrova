package org.pangrova.client.http;

import org.pangrova.client.http.file.FileRangeCheckpoint;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileRangeCheckpointTest {
    private static final long LARGE_OFFSET = 100L * 1024 * 1024 * 1024;
    private static final FileLocation LOCATION = new FileLocation(
            new FileSpace(FileSpaceKind.STAGE, "lake", "media", "incoming"),
            "emoji/" + new String(Character.toChars(0x1F600)) + "/tail" + Character.toString(0x00A0));

    @Test
    void largeOffsetCheckpointRetainsOnlyCurrentIdentityAndConfirmedByteRange() throws Exception {
        var version = new FileVersion(LOCATION, "opaque-version", LARGE_OFFSET + 4096,
                "\"entity-tag\"", "application/octet-stream");
        var first = FileRangeCheckpoint.begin(version, LARGE_OFFSET + 1, version.size() - 3);
        var window = first.nextWindow(7).orElseThrow();
        assertThat(window.start()).isEqualTo(first.start());
        assertThat(window.stop()).isEqualTo(first.start() + 7);
        var advanced = first.advance(window.start(), window.stop());
        assertThat(first.nextOffset()).isEqualTo(first.start());
        var json = JsonMapperFactory.create().readTree(advanced.toJson());
        assertThat(json.size()).isEqualTo(4);
        assertThat(json.path("checkpoint_version").intValue()).isEqualTo(1);
        assertThat(json.path("file").size()).isEqualTo(5);
        assertThat(json.path("file").path("location").path("kind").textValue()).isEqualTo("stages");
        assertThat(json.path("file").path("version").textValue()).isEqualTo("opaque-version");
        assertThat(json.path("file").path("location").path("path").textValue()).isEqualTo(LOCATION.path());
        assertThat(json.path("file").has("immutableVersionId")).isFalse();
        assertThat(json.path("file").has("lastModified")).isFalse();
        assertThat(FileRangeCheckpoint.fromJson(advanced.toJson())).isEqualTo(advanced);
        assertThat(advanced.advance(advanced.nextOffset(), advanced.stop()).nextWindow(1)).isEmpty();
    }

    @Test
    void canonicalEncodingSupportsExplicitNullOptionalMetadataAndEmptyObject() throws Exception {
        var checkpoint = FileRangeCheckpoint.begin(new FileVersion(LOCATION, "empty-version", 0, null, null));
        var wire = JsonMapperFactory.create().readTree(checkpoint.toJson());
        assertThat(wire.path("file").has("etag")).isTrue();
        assertThat(wire.path("file").path("etag").isNull()).isTrue();
        assertThat(wire.path("file").path("content_type").isNull()).isTrue();
        assertThat(FileRangeCheckpoint.fromJson(checkpoint.toJson())).isEqualTo(checkpoint);
        assertThat(checkpoint.complete()).isTrue();
        assertThat(checkpoint.nextWindow(FileRangeCheckpoint.MAX_WINDOW_BYTES)).isEmpty();
    }

    @Test
    void standaloneFileVersionUsesTheSameExactCodecAndRejectsOldShape() throws Exception {
        var version = new FileVersion(LOCATION, "v1", LARGE_OFFSET, null, "audio/wav");
        var mapper = JsonMapperFactory.create();
        var wire = mapper.readTree(version.toJson());
        assertThat(wire).isEqualTo(mapper.readTree(FileRangeCheckpoint.begin(version).toJson()).get("file"));
        assertThat(mapper.readTree(mapper.writeValueAsString(version))).isEqualTo(wire);
        assertThat(FileVersion.fromJson(version.toJson())).isEqualTo(version);
        for (String malformed : List.of(
                "{\"location\":{\"space\":{\"kind\":\"STAGE\",\"catalog\":\"lake\",\"schema\":\"media\","
                        + "\"name\":\"incoming\"},\"path\":\"file\"},\"version\":\"v1\",\"size\":0,\"etag\":null,"
                        + "\"contentType\":null}",
                version.toJson().replace("\"content_type\"", "\"contentType\""),
                version.toJson().replace("\"etag\":null", "\"etag\":null,\"etag\":null"),
                version.toJson().replace("\"etag\":null,", ""),
                version.toJson() + "{}",
                " ".repeat(FileVersion.MAX_JSON_BYTES + 1))) {
            assertThatThrownBy(() -> FileVersion.fromJson(malformed)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void malformedApplicationStateAndNoncontiguousProgressAreRejected() {
        var version = new FileVersion(LOCATION, "v1", 10, null, null);
        var checkpoint = FileRangeCheckpoint.begin(version, 1, 9);
        for (long max : List.of(0L, -1L, FileRangeCheckpoint.MAX_WINDOW_BYTES + 1)) {
            assertThatThrownBy(() -> checkpoint.nextWindow(max)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> checkpoint.advance(0, 2)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> checkpoint.advance(1, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> checkpoint.advance(1, 10)).isInstanceOf(IllegalArgumentException.class);
        for (String malformed : List.of(
                checkpoint.toJson().replace("\"checkpoint_version\":1", "\"checkpoint_version\":true"),
                checkpoint.toJson().replace("\"next_offset\":1", "\"next_offset\":1.5"),
                checkpoint.toJson().replace("\"etag\":null", "\"etag\":1"),
                checkpoint.toJson().replace("\"version\":\"v1\"", "\"version\":\"null\""),
                checkpoint.toJson().replace("\"size\":10", "\"size\":9223372036854775808"),
                checkpoint.toJson().replace("\"file\":{", "\"file\":{\"unrequested\":1,"),
                checkpoint.toJson() + "{}")) {
            assertThatThrownBy(() -> FileRangeCheckpoint.fromJson(malformed))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
