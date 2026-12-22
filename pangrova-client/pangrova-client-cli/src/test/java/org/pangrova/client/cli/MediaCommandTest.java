package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MediaCommandTest {
    private static final List<String> CELL = List.of("--media-catalog", "lake", "--media-schema", "raw",
            "--media-table", "items", "--media-column", "video", "--media-version", "9007199254740993",
            "--media-row-id", "0");
    private static final String MANIFEST = "af".repeat(32);
    private static final List<String> READ = List.of("--media-action", "read", "--media-offset", "17",
            "--media-length", "65537", "--media-manifest", MANIFEST, "--media-output", "clip.bin");

    @Test
    void descriptionAndExactMultiWindowReadAreDistinct() {
        var describe = parse(List.of("--media-action", "describe"));
        assertThat(describe.cell().version()).isEqualTo(9_007_199_254_740_993L);
        assertThat(describe.range()).isNull();
        var read = parse(READ);
        assertThat(read.cell()).isEqualTo(describe.cell());
        assertThat(read.range().offset()).isEqualTo(17);
        assertThat(read.range().length()).isEqualTo(65_537);
        assertThat(read.range().manifest()).isEqualTo(MANIFEST);
    }

    @Test
    void rejectsMixedActionsUnpinnedReadsAndOverflowBeforeNetwork() {
        for (var invalid : List.of(List.<String>of(), List.of("--media-action", "read"),
                List.of("--media-action", "describe", "--media-output", "x"),
                List.of("--media-action", "read", "--media-length", "3", "--media-output", "x",
                        "--media-offset", "0"),
                List.of("--media-action", "describe", "--file", "other.sql"),
                List.of("--media-action", "describe", "--session-property", "a=b"))) {
            assertThatThrownBy(() -> parse(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
        for (String value : List.of("-1", "9223372036854775807", "9223372036854775808", "0", "001")) {
            var invalid = new ArrayList<>(READ);
            invalid.set(invalid.indexOf("--media-length") + 1, value);
            assertThatThrownBy(() -> parse(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static MediaCommand parse(List<String> options) {
        var args = new ArrayList<>(CELL);
        args.addAll(options);
        return ((PangrovaCli.MediaRun) PangrovaCli.parseArgs(args.toArray(String[]::new)).execution).command();
    }
}
