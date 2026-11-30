package org.pangrova.filesystem.api.object;

import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MultipartPartManifestTest {
    @Test
    void ordersAcknowledgementsAndPreservesExactTotal() {
        var first = new UploadedPart(1, "one", 17);
        var second = new UploadedPart(2, "two", 0);
        var third = new UploadedPart(3, "three", 7);
        var manifest = MultipartPartManifest.of(List.of(third, first, second));
        assertThat(manifest.parts()).containsExactly(first, second, third);
        assertThat(manifest.sizeBytes()).isEqualTo(24);
        assertThatThrownBy(() -> manifest.parts().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void rejectsNonContiguousBlankOversizedAndOverflowingManifests() {
        var single = new UploadedPart(1, "one", 1);
        for (var parts : List.of(List.<UploadedPart>of(), List.of(single, single),
                List.of(new UploadedPart(2, "gap", 1)), List.of(new UploadedPart(1, " ", 1)),
                List.of(new UploadedPart(1, "max", Long.MAX_VALUE), new UploadedPart(2, "next", 1)),
                IntStream.rangeClosed(1, 10_001).mapToObj(n -> new UploadedPart(n, "part", 1)).toList())) {
            assertThatThrownBy(() -> MultipartPartManifest.of(parts)).isInstanceOfSatisfying(PangrovaException.class,
                    failure -> assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID));
        }
    }
}
