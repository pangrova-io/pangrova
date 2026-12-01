package org.pangrova.filesystem.api.object;

import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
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

    @Test
    void reservedPartWindowsUseTheSameProviderLimitsAndExactTarget() {
        long maxPartBytes = 5L * 1024 * 1024 * 1024;
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var upload = new ReservedMultipartUpload(new ExactObjectRevision.Target(provider,
                    Sha256Digests.sha256Hex("scope"), "objects/reservation", maxPartBytes + 7), "original-upload");
            MultipartPartManifest.requireReservedPart(upload, 1, maxPartBytes);
            MultipartPartManifest.requireReservedPart(upload, 10_000, 7);
            assertThatThrownBy(() -> MultipartPartManifest.requireReservedPart(upload, 0, 1))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> MultipartPartManifest.requireReservedPart(upload, 10_001, 1))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> MultipartPartManifest.requireReservedPart(upload, 1, 0))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> MultipartPartManifest.requireReservedPart(upload, 1, maxPartBytes + 1))
                    .isInstanceOf(PangrovaException.class);
            var small = new ReservedMultipartUpload(new ExactObjectRevision.Target(provider,
                    Sha256Digests.sha256Hex("scope"), "objects/small", 3), "small-upload");
            assertThatThrownBy(() -> MultipartPartManifest.requireReservedPart(small, 1, 4))
                    .isInstanceOf(PangrovaException.class);
        }
    }

    @Test
    void reservedCompletionRequiresPositiveCommonPartLengthsAndExactTotal() {
        long firstBytes = 5L * 1024 * 1024;
        var upload = new ReservedMultipartUpload(new ExactObjectRevision.Target(StorageType.OSS,
                Sha256Digests.sha256Hex("scope"), "objects/reservation", firstBytes + 7), "original-upload");
        var first = new UploadedPart(1, "first", firstBytes);
        var tail = new UploadedPart(2, "last", 7);
        var manifest = MultipartPartManifest.forReservedTarget(upload, List.of(tail, first));
        assertThat(manifest.parts()).containsExactly(first, tail);
        assertThat(manifest.sizeBytes()).isEqualTo(firstBytes + 7);
        for (var parts : List.of(List.of(first), List.of(new UploadedPart(1, "short", firstBytes - 1),
                new UploadedPart(2, "tail", 8)), List.of(new UploadedPart(1, "zero", 0),
                    new UploadedPart(2, "tail", firstBytes + 7)))) {
            assertThatThrownBy(() -> MultipartPartManifest.forReservedTarget(upload, parts))
                    .isInstanceOf(PangrovaException.class);
        }
    }
}
