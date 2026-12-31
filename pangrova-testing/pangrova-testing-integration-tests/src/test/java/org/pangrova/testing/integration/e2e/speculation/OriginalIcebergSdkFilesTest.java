package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.exceptions.NotFoundException;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OriginalIcebergSdkFilesTest {
    @Test
    void twoCutsOfTheSameLocationSeeOnlyTheirOwnOriginalBytes() throws IOException {
        var uri = "s3://bucket/table/data/part";
        try (var oldCut = new OriginalIcebergSdkFiles(); var newCut = new OriginalIcebergSdkFiles()) {
            byte[] first = {1, 2};
            oldCut.add(uri, first);
            oldCut.add("s3://bucket/table/metadata/old", new byte[]{4});
            newCut.add(uri, new byte[]{3, 4});
            first[0] = 0;
            try (var previous = oldCut.newInputFile(uri).newStream(); var current = newCut.newInputFile(uri).newStream()) {
                assertArrayEquals(new byte[]{1, 2}, previous.readAllBytes());
                assertArrayEquals(new byte[]{3, 4}, current.readAllBytes());
            }
            assertThrows(NotFoundException.class, () -> newCut.newInputFile("s3://bucket/table/metadata/old"));
        }
    }

    @Test
    void aConflictingReceiptOrLateFileCannotCompleteAPartialReadback() {
        try (var cut = new OriginalIcebergSdkFiles()) {
            cut.add("oss://bucket/file", new byte[]{1});
            cut.add("oss://bucket/file", new byte[]{1});
            assertThrows(IllegalArgumentException.class, () -> cut.add("oss://bucket/file", new byte[]{2}));
            cut.newInputFile("oss://bucket/file");
            assertThrows(IllegalStateException.class, () -> cut.add("oss://bucket/missing", new byte[]{2}));
            assertThrows(NotFoundException.class, () -> cut.newInputFile("oss://bucket/missing"));
        }
    }
}
