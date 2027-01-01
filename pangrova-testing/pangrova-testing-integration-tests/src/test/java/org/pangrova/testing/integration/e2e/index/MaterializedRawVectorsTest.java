package org.pangrova.testing.integration.e2e.index;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializedRawVectorsTest {
    @Test
    void comparesCoordinatesMultiplicityAndPerFileExtentRatherThanOnlyTotalRows(@TempDir Path dir)
            throws IOException {
        // Exact native wire FLOAT32 LE: [1.0, -0.0] twice, [2.0, +0.0] once.
        String first = "0000803f00000080";
        String second = "0000004000000000";
        Path a = Files.write(dir.resolve("a.vecs"), HexFormat.of().parseHex(first));
        Path b = Files.write(dir.resolve("b.vecs"), HexFormat.of().parseHex(second + first));
        var snapshot = List.of(new float[]{2, 0f}, new float[]{1, -0f}, new float[]{1, -0f});
        var files = List.of(new MaterializedRawVectors.Sidecar(a, 1), new MaterializedRawVectors.Sidecar(b, 2));
        MaterializedRawVectors.requirePopulation(snapshot, files);
        var shifted = List.of(new MaterializedRawVectors.Sidecar(a, 2), new MaterializedRawVectors.Sidecar(b, 1));
        assertThatThrownBy(() -> MaterializedRawVectors.requirePopulation(snapshot, shifted))
                .isInstanceOf(AssertionError.class).hasMessageContaining("extent");
        Files.write(b, HexFormat.of().parseHex(second + second));
        assertThatThrownBy(() -> MaterializedRawVectors.requirePopulation(snapshot, files))
                .isInstanceOf(AssertionError.class).hasMessageContaining("duplicated");
        Files.write(b, HexFormat.of().parseHex(second + "0000803f00000000"));
        assertThatThrownBy(() -> MaterializedRawVectors.requirePopulation(snapshot, files))
                .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected");
    }
}
