package org.pangrova.testing.integration.e2e.index;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;

/** Independent FLOAT32 population oracle for the original, non-null vector SQL cohorts. */
final class MaterializedRawVectors {
    private MaterializedRawVectors() {}

    record Sidecar(Path file, long rows) {}

    static void requirePopulation(List<float[]> snapshot, List<Sidecar> files) throws IOException {
        if (snapshot.isEmpty() || snapshot.get(0).length == 0) throw new AssertionError("Missing SQL vectors");
        int dimension = snapshot.get(0).length;
        int rowBytes = Math.multiplyExact(dimension, Float.BYTES);
        var outstanding = new HashMap<ByteBuffer, Integer>();
        for (float[] vector : snapshot) {
            if (vector.length != dimension) throw new AssertionError("Inconsistent SQL vector dimension");
            var key = ByteBuffer.allocate(rowBytes).order(ByteOrder.LITTLE_ENDIAN);
            for (float coordinate : vector) key.putInt(Float.floatToRawIntBits(coordinate));
            outstanding.merge(key.flip(), 1, Math::addExact);
        }
        byte[] row = new byte[rowBytes];
        var key = ByteBuffer.wrap(row);
        for (var file : files) {
            if (file.rows() <= 0 || file.rows() > snapshot.size()
                    || Files.size(file.file()) != Math.multiplyExact(file.rows(), rowBytes)) {
                throw new AssertionError("Raw vector extent differs from the published row count: " + file.file());
            }
            try (var in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file.file())))) {
                for (long i = 0; i < file.rows(); i++) {
                    in.readFully(row);
                    Integer count = outstanding.get(key);
                    if (count == null) {
                        throw new AssertionError("Unexpected or duplicated raw SQL vector at row " + i + " of " + file.file());
                    }
                    if (count == 1) outstanding.remove(key);
                    else outstanding.replace(key, count - 1);
                }
                if (in.read() != -1) throw new AssertionError("Trailing raw vector bytes: " + file.file());
            }
        }
        if (!outstanding.isEmpty()) throw new AssertionError("Native files omitted SQL vectors");
    }
}
