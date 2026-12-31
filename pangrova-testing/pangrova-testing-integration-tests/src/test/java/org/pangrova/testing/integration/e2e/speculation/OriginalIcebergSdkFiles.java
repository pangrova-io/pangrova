package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/** One SDK readback of the object bytes already downloaded for one published snapshot. */
final class OriginalIcebergSdkFiles implements FileIO {
    private final Map<String, byte[]> files = new HashMap<>();
    private boolean opened;
    private boolean closed;

    synchronized void add(String location, byte[] original) {
        if (opened || closed) throw new IllegalStateException("Cannot change an opened snapshot view");
        var previous = files.putIfAbsent(location, original.clone());
        if (previous != null && !Arrays.equals(previous, original)) {
            throw new IllegalArgumentException("Conflicting bytes for " + location);
        }
    }

    @Override
    public synchronized InputFile newInputFile(String location) {
        if (closed) throw new IllegalStateException("Snapshot view is closed");
        opened = true;
        byte[] original = files.get(location);
        if (original == null) throw new NotFoundException("Snapshot did not contain %s", location);
        return new InMemoryInputFile(location, original);
    }

    @Override
    public OutputFile newOutputFile(String location) {
        throw new UnsupportedOperationException("Readback does not write SDK files");
    }

    @Override
    public void deleteFile(String location) {
        throw new UnsupportedOperationException("Readback does not delete SDK files");
    }

    @Override
    public synchronized void close() {
        files.clear();
        closed = true;
    }
}
