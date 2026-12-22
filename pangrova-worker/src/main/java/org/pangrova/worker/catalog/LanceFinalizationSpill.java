package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/** One live, bounded spill owner for the installed indexed finalizer, never a fallback temporary directory. */
final class LanceFinalizationSpill {
    private final Path directory;
    private final long capacity;
    private long held;

    LanceFinalizationSpill(Path configured, long capacity) throws IOException {
        Objects.requireNonNull(configured);
        if (!configured.isAbsolute() || capacity <= 0 || capacity == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Indexed finalization needs a bounded configured spill volume");
        }
        directory = configured.toRealPath();
        if (!Files.isDirectory(directory)) {
            throw new IllegalArgumentException("Indexed finalization spill volume is not a directory");
        }
        this.capacity = capacity;
    }

    /** Called only for the currently owned producer when there is no already reserved successor. */
    synchronized Grant reserve(LanceCompactionFinalWorkerLease lease) throws IOException {
        long bytes = lease.indexedSpillBytes();
        lease.requireIndexedSpill(bytes);
        if (bytes > capacity - held || bytes > Files.getFileStore(directory).getUsableSpace() - held) {
            throw new IOException("Original indexed finalization spill capacity is unavailable");
        }
        Path stage = Files.createTempDirectory(directory, "lance-final-");
        held += bytes;
        return new Grant(stage, bytes);
    }

    final class Grant implements AutoCloseable {
        private final Path path;
        private final long bytes;
        private boolean closed;

        private Grant(Path path, long bytes) {
            this.path = path;
            this.bytes = bytes;
        }

        Path path() { return path; }
        long bytes() { return bytes; }

        /** Native must retire its own files first. An incomplete drain retains the leased capacity. */
        @Override public void close() throws IOException {
            synchronized (LanceFinalizationSpill.this) {
                if (!closed) {
                    Files.delete(path);
                    held -= bytes;
                    closed = true;
                }
            }
        }
    }
}
