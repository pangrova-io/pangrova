package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Bounded local drafts for official SDK outputs; all accepted reads use the existing shared FileIO. */
final class PaimonIssuedDraft implements FileIO {
    private static final long serialVersionUID = 1L;
    private final transient PaimonAppendOutputSlots slots;
    private final Path schemaPath;
    private final byte[] seed;
    private final transient PaimonSharedObjectFileIO parent;
    private final java.util.Set<String> admitted;
    private final transient java.nio.file.Path directory;
    private final long fileLimit;
    private final long spoolLimit;
    private final transient Map<Path, LocalDraft> locals = new LinkedHashMap<>();
    private final transient Map<Integer, Integer> allocated = new HashMap<>();
    private long totalBytes;
    private transient Throwable terminalFailure;
    private boolean closed;

    PaimonIssuedDraft(PaimonIssuedWrite allocation, PaimonInitialSchema schema,
            PaimonSharedObjectFileIO parent, java.util.Set<String> admitted, java.nio.file.Path directory,
            long limit) {
        this(PaimonAppendOutputSlots.single(allocation), schema, parent, admitted, directory, limit, limit);
    }

    PaimonIssuedDraft(PaimonAppendOutputSlots slots, PaimonInitialSchema schema,
            PaimonSharedObjectFileIO parent, java.util.Set<String> admitted, java.nio.file.Path directory,
            long fileLimit, long spoolLimit) {
        this.slots = Objects.requireNonNull(slots);
        var allocation = slots.identity();
        schemaPath = new Path(schema.objectUri());
        seed = schema.json().getBytes(StandardCharsets.UTF_8);
        this.parent = parent;
        this.admitted = java.util.Set.copyOf(admitted);
        this.directory = Objects.requireNonNull(directory);
        if (fileLimit <= 0 || fileLimit > PaimonSharedObjectFileIO.MAX_METADATA_BYTES
                || spoolLimit < fileLimit || spoolLimit > PaimonWriteStage.MAX_SPOOL_BYTES
                || !directory.isAbsolute() || !Files.isDirectory(directory)
                || allocation.baseSnapshot() > 0 != (parent != null) || !slots.matchesSeed(schema)
                || !Sha256Digests.equalSha256(schema.fingerprint(), allocation.root().schemaFingerprint())) {
            throw new IllegalArgumentException("Invalid private Paimon Worker draft authority");
        }
        this.fileLimit = fileLimit;
        this.spoolLimit = spoolLimit;
    }

    @Override public boolean isObjectStore() { return true; }
    @Override public void configure(CatalogContext ignored) {
        // The original admitted parent and output permit cannot be replaced by SDK configuration.
    }
    @Override public void setRuntimeContext(Map<String, String> context) {
        if (!context.isEmpty()) throw new IllegalArgumentException("Paimon draft cannot replace its authority");
    }

    @Override public synchronized SeekableInputStream newInputStream(Path path) throws IOException {
        requireOpen();
        if (path.equals(schemaPath) && (parent == null || !admitted.contains(path.toString()))) {
            return new ByteArraySeekableStream(seed.clone()) {
                @Override public void seek(long at) throws IOException {
                    if (at < 0 || at > seed.length) throw new IOException("Seek outside original Paimon schema");
                    super.seek(at);
                }
            };
        }
        var local = locals.get(path);
        if (slots.primaryKeyWrite() && local != null) {
            if (local.active || local.digest == null || local.position <= 0
                    || Files.size(local.path) != local.position) {
                throw new IOException("Paimon original primary-key draft is not a completed immutable slot");
            }
            return new org.apache.paimon.fs.local.LocalFileIO().newInputStream(new Path(local.path.toString()));
        }
        if (parent != null) return parent.newInputStream(path);
        throw new FileNotFoundException("No original Paimon parent object " + path);
    }

    @Override public synchronized PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        requireOpen();
        int bucket = slots.sdkBucket(path);
        int ordinal = allocated.getOrDefault(bucket, 0);
        try {
            if (overwrite || bucket < 0 || locals.containsKey(path) || admitted.contains(path.toString())) {
                throw new IOException("Paimon Worker accepts only fresh preallocated ordinary Parquet drafts");
            }
            var target = slots.requireSlot(bucket, ordinal);
            var local = new LocalDraft(target, Files.createTempFile(directory, "paimon-worker-", ".parquet"));
            locals.put(path, local);
            allocated.put(bucket, ordinal + 1);
            var out = Files.newOutputStream(local.path);
            local.active = true;
            return new DraftOutput(out, local);
        } catch (IOException | RuntimeException | Error failure) {
            fail(failure);
            throw failure;
        }
    }

    private static final class LocalDraft {
        private final PaimonAppendOutputSlots.Slot target;
        private final java.nio.file.Path path;
        private long position;
        private String digest;
        private boolean active;

        private LocalDraft(PaimonAppendOutputSlots.Slot target, java.nio.file.Path path) {
            this.target = target;
            this.path = path;
        }
    }

    @Override public synchronized FileStatus getFileStatus(Path path) throws IOException {
        requireOpen();
        if (path.equals(schemaPath.getParent())) return new Status(path, 0, true);
        if (path.equals(schemaPath) && (parent == null || !admitted.contains(path.toString()))) {
            return new Status(path, seed.length, false);
        }
        var local = locals.get(path);
        if (local != null && local.digest != null) return new Status(path, local.position, false);
        if (parent != null) return parent.getFileStatus(path);
        throw new FileNotFoundException("No original Paimon draft object " + path);
    }

    @Override public synchronized FileStatus[] listStatus(Path path) throws IOException {
        requireOpen();
        if (path.equals(schemaPath.getParent())) return new FileStatus[]{getFileStatus(schemaPath)};
        throw new IOException("Paimon Worker may list only its exact schema declaration");
    }

    @Override public synchronized boolean exists(Path path) throws IOException {
        requireOpen();
        // SDK writer-owned new data filenames never query the live object namespace.
        if (slots.sdkBucket(path) >= 0 && !admitted.contains(path.toString())) {
            var local = locals.get(path);
            return local != null && local.digest != null;
        }
        try {
            getFileStatus(path);
            return true;
        } catch (FileNotFoundException missing) {
            return false;
        }
    }

    @Override public boolean mkdirs(Path path) { return false; }
    @Override public boolean delete(Path path, boolean recursive) { return false; }
    @Override public boolean rename(Path from, Path to) {
        throw new UnsupportedOperationException("Paimon original Worker draft cannot rename remote objects");
    }

    record Completed(String sdkName, long bytes, String sha256, java.nio.file.Path path) {
        InputStream open() throws IOException { return Files.newInputStream(path); }
    }

    String targetFingerprint() { return slots.fingerprint(); }
    long logicalRowLimit() { return fileLimit; }

    record CompletedSlot(Path sdkPath, PaimonAppendOutputSlots.Slot target, Completed draft) {}

    synchronized Completed completed() throws IOException {
        var completed = completedSlots();
        if (completed.size() != 1) throw new IOException("Paimon original single SDK draft differs");
        return completed.get(0).draft();
    }

    synchronized List<CompletedSlot> completedSlots() throws IOException {
        requireOpen();
        var result = new ArrayList<CompletedSlot>();
        for (var entry : locals.entrySet()) {
            var local = entry.getValue();
            if (local.active || local.digest == null || local.position <= 0
                    || Files.size(local.path) != local.position) {
                throw new IOException("Paimon Worker SDK draft is absent, incomplete or failed");
            }
            result.add(new CompletedSlot(entry.getKey(), local.target, new Completed(entry.getKey().getName(),
                    local.position, local.digest, local.path)));
        }
        return List.copyOf(result);
    }

    private synchronized void requireOpen() throws IOException {
        if (closed) throw new IOException("Paimon Worker draft is closed");
        if (terminalFailure != null) throw new IOException("Original Paimon Worker draft failed", terminalFailure);
    }

    // All callers hold this object's monitor. An asynchronous SDK cleanup
    // must preserve the first write failure, not replace it by a close error.
    private synchronized void fail(Throwable failure) {
        if (terminalFailure == null) {
            terminalFailure = failure;
        } else if (failure != terminalFailure && failure.getCause() != terminalFailure) {
            terminalFailure.addSuppressed(failure);
        }
    }

    private record Status(Path getPath, long getLen, boolean isDir) implements FileStatus {
        @Override public long getModificationTime() { return -1; }
    }

    private final class DraftOutput extends PositionOutputStream {
        private final OutputStream out;
        private final LocalDraft local;
        private final java.security.MessageDigest sha = Sha256Digests.sha256();
        private boolean done;

        private DraftOutput(OutputStream out, LocalDraft local) {
            this.out = out;
            this.local = local;
        }
        @Override public long getPos() {
            synchronized (PaimonIssuedDraft.this) {
                return local.position;
            }
        }
        @Override public void write(int value) throws IOException { write(new byte[]{(byte) value}, 0, 1); }
        @Override public void write(byte[] data) throws IOException { write(data, 0, data.length); }

        @Override public void write(byte[] data, int offset, int length) throws IOException {
            synchronized (PaimonIssuedDraft.this) {
                requireOpen();
                if (done || length < 0 || length > fileLimit - local.position
                        || length > spoolLimit - totalBytes) {
                    var failure = new IOException("Paimon Worker draft exceeded its exact byte budget");
                    fail(failure);
                    throw failure;
                }
                try {
                    Objects.checkFromIndexSize(offset, length, data.length);
                    out.write(data, offset, length);
                    sha.update(data, offset, length);
                    local.position += length;
                    totalBytes += length;
                } catch (IOException | RuntimeException | Error failure) {
                    fail(failure);
                    throw failure;
                }
            }
        }

        @Override public void flush() throws IOException {
            synchronized (PaimonIssuedDraft.this) {
                requireOpen();
                if (done) throw new IOException("Paimon Worker draft already closed");
                try {
                    out.flush();
                } catch (IOException | RuntimeException | Error failure) {
                    fail(failure);
                    throw failure;
                }
            }
        }

        @Override public void close() throws IOException {
            synchronized (PaimonIssuedDraft.this) {
                if (done) {
                    if (terminalFailure != null) {
                        throw new IOException("Original Paimon Worker draft failed", terminalFailure);
                    }
                    return;
                }
                done = true;
                try {
                    out.close();
                    if (terminalFailure != null) {
                        throw new IOException("Original Paimon Worker draft failed", terminalFailure);
                    }
                    if (Files.size(local.path) != local.position) {
                        throw new IOException("Paimon Worker draft length differs");
                    }
                    local.digest = HexFormat.of().formatHex(sha.digest());
                } catch (IOException | RuntimeException | Error failure) {
                    fail(failure);
                    if (!(failure instanceof Error) && failure != terminalFailure
                            && failure.getCause() != terminalFailure) {
                        throw new IOException("Original Paimon Worker draft failed", terminalFailure);
                    }
                    throw failure;
                } finally {
                    local.active = false;
                }
            }
        }
    }

    @Override public synchronized void close() throws IOException {
        if (closed) return;
        if (locals.values().stream().anyMatch(local -> local.active)) {
            var failure = new IOException("Paimon Worker SDK writer has not drained");
            fail(failure);
            throw failure;
        }
        for (var local : locals.values()) Files.deleteIfExists(local.path);
        if (parent != null) parent.close();
        closed = true;
    }

    private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("Paimon Worker draft authority is process-owned");
    }

    private void readObject(ObjectInputStream ignored) throws IOException {
        throw new InvalidObjectException("Paimon Worker draft authority cannot be restored by serialization");
    }
}
