package org.pangrova.client.http;

import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import java.io.IOException;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Optional;

/** Authorized logical FILE transfers through the existing Coordinator grant and Worker data plane. */
public final class FileClient implements AutoCloseable {
    @FunctionalInterface
    interface GrantSource {
        AuthorizedFileRequest obtain(FileSpace space, String path, String operation);
    }

    private final GrantSource grants;
    private final WorkerFileTransport worker;
    @GuardedBy("this")
    private final Set<FileSeekableChannel> channels = new HashSet<>();
    @GuardedBy("this")
    private boolean sealed;

    FileClient(FileTransportConfig config, GrantSource grants) {
        this.grants = Objects.requireNonNull(grants);
        this.worker = new WorkerFileTransport(Objects.requireNonNull(config));
    }

    /** Observes actual current object metadata; a version may be unavailable. */
    public FileStat metadata(FileLocation location) {
        Objects.requireNonNull(location, "FILE location");
        requireOpen();
        return worker.metadata(grants.obtain(location.space(), location.path(), "head"), location);
    }

    /** Observes a current conditional-read version through a fresh exact HEAD. */
    public FileVersion stat(FileLocation location) {
        FileStat stat = metadata(location);
        try {
            return FileVersion.fromStat(location, stat);
        } catch (IllegalArgumentException unavailable) {
            throw FileWire.invalid();
        }
    }

    /** One bounded recursive listing observation; continuation does not establish a snapshot. */
    public FileListing listPage(FileSpace space, String prefix, String pageToken, int pageSize) {
        Objects.requireNonNull(space, "FILE space");
        RelativeObjectPath.requirePrefix(prefix);
        FileWire.requirePageToken(pageToken);
        if (pageSize < 1 || pageSize > FileWire.MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("Invalid FILE page size");
        }
        requireOpen();
        return worker.list(grants.obtain(space, prefix, "list"), prefix, pageToken, pageSize);
    }

    /** Uploads one stable local file through a bounded, non-replayable request. */
    public FileVersion putFile(FileLocation location, Path source, long size) throws IOException {
        Objects.requireNonNull(source, "FILE source");
        return putFile(location, Files.newByteChannel(source), size);
    }

    /**
     * Transfers ownership of a seekable source at position zero, closing it on every outcome.
     * The caller must keep its contents stable and provide a channel whose close releases pending reads.
     * A failed or interrupted request may have committed; it is never automatically replayed.
     */
    public FileVersion putFile(FileLocation location, SeekableByteChannel source, long size) throws IOException {
        try (var upload = worker.beginPut(source, size)) {
            Objects.requireNonNull(location, "FILE location");
            requireOpen();
            return worker.put(grants.obtain(location.space(), location.path(), "write"), location, upload);
        }
    }

    /** Opens one exact half-open byte interval without accumulation or a replay on interruption. */
    public FileRangeReader openRange(FileVersion version, long start, long stop) {
        Objects.requireNonNull(version, "Observed FILE version");
        if (start < 0 || stop < start || stop > version.size()
                || (start == stop && version.size() != 0)) {
            throw new IllegalArgumentException("FILE range must lie within the observed exact object");
        }
        requireOpen();
        var location = version.location();
        return worker.range(grants.obtain(location.space(), location.path(), "read"), version, start, stop);
    }

    /** Streams the entire observed object through bounded memory or a caller-selected range. */
    public FileRangeReader openRange(FileVersion version) {
        Objects.requireNonNull(version, "Observed FILE version");
        return openRange(version, 0, version.size());
    }

    /** Opens one bounded checkpoint window; a complete checkpoint creates no grant or request. */
    public Optional<FileRangeReader> openCheckpoint(FileRangeCheckpoint checkpoint, long maxBytes) {
        Objects.requireNonNull(checkpoint, "FILE checkpoint");
        return checkpoint.nextWindow(maxBytes)
                .map(window -> openRange(checkpoint.version(), window.start(), window.stop()));
    }

    /** Opens a lazy, read-only standard channel with one bounded conditional-read window. */
    public synchronized SeekableByteChannel openSeekable(FileVersion version, int windowBytes, int maxReadBytes) {
        requireOpen();
        var channel = new FileSeekableChannel(this, version, windowBytes, maxReadBytes);
        channels.add(channel);
        return channel;
    }

    synchronized boolean isOpen() {
        return !sealed;
    }

    private synchronized void requireOpen() {
        if (sealed) throw new IllegalStateException("FILE client is closed");
        worker.requireOpen();
    }

    synchronized void release(FileSeekableChannel channel) {
        channels.remove(channel);
    }

    @Override
    public void close() {
        List<FileSeekableChannel> active;
        synchronized (this) {
            sealed = true;
            active = List.copyOf(channels);
        }
        RuntimeException failure = null;
        try {
            worker.close();
        } catch (RuntimeException workerFailure) {
            failure = workerFailure;
        }
        for (FileSeekableChannel channel : active) {
            try {
                channel.close();
            } catch (IOException | RuntimeException channelFailure) {
                var retained = new IllegalStateException(
                        "FILE seekable cleanup is retained; retry close", channelFailure);
                if (failure == null) failure = retained;
                else failure.addSuppressed(retained);
            }
        }
        if (failure != null) throw failure;
    }
}
