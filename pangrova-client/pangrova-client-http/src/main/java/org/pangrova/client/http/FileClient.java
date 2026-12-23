package org.pangrova.client.http;

import org.pangrova.client.http.exception.MultipartOutcomeUncertain;
import org.pangrova.client.http.exception.MultipartPartNotAdmitted;
import org.pangrova.client.http.file.FileRangeCheckpoint;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.MultipartLimits;
import org.pangrova.client.http.file.MultipartReceipt;
import org.pangrova.client.http.enums.ProviderUrlMode;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import java.io.IOException;
import java.net.URI;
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
    public static final int MAX_PAGE_SIZE = 1000;

    private final RestHttpClientOwner owner;
    private final FileCoordinatorTransport coordinator;
    private final WorkerFileTransport worker;
    @GuardedBy("this")
    private final Set<FileSeekableChannel> channels = new HashSet<>();
    @GuardedBy("this")
    private boolean sealed;

    FileClient(FileTransportConfig config, FileCoordinatorTransport coordinator, RestHttpClientOwner owner) {
        this.owner = Objects.requireNonNull(owner);
        this.coordinator = Objects.requireNonNull(coordinator);
        this.worker = new WorkerFileTransport(Objects.requireNonNull(config));
    }

    /** Observes actual current object metadata; a version may be unavailable. */
    public FileStat metadata(FileLocation location) {
        Objects.requireNonNull(location, "FILE location");
        requireOpen();
        return worker.metadata(coordinator.obtain(location.space(), location.path(), "head"), location);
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
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("Invalid FILE page size");
        }
        requireOpen();
        return worker.list(coordinator.obtain(space, prefix, "list"), prefix, pageToken, pageSize);
    }

    /** Requests deletion of the observed exact version; a successful receipt does not prove all history was removed. */
    public void delete(FileVersion version) {
        Objects.requireNonNull(version, "Observed FILE version");
        requireOpen();
        var location = version.location();
        worker.delete(coordinator.obtain(location.space(), location.path(), "delete"), version);
    }

    /** Obtains a provider bearer URL without accessing it or forwarding client credentials to it. */
    public ProviderUrl presign(FileLocation location, ProviderUrlMode mode, long ttlSeconds) {
        Objects.requireNonNull(location, "FILE location");
        Objects.requireNonNull(mode, "FILE URL mode");
        if (ttlSeconds < 1 || ttlSeconds > ProviderUrl.MAX_TTL_SECONDS) {
            throw new IllegalArgumentException("Invalid requested FILE URL lifetime");
        }
        requireOpen();
        var receipt = coordinator.presign(location, mode, ttlSeconds);
        requireOpen();
        return receipt;
    }

    /** Obtains a provider bearer URL with the SDK's default requested lifetime. */
    public ProviderUrl presign(FileLocation location, ProviderUrlMode mode) {
        return presign(location, mode, ProviderUrl.DEFAULT_TTL_SECONDS);
    }

    /** Returns a stable authenticated Stage link; no historical version or provider ticket is implied. */
    public URI stageUrl(FileLocation location) {
        Objects.requireNonNull(location, "FILE location");
        if (location.space().kind() != FileSpaceKind.STAGE) {
            throw new IllegalArgumentException("Stable FILE link requires a Stage object");
        }
        requireOpen();
        var link = coordinator.stageUrl(location);
        requireOpen();
        return link;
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
            return worker.put(coordinator.obtain(location.space(), location.path(), "write"), location, upload);
        }
    }

    /** Opens an explicit nonempty multipart session; the caller must durably preserve the returned token. */
    public MultipartReceipt beginUpload(FileLocation location, long totalBytes, String contentType) {
        Objects.requireNonNull(location, "FILE location");
        MultipartLimits.requirePlan(totalBytes, contentType);
        requireOpen();
        return worker.beginMultipart(coordinator.obtain(location.space(), location.path(), "write"),
                location, totalBytes, contentType);
    }

    /** Bounded local digest scan; the path is reopened separately for each subsequent part. */
    public MultipartReceipt bindUploadSource(MultipartReceipt receipt, Path source, MultipartReceiptWriter writer)
            throws IOException {
        return bindUploadSource(receipt, Files.newByteChannel(source), writer);
    }

    /** Owns and closes a stable source at position zero; records its whole and per-part SHA-256 evidence. */
    public MultipartReceipt bindUploadSource(MultipartReceipt receipt, SeekableByteChannel source,
            MultipartReceiptWriter writer) throws IOException {
        Objects.requireNonNull(source, "FILE source");
        try {
            Objects.requireNonNull(receipt, "Multipart receipt").requireActive(false);
            Objects.requireNonNull(writer, "Multipart receipt writer");
            if (receipt.sourceManifest() != null) throw new IllegalStateException("Bind source exactly once");
            requireOpen();
        } catch (RuntimeException invalid) {
            closeRejectedSource(source, invalid);
            throw invalid;
        }
        try (var upload = worker.beginManifest(source, receipt)) {
            var manifest = upload.captureManifest(receipt.partSize());
            receipt.requireActive(false);
            requireOpen();
            var bound = receipt.bound(manifest);
            writer.write(bound);
            return bound;
        }
    }

    /** Reads only the next exact part from a stable local file, reopening at the acknowledged byte offset. */
    public MultipartReceipt uploadNextPart(MultipartReceipt receipt, Path source, MultipartReceiptWriter writer)
            throws IOException {
        Objects.requireNonNull(receipt, "Multipart receipt");
        var channel = Files.newByteChannel(source);
        try {
            channel.position(receipt.acceptedBytes());
        } catch (IOException | RuntimeException invalid) {
            closeRejectedSource(channel, invalid);
            throw invalid;
        }
        return uploadNextPart(receipt, channel, writer);
    }

    /** Owns a source at its exact acknowledged offset; durably record intent, then actual verified acceptance. */
    public MultipartReceipt uploadNextPart(MultipartReceipt receipt, SeekableByteChannel source,
            MultipartReceiptWriter writer) throws IOException {
        Objects.requireNonNull(source, "FILE source");
        try {
            Objects.requireNonNull(receipt, "Multipart receipt").requireActive(false);
            Objects.requireNonNull(writer, "Multipart receipt writer");
            receipt.requireBound();
            if (receipt.acceptedBytes() >= receipt.totalBytes()) throw new IllegalStateException("All parts accepted");
            requireOpen();
        } catch (RuntimeException invalid) {
            closeRejectedSource(source, invalid);
            throw invalid;
        }
        try (var upload = worker.beginPart(source, receipt)) {
            var location = receipt.location();
            var grant = coordinator.obtain(location.space(), location.path(), "write");
            var request = worker.preparePart(grant, receipt, upload);
            var attempted = receipt.attemptingPart();
            writer.write(attempted);
            try {
                receipt.requireActive(false);
                var part = worker.uploadPart(grant, receipt, upload, request);
                var accepted = receipt.acknowledge(part);
                writer.write(accepted);
                return accepted;
            } catch (MultipartPartNotAdmitted refused) {
                try {
                    writer.write(receipt);
                } catch (IOException | RuntimeException persistence) {
                    throw new MultipartOutcomeUncertain(
                            "Multipart part was not admitted but the prior receipt could not be restored",
                            attempted, persistence);
                }
                throw refused;
            } catch (IOException | RuntimeException inconclusive) {
                throw new MultipartOutcomeUncertain("Multipart part acknowledgement is uncertain", attempted,
                        inconclusive);
            }
        }
    }

    /** Persists completion intent before the only completion request; no automatic retry or abort. */
    public FileVersion completeUpload(MultipartReceipt receipt, MultipartReceiptWriter writer) throws IOException {
        Objects.requireNonNull(receipt, "Multipart receipt").requireActive(false);
        Objects.requireNonNull(writer, "Multipart receipt writer");
        receipt.requireBound();
        if (receipt.acceptedBytes() != receipt.totalBytes()) throw new IllegalStateException("Incomplete multipart");
        requireOpen();
        var location = receipt.location();
        var grant = coordinator.obtain(location.space(), location.path(), "write");
        var request = worker.prepareCompletion(grant, receipt);
        var attempted = receipt.attemptingCompletion();
        writer.write(attempted);
        try {
            receipt.requireActive(false);
            return worker.completeMultipart(grant, receipt, request);
        } catch (RuntimeException inconclusive) {
            throw new MultipartOutcomeUncertain("Multipart completion outcome is uncertain", attempted, inconclusive);
        }
    }

    /** Explicitly aborts an active session, including an uncertain part, but never an attempted completion. */
    public void abortUpload(MultipartReceipt receipt) {
        Objects.requireNonNull(receipt, "Multipart receipt").requireActive(true);
        requireOpen();
        var location = receipt.location();
        worker.abortMultipart(coordinator.obtain(location.space(), location.path(), "write"), receipt);
    }

    private static void closeRejectedSource(SeekableByteChannel source, Exception failure) {
        try {
            source.close();
        } catch (IOException | RuntimeException cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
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
        return worker.range(coordinator.obtain(location.space(), location.path(), "read"), version, start, stop);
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
        owner.release(this);
    }
}
