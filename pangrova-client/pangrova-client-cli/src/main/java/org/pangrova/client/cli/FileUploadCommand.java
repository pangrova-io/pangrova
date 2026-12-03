package org.pangrova.client.cli;

import org.pangrova.client.cli.enums.FileUploadMode;
import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.MultipartReceiptWriter;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.MultipartReceipt;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Objects;

/** Explicit single or multipart upload using the same SDK and caller-owned durable local receipts. */
record FileUploadCommand(FileLocation location, Path source, FileUploadMode mode, String contentType,
        Path uploadReceipt, Path resultReceipt, boolean resume) implements FileOperationCommand {
    static final String BINARY_MIME = "application/octet-stream";


    FileUploadCommand {
        Objects.requireNonNull(location, "FILE location");
        Objects.requireNonNull(mode, "FILE upload mode");
        source = LocalReceiptStore.absoluteFile(source);
        uploadReceipt = uploadReceipt == null ? null : LocalReceiptStore.absoluteFile(uploadReceipt);
        resultReceipt = resultReceipt == null ? null : LocalReceiptStore.absoluteFile(resultReceipt);
        if (mode == FileUploadMode.SINGLE && (!BINARY_MIME.equals(contentType) || uploadReceipt != null || resume)) {
            throw new IllegalArgumentException("Single FILE upload is binary only and does not resume");
        }
        if (mode == FileUploadMode.MULTIPART && (uploadReceipt == null || contentType == null
                || contentType.isBlank())) {
            throw new IllegalArgumentException("Multipart requires a private receipt path and explicit content type");
        }
    }

    @Override
    public FileVersion execute(FileClient files) throws IOException {
        requireLocalPaths();
        BasicFileAttributes identity = sourceIdentity();
        try (var result = resultReceipt == null ? null
                : new LocalReceiptStore(resultReceipt, FileVersion.MAX_JSON_BYTES)) {
            if (resultReceipt != null && LocalReceiptStore.exists(resultReceipt)) {
                throw new IOException("FILE result receipt already exists");
            }
            FileVersion version;
            if (mode == FileUploadMode.SINGLE) {
                version = files.putFile(location, openAt(identity, 0), identity.size());
            } else {
                // Preflight the real source and lock before a mutating begin request.
                try (var preflight = openAt(identity, 0)) {
                    if (preflight.size() == 0) throw new IOException("Multipart requires a nonempty source");
                }
                version = multipart(files, identity);
            }
            if (result != null) result.persist(version.toJson());
            return version;
        }
    }

    private void requireLocalPaths() throws IOException {
        var paths = new ArrayList<Path>();
        paths.add(source);
        if (uploadReceipt != null) {
            paths.add(uploadReceipt);
            paths.add(LocalReceiptStore.lockPath(uploadReceipt));
        }
        if (resultReceipt != null) {
            paths.add(resultReceipt);
            paths.add(LocalReceiptStore.lockPath(resultReceipt));
        }
        LocalReceiptStore.requireDistinct(paths.toArray(Path[]::new));
    }

    private BasicFileAttributes sourceIdentity() throws IOException {
        var identity = Files.readAttributes(source, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!identity.isRegularFile()) throw new IOException("FILE upload requires an existing regular local source");
        return identity;
    }

    private void requireIdentity(BasicFileAttributes original, FileChannel opened) throws IOException {
        var observed = sourceIdentity();
        if (opened.size() != original.size() || observed.size() != original.size()
                || !Objects.equals(original.fileKey(), observed.fileKey())
                || !original.lastModifiedTime().equals(observed.lastModifiedTime())) {
            throw new IOException("FILE local source changed outside its owner");
        }
    }

    private FileChannel openAt(BasicFileAttributes identity, long offset) throws IOException {
        var opened = FileChannel.open(source, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
        try {
            // The same FileChannel owns this OS lock and is transferred to the SDK. No other
            // source FD is kept open as a putative lock across independently closed part channels.
            LocalReceiptStore.acquireShared(opened);
            requireIdentity(identity, opened);
            opened.position(offset);
            return opened;
        } catch (IOException | RuntimeException failure) {
            try {
                opened.close();
            } catch (IOException cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private FileVersion multipart(FileClient files, BasicFileAttributes identity) throws IOException {
        Path receiptPath = uploadReceipt;
        if (receiptPath == null) throw new IllegalStateException("Multipart receipt path is required");
        try (var store = new LocalReceiptStore(receiptPath, MultipartReceipt.MAX_JSON_BYTES)) {
            MultipartReceipt receipt;
            if (resume) {
                receipt = MultipartReceipt.fromJson(store.load());
                requireResume(receipt, identity.size());
            } else {
                if (LocalReceiptStore.exists(receiptPath)) {
                    throw new IOException("Multipart receipt already exists; resume explicitly");
                }
                receipt = files.beginUpload(location, identity.size(), contentType);
                store.persist(receipt.toJson());
            }
            MultipartReceiptWriter persist = next -> store.persist(next.toJson());
            if (receipt.sourceManifest() == null) {
                receipt = files.bindUploadSource(receipt, openAt(identity, 0), persist);
            }
            while (receipt.acceptedBytes() < receipt.totalBytes()) {
                receipt = files.uploadNextPart(receipt, openAt(identity, receipt.acceptedBytes()), persist);
            }
            return files.completeUpload(receipt, persist);
        }
    }

    private void requireResume(MultipartReceipt receipt, long size) throws IOException {
        if (!location.equals(receipt.location()) || size != receipt.totalBytes()
                || !contentType.equals(receipt.contentType())) {
            throw new IOException("Multipart receipt differs from the requested FILE upload");
        }
        if (receipt.partAttempted() != null || receipt.completionAttempted()) {
            throw new IOException("Multipart outcome is uncertain; reconcile explicitly without replay");
        }
        if (Instant.now().toEpochMilli() >= receipt.expiresAtEpochMillis()) {
            throw new IOException("Multipart session expired");
        }
    }
}
