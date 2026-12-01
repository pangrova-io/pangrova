package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.FileLocation;
import org.pangrova.client.http.FileRangeCheckpoint;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/** Application-owned partial destination, with exact-version, force-before-progress windows. */
record FileDownloadCommand(FileLocation location, Path destination, Path checkpoint, boolean resume,
        long windowBytes) implements FileOperationCommand {
    FileDownloadCommand {
        Objects.requireNonNull(location, "FILE location");
        destination = LocalFileReceiptStore.absoluteFile(destination);
        checkpoint = LocalFileReceiptStore.absoluteFile(checkpoint);
        if (windowBytes < 1 || windowBytes > FileRangeCheckpoint.MAX_WINDOW_BYTES) {
            throw new IllegalArgumentException("Invalid FILE checkpoint window");
        }
        if (destination.equals(checkpoint) || destination.equals(LocalFileReceiptStore.lockPath(checkpoint))) {
            throw new IllegalArgumentException("FILE destination and checkpoint require distinct paths");
        }
    }

    @Override
    public JsonNode execute(FileClient files) throws IOException {
        LocalFileReceiptStore.requireDistinct(destination, checkpoint, LocalFileReceiptStore.lockPath(checkpoint));
        if (!Files.isDirectory(LocalFileReceiptStore.parent(destination))) {
            throw new IOException("FILE destination directory is absent");
        }
        try (var store = new LocalFileReceiptStore(checkpoint, FileRangeCheckpoint.MAX_JSON_BYTES)) {
            if (resume) return continueDownload(files, store);
            return beginDownload(files, store);
        }
    }

    private JsonNode beginDownload(FileClient files, LocalFileReceiptStore store) throws IOException {
        if (LocalFileReceiptStore.exists(destination) || LocalFileReceiptStore.exists(checkpoint)) {
            throw new IOException("FILE destination or checkpoint already exists; resume explicitly");
        }
        var progress = FileRangeCheckpoint.begin(files.stat(location));
        try (var target = LocalFileReceiptStore.createPrivateData(destination);
                var ownership = LocalFileReceiptStore.acquire(target)) {
            target.force(true);
            LocalFileReceiptStore.forceDirectory(LocalFileReceiptStore.parent(destination));
            store.persist(progress.toJson());
            return transfer(files, target, store, progress);
        }
    }

    private JsonNode continueDownload(FileClient files, LocalFileReceiptStore store) throws IOException {
        var progress = FileRangeCheckpoint.fromJson(store.load());
        if (!location.equals(progress.version().location()) || progress.start() != 0
                || progress.stop() != progress.version().size()) {
            throw new IOException("FILE checkpoint does not describe the requested full object");
        }
        if (!Files.isRegularFile(destination, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("FILE resume requires the existing regular destination");
        }
        try (var target = FileChannel.open(destination, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                var ownership = LocalFileReceiptStore.acquire(target)) {
            long size = target.size();
            long unconfirmed = size - progress.nextOffset();
            if (unconfirmed < 0 || size > progress.stop() || unconfirmed > windowBytes) {
                throw new IOException("FILE destination differs from its confirmed checkpoint extent");
            }
            if (unconfirmed > 0) {
                target.truncate(progress.nextOffset());
                target.force(true);
            }
            return transfer(files, target, store, progress);
        }
    }

    private JsonNode transfer(FileClient files, FileChannel target, LocalFileReceiptStore store,
            FileRangeCheckpoint progress) throws IOException {
        var output = Channels.newOutputStream(target);
        while (!progress.complete()) {
            var window = progress.nextWindow(windowBytes).orElseThrow();
            target.position(window.start());
            try (var reader = files.openCheckpoint(progress, windowBytes).orElseThrow()) {
                if (reader.transferTo(output) != window.stop() - window.start()) {
                    throw new IOException("FILE window did not deliver its exact length");
                }
            }
            target.force(true);
            if (target.size() != window.stop()) throw new IOException("FILE destination length changed while writing");
            var confirmed = progress.advance(window.start(), window.stop());
            store.persist(confirmed.toJson());
            progress = confirmed;
        }
        if (target.size() != progress.stop()) throw new IOException("FILE destination is not the complete extent");
        return JsonMapperFactory.reader().readTree(progress.toJson());
    }
}
