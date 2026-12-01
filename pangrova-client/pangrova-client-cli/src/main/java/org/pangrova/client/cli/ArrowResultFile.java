package org.pangrova.client.cli;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;

/** Private one-pass Arrow result output; publishes only a forced, complete file without replacing another name. */
final class ArrowResultFile implements WritableByteChannel {
    private final Path output;
    private final Path draft;
    private final FileChannel channel;
    private final MessageDigest digest = Sha256Digests.sha256();
    private long bytes;
    private boolean sealed;

    ArrowResultFile(Path output) throws IOException {
        this.output = LocalReceiptStore.absoluteFile(output);
        Path directory = LocalReceiptStore.parent(this.output);
        if (LocalReceiptStore.exists(this.output)) throw new IOException("Query result output must be a new file");
        draft = directory.resolve(".pangrova-query-result-" + UUID.randomUUID() + ".partial");
        channel = LocalReceiptStore.createPrivateData(draft);
        try {
            LocalReceiptStore.requirePrivate(draft);
            LocalReceiptStore.forceDirectory(directory);
        } catch (IOException | RuntimeException failure) {
            try {
                close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    Path draftPath() {
        return draft;
    }

    @Override
    public int write(ByteBuffer source) throws IOException {
        int start = source.position();
        int count = channel.write(source);
        if (count > 0) {
            ByteBuffer written = source.duplicate();
            written.position(start).limit(start + count);
            digest.update(written);
            bytes = Math.addExact(bytes, count);
        }
        return count;
    }

    @Override
    public boolean isOpen() {
        return channel.isOpen();
    }

    Integrity seal() throws IOException {
        channel.force(true);
        if (bytes <= 0 || channel.size() != bytes) throw new IOException("Incomplete Arrow result output");
        channel.close();
        String sha256 = HexFormat.of().formatHex(digest.digest());
        sealed = true;
        return new Integrity(bytes, sha256);
    }

    void publish() throws IOException {
        if (!sealed) throw new IOException("Arrow result must be sealed before publication");
        // The complete private inode is already forced. Hard-link creation is atomic and never replaces a name.
        Files.createLink(output, draft);
        LocalReceiptStore.requirePrivate(output);
        LocalReceiptStore.forceDirectory(LocalReceiptStore.parent(output));
        deleteDraft();
    }

    private void deleteDraft() throws IOException {
        if (Files.deleteIfExists(draft)) LocalReceiptStore.forceDirectory(LocalReceiptStore.parent(draft));
    }

    @Override
    public void close() throws IOException {
        try {
            channel.close();
        } catch (IOException failure) {
            try {
                deleteDraft();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        deleteDraft();
    }

    record Integrity(long bytes, String sha256) {}
}
