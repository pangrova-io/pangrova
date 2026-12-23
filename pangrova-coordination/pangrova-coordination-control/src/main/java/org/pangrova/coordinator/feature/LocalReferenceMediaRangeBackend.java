package org.pangrova.coordinator.feature;

import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashSet;
import java.util.Set;

/**
 * Bounded single-process reference backing for the existing Dataset media owner.
 * No production configuration or reopen, no provider credentials, no authorization or persistent index.
 */
final class LocalReferenceMediaRangeBackend implements DatasetMediaRangeCache.Backend, AutoCloseable {
    private final Path root;
    private final Object rootIdentity;
    private final Set<Path> owned = new HashSet<>();
    private boolean disabled;

    LocalReferenceMediaRangeBackend(Path privateParent) throws IOException {
        if (!Files.isDirectory(privateParent, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Reference media backend requires a private existing local directory");
        }
        root = Files.createTempDirectory(privateParent.toRealPath(LinkOption.NOFOLLOW_LINKS), "media-cache-",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        rootIdentity = Files.readAttributes(root, java.nio.file.attribute.BasicFileAttributes.class,
                LinkOption.NOFOLLOW_LINKS).fileKey();
        if (rootIdentity == null) {
            Files.delete(root);
            throw new IOException("Reference media backing requires a stable private directory identity");
        }
    }

    @Override
    public synchronized DatasetMediaRangeCache.Stored store(JoinedWindow exact) throws IOException {
        requireAvailable();
        Path pending = Files.createTempFile(root, "pending-", ".tmp",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        owned.add(pending);
        Path committed;
        try {
            committed = Files.createTempFile(root, "window-", ".bytes",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            owned.add(committed);
        } catch (IOException failure) {
            try {
                discard(pending);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        try {
            try (var out = FileChannel.open(pending, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
                var input = ByteBuffer.wrap(exact.bytes());
                while (input.hasRemaining()) {
                    if (out.write(input) <= 0) throw new IOException("Reference media write did not advance");
                }
                out.force(true);
            }
            // Verify the complete admitted interval before making any backing handle visible.
            readExact(pending, exact);
            Files.move(pending, committed, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            owned.remove(pending);
            return new LocalWindow(committed, exact);
        } catch (IOException | IllegalArgumentException failure) {
            try {
                discard(pending);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            try {
                discard(committed);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw new IOException("Original reference media bytes could not be stored", failure);
        }
    }

    private final class LocalWindow implements DatasetMediaRangeCache.Stored {
        private final Path path;
        private final org.pangrova.file.api.access.StageObjectRetention.Challenge challenge;
        private final org.pangrova.file.api.access.StageObjectRetention.Window window;
        private final String digest;

        private LocalWindow(Path path, JoinedWindow expected) {
            this.path = path;
            challenge = expected.challenge();
            window = expected.window();
            digest = expected.windowSha256();
        }

        @Override public JoinedWindow read() throws IOException {
            synchronized (LocalReferenceMediaRangeBackend.this) {
                requireAvailable();
                if (!owned.contains(path)) throw new IOException("Original reference media handle was removed");
                return new JoinedWindow(challenge, window, readBytes(path, window.length()), digest);
            }
        }

        @Override public void discard() throws IOException {
            LocalReferenceMediaRangeBackend.this.discard(path);
        }
    }

    private static void readExact(Path path, JoinedWindow exact) throws IOException {
        new JoinedWindow(exact.challenge(), exact.window(), readBytes(path, exact.window().length()),
                exact.windowSha256());
    }

    private static byte[] readBytes(Path path, int expected) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Reference media backing is not an ordinary local file");
        }
        try (var in = FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            if (in.size() != expected) throw new IOException("Reference media interval length changed");
            var data = ByteBuffer.allocate(expected);
            while (data.hasRemaining()) {
                if (in.read(data) <= 0) throw new IOException("Reference media interval is truncated");
            }
            if (in.read(ByteBuffer.allocate(1)) != -1 || in.size() != expected) {
                throw new IOException("Reference media interval extent changed");
            }
            return data.array();
        }
    }

    private void requireAvailable() throws IOException {
        if (disabled) throw new IOException("Reference media backing is unavailable");
        requireOriginalDirectory();
    }

    private void requireOriginalDirectory() throws IOException {
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)
                || !rootIdentity.equals(Files.readAttributes(root, java.nio.file.attribute.BasicFileAttributes.class,
                    LinkOption.NOFOLLOW_LINKS).fileKey())
                || !Files.getPosixFilePermissions(root, LinkOption.NOFOLLOW_LINKS)
                    .equals(PosixFilePermissions.fromString("rwx------"))) {
            disabled = true;
            throw new IOException("Reference media private directory identity changed");
        }
    }

    private synchronized void discard(Path path) throws IOException {
        if (!owned.contains(path)) return;
        try {
            requireOriginalDirectory();
            Files.deleteIfExists(path);
            owned.remove(path);
        } catch (IOException failure) {
            // Avoid accumulating untracked files after a failed eviction. New writes stop.
            disabled = true;
            throw failure;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        disabled = true;
        IOException failed = null;
        for (var path : Set.copyOf(owned)) {
            try {
                discard(path);
            } catch (IOException failure) {
                if (failed == null) failed = failure;
                else failed.addSuppressed(failure);
            }
        }
        if (failed != null) throw failed;
        requireOriginalDirectory();
        Files.deleteIfExists(root);
    }
}
