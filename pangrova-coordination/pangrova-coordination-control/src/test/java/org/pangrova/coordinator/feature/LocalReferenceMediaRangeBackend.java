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
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Bounded single-process reference backing for the existing Dataset media owner.
 * No production configuration or reopen, no provider credentials, no authorization or persistent index.
 */
final class LocalReferenceMediaRangeBackend implements DatasetMediaRangeCache.Backend, AutoCloseable {
    private final Path root;
    private final Object rootIdentity;
    private final Map<Path, Object> owned = new HashMap<>();
    private boolean disabled;
    private boolean closed;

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
        Path pending = createOwned("pending-", ".tmp");
        Path committed;
        try {
            committed = createOwned("window-", ".bytes");
        } catch (IOException failure) {
            try {
                discard(pending);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        try {
            requireOwned(pending);
            try (var out = FileChannel.open(pending, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
                var input = ByteBuffer.wrap(exact.bytes());
                while (input.hasRemaining()) {
                    if (out.write(input) <= 0) throw new IOException("Reference media write did not advance");
                }
                out.force(true);
            }
            // Verify the complete admitted interval before making any backing handle visible.
            requireOwned(pending);
            readExact(pending, exact);
            Object pendingIdentity = requireOwned(pending);
            requireOwned(committed);
            Files.move(pending, committed, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            owned.remove(pending);
            // A successful rename transfers the identity of the original written file,
            // not the identity of the empty destination placeholder.
            owned.put(committed, pendingIdentity);
            requireOwned(committed);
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
                requireOwned(path);
                byte[] bytes = readBytes(path, window.length());
                requireOwned(path);
                return new JoinedWindow(challenge, window, bytes, digest);
            }
        }

        @Override public void discard() throws IOException {
            LocalReferenceMediaRangeBackend.this.discard(path);
        }
    }

    private Path createOwned(String prefix, String suffix) throws IOException {
        try {
            Path path = Files.createTempFile(root, prefix, suffix,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            requireOriginalDirectory();
            owned.put(path, privateFileIdentity(path));
            return path;
        } catch (IOException unknownIdentity) {
            // The file may exist but cannot be established as ours. Do not unlink it or
            // proceed with another write; the cache retains its uncertain capacity charge.
            disabled = true;
            throw unknownIdentity;
        }
    }

    private static Object privateFileIdentity(Path path) throws IOException {
        var attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.fileKey() == null
                || !Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS)
                        .equals(PosixFilePermissions.fromString("rw-------"))) {
            throw new IOException("Reference media backing lacks a private stable file identity");
        }
        return attributes.fileKey();
    }

    private Object requireOwned(Path path) throws IOException {
        Object expected = owned.get(path);
        if (expected == null) {
            throw new IOException("Original reference media handle was removed");
        }
        try {
            requireOriginalDirectory();
            if (!expected.equals(privateFileIdentity(path))) {
                throw new IOException("Original reference media file identity changed");
            }
            return expected;
        } catch (IOException unknownIdentity) {
            disabled = true;
            throw unknownIdentity;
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
        if (!owned.containsKey(path)) return;
        try {
            requireOwned(path);
            // A missing name is not proof of disposal: the original could have been moved.
            Files.delete(path);
            owned.remove(path);
        } catch (IOException failure) {
            // Avoid accumulating untracked files after a failed eviction. New writes stop.
            disabled = true;
            throw failure;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        disabled = true;
        IOException failed = null;
        for (var path : Set.copyOf(owned.keySet())) {
            try {
                discard(path);
            } catch (IOException failure) {
                if (failed == null) failed = failure;
                else failed.addSuppressed(failure);
            }
        }
        if (failed != null) throw failed;
        requireOriginalDirectory();
        Files.delete(root);
        closed = true;
    }
}
