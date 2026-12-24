package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.UserPrincipal;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Controlled preseeded byte replica behind the original media cache owner.
 * No persistent cache index, source authority, mount management or owned backing files.
 */
final class ReadOnlyReplicaMediaRangeBackend implements DatasetMediaRangeCache.Backend {
    enum Profile {
        JUICEFS(Set.of("fuse.juicefs")),
        ALLUXIO(Set.of("fuse.alluxio", "fuse.alluxio-fuse")),
        LOCAL_REFERENCE(Set.of());

        private final Set<String> mountTypes;

        Profile(Set<String> mountTypes) {
            this.mountTypes = mountTypes;
        }

        private void requireMount(FileStore store) throws IOException {
            if (this != LOCAL_REFERENCE && (!store.isReadOnly() || !mountTypes.contains(store.type()))) {
                throw new IOException("Replica requires the declared kernel read-only filesystem type");
            }
        }
    }

    private final Path root;
    private final Object identity;
    private final UserPrincipal owner;
    private final FileStore mount;
    private final Profile profile;

    ReadOnlyReplicaMediaRangeBackend(Path directory, Profile profile) throws IOException {
        this.profile = java.util.Objects.requireNonNull(profile);
        root = directory.toAbsolutePath().normalize();
        if (!root.equals(root.toRealPath())) {
            throw new IOException("Replica root must be a direct private directory");
        }
        var attributes = privateAttributes(root, true);
        identity = attributes.fileKey();
        owner = attributes.owner();
        mount = Files.getFileStore(root);
        requireRoot();
    }

    @Override
    public DatasetMediaRangeCache.Stored store(JoinedWindow exact) {
        // Only a verified original Worker response can establish a local handle;
        // a preseeded filename is not a receipt. No bytes are written or owned.
        try {
            requireRoot();
            Path path = root.resolve(exact.windowSha256().toLowerCase(Locale.ROOT) + ".bytes");
            var attributes = requireFile(path, exact.window().length());
            var handle = new ReplicaWindow(path, attributes.fileKey(), exact.challenge(),
                    exact.window(), exact.windowSha256());
            handle.read();
            return handle;
        } catch (IOException | IllegalArgumentException unavailable) {
            // There is no uncertain write to account for: this backend never mutates storage.
            return null;
        }
    }

    private final class ReplicaWindow implements DatasetMediaRangeCache.Stored {
        private final Path path;
        private final Object fileIdentity;
        private final Challenge challenge;
        private final Window window;
        private final String digest;
        private final AtomicBoolean discarded = new AtomicBoolean();

        private ReplicaWindow(Path path, Object fileIdentity, Challenge challenge, Window window, String digest) {
            this.path = path;
            this.fileIdentity = fileIdentity;
            this.challenge = challenge;
            this.window = window;
            this.digest = digest;
        }

        @Override
        public JoinedWindow read() throws IOException {
            requireCurrent();
            var payload = ByteBuffer.allocate(window.length());
            try (var input = FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
                if (input.size() != window.length()) {
                    throw new IOException("Replica extent changed");
                }
                while (payload.hasRemaining()) {
                    if (input.read(payload) <= 0) {
                        throw new IOException("Replica interval is truncated");
                    }
                }
                if (input.read(ByteBuffer.allocate(1)) != -1 || input.size() != window.length()) {
                    throw new IOException("Replica interval extent changed");
                }
            }
            requireCurrent();
            if (!Sha256Digests.equalSha256(digest, Sha256Digests.sha256Hex(payload.array()))) {
                throw new IOException("Replica bytes differ from the original verified interval");
            }
            return new JoinedWindow(challenge, window, payload.array(), digest);
        }

        private void requireCurrent() throws IOException {
            requireRoot();
            if (discarded.get() || !fileIdentity.equals(requireFile(path, window.length()).fileKey())) {
                throw new IOException("Replica handle is no longer current");
            }
        }

        @Override
        public void discard() {
            // Only the non-owning handle is retired. No source/replica unlink, writeback
            // or cache purge. The deployment owns the preseeded volume's capacity.
            discarded.set(true);
        }
    }

    private void requireRoot() throws IOException {
        var attributes = privateAttributes(root, true);
        var actualMount = Files.getFileStore(root);
        if (!root.equals(root.toRealPath()) || !identity.equals(attributes.fileKey())
                || !owner.equals(attributes.owner()) || !mount.equals(actualMount)) {
            throw new IOException("Replica directory or mount identity changed");
        }
        profile.requireMount(actualMount);
    }

    private PosixFileAttributes requireFile(Path path, int size) throws IOException {
        var attributes = privateAttributes(path, false);
        if (!owner.equals(attributes.owner()) || attributes.size() != size
                || !mount.equals(Files.getFileStore(path))) {
            throw new IOException("Replica file identity, extent or mount differs");
        }
        return attributes;
    }

    private static PosixFileAttributes privateAttributes(Path path, boolean directory) throws IOException {
        var attributes = Files.readAttributes(path, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        Set<PosixFilePermission> permissions = attributes.permissions();
        if ((directory ? !attributes.isDirectory() : !attributes.isRegularFile())
                || attributes.fileKey() == null || !permissions.contains(PosixFilePermission.OWNER_READ)
                || (directory && !permissions.contains(PosixFilePermission.OWNER_EXECUTE))
                || permissions.stream().anyMatch(permission -> permission.name().startsWith("GROUP_")
                        || permission.name().startsWith("OTHERS_"))) {
            throw new IOException("Replica requires private stable POSIX identities");
        }
        return attributes;
    }
}
