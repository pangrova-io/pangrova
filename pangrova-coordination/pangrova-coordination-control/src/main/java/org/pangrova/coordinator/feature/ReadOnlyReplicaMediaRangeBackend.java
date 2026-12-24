package org.pangrova.coordinator.feature;

import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;

/** The only deployment replica adapter; checks the declared read-only mount around exact byte reads. */
final class ReadOnlyReplicaMediaRangeBackend implements DatasetMediaRangeCache.Backend {
    enum Profile {
        JUICEFS(Set.of("fuse.juicefs")),
        ALLUXIO(Set.of("fuse.alluxio", "fuse.alluxio-fuse"));

        private final Set<String> mountTypes;

        Profile(Set<String> mountTypes) {
            this.mountTypes = mountTypes;
        }

        private void requireMount(FileStore store) throws IOException {
            if (!store.isReadOnly() || !mountTypes.contains(store.type())) {
                throw new IOException("Replica requires the declared kernel read-only filesystem type");
            }
        }
    }

    private final VerifiedReplicaRangeReader reader;
    private final Profile profile;

    ReadOnlyReplicaMediaRangeBackend(Path directory, Profile profile) throws IOException {
        this.profile = Objects.requireNonNull(profile);
        reader = new VerifiedReplicaRangeReader(directory);
        requireMount();
    }

    @Override
    public DatasetMediaRangeCache.Stored store(JoinedWindow exact) {
        try {
            requireMount();
            var stored = reader.store(exact);
            if (stored == null) return null;
            try {
                requireMount();
                return new MountedWindow(stored);
            } catch (IOException unavailable) {
                stored.discard();
                return null;
            }
        } catch (IOException | IllegalArgumentException unavailable) {
            // No physical bytes are written or owned by this adapter.
            return null;
        }
    }

    private void requireMount() throws IOException {
        profile.requireMount(reader.requireRoot());
    }

    private final class MountedWindow implements DatasetMediaRangeCache.Stored {
        private final DatasetMediaRangeCache.Stored stored;

        private MountedWindow(DatasetMediaRangeCache.Stored stored) {
            this.stored = stored;
        }

        @Override
        public JoinedWindow read() throws IOException {
            requireMount();
            var exact = stored.read();
            requireMount();
            return exact;
        }

        @Override
        public void discard() throws IOException {
            stored.discard();
        }
    }
}
