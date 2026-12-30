package org.pangrova.indexing.build;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Per-submission publication authority; each acquired attempt owns one physical writer and its original claim. */
public interface ScalarBuildPublication {
    Optional<Attempt> acquire(UUID attemptId);

    interface Attempt {
        /** Reserve the source hold durably before asking the original physical provider to acquire it. */
        void pin(org.pangrova.connector.api.index.SnapshotPinOwner owner);

        /** Confirm that all source cursors closed. This is not a provider unpin or a permission to reclaim. */
        void drain();

        void heartbeat();

        /** Must durably reserve this exact output before opening the writer. */
        default void reserve(String data, String artifact, long sequence) {
            throw new UnsupportedOperationException("Missing same-authority scalar output reservation");
        }

        /** Must durably seal the original write after its positive close; no new write on uncertainty. */
        default void seal(BuildFileMapping mapping) {
            throw new UnsupportedOperationException("Missing same-authority scalar output receipt");
        }

        /** Called before releasing the claim, only after every original input was read and closed. */
        void publish(List<BuildFileMapping> mappings);

        void release();
    }
}
