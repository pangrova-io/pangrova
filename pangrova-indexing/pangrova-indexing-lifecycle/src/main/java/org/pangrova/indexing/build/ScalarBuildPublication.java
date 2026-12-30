package org.pangrova.indexing.build;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Per-submission publication authority; each acquired attempt owns one physical writer and its original claim. */
public interface ScalarBuildPublication {
    Optional<Attempt> acquire(UUID attemptId);

    interface Attempt {
        void heartbeat();

        /** Called before releasing the claim, only after every original input was read and closed. */
        void publish(List<BuildFileMapping> mappings);

        void release();
    }
}
