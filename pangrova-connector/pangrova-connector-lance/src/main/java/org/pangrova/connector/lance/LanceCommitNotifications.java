package org.pangrova.connector.lance;

import org.pangrova.connector.api.index.CommitListener;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/** Connector-owned process listener registration, independent of user-scoped metadata. */
final class LanceCommitNotifications {
    private final AtomicReference<CommitListener> listener = new AtomicReference<>();

    void register(CommitListener next) {
        listener.set(Objects.requireNonNull(next, "listener"));
    }

    Optional<CommitListener> current() {
        return Optional.ofNullable(listener.get());
    }
}
