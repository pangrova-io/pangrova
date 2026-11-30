package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.CommitListener;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCommitNotificationsTest {
    @Test
    void aPreviouslyBorrowedLookupObservesTheCurrentProcessListener() {
        var registrations = new LanceCommitNotifications();
        Supplier<Optional<CommitListener>> lookup = registrations::current;
        assertThat(lookup.get()).isEmpty();

        List<CommitEvent> first = new ArrayList<>();
        List<CommitEvent> second = new ArrayList<>();
        var event = new CommitEvent("tenant", "catalog", "schema", "table", List.of(), List.of(),
                Instant.EPOCH, "42", CommitEventType.APPEND, null);
        registrations.register(first::add);
        lookup.get().orElseThrow().onCommit(event);
        registrations.register(second::add);
        assertThatThrownBy(() -> registrations.register(null)).isInstanceOf(NullPointerException.class);
        lookup.get().orElseThrow().onCommit(event);

        assertThat(first).containsExactly(event);
        assertThat(second).containsExactly(event);
    }
}
