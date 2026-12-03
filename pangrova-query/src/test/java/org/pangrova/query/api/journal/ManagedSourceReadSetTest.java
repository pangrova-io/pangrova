package org.pangrova.query.api.journal;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedSourceReadSetTest {
    private static final String ATTEMPT = "a".repeat(64);

    @Test
    void membershipSequenceIsBoundedCanonicalAndImmutable() {
        var second = membership("c");
        var first = membership("b");
        var input = new ArrayList<>(List.of(second, first));
        var readSet = new ManagedSourceReadSet(ATTEMPT, input);
        input.clear();
        assertThat(readSet.memberships()).containsExactly(first, second);
        assertThatThrownBy(() -> readSet.memberships().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> new ManagedSourceReadSet(ATTEMPT, List.of(first, first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ManagedSourceReadSet(ATTEMPT, Collections.nCopies(4097, first)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ManagedSourceReadSet.Membership membership(String fingerprint) {
        return new ManagedSourceReadSet.Membership("lake", "incarnation", 1, "tenant", "table", 1,
                "/data", 1, fingerprint.repeat(64), 1, "manifest", "d".repeat(64), "e".repeat(64),
                100, "V2");
    }
}
