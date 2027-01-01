package org.pangrova.query.api.session;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlSessionAdmissionTest {
    @Test
    void rejectedSelectorsDoNotConsumeTheOriginalBinding() {
        var state = new SqlSessionState(new SqlSessionState.Owner("tenant", "alice"),
                new SqlSessionState.Selection(UUID.randomUUID(), 3), Map.of(), Instant.EPOCH);
        var raw = Sha256Digests.sha256Hex("query");
        var scoped = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0tenant\0"
                + state.selection().sessionId() + "\0" + state.selection().revision() + "\0" + raw);
        var selected = new SqlSessionAdmission("query", state, Map.of(), Optional.empty(), raw, scoped);
        var other = new SqlSessionAdmission("query", state, Map.of(), Optional.empty(), raw, scoped);
        var wrongQuery = new SqlSessionAdmission.OriginalQuery(selected, "other", scoped) {};
        var wrongRequest = new SqlSessionAdmission.OriginalQuery(selected, "query", raw) {};
        var original = new SqlSessionAdmission.OriginalQuery(selected, "query", scoped) {};
        assertThatThrownBy(() -> selected.bindAcceptedQuery(wrongQuery)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> selected.bindAcceptedQuery(wrongRequest)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> other.bindAcceptedQuery(original)).isInstanceOf(IllegalArgumentException.class);
        assertThat(selected.acceptedQuery()).isEmpty();
        assertThat(other.acceptedQuery()).isEmpty();
        selected.bindAcceptedQuery(original);
        assertThat(selected.acceptedQuery()).containsSame(original);
        assertThatThrownBy(() -> selected.bindAcceptedQuery(original)).isInstanceOf(IllegalStateException.class);
        assertThat(selected).isEqualTo(other);
    }
}
