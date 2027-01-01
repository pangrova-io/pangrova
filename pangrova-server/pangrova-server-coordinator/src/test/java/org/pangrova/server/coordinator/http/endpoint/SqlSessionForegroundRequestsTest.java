package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.SqlSessionState;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SqlSessionForegroundRequestsTest {
    @Test
    void exactParsedOpenAndReadOperationsCannotBeTransplanted() {
        var owner = new SqlSessionState.Owner("tenant", "principal");
        var open = new SqlSessionState.Open("11".repeat(32), Map.of("schema", "raw", "catalog", "lake"), 1000);
        var ordered = new LinkedHashMap<String, String>();
        ordered.put("catalog", "lake");
        ordered.put("schema", "raw");
        var retry = new SqlSessionState.Open("11".repeat(32), ordered, 1000);
        var exact = SqlSessionForegroundRequests.open(owner, open);
        assertThat(SqlSessionForegroundRequests.open(owner, retry)).isEqualTo(exact);
        assertThat(SqlSessionForegroundRequests.open(owner,
                new SqlSessionState.Open("12".repeat(32), ordered, 1000))).isNotEqualTo(exact);
        assertThat(SqlSessionForegroundRequests.open(owner,
                new SqlSessionState.Open("11".repeat(32), ordered, 2000))).isNotEqualTo(exact);
        assertThat(SqlSessionForegroundRequests.open(new SqlSessionState.Owner("other", "principal"), open))
                .isNotEqualTo(exact);
        UUID session = UUID.randomUUID();
        var current = SqlSessionForegroundRequests.activeHead(owner, session);
        assertThat(SqlSessionForegroundRequests.close(owner, session)).isNotEqualTo(current);
        assertThat(SqlSessionForegroundRequests.activeHead(owner, UUID.randomUUID())).isNotEqualTo(current);
        var key = new SqlSessionState.ReceiptKey(session, UUID.randomUUID().toString());
        var receipt = SqlSessionForegroundRequests.assignmentReceipt(owner, key);
        assertThat(SqlSessionForegroundRequests.assignmentReceipt(owner,
                new SqlSessionState.ReceiptKey(session, UUID.randomUUID().toString()))).isNotEqualTo(receipt);
        assertThatThrownBy(() -> SqlSessionForegroundRequests.open(owner,
                new SqlSessionState.Open("11".repeat(32), Map.of("catalog", "\ud800"), 1000)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
