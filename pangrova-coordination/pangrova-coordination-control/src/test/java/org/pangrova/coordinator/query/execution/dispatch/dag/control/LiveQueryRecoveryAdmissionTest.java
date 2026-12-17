package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LiveQueryRecoveryAdmissionTest {
    private static final String QUERY = "original-select";
    private static final String PRINCIPAL = "reader";
    private static final String TENANT = "workspace";
    private static final String KEY = "a".repeat(64);
    private static final String FINGERPRINT = "b".repeat(64);
    private static final QueryAcceptanceRequest ORIGINAL = new QueryAcceptanceRequest(PRINCIPAL, KEY, FINGERPRINT);

    @Test
    void explicitAuthenticatedRetryMatchesTheOriginalRecord() {
        var state = accepted(new JournalSessionPayload(QUERY, TENANT, PRINCIPAL));
        var admission = LiveQueryRecoveryAdmission.require(TENANT, ORIGINAL, state);
        assertThat(admission.queryId()).isEqualTo(QUERY);
        assertThat(admission.tenant()).isEqualTo(TENANT);
        assertThat(admission.requestFingerprint()).isEqualTo(FINGERPRINT);
    }

    @Test
    void requiresSamePrincipalTenantExplicitKeyAndRequest() {
        var state = accepted(new JournalSessionPayload(QUERY, TENANT, PRINCIPAL));
        for (var retry : List.of(new QueryAcceptanceRequest("other-reader", KEY, FINGERPRINT),
                new QueryAcceptanceRequest(PRINCIPAL, "c".repeat(64), FINGERPRINT),
                new QueryAcceptanceRequest(PRINCIPAL, KEY, "c".repeat(64)),
                new QueryAcceptanceRequest(PRINCIPAL, KEY, FINGERPRINT, null, false))) {
            assertThatThrownBy(() -> LiveQueryRecoveryAdmission.require(TENANT, retry, state))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> LiveQueryRecoveryAdmission.require("another-workspace", ORIGINAL, state))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ordinaryAdmissionCannotReplayAnotherQueryOrSqlSession() {
        var sqlSession = new JournalSessionPayload.SqlSessionEvidence(UUID.randomUUID(), 1, Map.of());
        for (var state : List.of(accepted(new JournalSessionPayload(QUERY, TENANT, PRINCIPAL, sqlSession)),
                accepted(new JournalSessionPayload("other-query", TENANT, PRINCIPAL)))) {
            assertThatThrownBy(() -> LiveQueryRecoveryAdmission.require(TENANT, ORIGINAL, state))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static QueryStateEvent accepted(JournalSessionPayload identity) {
        return new QueryStateEvent(JournalEventContext.create(1, "original-owner"), QUERY, "SELECT 1",
                CanonicalJsonMapper.writeValueAsStringUnchecked(identity), "QUEUED", null,
                QueryAcceptance.pending(ORIGINAL, QUERY, QueryAcceptance.DEFAULT_RETENTION_MS));
    }
}
