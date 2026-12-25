package org.pangrova.query.api.session;

import org.pangrova.common.client.query.SqlSessionProperties;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.Map;
import java.util.UUID;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.Optional;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;

/** Minimal session identity persisted with query admission. */
@Internal
public record JournalSessionPayload(String queryId, String tenantId, String principal,
        @JsonInclude(JsonInclude.Include.NON_NULL) SqlSessionEvidence sqlSession) {
    public JournalSessionPayload(String queryId, String tenantId, String principal) {
        this(queryId, tenantId, principal, null);
    }

    /** Only the qualified client session defaults are retained, not generic request or internal configuration. */
    public record SqlSessionEvidence(UUID sessionId, long revision, Map<String, String> effectiveProperties) {
        public SqlSessionEvidence {
            Objects.requireNonNull(sessionId, "session ID");
            if (revision < 0 || revision > SqlSessionState.MAX_REVISION) {
                throw new IllegalArgumentException("Invalid admitted SQL session revision");
            }
            effectiveProperties = Map.copyOf(SqlSessionProperties.copy(effectiveProperties));
        }

        static SqlSessionEvidence capture(SqlSessionAdmission admission) {
            return new SqlSessionEvidence(admission.state().selection().sessionId(),
                    admission.state().selection().revision(), admission.effectiveProperties());
        }
    }

    /** Writes the admitted identity and optional immutable SQL session evidence. */
    public static String encode(QuerySession session) {
        Objects.requireNonNull(session, "session");
        String principal = session.userIdentity() == null ? "anonymous" : session.userIdentity().principal();
        var payload = new JournalSessionPayload(session.queryId(),
                session.tenantId() != null ? session.tenantId() : "", principal,
                session.sqlSessionAdmission().map(SqlSessionEvidence::capture).orElse(null));
        try {
            return CanonicalJsonMapper.writeValueAsStringUnchecked(payload);
        } catch (UncheckedIOException failure) {
            throw new IllegalStateException(
                    "Query journal session serialization failed before event transfer", failure.getCause());
        }
    }

    /** Reads the principal only for the exact query captured by admission. */
    public static Optional<String> admittedPrincipal(String queryId, String payload) {
        return admittedFields(queryId, payload).map(fields -> fields.get("principal"))
                .filter(principal -> !principal.isBlank());
    }

    /** Requires the exact original admitted foreground subject, including the resolved tenant. */
    public static boolean matchesAdmittedSubject(String queryId, String tenant, String principal, String payload) {
        return admittedFields(queryId, payload).filter(fields -> tenant.equals(fields.get("tenantId"))
                && principal.equals(fields.get("principal"))).isPresent();
    }

    private static Optional<Map<String, String>> admittedFields(String queryId, String payload) {
        return CanonicalJsonMapper.readObjectTextFields(payload)
                .filter(fields -> queryId.equals(fields.get("queryId")));
    }
}
