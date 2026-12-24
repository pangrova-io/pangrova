package org.pangrova.security.api.authentication;

import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.UUID;

/** In-process original foreground proof; only its configured issuer can validate provenance. */
@Internal
public interface ForegroundAuthenticationProof {
    UserIdentity identity();

    /** Binds the actual parsed HTTP request once, before original tenant/session admission. */
    void bindRequest(ForegroundQueryRequest request);

    /** Binds the authoritative tenant and exact selected revision/fingerprint once. */
    void bindAdmission(ForegroundQueryAdmission admission);

    /** Bind a parsed original SQL session operation instead of a query, never both. */
    void bindSessionRequest(ForegroundSqlSessionRequest request);

    enum SessionOperation { OPEN, ACTIVE_HEAD, ASSIGNMENT_RECEIPT, CLOSE }

    record ForegroundSqlSessionRequest(String tenant, String principal, SessionOperation operation,
            String parsedRequestSha256) {
        public ForegroundSqlSessionRequest {
            Objects.requireNonNull(operation, "original session operation");
            if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()
                    || parsedRequestSha256 == null || !parsedRequestSha256.matches("[0-9a-f]{64}")
                    || parsedRequestSha256.matches("0{64}")) {
                throw new IllegalArgumentException("Invalid original foreground SQL session request");
            }
        }
    }

    record ForegroundQueryRequest(String queryId, String principal, UUID sessionId, long revision, String rawSha256) {
        public ForegroundQueryRequest {
            if (queryId == null || queryId.isBlank() || principal == null || principal.isBlank()
                    || sessionId == null || revision < 0
                    || rawSha256 == null || !rawSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid original foreground request binding");
            }
        }
    }

    record ForegroundQueryAdmission(ForegroundQueryRequest request, String tenant, String scopedSha256) {
        public ForegroundQueryAdmission {
            Objects.requireNonNull(request, "original request");
            if (tenant == null || tenant.isBlank() || scopedSha256 == null || !scopedSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid original foreground admission binding");
            }
        }
    }
}
