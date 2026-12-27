package org.pangrova.security.api.authentication;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** In-process original foreground proof; only its configured issuer can validate provenance. */
@Internal
public interface ForegroundAuthenticationProof {
    UserIdentity identity();

    /** Binds the actual parsed HTTP request once, before original tenant/session admission. */
    void bindRequest(ForegroundQueryRequest request);

    /** Binds the authoritative tenant and exact request fingerprint once. */
    void bindAdmission(ForegroundQueryAdmission admission);

    /** Bind a parsed original SQL session operation instead of a query, never both. */
    void bindSessionRequest(ForegroundSqlSessionRequest request);

    enum SessionOperation { OPEN, ACTIVE_HEAD, ASSIGNMENT_RECEIPT, CLOSE }

    record ForegroundSqlSessionRequest(String tenant, String principal, SessionOperation operation,
            String parsedRequestSha256) {
        public ForegroundSqlSessionRequest {
            Objects.requireNonNull(operation, "original session operation");
            if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()
                    || !validDigest(parsedRequestSha256)) {
                throw new IllegalArgumentException("Invalid original foreground SQL session request");
            }
        }
    }

    /** A selected SQL session carries both its original identity and its exact revision. */
    record ForegroundSessionRevision(UUID sessionId, long revision) {
        private static final long MAX_REVISION = 4096;

        public ForegroundSessionRevision {
            if (sessionId == null
                    || (sessionId.getMostSignificantBits() == 0 && sessionId.getLeastSignificantBits() == 0)
                    || revision < 0 || revision > MAX_REVISION) {
                throw new IllegalArgumentException("Invalid foreground SQL session revision");
            }
        }
    }

    /** An empty selection binds an ordinary foreground query, including on a later admission check. */
    record ForegroundQueryRequest(String queryId, String principal, Optional<ForegroundSessionRevision> selection,
            String rawSha256) {
        public ForegroundQueryRequest {
            if (queryId == null || queryId.isBlank() || principal == null || principal.isBlank()
                    || selection == null || !validDigest(rawSha256)) {
                throw new IllegalArgumentException("Invalid original foreground request binding");
            }
        }
    }

    record ForegroundQueryAdmission(ForegroundQueryRequest request, String tenant, String scopedSha256) {
        public ForegroundQueryAdmission {
            Objects.requireNonNull(request, "original request");
            if (tenant == null || tenant.isBlank() || !validDigest(scopedSha256)) {
                throw new IllegalArgumentException("Invalid original foreground admission binding");
            }
        }
    }

    private static boolean validDigest(String value) {
        return Sha256Digests.isSha256Hex(value) && !value.equals("0".repeat(64));
    }
}
