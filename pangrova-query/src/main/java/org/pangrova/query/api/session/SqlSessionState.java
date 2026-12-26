package org.pangrova.query.api.session;

import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Immutable SQL session revision, distinct from authenticated login/transport sessions. */
@Experimental
public record SqlSessionState(Owner owner, Selection selection, Map<String, String> properties, Instant expiresAt) {
    public static final long MAX_REVISION = 4096;
    private static final int MAX_IDENTITY_CHARS = 512;

    public SqlSessionState {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(expiresAt, "expiry");
        properties = Map.copyOf(SqlSessionProperties.copy(properties));
    }

    public record Owner(String tenantId, String principal) {
        public Owner {
            requireIdentity(tenantId, "tenant");
            requireIdentity(principal, "principal");
        }
    }

    public record Selection(UUID sessionId, long revision) {
        public Selection {
            Objects.requireNonNull(sessionId, "session ID");
            if (revision < 0 || revision > MAX_REVISION) {
                throw new IllegalArgumentException("Invalid SQL session revision");
            }
        }
    }

    /** Caller retry identity is a digest of an opaque open key, never a raw credential. */
    public record Open(String keyDigest, Map<String, String> properties, long lifetimeMillis) {
        public Open {
            if (!Sha256Digests.isSha256Hex(keyDigest)) {
                throw new IllegalArgumentException("SQL session open requires a lowercase SHA-256 key digest");
            }
            SqlSessionStore.requireLifetime(Duration.ofMillis(lifetimeMillis));
            properties = Map.copyOf(SqlSessionProperties.copy(properties));
        }
    }

    /** Lookup key of a previously accepted assignment; the current head may have advanced. */
    public record ReceiptKey(UUID sessionId, String operationId) {
        public ReceiptKey {
            Objects.requireNonNull(sessionId, "session ID");
            requireIdentity(operationId, "mutation operation");
        }
    }

    /** Stable mutation identity is supplied by the accepted query, not derived from its property text. */
    public record Mutation(String operationId, Selection expected, String property, String value) {
        public Mutation {
            requireIdentity(operationId, "mutation operation");
            Objects.requireNonNull(expected, "expected session revision");
            property = SqlSessionProperties.canonicalName(property);
            value = SqlSessionProperties.requireValue(property, value);
        }
    }

    private static void requireIdentity(String value, String name) {
        if (value == null || value.isBlank() || value.length() > MAX_IDENTITY_CHARS
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid SQL session " + name);
        }
    }
}
