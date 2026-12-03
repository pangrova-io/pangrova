package org.pangrova.query.api.session;

import org.pangrova.common.api.annotation.Experimental;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Borrowed durable authority for explicitly opened, client-scoped SQL sessions. */
@Experimental
public interface SqlSessionStore extends SqlSessionRevisionReader {
    Duration MAX_LIFETIME = Duration.ofHours(24);
    Duration MIN_LIFETIME = Duration.ofSeconds(1);

    static void requireLifetime(Duration lifetime) {
        if (lifetime == null || lifetime.compareTo(MIN_LIFETIME) < 0 || lifetime.compareTo(MAX_LIFETIME) > 0) {
            throw new IllegalArgumentException("Invalid SQL session lifetime");
        }
    }

    /** Creates a new server-issued identity. A terminal identity can never be reopened. */
    SqlSessionState open(SqlSessionState.Owner owner, Map<String, String> properties, Duration lifetime);

    /**
     * Creates once for the owner's exact opaque key digest. Exact retries return the
     * original revision zero and expiry after mutation, expiration, or close within
     * the persisted replay horizon (legacy receipts retain their original contract).
     * A changed request cannot reissue or alter the session.
     */
    SqlSessionState openOrReplay(SqlSessionState.Owner owner, SqlSessionState.Open request);

    /** Reads one active current head for explicit client recovery; never admits a query itself. */
    SqlSessionState activeHead(SqlSessionState.Owner owner, UUID sessionId);

    /** Reads this owner's accepted SET receipt within its persisted replay horizon, including a terminal session. */
    Optional<SqlSessionState> mutationReceipt(SqlSessionState.Owner owner, SqlSessionState.ReceiptKey key);

    /**
     * Atomically appends one revision. Exact retries return the original immutable revision, including after
     * later modifications or closure within the persisted horizon. Changed requests
     * under the same operation ID are rejected.
     */
    SqlSessionState set(SqlSessionState.Owner owner, SqlSessionState.Mutation mutation);

    /** Terminates the session monotonically. It does not cancel already admitted read queries. */
    void close(SqlSessionState.Owner owner, UUID sessionId);
}
