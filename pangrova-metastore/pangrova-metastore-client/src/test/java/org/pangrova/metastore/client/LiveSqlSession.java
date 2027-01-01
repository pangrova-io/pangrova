package org.pangrova.metastore.client;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.Rejected;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedSessionRead;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.CloseSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A real issuer, a committed close and owner-bound observations across a server restart. */
final class LiveSqlSession {
    private static final Owner OWNER = new Owner("tenant-a", "lake-owner");
    private static final String OPEN_KEY = "a4".repeat(32);
    private static final List<Property> DEFAULTS = List.of(new Property(PropertyName.CATALOG, "lake"));
    private static final long LIFETIME = 300_000L;
    private static final Duration LIMIT = Duration.ofSeconds(10);

    private LiveSqlSession() {}

    static SessionCommitted verify(SourceIssuerAuthorityClient client) {
        var deadline = deadline();
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var actor = client.currentIssuerActor(deadline, workflow);
        var issuer = client.requireIssuerActor(OWNER, actor, workflow);
        var open = new OpenSession(UUID.randomUUID(), OPEN_KEY, DEFAULTS, LIFETIME);
        var created = assertInstanceOf(SessionCommitted.class,
                client.mutateSession(issuer, open, deadline, workflow));
        var session = created.session();
        var active = assertInstanceOf(VerifiedSessionRead.class,
                client.readActiveHead(OWNER, session, actor, deadline, workflow));
        active.requireActiveHead(workflow);
        assertEquals(DEFAULTS, active.properties());
        assertInstanceOf(Rejected.class, client.readClosedHead(OWNER, session, actor, deadline, workflow));
        var closed = assertInstanceOf(SessionCommitted.class,
                client.mutateSession(issuer, new CloseSession(session), deadline, workflow));
        assertTrue(closed.closed());
        assertEquals(created.expiresAt(), closed.expiresAt());
        assertEquals(created.revision(), closed.revision());
        requireClosed(client, closed);
        return closed;
    }

    static void requireClosed(SourceIssuerAuthorityClient client, SessionCommitted closed) {
        var deadline = deadline();
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var actor = client.currentIssuerActor(deadline, workflow);
        var session = closed.session();
        var retained = assertInstanceOf(VerifiedSessionRead.class,
                client.readClosedHead(OWNER, session, actor, deadline, workflow));
        retained.requireClosedHead(workflow);
        assertEquals(closed.revision(), retained.revision());
        assertEquals(closed.expiresAt(), retained.expiresAt());
        assertEquals(DEFAULTS, retained.properties());
        var mismatched = assertThrows(StatusRuntimeException.class, () -> retained.requireActiveHead(workflow));
        assertEquals(Status.Code.DATA_LOSS, mismatched.getStatus().getCode());
        assertInstanceOf(Rejected.class, client.readActiveHead(OWNER, session, actor, deadline, workflow));
        var other = new Owner(OWNER.tenant(), "other-user");
        assertInstanceOf(Rejected.class, client.readClosedHead(other, session, actor, deadline, workflow));
        var original = assertInstanceOf(VerifiedSessionRead.class,
                client.readOpenReceipt(OWNER, OPEN_KEY, LIFETIME, DEFAULTS, actor, deadline, workflow));
        original.requireOpenReceipt(workflow);
        assertEquals(session, original.session());
        assertEquals(closed.expiresAt(), original.expiresAt());
    }

    private static Instant deadline() {
        return Instant.now().plus(LIMIT).truncatedTo(ChronoUnit.MICROS);
    }
}
