package org.pangrova.metastore.client;

import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.Rejected;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionConditionRejected;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedSessionRead;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.SetProperty;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The same original OPEN and accepted SET stay observable after active session authority has expired. */
record LiveSessionAssignment(OpenSession open, FreezeQuery query, Instant expiresAt) {
    static final Property ASSIGNMENT = new Property(PropertyName.SCHEMA, "analytics");
    private static final List<Property> UPDATED = List.of(new Property(PropertyName.CATALOG, "lake"), ASSIGNMENT);
    private static final Duration LIMIT = Duration.ofSeconds(10);

    void apply(SourceIssuerAuthorityClient client, DdlOwner owner, Instant deadline, MetaCallDeadline workflow) {
        var action = new SetProperty(open.session(), 0, query.query(), owner, ASSIGNMENT);
        var result = client.mutateSession(query.issuer(), action, deadline, workflow);
        var committed = assertInstanceOf(SessionCommitted.class, result, result::toString);
        assertEquals(open.session(), committed.session());
        assertEquals(1, committed.revision());
        assertEquals(expiresAt, committed.expiresAt());
        assertEquals(UPDATED, committed.properties());
        var actor = client.currentIssuerActor(deadline, workflow);
        var active = assertInstanceOf(VerifiedSessionRead.class,
                client.readActiveHead(query.issuer().owner(), open.session(), actor, deadline, workflow));
        active.requireActiveHead(workflow);
        assertEquals(1, active.revision());
        assertEquals(UPDATED, active.properties());
    }

    void verifyAfterRestart(SourceIssuerAuthorityClient client) throws InterruptedException {
        long remaining = Duration.between(Instant.now(), expiresAt).toNanos();
        if (remaining > 0) {
            assertTrue(remaining <= Duration.ofMillis(open.lifetimeMillis()).toNanos());
            assertFalse(new CountDownLatch(1).await(remaining + TimeUnit.MILLISECONDS.toNanos(20),
                    TimeUnit.NANOSECONDS));
        }
        assertFalse(Instant.now().isBefore(expiresAt));
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var actor = client.currentIssuerActor(deadline, workflow);
        var owner = query.issuer().owner();

        var expired = client.readActiveHead(owner, open.session(), actor, deadline, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                assertInstanceOf(Rejected.class, expired, expired::toString).reason());
        var conflict = client.readOpenReceipt(owner, open.openKeySha256(), open.lifetimeMillis() + 1,
                open.properties(), actor, deadline, workflow);
        assertEquals(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT,
                assertInstanceOf(SessionConditionRejected.class, conflict, conflict::toString).reason());
        var wrong = client.readAssignmentReceipt(owner, open.session(), query.query() + "-missing",
                actor, deadline, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                assertInstanceOf(Rejected.class, wrong, wrong::toString).reason());

        var first = assertInstanceOf(VerifiedSessionRead.class, client.readOpenReceipt(owner,
                open.openKeySha256(), open.lifetimeMillis(), open.properties(), actor, deadline, workflow));
        first.requireOpenReceipt(workflow);
        assertEquals(open.session(), first.session());
        assertEquals(0, first.revision());
        assertEquals(expiresAt, first.expiresAt());
        assertEquals(open.properties(), first.properties());
        var assigned = assertInstanceOf(VerifiedSessionRead.class,
                client.readAssignmentReceipt(owner, open.session(), query.query(), actor, deadline, workflow));
        assigned.requireAssignmentReceipt(workflow);
        assertEquals(open.session(), assigned.session());
        assertEquals(1, assigned.revision());
        assertEquals(expiresAt, assigned.expiresAt());
        assertEquals(UPDATED, assigned.properties());
        assertEquals(ASSIGNMENT, assigned.assignedProperty(workflow));
    }
}
