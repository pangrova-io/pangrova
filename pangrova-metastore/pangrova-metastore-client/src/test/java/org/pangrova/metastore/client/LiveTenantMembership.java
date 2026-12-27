package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.NoActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.TenantMembershipResult;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Unavailable;
import org.pangrova.protocol.meta.v1.CoordinatorBeginDrain;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pins the signed tenant roster revision across a real server restart and process drain. */
record LiveTenantMembership(long authorizationRevision) {
    private static final String MEMBER = "lake-owner";
    private static final String ABSENT = "lake-owne";
    private static final Duration LIMIT = Duration.ofSeconds(5);

    static LiveTenantMembership verify(SourceCatalogAuthorityClient client) {
        var member = requireMember(client, OptionalLong.empty());
        assertEquals(1, member.authorizationRevision());
        var original = new LiveTenantMembership(member.authorizationRevision());
        original.requireAbsent(client);
        // The signed bootstrap starts at revision one. A different positive revision cannot be selected.
        denied(client, MEMBER, OptionalLong.of(original.authorizationRevision() + 1));
        denied(client, ABSENT, OptionalLong.of(original.authorizationRevision() + 1));
        return original;
    }

    void requirePersisted(SourceCatalogAuthorityClient client) {
        var current = requireMember(client, OptionalLong.of(authorizationRevision));
        assertEquals(authorizationRevision, current.authorizationRevision());
        requireAbsent(client);
    }

    private static ActiveTenantMembership requireMember(SourceCatalogAuthorityClient client, OptionalLong expected) {
        var active = assertInstanceOf(ActiveTenantMembership.class, read(client, MEMBER, expected));
        active.requireLive();
        assertEquals(MEMBER, active.principal());
        assertEquals("tenant-a", active.tenant());
        // Re-read all four values from the signed bootstrap roster, even across restart and replacement.
        assertEquals(new TenantQueryLimits(32, 64, 10_000, 1L << 40), active.queryLimits());
        return active;
    }

    private void requireAbsent(SourceCatalogAuthorityClient client) {
        var absent = assertInstanceOf(NoActiveTenantMembership.class,
                read(client, ABSENT, OptionalLong.of(authorizationRevision)));
        absent.requireLive();
        assertEquals(ABSENT, absent.principal());
        assertEquals(authorizationRevision, absent.authorizationRevision());
    }

    void verifyDrain(MetaClient coordinator, MetaRoute registry, MetaRoute source, CoordinatorProcessFence original) {
        // The pre-restart channel is closed. Reopen self-enrollment on the same certificate and fence.
        var client = coordinator.coordinatorMembershipClient(registry, original.getIdentity());
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var enrollment = client.readEnrollment(deadline);
        assertTrue(enrollment.hasEnrollment(), enrollment::toString);
        var action = CoordinatorMembershipMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setBeginDrain(CoordinatorBeginDrain.newBuilder().setExpected(original)).build();
        var reply = client.mutate(client.prepare(action, enrollment.getEnrollment(), deadline));
        assertTrue(reply.hasReceipt(), reply::toString);
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING, reply.getReceipt().getLifecycle());
        assertEquals(original, reply.getReceipt().getFence());
        requireDenied(coordinator.sourceCatalogAuthority(source));
    }

    void requireDenied(SourceCatalogAuthorityClient client) {
        denied(client, MEMBER, OptionalLong.of(authorizationRevision));
        denied(client, ABSENT, OptionalLong.empty());
    }

    private static void denied(SourceCatalogAuthorityClient client, String principal, OptionalLong expected) {
        var denied = assertInstanceOf(Unavailable.class, read(client, principal, expected));
        assertEquals(Reason.PERMISSION_DENIED, denied.reason());
    }

    private static TenantMembershipResult read(SourceCatalogAuthorityClient client, String principal,
            OptionalLong expected) {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        return client.readTenantMembership(principal, expected, deadline, MetaCallDeadline.start(deadline, LIMIT));
    }
}
