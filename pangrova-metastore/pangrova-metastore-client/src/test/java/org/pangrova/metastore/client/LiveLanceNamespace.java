package org.pangrova.metastore.client;

import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceNamespaceClient.Intent;
import org.pangrova.metastore.client.LanceNamespaceClient.Observed;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Independent signed DDL admissions against the same authoritative namespace revision. */
record LiveLanceNamespace(LanceNamespaceClient client, ManagedIcebergCatalogAuthorityClient names,
        Admission admission) {
    private static final String CREATE = "CREATE SCHEMA lake.Exact";
    private static final String DROP = "DROP SCHEMA lake.Exact";

    record Pending(Intent command, Instant deadline, MetaCallDeadline workflow) {}

    @FunctionalInterface
    interface Admission {
        Pending issue(String statement, Purpose purpose) throws IOException;
    }

    static Observed select(LanceNamespaceClient client, DdlOwner owner, String schema, Purpose purpose,
            Instant end, MetaCallDeadline workflow) {
        return client.inspect(actor(owner), target("tenant", "lake-owner", schema), purpose, end, workflow);
    }

    private static Name target(String tenant, String principal, String schema) {
        return new Name(tenant, principal, 1, "lake", "catalog-inc", 2, schema, "");
    }

    private static SourceCoordinatorActor actor(DdlOwner owner) {
        return new SourceCoordinatorActor(HexFormat.of().parseHex(owner.coordinatorCertificate()),
                owner.enrollmentRevision(), owner.anchor().ownerId(), owner.anchor().ownerIncarnation());
    }

    private long submit(Pending pending) {
        return client.apply(pending.command(), pending.deadline(), pending.workflow());
    }

    private long attempt(Pending pending, CountDownLatch barrier) throws InterruptedException {
        barrier.await();
        try {
            return submit(pending);
        } catch (SourceMutation.Declined refusal) {
            assertEquals(Reason.CONFLICT, refusal.reason());
            return 0;
        }
    }

    private long compete(Pending first, Pending second) throws IOException {
        var barrier = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var left = pool.submit(() -> attempt(first, barrier));
            var right = pool.submit(() -> attempt(second, barrier));
            barrier.countDown();
            long a = left.get(10, TimeUnit.SECONDS);
            long b = right.get(10, TimeUnit.SECONDS);
            assertTrue(a > 0 ^ b > 0);
            long revision = Math.max(a, b);
            assertEquals(revision, submit(a > 0 ? first : second));
            return revision;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Lance DDL interrupted", interrupted);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            throw new IOException("Lance DDL race did not complete", failure);
        } finally {
            pool.shutdownNow();
        }
    }

    private void visible(Pending call, boolean live) {
        var tenant = "tenant";
        var principal = "lake-owner";
        var end = call.deadline();
        var budget = call.workflow();
        var schemas = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleNamespaces.class,
                names.visibleNamespaces(tenant, principal, "lake", "catalog-inc", 2, 1, end, budget));
        assertEquals(live, schemas.names().contains("Exact"));
        assertFalse(schemas.names().contains("exact"));
        var empty = names.visibleTables(tenant, principal, "lake", "Exact", "catalog-inc", 2, 1, end, budget);
        if (live) {
            assertTrue(assertInstanceOf(ManagedIcebergCatalogAuthorityClient.VisibleTables.class, empty)
                    .names().isEmpty());
        } else {
            assertInstanceOf(ManagedIcebergCatalogAuthorityClient.ReadUnavailable.class, empty);
        }
        assertInstanceOf(ManagedIcebergCatalogAuthorityClient.ReadUnavailable.class,
                names.visibleNamespaces(tenant, "observer", "lake", "catalog-inc", 2, 1, end, budget));
    }

    void verify() throws IOException {
        var first = admission.issue(CREATE, Purpose.CREATE_SCHEMA);
        var second = admission.issue(CREATE, Purpose.CREATE_SCHEMA);
        assertEquals(first.command().original(), second.command().original());
        assertFalse(first.command().original().live());
        long created = compete(first, second);
        var remove = admission.issue(DROP, Purpose.DROP_SCHEMA);
        visible(remove, true);
        assertTrue(remove.command().original().live());
        assertEquals(created, remove.command().original().generation());
        var owner = remove.command().owner();
        var end = remove.deadline();
        var budget = remove.workflow();
        assertFalse(select(client, owner, "exact", Purpose.DROP_SCHEMA, end, budget).live());
        for (var denied : new Name[] {target("tenant", "observer", "Exact"), target("other", "lake-owner", "Exact")}) {
            var rejection = assertThrows(IllegalStateException.class,
                    () -> client.inspect(actor(owner), denied, Purpose.DROP_SCHEMA, end, budget));
            assertTrue(rejection.getMessage().contains("PERMISSION_DENIED"), rejection::getMessage);
        }
        var delayed = admission.issue(DROP, Purpose.DROP_SCHEMA);
        assertEquals(remove.command().original(), delayed.command().original());
        long removed = submit(remove);
        assertTrue(removed > created);
        var replacement = admission.issue(CREATE, Purpose.CREATE_SCHEMA);
        visible(replacement, false);
        assertFalse(replacement.command().original().live());
        assertEquals(removed, replacement.command().original().generation());
        long recreated = submit(replacement);
        assertTrue(recreated > removed);
        visible(replacement, true);
        assertEquals(Reason.CONFLICT, assertThrows(SourceMutation.Declined.class, () -> submit(delayed)).reason());
        assertEquals(removed, submit(remove));
        var fresh = select(client, replacement.command().owner(), "Exact", Purpose.DROP_SCHEMA,
                replacement.deadline(), replacement.workflow());
        assertTrue(fresh.live());
        assertEquals(recreated, fresh.generation());
    }
}
