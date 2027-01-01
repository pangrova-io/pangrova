package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Committed;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ListNamespaces;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Namespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.NamespaceName;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Observation;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Query;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadResult;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadUnavailable;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Signed catalog bootstrap and authenticated reads through the production Rust process. */
final class LiveManagedIcebergCatalog {
    private static final String TENANT = "tenant-a";
    private static final String PRINCIPAL = "lake-owner";
    private static final String CATALOG = "lake";
    private static final String INCARNATION = "iceberg-inc";
    private static final String NAMESPACE = "雪🌱";
    private static final Map<String, String> PROPERTIES = Map.of("owner", "数据");
    private static final Namespace INITIAL = new Namespace(NAMESPACE, PROPERTIES, 1);
    private static final Namespace RECOVERED = new Namespace("recovered", PROPERTIES, 1);
    private static final Namespace ALTERED = new Namespace(NAMESPACE, Map.of("next", "三"), 2);
    private static final Duration LIMIT = Duration.ofSeconds(10);

    private LiveManagedIcebergCatalog() {}

    static List<Row> rows() throws IOException {
        return rows(true, 32);
    }

    static List<Row> emptyCatalogRows() throws IOException {
        return rows(false, 32);
    }

    static List<Row> rows(boolean includeDescriptors, int concurrent) throws IOException {
        var rows = new ArrayList<Row>();
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        rows.add(SourceBootstrapCodec.aclTenant(TENANT, true, List.of(), List.of(),
                        new TenantQueryLimits(concurrent, 64, 10_000, 1L << 40)));
        rows.add(SourceBootstrapCodec.sessionTenantRoster(TENANT));
        // Rust generates the exact four original ACL records and the two catalog descriptors.
        try (var input = LiveManagedIcebergCatalog.class.getResourceAsStream("/bootstrap/managed-iceberg.hex")) {
            assertNotNull(input);
            var lines = new String(input.readAllBytes(), StandardCharsets.US_ASCII).lines().toList();
            assertEquals(6, lines.size());
            int aclRows = 4;
            int selected = includeDescriptors ? lines.size() : aclRows;
            for (int index = 0; index < selected; index++) {
                var pair = lines.get(index).split(" ");
                assertEquals(2, pair.length);
                rows.add(new Row(HexFormat.of().parseHex(pair[0]), HexFormat.of().parseHex(pair[1]),
                        index < aclRows ? 1 : 6, index == aclRows));
            }
        }
        return List.copyOf(rows);
    }

    static void requireBaseline(VerifiedCoordinatorCatalogBaseline baseline) {
        requireBaseline(baseline, 1);
    }

    static void requireBaseline(VerifiedCoordinatorCatalogBaseline baseline, long revision) {
        assertEquals(1, baseline.records().size());
        var catalog = CatalogCellVerifier.verify(baseline.records().get(0));
        assertEquals(CATALOG, catalog.name());
        assertEquals(INCARNATION, catalog.incarnation());
        assertEquals(revision, catalog.descriptorRevision());
        assertEquals("iceberg", catalog.provider());
        assertEquals(CatalogCellVerifier.CatalogState.ACTIVE, catalog.state());
        assertEquals(List.of(TENANT), catalog.tenants());
        var owner = catalog.nativeFormatOwner().orElseThrow();
        assertTrue(owner.internalMetaManaged());
        assertEquals(ByteString.copyFromUtf8("managed-iceberg"), owner.namespaceId());
    }

    record Publication(ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation, Instant deadline,
            SourceAuthorityMutationReceipt receipt) {}

    static List<Publication> verify(MetaClient coordinator, MetaClient worker, MetaRoute route, MetaClientConfig tls)
            throws Exception {
        var client = coordinator.managedIcebergCatalogAuthority(route);
        requireNamespaces(client, List.of());
        var intent = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2,
                new ManagedIcebergCatalogIntentCodec.CreateNamespace(NAMESPACE, PROPERTIES));
        Instant deadline = Instant.now().plus(LIMIT);
        var operation = ByteString.copyFromUtf8("managed-namespace-operation-00001");
        var result = client.mutate(intent, operation, deadline, MetaCallDeadline.start(deadline, LIMIT));
        assertEquals(1, assertInstanceOf(Committed.class, result, result::toString).receipt().namespaceRevision());
        var receipt = resolve(coordinator, route, intent, operation, deadline);
        assertEquals(operation, receipt.getOperationId());
        assertEquals(1, receipt.getManagedIcebergCatalog().getNamespaceRevision());
        var changed = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2,
                new ManagedIcebergCatalogIntentCodec.CreateNamespace("other", PROPERTIES));
        // Rebinding an existing operation fails identity checks before namespace CAS.
        var authority = coordinator.sourcePublicationAuthority(route);
        var rebound = authority.originalManagedIceberg(changed, operation, deadline);
        var rejected = authority.mutate(rebound, MetaCallDeadline.start(deadline, LIMIT));
        assertEquals(Reason.PERMISSION_DENIED,
                assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class, rejected).reason());
        requireStatusDenied(authority, rebound);
        var other = worker.sourcePublicationAuthority(route);
        requireStatusDenied(other, other.originalManagedIceberg(intent, operation, deadline));
        requireConflict(client, authority, intent, ByteString.copyFromUtf8("duplicate-namespace"), deadline);
        requireNamespaces(client, List.of(INITIAL));
        requireDenied(client, "ungranted");
        requireDenied(worker.managedIcebergCatalogAuthority(route), PRINCIPAL);
        var next = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2,
                new ManagedIcebergCatalogIntentCodec.CreateNamespace("recovered", PROPERTIES));
        var lost = LostPublicationReply.verify(tls, route, next, "lost-namespace-reply", 1);
        requireNamespaces(client, List.of(RECOVERED, INITIAL));
        var altered = verifyAlter(client, authority, tls, route);
        requireStatusDenied(other, other.originalManagedIceberg(
                altered.intent(), altered.operation(), altered.deadline()));
        var publications = List.of(new Publication(intent, operation, deadline, receipt), lost, altered);
        requirePersisted(coordinator, route, publications);
        return publications;
    }

    private static Publication verifyAlter(ManagedIcebergCatalogAuthorityClient client,
            SourcePublicationAuthorityClient authority, MetaClientConfig tls, MetaRoute route) throws Exception {
        var observed = requireObservation(read(client, PRINCIPAL, new NamespaceName(NAMESPACE)));
        assertEquals(List.of(INITIAL), observed);
        var current = observed.get(0);
        var intent = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2,
                new ManagedIcebergCatalogIntentCodec.AlterNamespace(current.namespace(), current.revision(),
                        Map.of("next", "三"), List.of("owner")));
        var altered = LostPublicationReply.verify(tls, route, intent, "lost-namespace-alter-reply", 2);
        requireNamespaces(client, List.of(RECOVERED, ALTERED));

        // A different operation based on the old observation must fail the revision check.
        var stale = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2,
                new ManagedIcebergCatalogIntentCodec.AlterNamespace(current.namespace(), current.revision(),
                        Map.of("owner", "stale"), List.of("next")));
        requireConflict(client, authority, stale, ByteString.copyFromUtf8("stale-namespace-alter"),
                Instant.now().plus(LIMIT));
        return altered;
    }

    private static void requireConflict(ManagedIcebergCatalogAuthorityClient client,
            SourcePublicationAuthorityClient authority, ManagedIcebergCatalogIntentCodec.Intent intent,
            ByteString operation, Instant deadline) {
        var conflict = client.mutate(intent, operation, deadline, MetaCallDeadline.start(deadline, LIMIT));
        assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Conflict.class, conflict, conflict::toString);
        // A rejected CAS wrote no success receipt. Absence only describes this read cut.
        var absent = authority.originalManagedIceberg(intent, operation, deadline);
        Instant statusDeadline = Instant.now().plus(LIMIT);
        assertInstanceOf(SourcePublicationAuthorityClient.Missing.class,
                authority.resolve(absent, statusDeadline, MetaCallDeadline.start(statusDeadline, LIMIT)));
    }

    private static void requireStatusDenied(SourcePublicationAuthorityClient authority,
            SourcePublicationAuthorityClient.OriginalCall original) {
        Instant deadline = Instant.now().plus(LIMIT);
        var result = authority.resolve(original, deadline, MetaCallDeadline.start(deadline, LIMIT));
        assertEquals(Reason.PERMISSION_DENIED,
                assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class, result, result::toString).reason());
    }

    private static SourceAuthorityMutationReceipt resolve(MetaClient coordinator, MetaRoute route,
            ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation, Instant deadline) {
        var publication = coordinator.sourcePublicationAuthority(route);
        var original = publication.originalManagedIceberg(intent, operation, deadline);
        Instant statusDeadline = Instant.now().plus(LIMIT);
        var result = publication.resolve(original, statusDeadline, MetaCallDeadline.start(statusDeadline, LIMIT));
        return assertInstanceOf(SourcePublicationAuthorityClient.Known.class, result, result::toString).receipt();
    }

    static void requirePersisted(MetaClient coordinator, MetaRoute route, List<Publication> originals) {
        for (var original : originals) {
            assertEquals(original.receipt(), resolve(coordinator, route, original.intent(),
                    original.operation(), original.deadline()));
        }
        requireNamespaces(coordinator.managedIcebergCatalogAuthority(route), List.of(RECOVERED, ALTERED));
    }

    static void verifyDrain(MetaClient coordinator, CoordinatorMembershipSession membership, MetaRoute route) {
        var client = coordinator.managedIcebergCatalogAuthority(route);
        requireNamespaces(client, List.of(RECOVERED, ALTERED));
        var authority = coordinator.sourcePublicationAuthority(route);
        var fence = membership.expectedPrivatePeerFence();
        var duringDrain = prepareWrites(client, authority, "draining");
        var afterRetirement = prepareWrites(client, authority, "retired");
        var draining = membership.beginDrain(Instant.now().plus(LIMIT));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING, draining.getLifecycle());
        assertEquals(fence, draining.getFence());
        requireDenied(client, PRINCIPAL);
        duringDrain.forEach(write -> requireWriteDenied(client, authority, write));
        var retired = membership.retire(Instant.now().plus(LIMIT));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, retired.getLifecycle());
        assertEquals(fence, retired.getFence());
        requireDenied(client, PRINCIPAL);
        afterRetirement.forEach(write -> requireWriteDenied(client, authority, write));
    }

    private record PendingWrite(ManagedIcebergCatalogIntentCodec.Intent intent,
            SourcePublicationAuthorityClient.OriginalCall original) {}

    private static List<PendingWrite> prepareWrites(ManagedIcebergCatalogAuthorityClient client,
            SourcePublicationAuthorityClient authority, String name) {
        var create = new ManagedIcebergCatalogIntentCodec.CreateNamespace(name, PROPERTIES);
        var alter = new ManagedIcebergCatalogIntentCodec.AlterNamespace(NAMESPACE, ALTERED.revision(),
                Map.of("owner", name), List.of("next"));
        return List.of(prepareWrite(client, authority, name, create),
                prepareWrite(client, authority, name + "-alter", alter));
    }

    private static PendingWrite prepareWrite(ManagedIcebergCatalogAuthorityClient client,
            SourcePublicationAuthorityClient authority, String name, ManagedIcebergCatalogIntentCodec.Action action) {
        var intent = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 2, action);
        var operation = ByteString.copyFromUtf8("managed-namespace-" + name);
        Instant deadline = Instant.now().plus(LIMIT);
        var original = authority.originalManagedIceberg(intent, operation, deadline);
        // The same authenticated Ready process can resolve this exact unused operation before the transition.
        var result = authority.resolve(original, deadline, MetaCallDeadline.start(deadline, LIMIT));
        var missing = assertInstanceOf(SourcePublicationAuthorityClient.Missing.class, result, result::toString);
        assertEquals(operation, missing.observation().getOperationId());
        assertEquals(original.originalIntentSha256(), missing.observation().getIntentSha256());
        return new PendingWrite(intent, original);
    }

    private static void requireWriteDenied(ManagedIcebergCatalogAuthorityClient client,
            SourcePublicationAuthorityClient authority, PendingWrite write) {
        var original = write.original();
        var deadline = original.originalDeadline();
        var result = client.mutate(write.intent(), original.operationId(), deadline,
                MetaCallDeadline.start(deadline, LIMIT));
        assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Denied.class, result, result::toString);
        // Resolve only. The other Ready Coordinator checks the exact original receipts and namespace roster.
        requireStatusDenied(authority, original);
    }

    private static void requireNamespaces(ManagedIcebergCatalogAuthorityClient client, List<Namespace> expected) {
        assertEquals(expected, requireObservation(read(client, PRINCIPAL, new ListNamespaces())));
    }

    private static List<Namespace> requireObservation(ReadResult result) {
        var observed = assertInstanceOf(Observation.class, result, result::toString);
        assertTrue(observed.expiresAt().isAfter(Instant.now()));
        assertTrue(observed.value().present());
        assertTrue(observed.value().tables().isEmpty());
        return observed.value().namespaces();
    }

    private static void requireDenied(ManagedIcebergCatalogAuthorityClient client, String principal) {
        var result = read(client, principal, new ListNamespaces());
        assertEquals(Reason.PERMISSION_DENIED, assertInstanceOf(ReadUnavailable.class, result).reason());
    }

    private static ReadResult read(ManagedIcebergCatalogAuthorityClient client, String principal, Query query) {
        Instant deadline = Instant.now().plus(LIMIT);
        return client.read(TENANT, principal, CATALOG, INCARNATION, 2, query,
                deadline, MetaCallDeadline.start(deadline, LIMIT));
    }
}
