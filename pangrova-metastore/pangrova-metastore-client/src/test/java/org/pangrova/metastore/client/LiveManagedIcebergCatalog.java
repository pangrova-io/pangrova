package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Committed;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ListNamespaces;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Namespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Observation;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadResult;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadUnavailable;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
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
    private static final Duration LIMIT = Duration.ofSeconds(10);

    private LiveManagedIcebergCatalog() {}

    static List<Row> rows() throws IOException {
        var rows = new ArrayList<Row>();
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        rows.add(SourceBootstrapCodec.aclTenant(TENANT, true, List.of(), List.of()));
        rows.add(SourceBootstrapCodec.sessionTenantRoster(TENANT));
        // Rust generates the exact four original ACL records and the two catalog descriptors.
        try (var input = LiveManagedIcebergCatalog.class.getResourceAsStream("/bootstrap/managed-iceberg.hex")) {
            assertNotNull(input);
            var lines = new String(input.readAllBytes(), StandardCharsets.US_ASCII).lines().toList();
            assertEquals(6, lines.size());
            for (int index = 0; index < lines.size(); index++) {
                var pair = lines.get(index).split(" ");
                assertEquals(2, pair.length);
                rows.add(new Row(HexFormat.of().parseHex(pair[0]), HexFormat.of().parseHex(pair[1]),
                        index < 4 ? 1 : 6, index == 4));
            }
        }
        return List.copyOf(rows);
    }

    static void requireBaseline(VerifiedCoordinatorCatalogBaseline baseline) {
        assertEquals(1, baseline.records().size());
        var catalog = CatalogCellVerifier.verify(baseline.records().get(0));
        assertEquals(CATALOG, catalog.name());
        assertEquals(INCARNATION, catalog.incarnation());
        assertEquals(1, catalog.descriptorRevision());
        assertEquals("iceberg", catalog.provider());
        assertEquals(CatalogCellVerifier.CatalogState.ACTIVE, catalog.state());
        assertEquals(List.of(TENANT), catalog.tenants());
        var owner = catalog.nativeFormatOwner().orElseThrow();
        assertTrue(owner.internalMetaManaged());
        assertEquals(ByteString.copyFromUtf8("managed-iceberg"), owner.namespaceId());
    }

    static void verify(MetaClient coordinator, MetaClient worker, MetaRoute route) {
        var client = coordinator.managedIcebergCatalogAuthority(route);
        requireNamespaces(client, List.of());
        var intent = client.intent(TENANT, PRINCIPAL, CATALOG, INCARNATION, 1,
                new ManagedIcebergCatalogIntentCodec.CreateNamespace(NAMESPACE, PROPERTIES));
        Instant deadline = Instant.now().plus(LIMIT);
        var result = client.mutate(intent, deadline, MetaCallDeadline.start(deadline, LIMIT));
        assertEquals(1, assertInstanceOf(Committed.class, result, result::toString).receipt().namespaceRevision());
        requirePersisted(coordinator, route);
        requireDenied(client, "ungranted");
        requireDenied(worker.managedIcebergCatalogAuthority(route), PRINCIPAL);
    }

    static void requirePersisted(MetaClient coordinator, MetaRoute route) {
        requireNamespaces(coordinator.managedIcebergCatalogAuthority(route),
                List.of(new Namespace(NAMESPACE, PROPERTIES, 1)));
    }

    private static void requireNamespaces(ManagedIcebergCatalogAuthorityClient client, List<Namespace> expected) {
        var result = read(client, PRINCIPAL);
        var observed = assertInstanceOf(Observation.class, result, result::toString);
        assertTrue(observed.expiresAt().isAfter(Instant.now()));
        assertTrue(observed.value().present());
        assertEquals(expected, observed.value().namespaces());
        assertTrue(observed.value().tables().isEmpty());
    }

    private static void requireDenied(ManagedIcebergCatalogAuthorityClient client, String principal) {
        var result = read(client, principal);
        assertEquals(Reason.PERMISSION_DENIED, assertInstanceOf(ReadUnavailable.class, result).reason());
    }

    private static ReadResult read(ManagedIcebergCatalogAuthorityClient client, String principal) {
        Instant deadline = Instant.now().plus(LIMIT);
        return client.read(TENANT, principal, CATALOG, INCARNATION, 1, new ListNamespaces(),
                deadline, MetaCallDeadline.start(deadline, LIMIT));
    }
}
