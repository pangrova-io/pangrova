package org.pangrova.planner.metadata.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.exception.MetadataResolutionException;
import org.pangrova.table.api.ownership.TableReadAuthority;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual resolver ordering, not database, authentication or Native admission. */
class PlanningExternalIcebergDiscoveryTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "db", "table");
    private static final ConnectorSession SESSION = new PlanningConnectorSession("alice", Optional.of("lake"),
            Optional.of("db"), Map.of("tenant_id", "tenant"), Optional.empty());

    @Test
    void recognizedReadOnlyRegistrationNeverFallsThroughToOrdinaryMetadata() {
        var fixture = new CatalogLookup(Optional.of(frozen()));
        var resolver = resolver(fixture, (session, key) -> {
            assertThat(key).isEqualTo(TABLE);
            assertThat(session.getUser()).isEqualTo("alice");
            fixture.calls.add("select");
        });
        assertThatThrownBy(() -> resolver.resolve("lake", "db", "table"))
                .isInstanceOf(MetadataResolutionException.class)
                .hasRootCauseMessage("External Iceberg requires its qualified original planning route");
        assertThat(fixture.calls).containsExactly("select", "hint", "select", "table-control");
    }

    @Test
    void calciteExactLookupEntersFrozenAdmissionWithoutAnOrdinaryTable() {
        var fixture = new CatalogLookup(Optional.of(frozen()));
        var resolver = resolver(fixture, (session, key) -> fixture.calls.add("select"));
        assertThatThrownBy(() -> resolver.discoverExactSpelling(TABLE))
                .isInstanceOf(MetadataResolutionException.class)
                .hasRootCauseMessage("External Iceberg requires its qualified original planning route");
        assertThat(fixture.calls).containsExactly("select", "hint", "select", "table-control");
    }

    @Test
    void deniedSelectNeverObservesRegistrationOrServingMetadata() {
        var fixture = new CatalogLookup(Optional.of(frozen()));
        var resolver = resolver(fixture, (session, key) -> {
            fixture.calls.add("select");
            throw new SecurityException("Original SELECT denied");
        });
        assertThatThrownBy(() -> resolver.resolve("lake", "db", "table"))
                .isInstanceOf(MetadataResolutionException.class).hasRootCauseMessage("Original SELECT denied");
        assertThat(fixture.calls).containsExactly("select");
    }

    @Test
    void absentHintKeepsOrdinaryDiscovery() {
        var fixture = new CatalogLookup(Optional.empty());
        assertThat(resolver(fixture, (session, key) -> fixture.calls.add("select"))
                .resolve("lake", "db", "table")).isEmpty();
        assertThat(fixture.calls).containsExactly("select", "hint", "table-control", "metadata",
                "ordinary-discovery", "table-control");
    }

    @Test
    void frozenDeclarationRetainsTheOriginalRegistrationEvenAtTheSameSnapshotNumber() {
        var original = frozen();
        var table = new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata(
                original.key().table(), List.of(), List.of(), Map.of());
        var declaration = new org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata(
                table, org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT);
        var selected = new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(
                new org.pangrova.connector.api.metadata.table.ConnectorTableHandle() { },
                declaration, org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN,
                org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT, OptionalLong.of(original.snapshot()),
                "iceberg-external-v161:" + original.registrationSha256() + ":physical",
                Optional.empty(), Optional.empty(), Optional.empty());
        PlanningReadBindingResolver.requireFrozenExternalSelection(selected, original);
        var replacement = new ExternalIcebergReadSnapshot(original.deployment(), original.key(),
                "new-registration", original.tableUuid(), original.tableRoot(), original.metadataUri(),
                original.snapshot(), original.sequence(), original.storageScopeSha256(), "d".repeat(64),
                original.members());
        assertThatThrownBy(() -> PlanningReadBindingResolver.requireFrozenExternalSelection(selected, replacement))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("External Iceberg declaration differs from the frozen V161 source");
    }

    private static PlanningReadBindingResolver resolver(CatalogLookup catalogs, SelectCheck authorize) {
        return new PlanningReadBindingResolver(catalogs, PlanningSnapshotSelectors.withExternalSelectCheck(
                SESSION, authorize));
    }

    private static ExternalIcebergReadSnapshot frozen() {
        String root = "oss://bucket/external/table";
        String uri = root + "/metadata/v1.json";
        String scope = "a".repeat(64);
        var metadata = new MetadataReceipt(uri,
                new ExactObjectRevision(StorageType.OSS, scope, "external/table/metadata/v1.json", "v1", 2),
                "b".repeat(64));
        return new ExternalIcebergReadSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "table")), "registration",
                UUID.fromString("a823be24-a16f-4f9a-b06c-e7b0252d8761"), root, uri, 11, 2,
                scope, "c".repeat(64), List.of(metadata));
    }

    private static final class CatalogLookup implements CatalogReadAccess {
        private final Optional<ExternalIcebergReadSnapshot> hint;
        private final List<String> calls = new ArrayList<>();

        private CatalogLookup(Optional<ExternalIcebergReadSnapshot> hint) { this.hint = hint; }

        @Override public CatalogHandle getCatalog(String name) { throw new AssertionError("Unexpected catalog"); }

        @Override public Optional<ExternalIcebergReadSnapshot> externalIcebergHint(
                QualifiedTableName key, ConnectorSession session, SelectCheck check) {
            check.require(session, key);
            calls.add("hint");
            return hint;
        }

        @Override public ConnectorMetadata metadataForQuery(String catalog, ConnectorSession session) {
            calls.add("metadata");
            return (ConnectorMetadata) Proxy.newProxyInstance(ConnectorMetadata.class.getClassLoader(),
                    new Class<?>[] {ConnectorMetadata.class}, (proxy, method, args) -> {
                        if (!"discoverRelation".equals(method.getName())) {
                            throw new AssertionError("Unexpected ordinary metadata operation " + method.getName());
                        }
                        calls.add("ordinary-discovery");
                        return null;
                    });
        }

        @Override public TableReadAuthority tableControl() {
            calls.add("table-control");
            return (TableReadAuthority) Proxy.newProxyInstance(TableReadAuthority.class.getClassLoader(),
                    new Class<?>[] {TableReadAuthority.class}, (proxy, method, args) -> {
                        if (!"enabled".equals(method.getName())) {
                            throw new AssertionError("Unexpected table ownership operation " + method.getName());
                        }
                        return false;
                    });
        }
    }
}
