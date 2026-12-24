package org.pangrova.planner.metadata.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.table.api.ownership.TableReadAuthority;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the original planner scope and no legacy metadata lookup, independently of catalog providers. */
class PlanningScopedIndexMetadataTest {
    private static final ConnectorSession DEFAULT = new PlanningConnectorSession("owner", Optional.of("first"),
            Optional.of("initial"), Map.of("tenant_id", "tenant"), Optional.empty());
    private static final QualifiedTableName SELECTED = new QualifiedTableName("second", "actual", "rows");

    @Test
    void crossCatalogSnapshotMetadataUsesExactAuthenticatedTableScope() {
        var fixture = new Lookup(true);
        var resolver = new PlanningReadBindingResolver(fixture, DEFAULT);
        assertThat(resolver.snapshotAwareMetadata(SELECTED)).hasValueSatisfying(
                metadata -> assertThat(metadata).isSameAs(fixture.snapshot));
        assertThat(fixture.calls).containsExactly("catalog", "scope", "snapshot");
    }

    @Test
    void absentScopedSupportNeverCallsUnscopedMetadata() {
        var fixture = new Lookup(false);
        assertThat(new PlanningReadBindingResolver(fixture, DEFAULT).snapshotAwareMetadata(SELECTED)).isEmpty();
        assertThat(fixture.calls).containsExactly("catalog", "scope");
    }

    private static final class Lookup implements CatalogReadAccess {
        private final boolean available;
        private final List<String> calls = new ArrayList<>();
        private final SnapshotAwareMetadata snapshot = (SnapshotAwareMetadata) Proxy.newProxyInstance(
                SnapshotAwareMetadata.class.getClassLoader(), new Class<?>[]{SnapshotAwareMetadata.class},
                (proxy, method, args) -> { throw new AssertionError(method); });

        private Lookup(boolean available) { this.available = available; }

        @Override public CatalogHandle getCatalog(String name) { throw new AssertionError("Unscoped catalog"); }
        @Override public TableReadAuthority tableControl() { throw new AssertionError("No physical mutation"); }

        @Override public ConnectorMetadata metadataForQuery(String catalog, ConnectorSession session) {
            calls.add("catalog");
            assertThat(catalog).isEqualTo(SELECTED.catalog());
            assertThat(session.getCatalog()).contains(SELECTED.catalog());
            assertThat(session.getSchema()).contains(SELECTED.schema());
            assertThat(session.getUser()).isEqualTo(DEFAULT.getUser());
            assertThat(session.getProperties()).containsEntry("tenant_id", "tenant");
            var support = new ConnectorIndexCapabilities() {
                @Override public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(String schema, String table) {
                    calls.add("snapshot");
                    assertThat(schema).isEqualTo(SELECTED.schema());
                    assertThat(table).isEqualTo(SELECTED.table());
                    return Optional.of(snapshot);
                }
            };
            return (ConnectorMetadata) Proxy.newProxyInstance(ConnectorMetadata.class.getClassLoader(),
                    new Class<?>[]{ConnectorMetadata.class}, (proxy, method, args) -> {
                        if (!method.getName().equals("getScopedIndexSupport")) throw new AssertionError(method);
                        calls.add("scope");
                        assertThat(args[0]).isSameAs(session);
                        return available ? Optional.of(support) : Optional.empty();
                    });
        }
    }
}
