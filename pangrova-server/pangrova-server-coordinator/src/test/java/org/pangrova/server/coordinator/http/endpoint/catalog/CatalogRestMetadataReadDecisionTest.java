package org.pangrova.server.coordinator.http.endpoint.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.TableNotFoundException;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.metadata.api.resolution.ResolvedTable;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.types.enums.PangrovaType;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** REST metadata reads must pass the one Meta-authorized decision before returning names, schema or existence. */
class CatalogRestMetadataReadDecisionTest {
    private static final UserIdentity USER = new UserIdentity("alice", java.util.Set.of(),
            Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    private static final CatalogDescriptor CATALOG = new CatalogDescriptor("lake", CatalogType.CONNECTOR,
            "iceberg", CatalogState.ACTIVE, Map.of("type", "hadoop"), "", java.util.Set.of("tenant-a"));
    private static final CatalogDescriptor PAIMON = new CatalogDescriptor("lake", CatalogType.CONNECTOR,
            "paimon", CatalogState.ACTIVE, Map.of("type", "meta", "warehouse", "s3://bucket/warehouse"),
            "", java.util.Set.of("tenant-a"), "inc", 2);
    private static final TableIdentity IDENTITY = new TableIdentity("ICEBERG",
            UUID.randomUUID().toString(), "s3://bucket/orders", "fingerprint");

    private final List<String> decisions = new ArrayList<>();
    private final List<String> resolutions = new ArrayList<>();
    private final List<TableIdentity> identities = new ArrayList<>();
    private Optional<CatalogMetadataReadAuthority.Declarations> declarations = Optional.empty();

    @Test
    void metadataOnlyOwnerServesListLoadAndExistenceWithoutOpeningAQuery() {
        var id = new TableIdentity("PAIMON", UUID.randomUUID().toString(), "s3://bucket/orders", "digest");
        declarations = Optional.of(new CatalogMetadataReadAuthority.Declarations() {
            @Override public List<String> visibleTables() {
                return List.of("orders");
            }

            @Override public CatalogMetadataReadAuthority.Declaration describe(String table) {
                if ("masked".equals(table)) throw new AuthorizationDeniedException("denied");
                var schema = new ConnectorTableMetadata(new SchemaTableName("raw", "orders"), List.of("id"),
                        List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of());
                return new CatalogMetadataReadAuthority.Declaration(schema, id, 1);
            }
        });
        var operation = operations("masked", "orders", "masked");
        String namespace = "lake\u001fraw";
        assertThat(operation.listNamespaces(actor(), "lake")).containsExactly(List.of("lake", "raw"));
        assertThat(operation.namespaceExists(actor(), namespace)).isTrue();
        assertThat(operation.namespaceExists(actor(), "lake\u001fhidden")).isFalse();
        assertThat(operation.getNamespace(actor(), namespace).properties()).isNull();
        assertThat(operation.listTables(actor(), namespace)).extracting(table -> table.name()).containsExactly("orders");
        var response = operation.loadTable(actor(), namespace, "orders");
        assertThat(response.metadata()).isNull();
        assertThat(response.metadataLocation()).isNull();
        assertThat(response.pangrovaMetadata().tableUuid()).isEqualTo(id.formatTableUuid());
        assertThat(response.pangrovaMetadata().location()).isEqualTo(id.location());
        assertThat(response.pangrovaMetadata().currentSchemaId()).isEqualTo(1);
        assertThat(response.pangrovaMetadata().schemas().get(0).fields().get(0).name()).isEqualTo("id");
        assertThat(operation.tableExists(actor(), namespace, "orders")).isTrue();
        assertThatThrownBy(() -> operation.tableExists(actor(), namespace, "masked"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> operation.loadTable(actor(), namespace, "other"))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> operation.loadTable(new CatalogRestOperations.Actor(USER, "other", sql -> {}),
                namespace, "orders")).isInstanceOf(AccessDeniedException.class);
        assertThat(resolutions).isEmpty();
    }

    @Test
    void allowedTableLoadBindsTheResolvedIdentityAfterTheVisibilityDecision() {
        var operation = operations("denied", "allowed");

        assertThat(operation.loadTable(actor(), "lake", "allowed")).isNotNull();
        assertThat(decisions).containsExactly("null", IDENTITY.toString());
        assertThat(identities).containsExactly(IDENTITY);
        assertThat(resolutions).containsExactly("allowed");
    }

    @Test
    void deniedTableIsNotReportedAsMissingAndNeverResolved() {
        var operation = operations("denied", "allowed");

        assertThatThrownBy(() -> operation.loadTable(actor(), "lake", "denied"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> operation.tableExists(actor(), "lake", "denied"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(resolutions).isEmpty();
    }

    @Test
    void absentTableStaysAbsentOnlyAfterTheVisibilityDecisionPassed() {
        var operation = operations("denied", "allowed");

        assertThat(operation.loadTable(actor(), "lake", "missing")).isNull();
        assertThat(operation.tableExists(actor(), "lake", "missing")).isFalse();
        assertThat(decisions).containsOnly("null");
    }

    @Test
    void listingOmitsHiddenAndFilteredNamesWithoutLeakingTheirCount() {
        var operation = operations("denied", "allowed", "hidden", "missing");

        var tables = operation.listTables(actor(), "lake");
        assertThat(tables).extracting(org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.TableIdentifier::name)
                .containsExactly("allowed");
    }

    @Test
    void stableTableIdentityIsRequiredBeforeSchemaOrPropertiesAreReturned() {
        var operation = operations("denied", "allowed-without-identity");

        assertThatThrownBy(() -> operation.loadTable(actor(), "lake", "allowed-without-identity"))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void schemaMetadataUsesTheSameDecision() {
        var operation = operations("denied", "allowed");

        assertThat(operation.getNamespace(actor(), "lake\u001fraw")).isNotNull();
        assertThat(decisions).containsExactly("schema:raw");
    }

    private CatalogRestOperations operations(String deniedTable, String... listedTables) {
        var tables = new java.util.LinkedHashMap<String, TableIdentity>();
        for (String name : listedTables) {
            tables.put(name, IDENTITY);
        }
        var metadata = (MetadataService) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{MetadataService.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getCatalogDescriptor" -> Optional.of(declarations.isPresent() ? PAIMON : CATALOG);
                    case "listDurableCatalogs" -> List.of("lake");
                    case "listSchemas", "schemaProperties" -> {
                        if (declarations.isPresent()) throw new AssertionError("Metadata cannot issue a data session");
                        if ("listSchemas".equals(method.getName())) yield List.of("raw");
                        yield Optional.of(Map.of("owner", "analytics"));
                    }
                    case "listTables" -> tables.keySet().stream()
                            .map(name -> new SchemaTableName("raw", name)).toList();
                    case "resolveTable" -> {
                        var ref = (QualifiedTableRef) args[1];
                        resolutions.add(ref.table());
                        if (!tables.containsKey(ref.table()) || "missing".equals(ref.table())) {
                            throw new TableNotFoundException("Table not found: " + ref);
                        }
                        Optional<TableIdentity> identity = "allowed-without-identity".equals(ref.table())
                                ? Optional.empty() : Optional.of(tables.get(ref.table()));
                        yield new ResolvedTable(ref, new ConnectorTableHandle() { },
                                new ConnectorTableMetadata(new SchemaTableName(ref.schema(), ref.table()),
                                        List.of("id"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                                        Map.of(), identity),
                                TableStatistics.UNKNOWN, OwnershipMode.MANAGED, Optional.of(UUID.randomUUID()),
                                Optional.of("v1"), 1L);
                    }
                    default -> throw new AssertionError("Unexpected MetadataService call: " + method.getName());
                });
        var access = (AccessControl) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{AccessControl.class, CatalogMetadataReadAuthority.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "visibleSchemas" -> {
                            if (declarations.isEmpty()) return Optional.empty();
                            assertThat(args[0]).isSameAs(USER);
                            assertThat(args[1]).isEqualTo("tenant-a");
                            assertThat(args[2]).isSameAs(PAIMON);
                            return Optional.of(List.of("raw"));
                        }
                        case "declarations" -> {
                            assertThat(args[0]).isSameAs(USER);
                            assertThat(args[1]).isEqualTo("tenant-a");
                            if (declarations.isPresent()) assertThat(args[3]).isEqualTo("raw");
                            return declarations;
                        }
                        case "requireMetadataRead" -> {
                            String table = (String) args[4];
                            TableIdentity identity = (TableIdentity) args[5];
                            if (table == null) {
                                if (args[3] != null) decisions.add("schema:" + args[3]);
                                return null;
                            }
                            decisions.add(String.valueOf(identity));
                            if (deniedTable.equals(table) && identity == null
                                    || "hidden".equals(table) && identity != null) {
                                throw new AuthorizationDeniedException("denied metadata read: " + table);
                            }
                            if (identity != null) identities.add(identity);
                            return null;
                        }
                        case "checkCanAccessCatalog", "checkCanShowSchemas", "checkCanShowTables",
                                "checkCanShowColumns", "checkCanAccessSchema" -> {
                            return null;
                        }
                        default -> throw new AssertionError("Unexpected AccessControl call: " + method.getName());
                    }
                });
        return new CatalogRestOperations(metadata, access);
    }

    private static CatalogRestOperations.Actor actor() {
        return new CatalogRestOperations.Actor(USER, "tenant-a", ignored -> { });
    }
}
