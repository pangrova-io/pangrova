package org.pangrova.coordinator.indexing.ddl;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata.InvalidatedBtree;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceScalarIndexIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OfficialIndexPublicationExecutorTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "db", "documents");
    private static final UserIdentity USER = new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH);
    private static final TableIdentity IDENTITY = new TableIdentity("LANCE", "original-table",
            "s3://data/documents", "a".repeat(64));
    private static final SourceOfficialIndexIntent.Budget BUDGET =
            new SourceOfficialIndexIntent.Budget(8, 16, 1, 4, 28);

    @Test
    void formatIndexRequiresAnExactVersionAndRefusesUnimplementedOptions() {
        var table = new org.pangrova.parser.api.ast.Identifier(java.util.List.of("lake", "db", "documents"));
        var type = org.pangrova.indexing.api.enums.IndexType.BTREE;
        var fields = java.util.List.of("id");
        var valid = new org.pangrova.parser.api.ast.statement.CreateIndexStatement("by_id", table, fields,
                "BTREE", false, Map.of("storage", "format", "snapshot", "13"), false);
        assertThat(IndexDdlExecutor.formatSnapshot(valid, type, fields)).isEqualTo(13);
        assertThat(IndexDdlExecutor.formatSnapshot(valid.properties())).isEqualTo(13);
        var inverted = org.pangrova.indexing.api.enums.IndexType.INVERTED;
        var vector = org.pangrova.indexing.api.enums.IndexType.VECTOR;
        for (var index : java.util.List.of(inverted, vector)) {
            var ddl = new org.pangrova.parser.api.ast.statement.CreateIndexStatement("by_field", table, fields,
                    index.name(), false, valid.properties(), false);
            assertThat(IndexDdlExecutor.formatSnapshot(ddl, index, fields)).isEqualTo(13);
            assertThatThrownBy(() -> IndexDdlExecutor.formatSnapshot(ddl, index, java.util.List.of("a", "b")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var text = new SourceOfficialIndexIntent.Utf8Bm25();
        var embedding = new SourceOfficialIndexIntent.IvfFlatL2(384);
        OfficialIndexPublicationExecutor.requireIndexType(inverted, text);
        OfficialIndexPublicationExecutor.requireIndexType(vector, embedding);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requireIndexType(inverted, embedding))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requireIndexType(vector, text))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IndexDdlExecutor.formatSnapshot(valid,
                org.pangrova.indexing.api.enums.IndexType.BITMAP, fields)).isInstanceOf(IllegalArgumentException.class);
        for (var bad : java.util.List.of(Map.of("storage", "format"),
                Map.of("snapshot", "13"), Map.of("storage", "artifact", "snapshot", "13"),
                Map.of("storage", "format", "snapshot", "9223372036854775808"),
                Map.of("storage", "format", "snapshot", "01"), Map.of("storage", "format", "snapshot", "0"),
                Map.of("storage", "format", "snapshot", "1", "extra", "true"))) {
            assertThatThrownBy(() -> IndexDdlExecutor.formatSnapshot(bad))
                    .isInstanceOf(IllegalArgumentException.class);
            var invalid = new org.pangrova.parser.api.ast.statement.CreateIndexStatement("by_id", table, fields,
                    "BTREE", false, bad, false);
            assertThatThrownBy(() -> IndexDdlExecutor.formatSnapshot(invalid, type, fields))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void authorizationRetainsOnlyTheOriginalRawColumnAndTarget() {
        var calls = new ArrayList<String>();
        var packed = OfficialIndexPublicationExecutor.authorize(access(calls, false, false), USER, request());
        assertThat(DeferredAuthorizationScopeCodec.decode(packed))
                .isEqualTo(DeferredAuthorizationScope.raw(TABLE, Set.of("body"), TABLE));
        assertThat(calls).containsExactly("checkCanAlterTable", "checkCanSelectFromColumns",
                "getRowFilter", "getColumnMasks");
    }

    @Test
    void authorizationRejectsSourceRowAndColumnTransformations() {
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.authorize(
                access(new ArrayList<>(), true, false), USER, request())).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.authorize(
                access(new ArrayList<>(), false, true), USER, request())).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void requestCannotChangeTheCatalogDeployment() {
        assertThatThrownBy(() -> new OfficialIndexPublicationExecutor.Request(TABLE,
                new SourceCatalogDeployment("other", "incarnation", 3), IDENTITY, 10L, 5, "body",
                "bm25_body", new SourceOfficialIndexIntent.Utf8Bm25(), BUDGET))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void returnedReceiptMustBeTheExactCatalogSuccessorAndPhysicalSchema() {
        var accepted = snapshot("tenant", 11, "a".repeat(64), "b".repeat(64));
        assertThat(OfficialIndexPublicationExecutor.requirePublished(request(), "tenant", accepted)).isSameAs(accepted);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requirePublished(request(), "tenant",
                snapshot("tenant", 10, "a".repeat(64), "b".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requirePublished(request(), "tenant",
                snapshot("another", 11, "a".repeat(64), "b".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requirePublished(request(), "tenant",
                snapshot("tenant", 11, "c".repeat(64), "b".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requirePublished(request(), "tenant",
                snapshot("tenant", 11, "a".repeat(64), "")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void scalarPublicationUsesTheOriginalRawColumnAndExactSuccessorUnderItsSeparateBudget() {
        var scalar = new OfficialIndexPublicationExecutor.ScalarRequest(TABLE, request().deployment(), IDENTITY,
                10L, 5, "body", "btree_body",
                new org.pangrova.connector.api.metadata.SourceScalarIndexIntent.Budget(8, 16, 1, 4, 28));
        var scope = OfficialIndexPublicationExecutor.authorize(access(new ArrayList<>(), false, false), USER, scalar);
        assertThat(DeferredAuthorizationScopeCodec.decode(scope))
                .isEqualTo(DeferredAuthorizationScope.raw(TABLE, Set.of("body"), TABLE));
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.authorize(
                access(new ArrayList<>(), false, true), USER, scalar)).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.authorize(
                access(new ArrayList<>(), true, false), USER, scalar)).isInstanceOf(AccessDeniedException.class);
        var accepted = snapshot("tenant", 11, "a".repeat(64), "b".repeat(64));
        assertThat(OfficialIndexPublicationExecutor.requirePublished(scalar, "tenant", accepted)).isSameAs(accepted);
        assertThatThrownBy(() -> OfficialIndexPublicationExecutor.requirePublished(scalar, "tenant",
                snapshot("tenant", 12, "a".repeat(64), "b".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rebuildBindsTheExactInvalidatedSourceAndFieldEvenAfterANameIsReused() {
        var base = snapshot("tenant", 10, "a".repeat(64), "b".repeat(64));
        var source = SourceRetentionIdentity.from(base.reference());
        var original = new InvalidatedBtree(source, "by_id", 7, "id");
        var previous = base.table();
        var target = new SourceTableState(previous.key(), previous.tableId(), previous.datasetUri(),
                previous.generation(), 6, 11, previous.rows(), previous.schemaSha256(), new byte[] {2});
        var budget = new SourceScalarIndexIntent.Budget(8, 16, 1, 4, 28);
        java.util.function.Function<InvalidatedBtree, SourceScalarIndexIntent> propose = retired ->
                new SourceScalarIndexIntent("rebuild", base, target, 7, "id", "by_id",
                        org.pangrova.connector.api.enums.SourceScalarIndexKind.BTREE, budget, Optional.of(retired));
        assertThat(propose.apply(original).rebuild()).contains(original);
        var stale = new SourceRetentionIdentity(10, "e".repeat(64), source.manifestSha256(), source.schemaSha256());
        for (var retired : java.util.List.of(new InvalidatedBtree(stale, "by_id", 7, "id"),
                new InvalidatedBtree(source, "by_id", 8, "id"), new InvalidatedBtree(source, "by_id", 7, "ID"),
                new InvalidatedBtree(source, "other", 7, "id"))) {
            assertThatThrownBy(() -> propose.apply(retired)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("original invalidation");
        }
    }

    private static SourceSnapshot snapshot(String tenant, long version, String schema, String scope) {
        var schemaBytes = HexFormat.of().parseHex(schema);
        var key = new SourceTableKey(tenant, new SchemaTableName(TABLE.schema(), TABLE.table()));
        var state = new SourceTableState(key, IDENTITY.formatTableUuid(), IDENTITY.location(),
                1, 5, version, 1, schemaBytes, new byte[] {1});
        String membership = "d".repeat(64);
        var proof = new AcceptedSourceSnapshot(request().deployment(), tenant, state.tableId(), state.generation(),
                state.datasetUri(), version, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], schemaBytes, 8, "V2", membership, 3, scope);
        return new SourceSnapshot(state, proof);
    }

    private static OfficialIndexPublicationExecutor.Request request() {
        return new OfficialIndexPublicationExecutor.Request(TABLE,
                new SourceCatalogDeployment(TABLE.catalog(), "incarnation", 3), IDENTITY, 10L, 5, "body",
                "bm25_body", new SourceOfficialIndexIntent.Utf8Bm25(), BUDGET);
    }

    private static AccessControl access(List<String> calls, boolean filtered, boolean masked) {
        return (AccessControl) Proxy.newProxyInstance(AccessControl.class.getClassLoader(),
                new Class<?>[] {AccessControl.class}, (proxy, method, args) -> {
                    assertThat(args[0]).isSameAs(USER);
                    assertThat(args).startsWith(USER, TABLE.catalog(), TABLE.schema(), TABLE.table());
                    calls.add(method.getName());
                    return switch (method.getName()) {
                        case "checkCanAlterTable" -> null;
                        case "checkCanSelectFromColumns" -> {
                            assertThat(args[4]).isEqualTo(Set.of("body"));
                            yield null;
                        }
                        case "getRowFilter" -> filtered ? Optional.of("tenant = 'a'") : Optional.empty();
                        case "getColumnMasks" -> (TableColumnMasks) column -> {
                            assertThat(column).isEqualTo("body");
                            return masked ? Optional.of("NULL") : Optional.empty();
                        };
                        default -> throw new AssertionError("Unexpected permission evaluation: " + method.getName());
                    };
                });
    }
}
