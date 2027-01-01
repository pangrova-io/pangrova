package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.TableScan;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PlanningCatalogTest {
    private static final QualifiedTableName KEY = new QualifiedTableName("lake", "sales", "orders");
    private final Catalog catalog = new Catalog();
    private final ConnectorSession session = new PlanningConnectorSession("analyst", Optional.of("lake"),
            Optional.of("sales"), Map.of("tenant_id", "tenant", "queryId", "q"), Optional.of(catalog));

    @Test
    void onlySelectedWholeTableCountCanRunInOneOutputStage() {
        var selected = PlanningSnapshotSelectors.bind(session, Map.of("lake.sales.orders", 77L));
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner(selected),
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var query = compiler.compileToPlannedQuery("SELECT COUNT(*) FROM lake.sales.orders");
        var plan = compiler.fragmentQueryForCluster(query, 4, ignored -> 1, true);
        assertThat(plan.stages()).hasSize(1);
        var stage = plan.stages().get(0);
        assertThat(stage.taskType()).isEqualTo("OUTPUT");
        assertThat(stage.parallelism()).isOne();
        var wire = stage.fragment().compileStagePlan(compiler, query.columnNames()).plan();
        var count = wire.getRelations(0).getRoot().getInput().getAggregate();
        assertThat(count.getInput().getRead().getNamedTable().getNamesList())
                .containsExactly("lake", "sales", "orders");
        assertThat(count.getMeasures(0).getMeasure().getArguments(0).getValue().getLiteral().getBoolean()).isTrue();
        for (String sql : List.of("SELECT COUNT(*) FROM lake.sales.orders WHERE id > 0",
                "SELECT COUNT(DISTINCT id) FROM lake.sales.orders", "SELECT SUM(id) FROM lake.sales.orders")) {
            var other = compiler.compileToPlannedQuery(sql);
            assertThat(compiler.fragmentQueryForCluster(other, 4, ignored -> 1, true).stages())
                    .as(sql).hasSizeGreaterThan(1);
        }
    }

    @Test
    void selectedQualityCountAndSamplesUseTheSameSingleWholeFileScan() {
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner(session),
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var counts = "SELECT COUNT(*) AS total_rows, COUNT(CASE WHEN id > 0 IS NOT TRUE THEN 1 ELSE NULL END)"
                + " AS failed_rows FROM lake.sales.orders";
        var samples = "SELECT * FROM lake.sales.orders WHERE id > 0 IS NOT TRUE LIMIT 10";
        for (var sql : List.of(counts, samples)) {
            var query = compiler.compileToPlannedQuery(sql);
            var plan = compiler.fragmentQueryForCluster(query, 4, ignored -> 1, true);
            assertThat(plan.stages()).hasSize(1);
            var stage = plan.stages().get(0);
            assertThat(stage.taskType()).isEqualTo("OUTPUT");
            assertThat(stage.parallelism()).isOne();
            var wire = stage.fragment().compileStagePlan(compiler, query.columnNames()).plan();
            var input = wire.getRelations(0).getRoot().getInput();
            if (sql.equals(counts)) {
                assertThat(input.getAggregate().getMeasuresCount()).isEqualTo(2);
                assertThat(input.getAggregate().getInput().getProject().getInput().hasRead()).isTrue();
            } else {
                assertThat(input.getFetch().getCountExpr().getLiteral().getI64()).isEqualTo(10);
                assertThat(input.getFetch().getInput().getFilter().getInput().hasRead()).isTrue();
            }
        }
        for (var sql : List.of(counts.replace("THEN 1", "THEN 2"), samples.replace("LIMIT 10", "LIMIT 11"))) {
            var query = compiler.compileToPlannedQuery(sql);
            assertThat(compiler.fragmentQueryForCluster(query, 4, ignored -> 1, true).stages()).hasSizeGreaterThan(1);
        }
    }

    @Test
    void plansCountAgainstOneSignedSelectionWithoutRequiringListingPrivileges() {
        var selected = PlanningSnapshotSelectors.bind(session, Map.of("lake.sales.orders", 77L));
        var planner = planner(selected);
        var result = planner.planForPolicyApplication("SELECT COUNT(*) FROM lake.sales.orders WHERE id > 0");
        var scans = new ArrayList<MetadataResolvedTable>();
        new RelVisitor() {
            @Override public void visit(RelNode node, int ordinal, RelNode parent) {
                if (node instanceof TableScan scan) scans.add(scan.getTable().unwrap(MetadataResolvedTable.class));
                super.visit(node, ordinal, parent);
            }
        }.go(result.plan());
        assertThat(scans).hasSize(1);
        var table = scans.get(0);
        var relation = table.relationAuthority().orElseThrow();
        assertThat(relation.base()).isEqualTo(KEY);
        assertThat(relation.relation()).isEqualTo(PlanningRelationAuthority.physical(KEY).relation());
        var selectedRead = relation.selected().orElseThrow();
        assertThat(selectedRead.name()).isEqualTo(KEY);
        assertThat(selectedRead.snapshot()).isEqualTo(77);
        assertThat(selectedRead.identity()).isEqualTo(catalog.result.schemaIdentity().orElseThrow().tableIdentity());
        assertThat(table.selectedReadBinding()).containsSame(catalog.result);
        planner.planForPolicyApplication("SELECT id FROM orders");
        assertThat(catalog.calls).containsExactly(KEY);
        assertThat(catalog.requested).isEqualTo(OptionalLong.of(77));
        catalog.closed = true;
        assertThatThrownBy(table::selectedReadBinding).hasMessage("owner closed");
    }

    @Test
    void deniedNamespaceAndUnknownTableDoNotProduceDeclarations() {
        var planner = new PangrovaPlanner(MetadataSchemaBuilder.buildPlanningRoot(session, catalog));
        assertThatThrownBy(() -> planner.planForPolicyApplication("SELECT id FROM lake.private_data.orders"))
                .isInstanceOf(RuntimeException.class);
        assertThat(catalog.calls).isEmpty();
        assertThatThrownBy(() -> planner.planForPolicyApplication("SELECT id FROM lake.sales.missing"))
                .isInstanceOf(RuntimeException.class);
        assertThat(catalog.calls).containsExactly(new QualifiedTableName("lake", "sales", "missing"));
    }

    @Test
    void rejectsSnapshotDriftAndSameNameRecreationWithinAnExactScope() {
        var selected = PlanningSnapshotSelectors.bind(session, Map.of("lake.sales.orders", 76L));
        assertThatThrownBy(() -> new PlanningTableResolver(selected, catalog).resolve(KEY))
                .hasMessageContaining("requested physical read");
        var exact = PlanningSnapshotSelectors.bindExactSources(session, Map.of("lake.sales.orders", 77L),
                Map.of(KEY, selected("00000000-0000-0000-0000-000000000002")), Map.of());
        var bindings = new PlanningTableResolver(exact, catalog);
        assertThat(bindings.resolve(new QualifiedTableName("lake", "sales", "other"))).isNull();
        assertThatThrownBy(() -> bindings.resolve(KEY)).hasMessageContaining("identity changed");
        assertThat(catalog.calls).containsExactly(KEY, KEY);
    }

    @Test
    void retainedFileNeedsItsExactQueryFieldAndProviderSelection() {
        record Pin(String queryId, String column) implements ConnectorTableHandle, SelectedTableRead.RetainedFilePin {
            @Override public Optional<TableIdentity> tableIdentity() {
                return Optional.of(new TableIdentity("LANCE", "00000000-0000-0000-0000-000000000001",
                        "s3://bucket/orders", "schema_v1"));
            }
        }
        var pin = new Pin("q", "picture");
        var field = new ConnectorTableMetadata.Column("picture", PangrovaType.STRUCT, OptionalInt.empty(),
                org.pangrova.types.mapping.PangrovaTypeConverter.fromSqlTypeName("FILE"));
        var declaration = new ConnectorTableMetadata(new SchemaTableName("sales", "orders"), List.of("picture"),
                List.of(field), Map.of("pangrova.file.column.picture", "true", "pangrova.file.storage.picture", "MANAGED"));
        var file = new ConnectorReadSelection(pin, new ConnectorTableReadMetadata(declaration, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(77), "manifest",
                Optional.empty(), Optional.empty(), Optional.empty());
        java.util.function.Function<ConnectorReadSelection, ConnectorSession> bind = original ->
                PlanningSnapshotSelectors.bindExactSources(session, Map.of("lake.sales.orders", 77L),
                        Map.of(KEY, original), Map.of());
        var selected = bind.apply(file);
        catalog.result = file;
        assertThat(new PlanningTableResolver(selected, catalog).resolve(KEY).selectedReadBinding()).containsSame(file);
        for (var other : List.of(new Pin("other", "picture"), new Pin("q", "another"))) {
            assertThatThrownBy(() -> PlanningSnapshotSelectors.retainedFile(bind.apply(file.withHandle(other)), KEY))
                    .isInstanceOf(SecurityException.class);
        }
        // Equal values do not prove that the catalog returned the original issued selection.
        catalog.result = file.withHandle(new Pin("q", "picture"));
        assertThatThrownBy(() -> new PlanningTableResolver(selected, catalog).resolve(KEY))
                .hasMessageContaining("Changed FILE policy selection");
        assertThatThrownBy(() -> new PlanningTableResolver(session, catalog).resolve(KEY))
                .hasMessageContaining("requested physical read");
    }

    @Test
    void unpublishedInsertHasNoPhysicalReadBindingAndCannotReplaceAnExactSelection() {
        catalog.insert = catalog.result.declaration().requireExactDeclaration();
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner(session),
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var plan = compiler.compileToPlannedQuery("INSERT INTO lake.sales.orders VALUES (1)");
        assertThat(plan.dmlWriteTarget().orElseThrow().declaration().orElseThrow().table()).isEqualTo(KEY);
        var resolver = new PlanningTableResolver(session, catalog);
        assertThat(resolver.resolve(KEY).selectedReadBinding()).isEmpty();
        assertThat(catalog.calls).isEmpty();
        assertThatThrownBy(() -> resolver.resolve(new QualifiedTableName("lake", "sales", "other")))
                .hasMessageContaining("changed target");
        var exact = PlanningSnapshotSelectors.bind(session, Map.of("lake.sales.orders", 77L));
        assertThat(new PlanningTableResolver(exact, catalog).resolve(KEY).selectedReadBinding())
                .contains(catalog.result);
        assertThat(catalog.calls).containsExactly(KEY);
        catalog.closed = true;
        assertThatThrownBy(() -> resolver.resolve(KEY)).hasMessageContaining("owner closed");
    }

    private PangrovaPlanner planner(ConnectorSession bound) {
        return new PangrovaPlanner(MetadataSchemaBuilder.buildPlanningRoot(bound, catalog), List.of("lake", "sales"));
    }

    private static ConnectorReadSelection selected(String uuid) {
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.of(1)));
        var metadata = new ConnectorTableMetadata(new SchemaTableName("sales", "orders"),
                List.of("id"), columns, Map.of());
        var identity = new TableIdentity(ConnectorFormat.ICEBERG.formatName(), uuid, "s3://bucket/orders", "schema_v1");
        var schema = new ConnectorReadSchemaIdentity(identity, "main", columns, FieldIdStability.SELECTED_SOURCE);
        return new ConnectorReadSelection(new ConnectorTableHandle() {},
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(77), "evidence", Optional.of(schema), Optional.empty(),
                Optional.of(new PhysicalSourceOwner("a".repeat(64))));
    }

    private static final class Catalog implements PlanningCatalog, ConnectorQueryAuthority {
        private ConnectorReadSelection result = selected("00000000-0000-0000-0000-000000000001");
        private final List<QualifiedTableName> calls = new ArrayList<>();
        private OptionalLong requested;
        private boolean closed;
        private ConnectorTableMetadata insert;

        @Override public Optional<ConnectorTableMetadata> unpublishedInsert(QualifiedTableName table) {
            return Optional.ofNullable(insert);
        }

        @Override public String queryId() { return "q"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() { throw new AssertionError(); }
        @Override public ConnectorQueryOperation enterOperation() { throw new AssertionError(); }
        @Override public List<String> catalogs() { return List.of(); }
        @Override public boolean hasCatalog(String name) { return KEY.catalog().equals(name); }
        @Override public List<String> schemas(String name) { return List.of(); }
        @Override public boolean hasSchema(String name, String schema) { return KEY.schema().equals(schema); }
        @Override public List<String> tables(String name, String schema) { return List.of(); }

        @Override
        public Optional<Selection> select(QualifiedTableName table, OptionalLong snapshot) {
            calls.add(table);
            requested = snapshot;
            if (!table.equals(KEY)) return Optional.empty();
            var file = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                    "ab".repeat(32), "orders/v1.json", "v1", 64);
            var proof = new SelectedTableRead("tenant", "analyst", 1,
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "inc", 3),
                    table, PlanningSnapshotSelectors.requireExactTableIdentity(result), 4, 77, "cd".repeat(32),
                    new org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt(
                            "s3://bucket/orders/v1.json", file, "ef".repeat(32)),
                    result.handle() instanceof SelectedTableRead.RetainedFilePin pin ? Optional.of(pin) : Optional.empty());
            return Optional.of(new Selection(result, proof));
        }

        @Override
        public void requireLive(String name) {
            if (closed) throw new IllegalStateException("owner closed");
        }
    }
}
