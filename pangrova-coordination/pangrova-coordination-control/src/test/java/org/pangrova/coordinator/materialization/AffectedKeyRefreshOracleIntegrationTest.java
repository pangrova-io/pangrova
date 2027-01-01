package org.pangrova.coordinator.materialization;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergPageSourceProvider;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.strategy.AffectedKeyRefreshStrategyFactory;
import org.pangrova.materialization.strategy.RefreshSql;
import org.pangrova.materialization.strategy.SnapshotCdcRefreshStrategyFactory;
import org.pangrova.types.enums.PangrovaType;

import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Real retained Iceberg reads and in-process Calcite execution of the generated
 * incremental query, compared to a fresh aggregate of the exact target.
 * No production Native execution or durable materialization publication is claimed.
 */
@Tag("integration")
class AffectedKeyRefreshOracleIntegrationTest {
    private static final String TENANT = "key-oracle";
    private static final String POLICY = "key-oracle-policy";
    private static final String GROUP = "group_key";
    private static final String QUOTED_GROUP = "y'quote";
    private static final ConnectorTransactionHandle TX = new ConnectorTransactionHandle() {};
    private static final Schema SCHEMA = new Schema(List.of(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, GROUP, Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get())), Set.of(1));
    private static final PartitionAlignment ALIGNMENT = new PartitionAlignment(PartitionAlignmentShape.AGGREGATE,
            List.of(new PartitionAlignment.Column(GROUP, "g", true)));
    private static final List<ColumnHandle> COLUMNS = List.of(
            new IcebergColumnHandle(1, "id", PangrovaType.BIGINT),
            new IcebergColumnHandle(2, GROUP, PangrovaType.VARCHAR),
            new IcebergColumnHandle(3, "amount", PangrovaType.BIGINT));

    @TempDir Path warehouse;

    @Test
    void independentlyReadRetainedTargetsAndCompareIncrementalWithFreshAggregate() throws Exception {
        verify(warehouse, ChangeSetMode.AFFECTED_KEY);
    }

    @Test
    void actualSnapshotCdcUsesTheChangedFileIntervalAndMatchesFreshAggregate() throws Exception {
        verify(warehouse, ChangeSetMode.CDC);
    }

    private static void verify(Path warehouse, ChangeSetMode mode) throws Exception {
        var settings = new java.util.Properties();
        settings.setProperty("unquotedCasing", "UNCHANGED");
        settings.setProperty("caseSensitive", "false");
        try (var db = new org.apache.calcite.jdbc.Driver().connect("jdbc:calcite:", settings)
                .unwrap(CalciteConnection.class)) {
            String name = "lake";
            String schema = "affected_" + UUID.randomUUID().toString().replace("-", "");
            var sdk = CatalogUtil.buildIcebergCatalog(name, Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                    new org.apache.hadoop.conf.Configuration());
            try {
                var fixture = new Fixture(db, sdk, new SourceRef("iceberg", name, schema, "events"), mode);
                scenario(fixture);
            } finally {
                if (sdk instanceof AutoCloseable closeable) closeable.close();
            }
        }
    }

    private static void scenario(Fixture fixture) throws Exception {
        var table = fixture.create();
        var a = write(table, 1, "x", 4);
        var b = write(table, 2, null, 8);
        var c = write(table, 3, QUOTED_GROUP, 7);
        var d = write(table, 4, "z", 2);
        table.newAppend().appendFile(a).appendFile(b).appendFile(c).appendFile(d).commit();
        var initial = fixture.pin();
        var base = fixture.full(initial, List.of(new Row(1, "x", 4), new Row(2, null, 8),
                new Row(3, QUOTED_GROUP, 7), new Row(4, "z", 2)));

        table.refresh();
        var movedFile = write(table, 1, QUOTED_GROUP, 5);
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, a.path().toString(), List.of(0L))).addRows(movedFile).commit();
        var moved = fixture.pin();
        table.refresh();
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, b.path().toString(), List.of(0L))).commit();
        var deleted = fixture.pin();

        // The selected moved target is deliberately older than the current catalog snapshot.
        var movedRows = List.of(new Row(1, QUOTED_GROUP, 5), new Row(2, null, 8),
                new Row(3, QUOTED_GROUP, 7), new Row(4, "z", 2));
        base = fixture.refresh(base, initial, moved, movedRows, List.of("x", QUOTED_GROUP));
        var remaining = List.of(new Row(1, QUOTED_GROUP, 5), new Row(3, QUOTED_GROUP, 7), new Row(4, "z", 2));
        base = fixture.refresh(base, moved, deleted, remaining, java.util.Arrays.asList((String) null));

        table.refresh();
        long before = table.currentSnapshot().snapshotId();
        IcebergCompactionExecutor.compact(table);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(before);
        var compacted = fixture.pin();
        base = fixture.refresh(base, deleted, compacted, remaining, List.of());

        table.refresh();
        table.newAppend().appendFile(write(table, 2, null, 9)).commit();
        var reinserted = fixture.pin();
        var finalRows = new ArrayList<>(remaining);
        finalRows.add(new Row(2, null, 9));
        fixture.refresh(base, compacted, reinserted, finalRows, java.util.Arrays.asList((String) null));
        assertThat(fixture.provider().capabilities(fixture.source()).supports(fixture.mode())).isTrue();
    }

    private record Row(long id, String group, long amount) {}

    private record Aggregate(String group, long count, long total) {}

    private record Selected(PinnedSource pin, ConnectorReadSelection read) {}

    private record Fixture(CalciteConnection db, Catalog sdk, SourceRef source, ChangeSetMode mode) {
        private SchemaPlus schema(String name) {
            return db.getRootSchema().getSubSchema(source.catalog()).getSubSchema(name);
        }

        private String events() {
            return RefreshSql.quote(source.catalog()) + "." + RefreshSql.quote(source.schema()) + ".events";
        }

        private String sql() {
            return "SELECT group_key AS g, COUNT(*) AS n, SUM(amount) AS total FROM " + events()
                    + " GROUP BY group_key";
        }

        private SourceProvider provider() {
            return new IcebergMaterializationSourceProvider(source.catalog(), sdk);
        }

        private IcebergMetadata metadata() {
            return new IcebergMetadata(sdk, source.catalog());
        }

        private ConnectorSession session() {
            return new ConnectorSession() {
                @Override public String getUser() { return "oracle"; }
                @Override public Optional<String> getCatalog() { return Optional.of(source.catalog()); }
                @Override public Optional<String> getSchema() { return Optional.of(source.schema()); }
                @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
                @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                    return Optional.empty();
                }
            };
        }

        Table create() throws SQLException {
            var root = db.getRootSchema().add(source.catalog(), new AbstractSchema());
            root.add(source.schema(), new AbstractSchema());
            root.add(InternalNamespace.SCHEMA_NAME, new AbstractSchema());
            ((SupportsNamespaces) sdk).createNamespace(Namespace.of(source.schema()));
            return sdk.createTable(TableIdentifier.of(source.schema(), source.table()), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        }

        Selected pin() {
            var metadata = metadata();
            var handle = metadata.getPhysicalTableHandle(session(), new SchemaTableName(source.schema(), source.table()));
            var read = metadata.bindRead(session(), handle);
            var observed = provider().describeExactSelected(source, TENANT, read, POLICY);
            return new Selected(provider().pin(source, TENANT, observed, UUID.randomUUID().toString()), read);
        }

        List<Row> read(Selected selected) {
            var splits = new IcebergSplitManager(source.catalog(), sdk, new IcebergExpressionToSubstrait());
            var pages = new IcebergPageSourceProvider(sdk);
            var splitSource = splits.getSplits(TX, session(), selected.read().handle(),
                    DynamicFilter.ALL, Constraint.EMPTY);
            List<Row> rows = new ArrayList<>();
            try {
                while (!splitSource.isFinished()) {
                    for (var split : splitSource.getNextBatch(64)) {
                        var pageSource = pages.createPageSource(TX, session(), split, selected.read().handle(),
                                COLUMNS, DynamicFilter.ALL);
                        try {
                            while (!pageSource.isFinished()) {
                                var page = pageSource.getNextPage();
                                if (page == null) continue;
                                for (var row : page.rows()) {
                                    rows.add(new Row((Long) row.getRaw("id"), (String) row.getRaw(GROUP),
                                            (Long) row.getRaw("amount")));
                                }
                            }
                        } finally {
                            pageSource.close();
                        }
                    }
                }
            } finally {
                splitSource.close();
            }
            return rows;
        }

        void load(Selected target, List<Row> expected) throws SQLException {
            var actual = read(target);
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            var schema = schema(source.schema());
            if (schema.getTable(source.table()) != null) assertThat(schema.removeTable(source.table())).isTrue();
            schema.add(source.table(), new Rows(false, actual.stream()
                    .map(row -> new Object[]{row.id(), row.group(), row.amount()}).toList()));
        }

        private void materialize(PhysicalTableRef table, String query) throws SQLException {
            var copy = aggregate(query).stream()
                    .map(row -> new Object[]{row.group(), row.count(), row.total()}).toList();
            schema(table.schema()).add(table.table(), new Rows(true, copy));
        }

        Generation full(Selected selected, List<Row> expected) throws SQLException {
            load(selected, expected);
            var table = candidate();
            materialize(table, sql());
            return generation(table, selected, Optional.empty(), RefreshKind.FULL, IncarnationId.random(), 1);
        }

        Generation refresh(Generation base, Selected previous, Selected target, List<Row> expected,
                List<String> affected) throws SQLException {
            load(target, expected);
            var change = mode == ChangeSetMode.CDC
                    ? provider().snapshotCdcChangeSet(previous.pin(), target.pin(), List.of(GROUP))
                    : provider().affectedKeyChangeSet(previous.pin(), target.pin(), List.of(GROUP));
            var proof = provider().verify(previous.pin(), target.pin(), change);
            assertThat(proof.complete()).isTrue();
            var membership = change.affectedKeys().orElseThrow();
            assertThat(membership.keys().stream().map(key -> key.values().get(0).canonical()).toList())
                    .containsExactlyInAnyOrderElementsOf(affected);
            var strategy = mode == ChangeSetMode.CDC
                    ? new SnapshotCdcRefreshStrategyFactory().create()
                    : new AffectedKeyRefreshStrategyFactory().create();
            var candidate = candidate();
            var def = definition();
            var vector = new SourceVector(Map.of(source, target.pin().snapshot()), base.sourceVector().canonicalVersion());
            var context = new RefreshContext(def, Optional.of(base), vector, candidate, Map.of(source, change),
                    Optional.of(proof), ALIGNMENT);
            assertThat(strategy.validate(context).compatible()).isTrue();
            var plan = strategy.plan(context);
            strategy.verify(plan, proof);
            var wrongProof = new ChangeProof(source, proof.fromToken(), proof.toToken(), proof.mode(),
                    "a".repeat(64), proof.strategyVersion(), proof.verifiedAt(), true);
            assertThat(strategy.validate(new RefreshContext(def, Optional.of(base), vector, candidate,
                    Map.of(source, change), Optional.of(wrongProof), ALIGNMENT)).compatible()).isFalse();
            assertThatThrownBy(() -> strategy.verify(plan, wrongProof)).hasMessageContaining("planned membership");
            assertThat(strategy.validate(new RefreshContext(def, Optional.of(base), vector, candidate,
                    Map.of(source, change), Optional.of(proof), PartitionAlignment.NONE)).compatible()).isFalse();
            assertThat(plan.kind()).isEqualTo(mode == ChangeSetMode.CDC
                    ? RefreshKind.INCREMENTAL_CDC : RefreshKind.INCREMENTAL_AFFECTED_KEY);
            assertThat(plan.canonicalSql()).contains(RefreshSql.qualified(base.physicalTable()));
            assertThat(plan.canonicalSql().contains("UNION ALL")).isEqualTo(!affected.isEmpty());
            var oldGeneration = aggregate("SELECT * FROM " + RefreshSql.qualified(base.physicalTable()));
            materialize(candidate, plan.canonicalSql());
            assertThat(aggregate("SELECT * FROM " + RefreshSql.qualified(candidate)))
                    .containsExactlyInAnyOrderElementsOf(aggregate(sql()));
            assertThat(aggregate("SELECT * FROM " + RefreshSql.qualified(base.physicalTable())))
                    .containsExactlyInAnyOrderElementsOf(oldGeneration);
            verifyIncompleteMembership(previous, target, change, membership);
            return generation(candidate, target, Optional.of(base.id()), plan.kind(), base.incarnation(), 1);
        }

        private void verifyIncompleteMembership(Selected previous, Selected target, ChangeSetPlan original,
                AffectedKeyMembership membership) {
            if (membership.keys().isEmpty()) return;
            var incomplete = new AffectedKeyMembership(membership.fields(), List.of());
            var changed = new ChangeSetPlan(source, previous.pin().snapshot(), target.pin().snapshot(),
                    mode, original.planFingerprint(), Instant.now(), List.of(),
                    Optional.of(incomplete));
            assertThatThrownBy(() -> provider().verify(previous.pin(), target.pin(), changed))
                    .hasMessageContaining("differs from the exact pinned plan");
        }

        private PhysicalTableRef candidate() {
            return new PhysicalTableRef(source.catalog(), InternalNamespace.SCHEMA_NAME,
                    InternalNamespace.candidateTableName(UUID.randomUUID().toString().replace("-", "")));
        }

        private DefinitionRevision definition() {
            return new DefinitionRevision(new MaterializationId(new TenantId(TENANT), QualifiedName.parse("db.oracle")),
                    1, sql(), new DefinitionFingerprint(sql(), "fixture-grouping-plan"), new OutputSchema(List.of(
                            new ColumnDefinition("g", "VARCHAR", true, 0),
                            new ColumnDefinition("n", "BIGINT", false, 1),
                            new ColumnDefinition("total", "DECIMAL", true, 2))),
                    Set.of(source), Set.of(), new PolicySnapshot(Map.of(source, POLICY)), SecurityMode.DEFINER,
                    new Principal("oracle"), Map.of(), Instant.now());
        }

        private Generation generation(PhysicalTableRef table, Selected selected, Optional<GenerationId> base,
                RefreshKind kind, IncarnationId incarnation, long version) {
            Instant now = Instant.now();
            // Oracle fixture models a published base over the successfully evaluated aggregate; no production commit.
            return Generation.candidate(GenerationId.random(), definition().object(), incarnation, 1,
                    AttemptId.random(), base, table, kind,
                    new SourceVector(Map.of(source, selected.pin().snapshot()), version), now)
                    .commit(new CommitEvidence("fixture-calcite", table.table(), "fixture-manifest", "1", now), now)
                    .publish(now);
        }

        private List<Aggregate> aggregate(String query) throws SQLException {
            List<Aggregate> rows = new ArrayList<>();
            try (var statement = db.createStatement(); var result = statement.executeQuery(query)) {
                while (result.next()) rows.add(new Aggregate(result.getString(1), result.getLong(2), result.getLong(3)));
            }
            return rows;
        }

    }

    private static final class Rows extends AbstractTable implements ScannableTable {
        private final boolean aggregated;
        private final List<Object[]> rows;

        Rows(boolean aggregated, List<Object[]> rows) {
            this.aggregated = aggregated;
            this.rows = rows;
        }

        @Override
        public Enumerable<Object[]> scan(DataContext context) {
            return Linq4j.asEnumerable(rows);
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory factory) {
            var schema = factory.builder();
            if (aggregated) {
                schema.add("g", SqlTypeName.VARCHAR).nullable(true)
                        .add("n", SqlTypeName.BIGINT).add("total", SqlTypeName.BIGINT);
            } else {
                schema.add("id", SqlTypeName.BIGINT).add(GROUP, SqlTypeName.VARCHAR).nullable(true)
                        .add("amount", SqlTypeName.BIGINT);
            }
            return schema.build();
        }
    }

    private static DataFile write(Table table, long id, String group, long amount) throws IOException {
        var record = GenericRecord.create(table.schema());
        record.setField("id", id);
        record.setField(GROUP, group);
        record.setField("amount", amount);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            writer.write(record);
        }
        return writer.toDataFile();
    }
}
