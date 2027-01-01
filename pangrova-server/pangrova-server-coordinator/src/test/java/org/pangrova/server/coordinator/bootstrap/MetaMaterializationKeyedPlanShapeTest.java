package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import io.substrait.proto.SetRel;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationIntervalClient.Request;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.catalog.MaterializationAffectedKeyPredicate;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership.Scalar;
import org.pangrova.protocol.catalog.MaterializationIntervalTaskContract;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real planner keyed refresh SQL through the actual protocol task contracts. */
class MetaMaterializationKeyedPlanShapeTest {
    private static final UUID GENERATION = new UUID(5, 9);
    private static final UUID SOURCE = new UUID(3, 4);
    private static final String BASE_TABLE = "__pangrova_mat_" + GENERATION.toString().replace("-", "");

    private static final List<ConnectorTableMetadata.Column> INPUT = List.of(
            column(1, "region", PangrovaType.VARCHAR), column(2, "amount", PangrovaType.BIGINT));
    private static final List<ConnectorTableMetadata.Column> OUTPUT = List.of(
            column(4, "region", PangrovaType.VARCHAR), column(5, "total", PangrovaType.BIGINT));

    private static ConnectorTableMetadata.Column column(int id, String name, PangrovaType type) {
        return new ConnectorTableMetadata.Column(name, type, java.util.OptionalInt.of(id));
    }

    private static Request request(ChangeSetMode mode, MaterializationGroupedMembership grouped) {
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor("refresh", "coord", "inc", 3,
                java.time.Instant.ofEpochSecond(1), java.time.Instant.ofEpochSecond(200));
        return new Request(new DdlOwner(anchor, "19".repeat(32), 1), "21".repeat(32),
                new Scope("tenant", "alice", 1, 5), new Name("lake", "sales", "totals"),
                "lake-1", 2, new UUID(1, 2), true, new Source(new Name("lake", "sales", "orders"), "lake-1", SOURCE),
                2, 3, "26".repeat(32), mode, GENERATION, "31".repeat(32), 17, 23, 8, "51".repeat(32), grouped);
    }

    private static MetaMaterializationProjection.Grouped projection(Query query) {
        return MetaMaterializationProjection.grouped(query, INPUT,
                List.of(new IcebergInputReader.Column(1, "region", true, Optional.empty(), Map.of()),
                        new IcebergInputReader.Column(2, "amount", true, Optional.empty(), Map.of())));
    }

    @Test
    void frozenRequestRejectsReboundSourceAndIncompatibleBaseBeforeWriting() {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse("SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        var grouped = MaterializationGroupedMembership.create(ChangeSetMode.CDC, GENERATION, 17, 23,
                "tenant", "lake", "sales", "orders", SOURCE,
                List.of(new Field(1, "region", Scalar.STRING)), List.of(List.of("eu")));
        var request = request(ChangeSetMode.CDC, grouped);
        var projection = projection(query);
        var renamed = (Query) parser.parse("SELECT region, SUM(amount) AS total FROM lake.sales.other GROUP BY region");
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.prepare(request, renamed, projection, INPUT, OUTPUT, grouped))
                .isInstanceOf(SecurityException.class);
        for (var invalid : List.of(column(9, "region", PangrovaType.VARCHAR),
                column(1, "region", PangrovaType.INTEGER))) {
            assertThatThrownBy(() -> MetaMaterializationKeyedQuery.prepare(request, query, projection,
                    List.of(invalid, INPUT.get(1)), OUTPUT, grouped)).isInstanceOf(SecurityException.class);
        }
        for (var invalid : List.of(List.of(OUTPUT.get(1), OUTPUT.get(0)),
                List.of(OUTPUT.get(0), column(5, "total", PangrovaType.INTEGER)))) {
            assertThatThrownBy(() -> MetaMaterializationKeyedQuery.prepare(request, query, projection,
                    INPUT, invalid, grouped)).isInstanceOf(SecurityException.class);
        }
        var changed = MaterializationGroupedMembership.create(ChangeSetMode.CDC, GENERATION, 17, 23,
                "tenant", "lake", "sales", "orders", SOURCE,
                List.of(new Field(1, "region", Scalar.STRING)), List.of(List.of("jp")));
        assertThatThrownBy(() -> MetaMaterializationKeyedQuery.prepare(request, query, projection, INPUT, OUTPUT, changed))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void provenEmptyIntervalStillCarriesBothPhysicalReadsAndExactComplementaryFilters() throws Exception {
        var query = (Query) new AntlrSqlParser().parse(
                "SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        for (var mode : List.of(ChangeSetMode.CDC, ChangeSetMode.AFFECTED_KEY)) {
            var fields = List.of(new Field(1, "region", Scalar.STRING));
            var empty = MaterializationGroupedMembership.create(mode, GENERATION, 17, 23,
                    "tenant", "lake", "sales", "orders", SOURCE, fields, List.of());
            var sql = new AstPrinter().print(MetaMaterializationKeyedQuery.prepare(
                    request(mode, empty), query, projection(query), INPUT, OUTPUT, empty));
            var planned = new PangrovaPlanner(schema(), List.of("lake", "sales")).planDefinition(sql);
            var converted = new SubstraitConverter().convertWithResult(planned.plan(), planned.preOptimizationColumnNames());
            var proto = Plan.parseFrom(new SubstraitPlanSerializer().toProto(converted.plan()).toByteArray());
            var roles = MaterializationIntervalTaskContract.roles(keyedTask(proto));
            MaterializationIntervalTaskContract.requireKeyedPlan(roles, mode, empty);
            var omitted = MaterializationGroupedMembership.create(mode, GENERATION, 17, 23,
                    "tenant", "lake", "sales", "orders", SOURCE, fields, List.of(List.of("eu")));
            assertThatThrownBy(() -> MaterializationIntervalTaskContract.requireKeyedPlan(roles, mode, omitted))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void realPlannerKeyedRefreshMatchesGroupedProjectionAndDualPredicateRoles() throws Exception {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(
                "SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        var grouped = MaterializationGroupedMembership.create(ChangeSetMode.CDC, GENERATION, 17, 23,
                "tenant", "lake", "sales", "orders", SOURCE,
                List.of(new Field(1, "region", Scalar.STRING)), List.of(List.of("eu"), List.of("jp")));
        var sql = new AstPrinter().print(MetaMaterializationKeyedQuery.prepare(
                request(ChangeSetMode.CDC, grouped), query, projection(query), INPUT, OUTPUT, grouped));
        var planned = new PangrovaPlanner(schema(), List.of("lake", "sales")).planDefinition(sql);
        var converted = new SubstraitConverter().convertWithResult(planned.plan(),
                planned.preOptimizationColumnNames());
        var wire = new SubstraitPlanSerializer().toProto(converted.plan());
        var proto = Plan.parseFrom(wire.toByteArray());
        // The real planner pushes both predicates and emits PROJECT -> AGGREGATE -> FILTER -> READ.
        var set = proto.getRelations(0).getRoot().getInput().getSet();
        assertThat(set.getInputs(0).hasFilter()).isTrue();
        var target = set.getInputs(1);
        assertThat(target.getProject().getInput().getAggregate().getInput().getFilter().getInput().hasRead()).isTrue();
        assertThat(target.getProject().getInput().getAggregate().getInput().getFilter().getInput().getRead()
                .getBaseSchema().getNamesList()).containsExactly("region", "amount");
        var targetFilter = target.getProject().getInput().getAggregate().getInput().getFilter();
        MaterializationAffectedKeyPredicate.require(ChangeSetMode.CDC, proto,
                set.getInputs(0).getFilter().getCondition(), targetFilter.getCondition(),
                set.getInputs(0).getFilter().getInput().getRead().getBaseSchema(),
                targetFilter.getInput().getRead().getBaseSchema(), grouped);

        var projected = (Query) parser.parse(
                "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        var groupedProjection = MetaMaterializationProjection.grouped(projected,
                List.of(new ConnectorTableMetadata.Column("region", PangrovaType.VARCHAR, java.util.OptionalInt.of(1)),
                        new ConnectorTableMetadata.Column("amount", PangrovaType.BIGINT, java.util.OptionalInt.of(2))),
                List.of(new IcebergInputReader.Column(1, "region", true, Optional.empty(), Map.of()),
                        new IcebergInputReader.Column(2, "amount", true, Optional.empty(), Map.of())));
        assertThat(groupedProjection.output()).containsExactly("region", "n", "total");
        assertThat(groupedProjection.columns()).extracting(MetaMaterializationProjection.OutputColumn::kind)
                .containsExactly(org.pangrova.protocol.catalog.MaterializationFullPlan.AggregateKind.GROUP,
                        org.pangrova.protocol.catalog.MaterializationFullPlan.AggregateKind.COUNT_STAR,
                        org.pangrova.protocol.catalog.MaterializationFullPlan.AggregateKind.SUM);

        var task = keyedTask(proto);
        var roles = MaterializationIntervalTaskContract.roles(task);
        assertThat(roles.keyedFilter()).isPresent();
        assertThat(roles.partitionFilter()).isEmpty();
        assertThat(roles.keyedFilter().orElseThrow().baseSchema().getNamesList()).containsExactly("region", "total");
        assertThat(roles.keyedFilter().orElseThrow().targetSchema().getNamesList()).containsExactly("region", "amount");
        MaterializationIntervalTaskContract.requireKeyedPlan(roles, ChangeSetMode.CDC, grouped);
        // A target branch without its grouped relation is no longer a keyed interval.
        var direct = task.toBuilder().setSubstraitPlan(ByteString.copyFrom(
                directTarget(proto).toByteArray())).build();
        assertThatThrownBy(() -> MaterializationIntervalTaskContract.roles(direct))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void realPlannerKeyedRefreshProvesNullContainingMembershipAndComplement() throws Exception {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(
                "SELECT region, SUM(amount) AS total FROM lake.sales.orders GROUP BY region");
        var grouped = MaterializationGroupedMembership.create(ChangeSetMode.AFFECTED_KEY, GENERATION, 17, 23,
                "tenant", "lake", "sales", "orders", SOURCE,
                List.of(new Field(1, "region", Scalar.STRING)),
                java.util.Arrays.asList(java.util.Collections.<String>singletonList(null),
                        List.of("eu"), List.of("jp")));
        var sql = new AstPrinter().print(MetaMaterializationKeyedQuery.prepare(
                request(ChangeSetMode.AFFECTED_KEY, grouped), query, projection(query), INPUT, OUTPUT, grouped));
        var planned = new PangrovaPlanner(schema(), List.of("lake", "sales")).planDefinition(sql);
        var converted = new SubstraitConverter().convertWithResult(planned.plan(),
                planned.preOptimizationColumnNames());
        var proto = Plan.parseFrom(new SubstraitPlanSerializer().toProto(converted.plan()).toByteArray());
        var set = proto.getRelations(0).getRoot().getInput().getSet();
        var targetFilter = set.getInputs(1).getProject().getInput().getAggregate().getInput().getFilter();
        MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY, proto,
                set.getInputs(0).getFilter().getCondition(), targetFilter.getCondition(),
                set.getInputs(0).getFilter().getInput().getRead().getBaseSchema(),
                targetFilter.getInput().getRead().getBaseSchema(), grouped);
        var roles = MaterializationIntervalTaskContract.roles(keyedTask(proto));
        MaterializationIntervalTaskContract.requireKeyedPlan(roles, ChangeSetMode.AFFECTED_KEY, grouped);
    }

    @Test
    void realPlannerInitialGroupedFullPlanMatchesTheDefinitionExpectedShapeAndRoster() throws Exception {
        var parser = new AntlrSqlParser();
        var query = (Query) parser.parse(
                "SELECT region, SUM(amount) AS total FROM lake.sales.orders WHERE amount > 5 GROUP BY region");
        var columns = List.of(new ConnectorTableMetadata.Column("region", PangrovaType.VARCHAR, java.util.OptionalInt.of(1)),
                new ConnectorTableMetadata.Column("amount", PangrovaType.BIGINT, java.util.OptionalInt.of(2)));
        var grants = List.of(new IcebergInputReader.Column(1, "region", true, Optional.empty(), Map.of()),
                new IcebergInputReader.Column(2, "amount", true, Optional.empty(), Map.of()));
        var grouped = MetaMaterializationProjection.grouped(query, columns, grants);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("sales", "orders"),
                List.of("region", "amount"), columns, Map.of());
        var expected = MetaMaterializationOriginalFullPlan.expected(query, metadata, grouped.output(),
                Optional.of(grouped));
        var planned = new PangrovaPlanner(schema(), List.of("lake", "sales")).planDefinition(
                new AstPrinter().print(query));
        var converted = new SubstraitConverter().convertWithResult(planned.plan(),
                planned.preOptimizationColumnNames());
        var proto = Plan.parseFrom(new SubstraitPlanSerializer().toProto(converted.plan()).toByteArray());
        assertThat(proto.getRelations(0).getRoot().getInput().hasProject()).isTrue();
        var task = fullTask(proto, List.of("region", "total"));
        var shape = org.pangrova.protocol.catalog.MaterializationFullPlan.inspect(task);
        shape.require(metadata, expected);
        MaterializationTaskContract.nativePrefix(task);
        // A grouped initial definition cannot claim an ordinary direct identity projection.
        assertThatThrownBy(() -> MaterializationTaskContract.dependencyPrefix(task))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest fullTask(Plan plan, List<String> names) throws Exception {
        var bytes = plan.toByteArray();
        var builder = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.builder(
                "task", "query", 0, 0, TaskKind.TASK_KIND_WRITE, bytes);
        builder.getAttemptBuilder().getWorkerExecutionIdentityBuilder()
                .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                .setIncarnationId("12345678-1234-4234-9234-123456789001");
        builder.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        builder.setTraceContext(builder.getTraceContext());
        builder.getResourceGrantBuilder().setGrantId("task:grant")
                .setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        var output = builder.getExecutionOptionsBuilder()
                .putSessionProperties("pangrova.policy_context_hash", "a".repeat(64))
                .getWriteBuilder()
                .setTargetTable("lake.__pangrova_materializations." + MaterializationTaskContract.candidate("query"))
                .setWriteMode("INSERT").setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .getOutputBindingBuilder().getConnectorBuilder();
        output.getCatalogBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogRevision(5).setCatalogIncarnationId("incarnation")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var payload = ByteString.copyFromUtf8("opaque-connector-handle");
        var handle=output.getOutputHandleBuilder().setPayload(payload)
                .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                .setTypeUrl("pangrova.io/connector/iceberg/output-handle").setCodecVersion(6);
        for(var name:names)handle.addWriteColumnNames(name);
        var task = builder.build();
        var split = split("lake.sales.orders", "s3://bucket/warehouse/raw",
                "warehouse/raw/data/target.parquet", 23);
        return task.toBuilder().addSplits(split).build();
    }

    private static Plan directTarget(Plan original) {
        var plan = original.toBuilder();
        var set = plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var project = set.getInputs(1).getProject();
        var filter = project.getInput().getAggregate().getInput().getFilter();
        set.setInputs(1, Rel.newBuilder().setFilter(filter).build());
        return plan.build();
    }

    private static TaskRequest keyedTask(Plan plan) throws Exception {
        var baseSource = "lake.__pangrova_materializations." + BASE_TABLE;
        var rewritten = rewriteBaseTable(plan, List.of("lake", "__pangrova_materializations", BASE_TABLE));
        var bytes = rewritten.toByteArray();
        var builder = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.builder(
                "task", "query", 0, 0, TaskKind.TASK_KIND_WRITE, bytes);
        builder.getAttemptBuilder().getWorkerExecutionIdentityBuilder()
                .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                .setIncarnationId("12345678-1234-4234-9234-123456789001");
        builder.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        builder.setTraceContext(builder.getTraceContext());
        builder.getResourceGrantBuilder().setGrantId("task:grant")
                .setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        var output = builder.getExecutionOptionsBuilder()
                .putSessionProperties("pangrova.policy_context_hash", "a".repeat(64))
                .getWriteBuilder()
                .setTargetTable("lake.__pangrova_materializations." + MaterializationTaskContract.candidate("query"))
                .setWriteMode("INSERT").setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .getOutputBindingBuilder().getConnectorBuilder();
        output.getCatalogBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogRevision(5).setCatalogIncarnationId("incarnation")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var payload = ByteString.copyFromUtf8("opaque-connector-handle");
        output.getOutputHandleBuilder().setPayload(payload)
                .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                .setTypeUrl("pangrova.io/connector/iceberg/output-handle").setCodecVersion(6)
                .addWriteColumnNames("region").addWriteColumnNames("total");
        var task = builder.build();
        var base = split(baseSource, "s3://bucket/warehouse/base", "warehouse/base/data/base.parquet", 17);
        var target = split("lake.sales.orders", "s3://bucket/warehouse/raw",
                "warehouse/raw/data/target.parquet", 23);
        return task.toBuilder().addSplits(base).addSplits(target).build();
    }

    private static Plan rewriteBaseTable(Plan original, List<String> baseNames) {
        var plan = original.toBuilder();
        var read = plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder()
                .getInputsBuilder(0).getFilterBuilder().getInputBuilder().getReadBuilder();
        read.getNamedTableBuilder().clearNames().addAllNames(baseNames);
        return plan.build();
    }

    private static DataSplit split(String sourceId, String root, String key, long snapshot) {
        var location = "s3://bucket/" + key;
        var file = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder()
                        .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(snapshot).setDataFileSizeBytes(380));
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", sourceId, Long.toString(snapshot), location, location, 0, 380, Map.of(), file.build()));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("iceberg").setCatalogIncarnationId("incarnation").setCatalogRevision(5)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var exact = new ExactObjectRevision(StorageType.S3, "17".repeat(32), key, "v-" + snapshot, 380);
        return ExactSourceReadContract.attachIceberg(raw.toBuilder().setCatalog(catalog).build(), exact, root);
    }

    private static CalciteSchema schema() {
        var root = CalciteSchema.createRootSchema(false);
        var sales = root.add("lake", new AbstractSchema()).add("sales", new AbstractSchema());
        sales.add("orders", table("region", SqlTypeName.VARCHAR, "amount", SqlTypeName.BIGINT));
        sales.add("totals", table("region", SqlTypeName.VARCHAR, "total", SqlTypeName.BIGINT));
        return root;
    }

    private static AbstractTable table(String first, SqlTypeName firstType, String second, SqlTypeName secondType) {
        return new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder()
                        .add(first, factory.createTypeWithNullability(factory.createSqlType(firstType), true))
                        .add(second, factory.createTypeWithNullability(factory.createSqlType(secondType), true))
                        .build();
            }
        };
    }
}
