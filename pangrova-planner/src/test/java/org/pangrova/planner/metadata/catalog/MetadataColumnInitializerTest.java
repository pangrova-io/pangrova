package org.pangrova.planner.metadata.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.types.Type;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.ColumnValue;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Uses the ordinary SQL compiler and canonical write input, rather than a writer-specific default path. */
class MetadataColumnInitializerTest {
    private static final byte[] BINARY = {0, 1, 2, 3};
    private static final UUID UUID_VALUE = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final List<ConnectorTableMetadata.Column> COLUMNS = List.of(
            new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
            column("priority", PangrovaType.BIGINT, null, 42L),
            column("status", PangrovaType.VARCHAR, null, ""),
            column("score", PangrovaType.DECIMAL, new DecimalType(16, 4), new BigDecimal("123.4567")),
            column("clock", PangrovaType.TIME, null, LocalTime.of(23, 59, 59, 123_456_000)),
            column("stamp", PangrovaType.TIMESTAMP_NS, null,
                    LocalDateTime.of(2024, 2, 29, 8, 9, 10, 123_456_789)),
            column("flag", PangrovaType.BOOLEAN, null, true),
            column("counter", PangrovaType.INTEGER, null, 123),
            column("float_value", PangrovaType.FLOAT, null, 0.125f),
            column("double_value", PangrovaType.DOUBLE, null, 2.75),
            column("uuid_value", PangrovaType.UUID, null, UUID_VALUE),
            column("binary_value", PangrovaType.VARBINARY, null, BINARY),
            column("day", PangrovaType.DATE, null, LocalDate.of(1969, 12, 31)),
            column("zoned", PangrovaType.TIMESTAMP_TZ, null,
                    LocalDateTime.of(2025, 1, 1, 0, 0, 0, 123_456_000)),
            new ConnectorTableMetadata.Column("note", PangrovaType.VARCHAR));

    @Test
    void valuesAndSelectUseTheSameTypedDefaultsInCanonicalWriteInput() throws Exception {
        var compiler = compiler();
        for (String sql : List.of("INSERT INTO events(id) VALUES (1)", "INSERT INTO events(id) SELECT 7")) {
            var plan = writeInput(compiler, sql);
            assertThat(plan.getRowType().getFieldNames())
                    .containsExactlyElementsOf(COLUMNS.stream().map(ConnectorTableMetadata.Column::name).toList());
            assertThat(plan.getProjects().get(0)).isInstanceOf(RexInputRef.class);
            assertThat(plan.getProjects().subList(1, COLUMNS.size())).allMatch(RexLiteral.class::isInstance);
            var expressions = wireInput(compiler, sql).getExpressionsList();
            assertThat(expressions).hasSize(COLUMNS.size());
            verifyDefaults(expressions);
        }
    }

    private static void verifyDefaults(List<Expression> expressions) {
        assertThat(expressions.get(1).getLiteral().getI64()).isEqualTo(42L);
        assertThat(expressions.get(2).getLiteral().hasString()).isTrue();
        assertThat(expressions.get(2).getLiteral().getString()).isEmpty();
        var decimal = expressions.get(3).getLiteral().getDecimal();
        assertThat(decimal.getPrecision()).isEqualTo(16);
        assertThat(decimal.getScale()).isEqualTo(4);
        assertThat(decimal.getValue().toByteArray()).containsExactly(
                java.nio.ByteBuffer.allocate(16).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(1_234_567L).array());
        var time = expressions.get(4).getLiteral().getPrecisionTime();
        assertThat(time.getPrecision()).isEqualTo(6);
        assertThat(time.getValue()).isEqualTo(86_399_123_456L);
        var stamp = expressions.get(5).getLiteral().getPrecisionTimestamp();
        assertThat(stamp.getPrecision()).isEqualTo(9);
        assertThat(stamp.getValue()).isEqualTo(1_709_194_150_123_456_789L);
        assertThat(expressions.get(6).getLiteral().getBoolean()).isTrue();
        assertThat(expressions.get(7).getLiteral().getI32()).isEqualTo(123);
        assertThat(expressions.get(8).getLiteral().getFp32()).isEqualTo(0.125f);
        assertThat(expressions.get(9).getLiteral().getFp64()).isEqualTo(2.75);
        assertThat(expressions.get(10).getLiteral().getUuid().toByteArray())
                .containsExactly(java.nio.ByteBuffer.allocate(16).putLong(UUID_VALUE.getMostSignificantBits())
                        .putLong(UUID_VALUE.getLeastSignificantBits()).array());
        assertThat(expressions.get(11).getLiteral().getBinary().toByteArray()).containsExactly(BINARY);
        assertThat(expressions.get(12).getLiteral().getDate()).isEqualTo(-1);
        var zoned = expressions.get(13).getLiteral().getPrecisionTimestampTz();
        assertThat(zoned.getPrecision()).isEqualTo(6);
        assertThat(zoned.getValue()).isEqualTo(1_735_689_600_123_456L);
        assertThat(expressions.get(14).getLiteral().hasNull()).isTrue();
    }

    @Test
    void explicitNullAndExplicitValueAreNotReplacedByDefaults() throws Exception {
        String sql = "INSERT INTO events(id, priority, status) VALUES (1, NULL, 'custom'), (2, 9, NULL)";
        var compiler = compiler();
        var plan = writeInput(compiler, sql);
        assertThat(plan.getProjects().subList(0, 3)).allMatch(RexInputRef.class::isInstance);
        var input = wireInput(compiler, sql);
        assertThat(input.getExpressionsList().subList(0, 3)).allMatch(Expression::hasSelection);
        var rows = input.getInput().getRead().getVirtualTable().getExpressionsList();
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getFields(1).getLiteral().hasNull()).isTrue();
        assertThat(rows.get(0).getFields(2).getLiteral().getString()).isEqualTo("custom");
        assertThat(rows.get(1).getFields(1).getLiteral().getI64()).isEqualTo(9L);
        assertThat(rows.get(1).getFields(2).getLiteral().hasNull()).isTrue();
        assertThat(input.getExpressions(4).getLiteral().getPrecisionTime().getValue())
                .isEqualTo(86_399_123_456L);
    }

    @Test
    void explicitDefaultExpandsPerRowAlongsideExplicitValuesAndNull() throws Exception {
        String sql = "INSERT INTO events(id, priority, status) "
                + "VALUES (1, DEFAULT, NULL), (2, NULL, DEFAULT), (3, 7, 'custom')";
        var compiler = compiler();
        var plan = writeInput(compiler, sql);
        assertThat(plan.getProjects().subList(0, 3)).allMatch(RexInputRef.class::isInstance);
        var rows = wireInput(compiler, sql).getInput().getRead().getVirtualTable().getExpressionsList();
        assertThat(rows).hasSize(3);
        assertThat(rows.get(0).getFields(1).getLiteral().getI64()).isEqualTo(42L);
        assertThat(rows.get(0).getFields(2).getLiteral().hasNull()).isTrue();
        assertThat(rows.get(1).getFields(1).getLiteral().hasNull()).isTrue();
        assertThat(rows.get(1).getFields(2).getLiteral().hasString()).isTrue();
        assertThat(rows.get(1).getFields(2).getLiteral().getString()).isEmpty();
        assertThat(rows.get(2).getFields(1).getLiteral().getI64()).isEqualTo(7L);
        assertThat(rows.get(2).getFields(2).getLiteral().getString()).isEqualTo("custom");
    }

    @Test
    void explicitDefaultOnNullableColumnWithoutLiteralProducesTypedNull() throws Exception {
        String sql = "INSERT INTO events(id, priority, status, note) VALUES (4, DEFAULT, DEFAULT, DEFAULT)";
        var compiler = compiler();
        var input = wireInput(compiler, sql).getInput().getRead();
        var row = input.getVirtualTable().getExpressions(0);
        assertThat(row.getFields(1).getLiteral().getI64()).isEqualTo(42L);
        assertThat(row.getFields(2).getLiteral().hasString()).isTrue();
        assertThat(row.getFields(3).getLiteral().hasNull()).isTrue();
        assertThat(row.getFields(3).getLiteral().getNull().hasString()).isTrue();
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type parameterized, Object raw) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(),
                parameterized, Optional.of(ColumnValue.of(raw)));
    }

    private static SqlCompiler compiler() {
        var root = CalciteSchema.createRootSchema(false);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("default", "events"),
                COLUMNS.stream().map(ConnectorTableMetadata.Column::name).toList(), COLUMNS, Map.of());
        root.plus().add("events", new MetadataResolvedTable(metadata));
        return new SqlCompiler(new PangrovaPlanner(root, List.of("")),
                new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    private static Project writeInput(SqlCompiler compiler, String sql) {
        var plan = (TableModify) compiler.compileToResult(sql).plan();
        assertThat(plan.getOperation()).isEqualTo(TableModify.Operation.INSERT);
        return (Project) plan.getInput();
    }

    private static ProjectRel wireInput(SqlCompiler compiler, String sql) throws Exception {
        var relation = Plan.parseFrom(compiler.compile(sql)).getRelations(0).getRoot().getInput();
        assertThat(relation.hasProject()).isTrue();
        return relation.getProject();
    }
}
