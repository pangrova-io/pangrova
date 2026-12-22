package org.pangrova.planner.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.ColumnValue;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Retains typed CREATE defaults through AST roundtrip and the real neutral table declaration compiler. */
class TableDeclarationCompilerDefaultTest {
    @Test
    void createDefaultsAreTypedNotReparsedTextAndSurvivePrinting() {
        var parser = new AntlrSqlParser();
        String sql = "CREATE TABLE events (id BIGINT, priority BIGINT DEFAULT 42, status VARCHAR DEFAULT '', "
                + "amount DECIMAL(16,4) DEFAULT 12.3400, day DATE DEFAULT DATE '1969-12-31', "
                + "clock TIME DEFAULT TIME '23:59:59.123456', "
                + "nano TIMESTAMP_NS DEFAULT TIMESTAMP '2026-12-09 04:05:06.123456789', "
                + "payload VARBINARY DEFAULT X'00010203', "
                + "uid UUID DEFAULT UUID '123e4567-e89b-12d3-a456-426614174000', note VARCHAR DEFAULT NULL)";
        var declaration = (CreateTableStatement) parser.parse(sql);
        assertThat(declaration.columns().get(0).defaultValue()).isEmpty();
        assertThat(declaration.columns().get(2).defaultValue().orElseThrow().value())
                .isEqualTo(new LiteralValue.StringValue(""));
        assertThat(declaration.columns().get(9).defaultValue().orElseThrow().value())
                .isInstanceOf(LiteralValue.NullValue.class);
        var printed = new AstPrinter().print(declaration);
        var roundtrip = (CreateTableStatement) parser.parse(printed);
        assertThat(roundtrip.columns()).containsExactlyElementsOf(declaration.columns());
        var typed = TableDeclarationCompiler.compile(new SchemaTableName("db", "events"), roundtrip);
        var columns = typed.typedColumns().stream().collect(Collectors.toMap(ConnectorTableMetadata.Column::name,
                column -> column));
        assertThat(columns.get("id").writeDefault()).isEmpty();
        assertThat(columns.get("priority").writeDefault()).contains(ColumnValue.of(42L));
        assertThat(columns.get("status").writeDefault()).contains(ColumnValue.of(""));
        assertThat(columns.get("amount").parameterizedType()).isEqualTo(new DecimalType(16, 4));
        assertThat(columns.get("amount").writeDefault()).contains(ColumnValue.of(new BigDecimal("12.3400")));
        assertThat(columns.get("day").writeDefault()).contains(ColumnValue.of(LocalDate.of(1969, 12, 31)));
        assertThat(columns.get("clock").writeDefault())
                .contains(ColumnValue.of(LocalTime.of(23, 59, 59, 123_456_000)));
        assertThat(columns.get("nano").writeDefault())
                .contains(ColumnValue.of(LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_789)));
        assertThat(columns.get("payload").writeDefault()).contains(ColumnValue.of(new byte[]{0, 1, 2, 3}));
        assertThat(columns.get("uid").writeDefault())
                .contains(ColumnValue.of(UUID.fromString("123e4567-e89b-12d3-a456-426614174000")));
        assertThat(columns.get("note").writeDefault()).isEmpty();
    }
}
