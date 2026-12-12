package org.pangrova.coordinator.query.execution.dispatch.task;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.build.type.RawSqlTypeParser;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class RealtimeEventCreateTaskTest {
    @Test
    void initialNativeDmlUsesTheOriginalThirteenTypedColumnsAndNoRows() {
        var columns = RealtimeCdcEventSchema.columns().stream().map(column ->
                new CreateTableStatement.ColumnDefinition(column.name(),
                        RawSqlTypeParser.parse(column.type().name()), column.nullable(),
                        Optional.empty(), Optional.empty())).toList();
        var table = Identifier.of("lake", "events", "orders");
        var create = new CreateTableStatement(table, columns, false, List.of("event_id"),
                List.of(), List.of(), false, Optional.empty(), Map.of(CdcTargetKind.PROPERTY, "EVENT_TABLE"));
        var insert = CreateTableTask.emptyEventInsert(create);
        assertThat(insert.tableName()).isEqualTo(table);
        assertThat(insert.overwrite()).isFalse();
        var query = insert.selectQuery().queries().get(0);
        assertThat(query.from()).isEmpty();
        assertThat(query.where()).contains(Literal.ofBoolean(false));
        assertThat(query.selectItems()).hasSize(columns.size());
        for (int ordinal = 0; ordinal < columns.size(); ordinal++) {
            var input = (ExpressionItem) query.selectItems().get(ordinal);
            var cast = (CastExpression) input.expression();
            assertThat(cast.operand()).isEqualTo(Literal.ofNull());
            assertThat(cast.targetType()).isEqualTo(columns.get(ordinal).type());
            assertThat(input.alias()).contains(columns.get(ordinal).name());
        }
    }
}
