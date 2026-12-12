package org.pangrova.coordinator.query.execution.dispatch.task;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealtimeEventCreateTaskTest {
    @Test
    void nativeEmptyWriteCompletesWithoutFinishingItsParentDuringInitialization() {
        var parent = runningParent();
        var initialized = new AtomicBoolean();
        var acknowledgement = StatementResult.fromRows(List.of(), "lake.events.orders", StatementCategory.DDL);
        var create = CreateTableTask.initializeAfterEmptyWrite(parent,
                () -> parent.nativeWriteCompletionReady().thenApply(state -> new DispatchResult("worker", "v1", null)),
                () -> {
                    assertThat(parent.getState()).isEqualTo(QueryState.RUNNING);
                    assertThat(parent.terminalStateReady()).isNotDone();
                    initialized.set(true);
                }, acknowledgement).toCompletableFuture();

        assertThat(create).isNotDone();
        assertThat(parent.signalNativeWriteCompletedForControlPlane()).isTrue();

        assertThat(initialized).isTrue();
        assertThat(create).isCompletedWithValue(acknowledgement);
        assertThat(parent.terminalStateReady()).isNotDone();
        parent.toFinisher().run(); // StatementDispatcher publishes the control terminal after the DDL result.
        assertThat(parent.terminalStateReady()).isCompletedWithValue(QueryState.FINISHED);
    }

    @Test
    void initializationFailureIsNotReportedAsSuccessfulEmptyWrite() {
        var parent = runningParent();
        var acknowledgement = StatementResult.fromRows(List.of(), "lake.events.orders", StatementCategory.DDL);
        var unavailable = new IllegalStateException("Original realtime initialization is unavailable");
        var create = CreateTableTask.initializeAfterEmptyWrite(parent,
                () -> parent.nativeWriteCompletionReady().thenApply(state -> new DispatchResult("worker", "v1", null)),
                () -> { throw unavailable; }, acknowledgement).toCompletableFuture();

        assertThat(parent.signalNativeWriteCompletedForControlPlane()).isTrue();

        assertThatThrownBy(create::join).hasCause(unavailable);
        assertThat(parent.terminalStateReady()).isNotDone();
        assertThat(parent.tryTransition(QueryState.FAILED)).isTrue(); // Original async failure handling.
        assertThat(parent.terminalStateReady()).isCompletedWithValue(QueryState.FAILED);
    }

    @Test
    void rejectedNativeWriteDoesNotEnterInitialization() {
        var parent = runningParent();
        var called = new AtomicBoolean();
        var rejected = new IllegalStateException("Original native write was rejected");
        var acknowledgement = StatementResult.fromRows(List.of(), "lake.events.orders", StatementCategory.DDL);
        assertThatThrownBy(() -> CreateTableTask.initializeAfterEmptyWrite(parent,
                () -> {
                    throw rejected;
                }, () -> called.set(true), acknowledgement)).isSameAs(rejected);

        assertThat(called).isFalse();
        assertThat(parent.tryTransition(QueryState.FAILED)).isTrue();
        assertThat(parent.terminalStateReady()).isCompletedWithValue(QueryState.FAILED);
    }

    private static QueryStateMachine runningParent() {
        var parent = new QueryStateMachine();
        assertThat(parent.tryTransition(QueryState.PLANNING)).isTrue();
        assertThat(parent.tryTransition(QueryState.SCHEDULING)).isTrue();
        assertThat(parent.tryTransition(QueryState.RUNNING)).isTrue();
        return parent;
    }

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
