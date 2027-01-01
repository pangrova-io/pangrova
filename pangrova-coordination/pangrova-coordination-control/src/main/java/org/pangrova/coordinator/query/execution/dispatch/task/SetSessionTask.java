package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionStore;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Objects;

/** A durable assignment is available only inside an explicitly admitted client SQL session. */
public final class SetSessionTask implements MetadataTask<SetSessionStatement> {
    private final SqlSessionStore store;

    /** Compatibility assembly: stateless clients still cannot mutate server session state. */
    public SetSessionTask() {
        this.store = null;
    }

    public SetSessionTask(SqlSessionStore store) {
        this.store = Objects.requireNonNull(store, "SQL session authority");
    }

    @Override
    public StatementResult execute(SetSessionStatement statement, StatementExecutionContext context) {
        if (store == null || context.session() == null || context.session().sqlSessionAdmission().isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                    "Server-side SET is unsupported. Supply supported session properties in the query request.");
        }
        var session = context.session();
        var admitted = session.sqlSessionAdmission().orElseThrow();
        admitted.requireQuery(session);
        if (!context.queryId().equals(admitted.queryId()) || context.stateMachine() == null
                || !context.stateMachine().hasJournalOwnership()) {
            throw new IllegalStateException("SET requires an accepted query identity");
        }
        var authority = session.queryAuthority().orElseThrow(
                () -> new IllegalStateException("SET requires an admitted query lifetime"));
        if (!statement.stringLiteral()) {
            throw new PangrovaException(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT,
                    "Durable SQL session SET requires a string literal");
        }
        try (var operation = authority.enterOperation()) {
            var mutation = new SqlSessionState.Mutation(context.queryId(), admitted.state().selection(),
                    statement.propertyName(), statement.value());
            var committed = store instanceof SqlSessionSetAuthority authorized
                    ? authorized.set(session, mutation)
                    : store.set(admitted.state().owner(), mutation);
            var row = TypedRow.builder().putString("session_id", committed.selection().sessionId().toString())
                    .putLong("revision", committed.selection().revision()).build();
            return StatementResult.fromRows(List.of(row), null, StatementCategory.SESSION);
        }
    }
}
