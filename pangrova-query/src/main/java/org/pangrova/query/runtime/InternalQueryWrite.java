package org.pangrova.query.runtime;

import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/** Synchronous publication inside the same admission, journal, and terminal cleanup as client writes. */
record InternalQueryWrite(String tenant, QueryJournalLifecyclePort journal,
        Consumer<StatementExecutionContext> write)
        implements QueryExecutionPort.AdmittedWrite {
    InternalQueryWrite {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(journal, "journal");
        Objects.requireNonNull(write, "write");
    }

    @Override
    public CompletionStage<QueryDispatchOutcome> dispatch(QueryStateMachine state, QuerySession session) {
        if (!tenant.equals(session.tenantId()) || !state.hasJournalOwnership()
                || state.journalGrant() == null || !session.queryId().equals(state.journalGrant().executionId())
                || session.queryAuthority().orElseThrow() != state.connectorAuthority()) {
            throw new IllegalStateException("Internal write lost its admitted tenant or execution owner");
        }
        if (!state.tryTransition(QueryState.PLANNING)) {
            throw new IllegalStateException("Internal write cannot start planning from " + state.getState());
        }
        if (!journal.reserveCoordinatorStatement(state.journalGrant())) {
            throw new IllegalStateException("Internal write could not reserve its Coordinator statement");
        }
        write.accept(new StatementExecutionContext(state, session.queryId(), session));
        state.markNoResult();
        if (!state.tryTransition(QueryState.FINISHING) || !state.tryTransition(QueryState.FINISHED)) {
            throw new IllegalStateException("Internal write cannot finish from " + state.getState());
        }
        return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
    }
}
