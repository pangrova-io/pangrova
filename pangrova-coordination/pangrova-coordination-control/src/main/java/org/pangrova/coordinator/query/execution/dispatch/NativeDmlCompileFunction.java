package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate;

import java.util.concurrent.CompletionStage;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.parser.api.ast.Statement;

/**
 * Functional interface for compiling a DML statement to a Substrait plan
 * and dispatching it to a native worker via the query pipeline.
 *
 * <p>Used by PlanExecutionFactory to delegate every relational DML
 * data-processing operation to native workers.</p>
 */
@FunctionalInterface
public interface NativeDmlCompileFunction {

    /**
     * Compiles the statement to a Substrait plan and dispatches to a worker.
     *
     * @param stateMachine query state machine for lifecycle tracking
     * @param session      coordinator session context
     * @param stmt         the DML statement to compile and dispatch
     * @return completion of Native execution and the fenced write
     */
    CompletionStage<DispatchResult> apply(QueryStateMachine stateMachine, QuerySession session, Statement stmt);

    /** Only the server's real materialization CTAS delegate implements this internal path. */
    default CompletionStage<DispatchResult> applyMaterialization(QueryStateMachine stateMachine, QuerySession session,
            Statement statement, MaterializationInsertAdmission admission) {
        throw new IllegalStateException("Internal materialization INSERT admission is unavailable");
    }

    /** Only the private original CREATE route can dispatch its captured empty write. */
    default CompletionStage<DispatchResult> applyRealtimeCreate(QueryStateMachine stateMachine, QuerySession session,
            OriginalRealtimeEventCreate admission) {
        throw new IllegalStateException("Original realtime empty-write admission is unavailable");
    }

    static NativeDmlCompileFunction withMaterialization(NativeDmlCompileFunction ordinary,
            MaterializationDispatch qualified) {
        return withInternalRoutes(ordinary, qualified, ordinary::applyRealtimeCreate);
    }

    /** Composes original coordinator routes without weakening ordinary DML. */
    static NativeDmlCompileFunction withInternalRoutes(NativeDmlCompileFunction ordinary,
            MaterializationDispatch qualified, RealtimeCreateDispatch realtime) {
        java.util.Objects.requireNonNull(ordinary, "ordinary");
        java.util.Objects.requireNonNull(qualified, "qualified");
        java.util.Objects.requireNonNull(realtime, "realtime");
        return new NativeDmlCompileFunction() {
            @Override
            public CompletionStage<DispatchResult> apply(QueryStateMachine state, QuerySession session,
                    Statement statement) {
                return ordinary.apply(state, session, statement);
            }

            @Override
            public CompletionStage<DispatchResult> applyMaterialization(QueryStateMachine state, QuerySession session,
                    Statement statement, MaterializationInsertAdmission admission) {
                return qualified.apply(state, session, statement, admission);
            }

            @Override
            public CompletionStage<DispatchResult> applyRealtimeCreate(QueryStateMachine state, QuerySession session,
                    OriginalRealtimeEventCreate admission) {
                return realtime.apply(state, session, admission);
            }
        };
    }

    @FunctionalInterface
    interface RealtimeCreateDispatch {
        CompletionStage<DispatchResult> apply(QueryStateMachine state, QuerySession session,
                OriginalRealtimeEventCreate admission);
    }

    @FunctionalInterface
    interface MaterializationDispatch {
        CompletionStage<DispatchResult> apply(QueryStateMachine state, QuerySession session, Statement statement,
                MaterializationInsertAdmission admission);
    }
}
