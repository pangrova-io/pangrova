package org.pangrova.coordinator.query.execution.dispatch;


import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.planner.analysis.SqlCompiler;

class StatementDispatcherRelationalIsolationTest {

    @Test
    void connectorSystemTableSelectIsNotInterceptedByControlPlane() {
        var dispatcher = new StatementDispatcher(new StatementDispatcherContext(
                null, List.of(), List.of(), null));
        var session = new QuerySession(
                "system-table-query", Map.of(), null, "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

        var result = dispatcher.tryDispatch(
                new QueryStateMachine(),
                new SqlCompiler().parseToAst("SELECT * FROM lake.analytics.orders$snapshots"),
                session.queryId(), session);

        assertThat(result).isNull();
    }
}
