package org.pangrova.coordinator.query.execution.phase;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.audit.QueryLineageCapture;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedRecoveryCompilationTest {
    @Test
    void actualProtectedCompilerDoesNotSubstituteUnenrolledOrMissingOriginalSources() {
        var policyCalls = new AtomicInteger();
        var compilation = new CompilationPhase((plan, session) -> {
            assertThat(session.sourceSnapshots()).containsExactlyEntriesOf(Map.of("lake.raw.records", 17L));
            assertThat(session.userIdentity()).isNotNull();
            assertThat(session.queryAuthority()).isEmpty();
            policyCalls.incrementAndGet();
            return new CompilationPhase.ProtectedPlan(plan, Map.of());
        }, (sql, session) -> new CompilationPhase.TimeTravelResult(sql, Map.of(), Map.of()),
                new QueryLineageCapture(), compiler -> compiler);
        var frozen = new SnapshotReadFence("lake.raw.records", 17, "original", "1".repeat(64), "2".repeat(64));
        var session = SourceFreeQueryFixture.session("original-query");
        var context = QueryExecutionContext.initial(new QueryStateMachine(), "SELECT 1", session, new SqlCompiler());
        assertThatThrownBy(() -> compilation.recompileRetainedRead(context, frozen))
                .hasMessageContaining("Incomplete retained");
        assertThat(policyCalls.get()).isOne();
        assertThatThrownBy(() -> compilation.recompileRetainedRead(QueryExecutionContext.initial(
                new QueryStateMachine(), "CREATE TABLE extra (id BIGINT)", session, new SqlCompiler()), frozen))
                .hasMessageContaining("matching authenticated ordinary SELECT");
        assertThat(policyCalls.get()).isOne();
    }
}
