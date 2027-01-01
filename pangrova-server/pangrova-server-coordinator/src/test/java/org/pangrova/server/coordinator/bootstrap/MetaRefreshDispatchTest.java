package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaRefreshDispatchTest {
    private static final String SQL = "REFRESH MATERIALIZED VIEW lake.sales.totals";
    private static final RefreshMaterializedViewStatement REFRESH =
            (RefreshMaterializedViewStatement) new AntlrSqlParser().parse(SQL);
    private final MetadataExecutionFactory metadata = new MetadataExecutionFactory(Map.of());
    private final MetaMaterializations statements = new MetaMaterializations(null, null, null, Optional.empty(),
            (context, request) -> { throw new AssertionError("Unexpected dependency access before admission"); },
            Optional.empty(),
            (context, interval) -> { throw new AssertionError("Unexpected interval before admission"); },
            (context, writer) -> { throw new AssertionError("Unexpected writer before admission"); });

    @Test
    void readOnlyHostHasAnExplicitCapabilityFailure() {
        statements.register(metadata, Optional.empty());
        var failure = assertThrows(PangrovaException.class, () -> metadata.start(REFRESH, withoutAdmission()));
        assertEquals(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE, failure.getErrorCode());
    }

    @Test
    void configuredRefreshRequiresTheOriginalSessionBeforePreparingOrWriting() {
        var writer = new MetaManagedInsert(null, null, null, Optional.empty(), Optional.empty(), Optional.empty(),
                () -> { throw new AssertionError("Unexpected Worker selection"); },
                () -> { throw new AssertionError("Unexpected Stage admission"); },
                () -> { throw new AssertionError("No Blob source in a refresh"); });
        var plans = statements.plans((state, session, insert) -> {
            throw new AssertionError("Unexpected Worker dispatch");
        }, writer);
        statements.register(metadata, Optional.of(plans));
        assertEquals(Set.of(InsertStatement.class), plans.supportedTypes());
        assertTrue(metadata.supportedTypes().contains(RefreshMaterializedViewStatement.class));
        assertTrue(metadata.usesCoordinatorStatementAuthority(REFRESH));
        assertFalse(metadata.supportedTypes().contains(InsertSelectStatement.class));
        var context = withoutAdmission();
        assertThrows(SecurityException.class, () -> metadata.start(REFRESH, context));
        assertThrows(SecurityException.class, () -> metadata.execute(REFRESH, context));
        var select = new AntlrSqlParser().parse("INSERT INTO lake.sales.totals SELECT id FROM lake.sales.orders");
        assertThrows(SecurityException.class, () -> plans.start(select, context));
    }

    private static StatementExecutionContext withoutAdmission() {
        var state = new QueryStateMachine();
        state.bindSql(SQL);
        var session = new QuerySession("refresh", Map.of(),
                new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        return new StatementExecutionContext(state, session.queryId(), session);
    }
}
