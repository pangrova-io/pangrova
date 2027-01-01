package org.pangrova.coordinator.query.execution.dispatch;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PlanExecutionRefreshTest {
    private static final InsertSelectStatement SELECT = (InsertSelectStatement) new AntlrSqlParser()
            .parse("INSERT INTO lake.sales.mv SELECT id FROM lake.sales.events");

    @Test
    void onlyTheExactCandidateOfThisExecutionCanBeWritten() {
        var target = Identifier.of("lake", InternalNamespace.SCHEMA_NAME, MaterializationTaskContract.candidate("q1"));
        var write = new InsertSelectStatement(target, Optional.empty(), false, SELECT.selectQuery());
        PlanExecutionFactory.requireRefreshTarget("q1", "lake", write);
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.requireRefreshTarget("q2", "lake", write));
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.requireRefreshTarget("q1", "other", write));
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.requireRefreshTarget("q1", "lake", SELECT));
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.requireRefreshTarget("q1", "lake",
                new InsertSelectStatement(target, Optional.empty(), true, SELECT.selectQuery())));
    }

    @Test
    void onlyARefreshCanSelectTheCorrespondingLogicalObjectKind() {
        var parser = new AntlrSqlParser();
        assertEquals(new PlanExecutionFactory.RefreshTarget(SELECT.tableName(), false),
                PlanExecutionFactory.RefreshTarget.from(parser.parse("REFRESH MATERIALIZED VIEW lake.sales.mv")));
        assertEquals(new PlanExecutionFactory.RefreshTarget(SELECT.tableName(), false),
                PlanExecutionFactory.RefreshTarget.from(parser.parse("ALTER MATERIALIZED VIEW lake.sales.mv REFRESH")));
        assertEquals(new PlanExecutionFactory.RefreshTarget(SELECT.tableName(), true),
                PlanExecutionFactory.RefreshTarget.from(parser.parse("ALTER DYNAMIC TABLE lake.sales.mv REFRESH")));
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.RefreshTarget.from(
                parser.parse("ALTER DYNAMIC TABLE lake.sales.mv RESUME")));
        assertThrows(SecurityException.class, () -> PlanExecutionFactory.RefreshTarget.from(SELECT));
    }

    @Test
    void neitherRegistrationNorCallerCanSupplyArbitrarySelects() {
        var context = new StatementExecutionContext(null, "q1", null);
        var refresh = new RefreshMaterializedViewStatement(SELECT.tableName());
        NativeDmlCompileFunction compile = (state, session, sql) -> { throw new AssertionError(); };
        var authority = new NoWriter();
        var factory = PlanExecutionFactory.managedInsert(compile, authority, (statement, ctx) -> {
            throw new AssertionError();
        });
        assertEquals(Set.of(InsertStatement.class, DeleteStatement.class, MergeStatement.class), factory.supportedTypes());
        var parser = new AntlrSqlParser();
        assertThrows(SecurityException.class, () -> factory.start(
                parser.parse("DELETE FROM lake.sales.events WHERE id = 1"), context));
        assertThrows(SecurityException.class, () -> factory.start(
                parser.parse("UPDATE lake.sales.events SET id = 1"), context));
        assertThrows(SecurityException.class, () -> authority.requirePaimonMutationPreflight(
                null, null, new QualifiedTableName("lake", "sales", "events")));
        assertThrows(SecurityException.class, () -> factory.start(SELECT, context));
        assertThrows(SecurityException.class, () -> factory.start(refresh, context));
        assertThrows(SecurityException.class, () -> factory.executeRefresh(refresh, context));
        assertThrows(SecurityException.class, () ->
                PlanExecutionFactory.managedInsert(compile, authority).executeRefresh(refresh, context));
    }

    private static final class NoWriter implements ManagedInsertAuthority {
        @Override public ConnectorMetadata metadata(QuerySession session, ConnectorSession connector,
                QualifiedTableName target) {
            throw new AssertionError();
        }

        @Override public void requireGeneratedPreflight(QuerySession session, ConnectorSession connector,
                QualifiedTableName target, GeneratedColumnSet definitions, UserIdentity principal) {
            throw new AssertionError();
        }

        @Override public Approval select(QuerySession session, ConnectorSession connector, QualifiedTableName target,
                WritePolicyObservation observation) {
            throw new AssertionError();
        }
    }
}
