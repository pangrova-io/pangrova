package org.pangrova.coordinator.query.execution.phase;

import org.pangrova.query.api.enums.QueryState;

import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher.StatementInput;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.session.BranchRoutingContext;

/**
 * Phase 1: DDL/DML statement dispatch.
 * Short-circuits the pipeline if the SQL is a DDL/DML statement.
 * Falls through (Continue) for SELECT queries.
 */
public final class StatementDispatchPhase implements QueryExecutionPhase {

    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(StatementDispatchPhase.class);

    @FunctionalInterface
    public interface MetadataListingResolver {
        org.pangrova.planner.analysis.MetadataTableQuery resolve(java.util.List<String> parts,
                org.pangrova.connector.api.enums.MetadataTableKind kind,
                org.pangrova.query.api.session.QuerySession session);
    }

    private final StatementDispatcher statementDispatcher;
    private final MetadataListingResolver listingResolver;

    private final CompilationPhase.TimeTravelExtractor sourceResolver;

    public StatementDispatchPhase(StatementDispatcher statementDispatcher, MetadataListingResolver listingResolver,
            CompilationPhase.TimeTravelExtractor sourceResolver) {
        this.sourceResolver = sourceResolver;
        this.statementDispatcher = statementDispatcher;
        this.listingResolver = listingResolver;
    }

    @Override
    public PhaseResult execute(QueryExecutionContext context) {
        if (statementDispatcher == null) {
            LOG.debug("event=ddl_dml_skip reason=metadata_disabled");
            return new PhaseResult.Continue(context);
        }
        Statement parsed = context.parsedSql().statement();
        var metadataQuery = ShowMetadataQueryExpander.expand(parsed,
                (name, kind) -> {
                    if (listingResolver == null) {
                        throw new IllegalStateException("SHOW metadata requires the query listing resolver");
                    }
                    return listingResolver.resolve(name, kind, context.session());
                });
        if (metadataQuery != null) {
            LOG.debug("event=show_metadata_expanded queryId={}", context.session().queryId());
            return new PhaseResult.Continue(context.withMetadataQuery(metadataQuery));
        }
        var completion = statementDispatcher.tryDispatch(context.stateMachine(),
                new StatementInput(parsed, context.session()), context.session().queryId(),
                input -> prepareWrite(input, context.parsedSql()));
        if (completion != null) {
            return new PhaseResult.Terminal(completion);
        }
        var state = context.stateMachine().getState();
        if (state == QueryState.FINISHED
                || state == QueryState.FAILED) {
            return PhaseResult.Terminal.completed(null);
        }
        return new PhaseResult.Continue(context);
    }

    private StatementInput prepareWrite(StatementInput input, TimeTravelSqlClauses.Analysis sql) {
        if (!(input.statement() instanceof CreateTableAsSelectStatement)
                && !(input.statement() instanceof InsertSelectStatement)) {
            return input;
        }
        var session = input.session();
        if (sql.sql().equals(sql.strippedSql())
                && !BranchRoutingContext.fromSessionProperties(session.sessionProperties()).hasRouting()) {
            return input;
        }
        var resolved = sourceResolver.extract(sql, session);
        var snapshots = CompilationPhase.mergeSnapshotOverrides(session.sourceSnapshots(),
                resolved.snapshotOverrides());
        var selection = new QuerySession.SourceSelection(snapshots, resolved.discoveries(), java.util.Map.of());
        return new StatementInput(TimeTravelSqlClauses.extract(resolved.strippedSql()).statement(),
                session.withSourceSelection(selection));
    }

    @Override
    public String name() {
        return "statement-dispatch";
    }

}
