package org.pangrova.server.coordinator.governance;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import java.util.function.Function;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.PermissionChecker;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.governance.runtime.GovernanceContext;
import org.pangrova.governance.runtime.quality.GovernanceStatementHandler.RuleScope;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.statement.DataQualityStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;
import org.pangrova.types.value.ColumnValue;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class CoordinatorQualityStatements {
    private static final SecureRandom RULE_IDS = new SecureRandom();
    private static final List<String> RULE_COLUMNS = List.of("rule_id", "rule_name", "table_id",
            "check_expression", "severity", "message", "enabled", "schedule");
    private static final Map<String, PangrovaType> RULE_TYPES = Map.of("rule_id", PangrovaType.BIGINT,
            "rule_name", PangrovaType.VARCHAR, "table_id", PangrovaType.VARCHAR,
            "check_expression", PangrovaType.VARCHAR, "severity", PangrovaType.VARCHAR,
            "message", PangrovaType.VARCHAR, "enabled", PangrovaType.BOOLEAN, "schedule", PangrovaType.VARCHAR);
    private static final List<String> CHECK_COLUMNS = List.of("rule_id", "rule_name", "table_id", "passed",
            "total_rows", "failed_rows", "execution_time_ms", "error_message",
            "rule_sha256", "source_version");
    private static final Map<String, PangrovaType> CHECK_TYPES = Map.of("rule_id", PangrovaType.BIGINT,
            "rule_name", PangrovaType.VARCHAR, "table_id", PangrovaType.VARCHAR, "passed", PangrovaType.BOOLEAN,
            "total_rows", PangrovaType.BIGINT, "failed_rows", PangrovaType.BIGINT,
            "execution_time_ms", PangrovaType.BIGINT, "error_message", PangrovaType.VARCHAR,
            "rule_sha256", PangrovaType.VARCHAR, "source_version", PangrovaType.VARCHAR);

    private final GovernanceContext governance;
    private final CatalogRegistry catalogs;
    private final TenantResolver tenants;
    private final AccessControl access;
    private final Function<ExecutionAnchor, QualityRuleExecutor> readers;

    private CoordinatorQualityStatements(GovernanceContext governance, CatalogRegistry catalogs,
            TenantResolver tenants, AccessControl access,
            Function<ExecutionAnchor, QualityRuleExecutor> readers) {
        this.governance = Objects.requireNonNull(governance);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.tenants = tenants;
        this.access = access;
        this.readers = Objects.requireNonNull(readers, "readers");
    }

    /** Registers caller-owned commands before the dispatcher snapshots its factories. */
    public static void register(MetadataExecutionFactory factory, GovernanceContext governance,
            CatalogRegistry catalogs, TenantResolver tenants, AccessControl access,
            Function<ExecutionAnchor, QualityRuleExecutor> readers) {
        var commands = new CoordinatorQualityStatements(governance, catalogs, tenants, access, readers);
        factory.registerTask(DataQualityStatement.Create.class, commands::create);
        factory.registerTask(DataQualityStatement.Drop.class, commands::drop);
        factory.registerTask(DataQualityStatement.Show.class, commands::show);
        factory.registerTask(DataQualityStatement.Run.class, commands::run);
    }

    private StatementResult create(DataQualityStatement.Create statement, StatementExecutionContext context) {
        var target = authorize(statement, context.session());
        String expression = new AstPrinter().print(statement.predicate());
        QualityReadSql.render(new QualityReadRequest(target.catalog(), target.schema(), target.table(),
                target.tableId(), expression, QualityQueryType.COUNTS, Map.of()));
        statement.schedule().ifPresent(governance.cronScheduler()::validateSchedule);
        Instant now = Instant.now();
        var rule = new DataQualityRule(RULE_IDS.nextLong(1L, Long.MAX_VALUE),
                statement.ruleName(), target.catalog(), target.schema(), target.table(), expression,
                Severity.valueOf(statement.severity()), statement.message().orElse(null), true,
                statement.schedule().orElse(null), now, now, target.owner(), target.tableId());
        governance.statementHandler().handleCreateRule(rule);
        governance.cronScheduler().scheduleRule(rule);
        return rules(List.of(rule), StatementCategory.DDL);
    }

    private StatementResult drop(DataQualityStatement.Drop statement, StatementExecutionContext context) {
        var removed = governance.statementHandler().handleDropRule(
                () -> authorize(statement, context.session()), statement.ruleName());
        governance.cronScheduler().cancelRule(removed.ruleId());
        return rules(List.of(removed), StatementCategory.DDL);
    }

    private StatementResult show(DataQualityStatement.Show statement, StatementExecutionContext context) {
        var target = authorize(statement, context.session());
        return rules(governance.statementHandler().handleShowRules(target), StatementCategory.SHOW);
    }

    private StatementResult run(DataQualityStatement.Run statement, StatementExecutionContext context) {
        var parent = context.stateMachine() == null ? null : context.stateMachine().journalGrant();
        var rows = governance.statementHandler().handleRunCheck(
                        () -> authorize(statement, context.session()), readers.apply(parent))
                .stream().map(result -> TypedRow.builder()
                        .putLong("rule_id", result.ruleId()).putString("rule_name", result.ruleName())
                        .putString("table_id", result.tableId().toString())
                        .put("passed", new ColumnValue.BooleanValue(result.passed()))
                        .putLong("total_rows", result.totalRows()).putLong("failed_rows", result.failedRows())
                        .putLong("execution_time_ms", result.executionTimeMs())
                        .putString("error_message", result.errorMessage())
                        .putString("rule_sha256", result.measurement() == null
                                ? null : result.measurement().definitionSha256())
                        .putString("source_version", sourceVersion(result.measurement())).build()).toList();
        return new StatementResult(rows, CHECK_COLUMNS, null, StatementCategory.MAINTENANCE, CHECK_TYPES);
    }

    private static String sourceVersion(QualityCheckResult.Measurement measured) {
        if (measured == null) return null;
        var rule = measured.rule();
        var key = PlanningSnapshotSelectors.tableKey(rule.catalogName(), rule.schemaName(), rule.tableName());
        var source = measured.sources().get(key);
        // SourceSnapshot can also carry a private metadata location. Only expose numeric selectors.
        return source != null && source.identity().matches("[1-9][0-9]{0,18}") ? source.identity() : null;
    }

    private RuleScope authorize(DataQualityStatement statement, QuerySession session) {
        PermissionChecker.check(statement, session, access);
        if (tenants == null) throw new AccessDeniedException("Quality SQL requires tenant resolution");
        var resolved = tenants.resolve(session.userIdentity()).filter(ResolvedTenantContext::isActive)
                .filter(tenant -> tenant.tenantId().equals(session.tenantId())).orElseThrow(() ->
                        new AccessDeniedException("Quality SQL requires current active tenant membership"));
        var target = StatementTableTargets.resolve(statement, session);
        catalogs.requireVisibleDescriptor(target.catalog(), resolved.tenantId());
        var table = catalogs.tableGovernance().requireAssignableTable(
                target.catalog(), target.schema(), target.table());
        return new RuleScope(table.catalog(), table.schema(), table.table(), table.tableId(),
                new QualityExecutionIdentity(session.userIdentity().principal(), resolved.tenantId()));
    }

    private static StatementResult rules(List<DataQualityRule> rules, StatementCategory category) {
        var rows = rules.stream().map(rule -> TypedRow.builder().putLong("rule_id", rule.ruleId())
                .putString("rule_name", rule.ruleName()).putString("table_id", rule.tableId().toString())
                .putString("check_expression", rule.checkExpression()).putString("severity", rule.severity().name())
                .putString("message", rule.message()).put("enabled", new ColumnValue.BooleanValue(rule.enabled()))
                .putString("schedule", rule.schedule()).build()).toList();
        return new StatementResult(rows, RULE_COLUMNS, null, category, RULE_TYPES);
    }
}
