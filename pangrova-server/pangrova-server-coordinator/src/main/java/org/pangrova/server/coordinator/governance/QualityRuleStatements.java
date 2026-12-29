package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.parser.api.ast.statement.DataQualityStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/** SQL predicate validation and the result schemas for rule definitions and measurements. */
public final class QualityRuleStatements {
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

    private QualityRuleStatements() {}

    /** Render and validate the predicate against the selected table before storing it. */
    public static String expression(DataQualityStatement.Create statement, String catalog,
            String schema, String table, UUID tableId) {
        String expression = new AstPrinter().print(statement.predicate());
        QualityReadRequest.requireTarget(catalog, schema, table, tableId);
        QualityReadSql.validateDefinition(catalog, schema, table, expression);
        return expression;
    }

    /** Return the same typed columns for CREATE, DROP and SHOW. */
    public static StatementResult rules(List<DataQualityRule> rules, StatementCategory category) {
        var rows = rules.stream().map(rule -> TypedRow.builder().putLong("rule_id", rule.ruleId())
                .putString("rule_name", rule.ruleName()).putString("table_id", rule.tableId().toString())
                .putString("check_expression", rule.checkExpression()).putString("severity", rule.severity().name())
                .putString("message", rule.message()).put("enabled", new ColumnValue.BooleanValue(rule.enabled()))
                .putString("schedule", rule.schedule()).build()).toList();
        return new StatementResult(rows, RULE_COLUMNS, null, category, RULE_TYPES);
    }

    /** The RUN response exposes a numeric source selector, never the private location of an observed object. */
    public static StatementResult runResult(List<QualityCheckResult> results) {
        var rows = results.stream().map(result -> TypedRow.builder()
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
}
