package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityReadRequest;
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

/** SQL predicate validation and the single result schema for quality rule definitions. */
public final class QualityRuleStatements {
    private static final List<String> RULE_COLUMNS = List.of("rule_id", "rule_name", "table_id",
            "check_expression", "severity", "message", "enabled", "schedule");
    private static final Map<String, PangrovaType> RULE_TYPES = Map.of("rule_id", PangrovaType.BIGINT,
            "rule_name", PangrovaType.VARCHAR, "table_id", PangrovaType.VARCHAR,
            "check_expression", PangrovaType.VARCHAR, "severity", PangrovaType.VARCHAR,
            "message", PangrovaType.VARCHAR, "enabled", PangrovaType.BOOLEAN, "schedule", PangrovaType.VARCHAR);

    private QualityRuleStatements() {}

    /** Render and validate the predicate against the selected table before storing it. */
    public static String expression(DataQualityStatement.Create statement, String catalog,
            String schema, String table, UUID tableId) {
        String expression = new AstPrinter().print(statement.predicate());
        QualityReadSql.render(new QualityReadRequest(catalog, schema, table,
                tableId, expression, QualityQueryType.COUNTS, Map.of()));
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
}
