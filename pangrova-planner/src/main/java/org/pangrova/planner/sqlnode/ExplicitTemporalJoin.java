package org.pangrova.planner.sqlnode;

import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlAsofJoin;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.pangrova.parser.api.ast.Identifier;

/** Original ASOF syntax binding, captured before Calcite can clone the standard SQL tree. */
public final class ExplicitTemporalJoin extends SqlAsofJoin {
    public static final String PLANNER_HINT = "PANGROVA_INTERNAL_ASOF_V1";

    private final Arguments arguments;

    /** Retains explicit observation options beside the validator's canonical ASOF shape. */
    public ExplicitTemporalJoin(SqlParserPos pos, SqlNode reference, SqlNode observation,
            SqlNode groupKeys, SqlNode timeMatch, boolean leftOuter, Arguments arguments) {
        super(pos, reference, SqlLiteral.createBoolean(false, pos),
                (leftOuter ? JoinType.LEFT_ASOF : JoinType.ASOF).symbol(pos), observation,
                JoinConditionType.ON.symbol(pos), groupKeys, timeMatch);
        this.arguments = arguments;
    }

    public Arguments arguments() {
        return arguments;
    }

    /** Requires a direct, right-alias-qualified column for deterministic ordering. */
    public static String observationColumn(Identifier name, String rightAlias) {
        if (name.parts().size() != 2 || !name.parts().get(0).equalsIgnoreCase(rightAlias)) {
            throw new IllegalArgumentException("ASOF TIE_BREAK BY must name fields of the explicit observation alias");
        }
        return name.parts().get(1);
    }

    public record Arguments(String sequence, String observationId, long toleranceNs, boolean nearest,
            java.util.Optional<org.pangrova.parser.api.ast.JoinClause.TemporalInputBudget> resourceBudget) {}
}
