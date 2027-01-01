package org.pangrova.parser.api.ast.statement;

import java.util.Map;

import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

/**
 * Represents ALTER AI MODEL name SET (key = value, ...).
 */
public record AlterAiModelStatement(
        String modelName,
        Map<String, String> properties) implements Statement {

    public AlterAiModelStatement {
        properties = Map.copyOf(properties);
    }

    @Override
    public StatementType type() {
        return StatementType.ALTER_AI_MODEL;
    }
}
