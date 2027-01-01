package org.pangrova.parser.api.ast.statement;

import java.util.Map;

import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

/**
 * Represents CREATE AI MODEL name (key = value, ...).
 */
public record CreateAiModelStatement(
        String modelName,
        Map<String, String> properties) implements Statement {

    public CreateAiModelStatement {
        properties = Map.copyOf(properties);
    }

    @Override
    public StatementType type() {
        return StatementType.CREATE_AI_MODEL;
    }
}
