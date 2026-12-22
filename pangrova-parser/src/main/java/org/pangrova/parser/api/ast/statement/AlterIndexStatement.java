package org.pangrova.parser.api.ast.statement;

import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

import java.util.Map;

/**
 * A rebuild without options targets the ordinary descriptor namespace.
 */
public record AlterIndexStatement(
        String indexName,
        Identifier tableName,
        Map<String, String> properties) implements Statement {

    public AlterIndexStatement(String indexName, Identifier tableName) {
        this(indexName, tableName, Map.of());
    }

    public AlterIndexStatement {
        properties = Map.copyOf(properties);
    }

    @Override
    public StatementType type() {
        return StatementType.ALTER_INDEX;
    }
}
