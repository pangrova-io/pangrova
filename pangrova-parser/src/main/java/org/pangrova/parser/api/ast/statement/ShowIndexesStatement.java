package org.pangrova.parser.api.ast.statement;

import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

/**
 * Represents SHOW INDEXES FROM/ON tableName with optional exact status.
 */
public record ShowIndexesStatement(Identifier tableName, boolean withStatus) implements Statement {

    /** Retains the original descriptor-only statement constructor. */
    public ShowIndexesStatement(Identifier tableName) {
        this(tableName, false);
    }

    @Override
    public StatementType type() {
        return StatementType.SHOW_INDEXES;
    }
}
