package org.pangrova.parser.api.ast;

import org.pangrova.parser.api.enums.StatementType;

/**
 * Represents SET property = value, retaining whether SQL supplied a string literal.
 * A non-string literal's spelling must not be persisted as a textual session default.
 */
public record SetSessionStatement(String propertyName, String value, boolean stringLiteral) implements Statement {

    @Override
    public StatementType type() {
        return StatementType.SET_SESSION;
    }
}
