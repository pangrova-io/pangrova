package org.pangrova.parser.api.ast.statement;

import java.util.Objects;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

/** Explicit metadata-only registration of one positive immutable external table revision. */
public sealed interface ExternalTableStatement extends Statement {
    Identifier tableName();

    record Register(Identifier tableName, String location, long version) implements ExternalTableStatement {
        public Register {
            requireQualified(tableName);
            Objects.requireNonNull(location);
            if (location.isBlank() || version <= 0) {
                throw new IllegalArgumentException("External registration requires a location and positive version");
            }
        }
        @Override public StatementType type() { return StatementType.REGISTER_TABLE; }
    }

    record Unregister(Identifier tableName) implements ExternalTableStatement {
        public Unregister { requireQualified(tableName); }
        @Override public StatementType type() { return StatementType.UNREGISTER_TABLE; }
    }

    private static void requireQualified(Identifier name) {
        if (Objects.requireNonNull(name).parts().size() != 3) {
            throw new IllegalArgumentException("External table registration requires a fully qualified table");
        }
    }
}
