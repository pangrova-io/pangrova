package org.pangrova.parser.api.ast.statement;

import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.SystemTableReference;
import org.pangrova.parser.api.enums.StatementType;

import java.util.Objects;
import java.util.Optional;

/** Describes a physical name or an explicitly decorated system relation, never an inferred suffix. */
public record DescribeTableStatement(Identifier tableName,
        Optional<SystemTableReference> systemTableRef, boolean extended) implements Statement {
    public DescribeTableStatement {
        Objects.requireNonNull(tableName, "table name");
        Objects.requireNonNull(systemTableRef, "system table");
        if (systemTableRef.isPresent() && !systemTableRef.orElseThrow().baseTable().equals(tableName)) {
            throw new IllegalArgumentException("DESCRIBE metadata base differs from the table identity");
        }
    }

    /** Legacy two-column metadata description. */
    public DescribeTableStatement(Identifier tableName, Optional<SystemTableReference> systemTableRef) {
        this(tableName, systemTableRef, false);
    }

    /** An explicitly physical name, including a quoted literal dollar character. */
    public DescribeTableStatement(Identifier tableName) {
        this(tableName, Optional.empty());
    }

    @Override
    public StatementType type() {
        return StatementType.DESCRIBE_TABLE;
    }
}
