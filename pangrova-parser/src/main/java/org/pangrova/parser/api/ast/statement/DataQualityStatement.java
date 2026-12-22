package org.pangrova.parser.api.ast.statement;

import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.enums.StatementType;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

public sealed interface DataQualityStatement extends Statement {
    Identifier tableName();

    record Create(String ruleName, Identifier tableName, Expression predicate, String severity,
            Optional<String> message, Optional<String> schedule) implements DataQualityStatement {
        public Create {
            if (ruleName == null || ruleName.isBlank()) throw new IllegalArgumentException("Rule name is required");
            Objects.requireNonNull(tableName, "tableName");
            Objects.requireNonNull(predicate, "predicate");
            severity = Objects.requireNonNull(severity, "severity").toUpperCase(Locale.ROOT);
            if (!Set.of("ERROR", "WARNING", "INFO").contains(severity)) {
                throw new IllegalArgumentException("Quality severity must be ERROR, WARNING or INFO");
            }
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(schedule, "schedule");
            if (ruleName.length() > 512 || message.filter(value -> value.length() > 1024).isPresent()
                    || schedule.filter(value -> value.isBlank() || value.length() > 128).isPresent()) {
                throw new IllegalArgumentException("Quality rule exceeds its definition bounds");
            }
        }

        @Override public StatementType type() { return StatementType.CREATE_DATA_QUALITY_RULE; }
    }

    record Drop(String ruleName, Identifier tableName) implements DataQualityStatement {
        public Drop {
            if (ruleName == null || ruleName.isBlank() || ruleName.length() > 512) {
                throw new IllegalArgumentException("A quality rule name of up to 512 characters is required");
            }
            Objects.requireNonNull(tableName, "tableName");
        }

        @Override public StatementType type() { return StatementType.DROP_DATA_QUALITY_RULE; }
    }

    record Show(Identifier tableName) implements DataQualityStatement {
        public Show { Objects.requireNonNull(tableName, "tableName"); }
        @Override public StatementType type() { return StatementType.SHOW_DATA_QUALITY_RULES; }
    }

    record Run(Identifier tableName) implements DataQualityStatement {
        public Run { Objects.requireNonNull(tableName, "tableName"); }
        @Override public StatementType type() { return StatementType.RUN_DATA_QUALITY_CHECK; }
    }
}
