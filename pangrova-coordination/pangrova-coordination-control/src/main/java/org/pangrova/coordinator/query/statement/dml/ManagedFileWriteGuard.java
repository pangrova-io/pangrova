package org.pangrova.coordinator.query.statement.dml;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.ValidationException;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.dml.UpdateStatement;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

/**
 * Fail-closed guard for {@code FILE MANAGED} columns.
 *
 * <p>The exact Stage child has its own independently verified write admission. Ordinary writes
 * must not claim managed ownership for values whose bytes the engine has not retained.</p>
 */
public final class ManagedFileWriteGuard {

    static final String FILE_STORAGE_PROPERTY_PREFIX = FileColumnDeclaration.STORAGE_PREFIX;
    static final String MANAGED = "MANAGED";

    private ManagedFileWriteGuard() {}

    /**
     * Rejects non-null writes to {@code FILE MANAGED} columns.
     *
     * @param tableMeta the target table metadata (nullable — treated as no-op)
     * @param columns   the resolved INSERT column names, aligned with {@code valueRows}
     * @param valueRows the INSERT VALUES rows
     * @throws ValidationException when a managed FILE column receives a non-null value
     */
    public static void requireSupported(ConnectorTableMetadata tableMeta,
                                        List<String> columns,
                                        List<List<Expression>> valueRows) {
        if (tableMeta == null || columns == null || valueRows == null) {
            return;
        }
        requireRows(managedColumns(tableMeta), columns, valueRows);
    }

    /** Guards ordinary computed DML before allocating any write, without blocking untouched columns. */
    public static void requireComputedWritesSupported(ConnectorTableMetadata table, Statement statement) {
        var managed = managedColumns(table);
        if (managed.isEmpty()) return;
        if (statement instanceof InsertSelectStatement select) {
            // The source query has not executed; its values cannot certify owned FILE objects.
            for (String column : select.columns().orElse(table.columns())) {
                if (managed.contains(column)) throw unsupported(column);
            }
        } else if (statement instanceof UpdateStatement update) {
            requireAssignments(managed, update.assignments());
        } else if (statement instanceof MergeStatement merge) {
            for (var clause : merge.clauses()) {
                if (clause instanceof MergeStatement.MergeClause.WhenMatchedUpdate update) {
                    requireAssignments(managed, update.assignments());
                } else if (clause instanceof MergeStatement.MergeClause.WhenNotMatchedInsert insert) {
                    requireRows(managed, insert.columns().orElse(table.columns()), List.of(insert.values()));
                }
            }
        }
    }

    private static Set<String> managedColumns(ConnectorTableMetadata table) {
        if (table == null || table.properties().isEmpty()) return Set.of();
        return table.properties().entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(FILE_STORAGE_PROPERTY_PREFIX))
                .filter(entry -> MANAGED.equalsIgnoreCase(entry.getValue()))
                .map(entry -> entry.getKey().substring(FILE_STORAGE_PROPERTY_PREFIX.length()))
                .collect(Collectors.toUnmodifiableSet());
    }

    private static void requireRows(Set<String> managed, List<String> columns, List<List<Expression>> rows) {
        if (managed.isEmpty()) return;
        for (List<Expression> row : rows) {
            int limit = Math.min(columns.size(), row.size());
            for (int i = 0; i < limit; i++) {
                requireValue(managed, columns.get(i), row.get(i));
            }
        }
    }

    private static void requireAssignments(Set<String> managed, List<UpdateStatement.Assignment> assignments) {
        for (var assignment : assignments) requireValue(managed, assignment.column(), assignment.value());
    }

    private static void requireValue(Set<String> managed, String column, Expression value) {
        if (managed.contains(column) && !isNull(value)) throw unsupported(column);
    }

    private static ValidationException unsupported(String column) {
        return new ValidationException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                "FILE MANAGED column '" + column
                        + "' requires an exact managed import or a literal NULL; ordinary writes"
                        + " cannot claim ownership of FILE bytes");
    }

    private static boolean isNull(Expression expression) {
        return expression instanceof Literal literal && literal.isNull();
    }
}
