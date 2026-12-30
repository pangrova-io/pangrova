package org.pangrova.server.coordinator.governance;

import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** Executes unmodified quality SELECTs over typed, nullable rows in one isolated Calcite schema. */
final class QualitySqlOracle implements AutoCloseable {
    static final String CATALOG = "catalog";
    final CalciteConnection connection;
    private final SchemaPlus schema;

    QualitySqlOracle(String name) throws SQLException {
        connection = DriverManager.getConnection("jdbc:calcite:caseSensitive=false;unquotedCasing=UNCHANGED")
                .unwrap(CalciteConnection.class);
        var root = connection.getRootSchema();
        var catalog = root.add(CATALOG, new AbstractSchema());
        schema = catalog.add(name, new AbstractSchema());
        connection.setSchema(CATALOG);
    }

    Rows table(String name, String... columns) {
        var rows = new Rows(List.of(columns));
        schema.add(name, rows);
        return rows;
    }

    void drop(String name) {
        if (!schema.removeTable(name)) throw new AssertionError("Unknown relation " + name);
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }

    static final class Rows extends AbstractTable implements ScannableTable {
        private final List<String> columns;
        private final List<Object[]> values = new ArrayList<>();

        Rows(List<String> columns) {
            this.columns = columns;
        }

        void append(Object... fields) {
            if (fields.length != columns.size()) throw new IllegalArgumentException("Wrong row width");
            values.add(fields.clone());
        }

        void column(String name, Object... sequence) {
            int index = columns.indexOf(name);
            if (index < 0) throw new IllegalArgumentException("Unknown column " + name);
            for (var value : sequence) {
                var row = new Object[columns.size()];
                row[index] = value;
                values.add(row);
            }
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory factory) {
            var builder = factory.builder();
            for (var name : columns) {
                builder.add(name, switch (name) {
                    case "label", "status", "drop" -> SqlTypeName.VARCHAR;
                    default -> SqlTypeName.INTEGER;
                }).nullable(true);
            }
            return builder.build();
        }

        @Override
        public Enumerable<Object[]> scan(DataContext context) {
            return Linq4j.asEnumerable(values);
        }
    }
}
