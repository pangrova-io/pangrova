/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.client.jdbc;

import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.math.BigDecimal;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * JDBC ResultSetMetaData backed by a list of {@link ColumnDescriptor}s.
 * Contains no Arrow imports — metadata is populated by {@code pangrova-transport}.
 */
public final class PangrovaResultSetMetaData implements ResultSetMetaData {

    /** Numeric columns whose values carry a sign, so a driver caller can plan a fixed-width column. */
    private static final Set<Integer> SIGNED_TYPES = Set.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER,
            Types.BIGINT, Types.REAL, Types.DOUBLE, Types.DECIMAL, Types.NUMERIC);

    private static final int BOOLEAN_DISPLAY_SIZE = 5;
    private static final int UUID_DISPLAY_SIZE = 36;
    private static final int INTEGER_DISPLAY_SIZE = 11;
    private static final int BIGINT_DISPLAY_SIZE = 20;
    private static final int REAL_DISPLAY_SIZE = 15;
    private static final int DOUBLE_DISPLAY_SIZE = 25;

    /** Local date and time text is {@code yyyy-MM-dd HH:mm:ss}: ten date characters and eight time characters. */
    private static final int TIMESTAMP_BASE_WIDTH = 19;

    /** A UTC offset renders as {@code +08:00} after the date and time. */
    private static final int UTC_OFFSET_WIDTH = 6;

    private final List<ColumnDescriptor> columns;

    PangrovaResultSetMetaData(List<ColumnDescriptor> columns) {
        this.columns = List.copyOf(columns);
    }

    @Override
    public int getColumnCount() {
        return columns.size();
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        return getColumn(column).name();
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        return getColumnName(column);
    }

    @Override
    public int getColumnType(int column) throws SQLException {
        return getColumn(column).sqlType();
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        return getColumn(column).sqlTypeName();
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        ColumnDescriptor descriptor = getColumn(column);
        var vectorClass = descriptor.vectorArrayClass();
        if (vectorClass.isPresent()) return vectorClass.orElseThrow().getName();
        if (descriptor.arrayElement().isPresent()) return List.class.getName();
        return switch (descriptor.sqlType()) {
            case Types.BOOLEAN -> Boolean.class.getName();
            case Types.TINYINT -> Byte.class.getName();
            case Types.SMALLINT -> Short.class.getName();
            case Types.INTEGER -> Integer.class.getName();
            case Types.BIGINT -> Long.class.getName();
            case Types.REAL -> Float.class.getName();
            case Types.DOUBLE -> Double.class.getName();
            case Types.DECIMAL -> BigDecimal.class.getName();
            case Types.BINARY, Types.VARBINARY -> byte[].class.getName();
            case Types.DATE -> LocalDate.class.getName();
            case Types.TIME -> LocalTime.class.getName();
            case Types.TIMESTAMP -> LocalDateTime.class.getName();
            case Types.TIMESTAMP_WITH_TIMEZONE -> OffsetDateTime.class.getName();
            case Types.VARCHAR -> String.class.getName();
            default -> objectClassName(descriptor);
        };
    }

    /**
     * The class the decoder actually emits for a field the JDBC type constants cannot describe: a UUID is
     * reported as its canonical name, and a ROW, MAP or NULL_ONLY field as {@link Object}.
     */
    private static String objectClassName(ColumnDescriptor descriptor) {
        return "UUID".equals(descriptor.sqlTypeName()) ? UUID.class.getName() : Object.class.getName();
    }

    @Override
    public boolean isAutoIncrement(int column) { return false; }

    @Override
    public boolean isCaseSensitive(int column) { return true; }

    @Override
    public boolean isSearchable(int column) { return true; }

    @Override
    public boolean isCurrency(int column) { return false; }

    @Override
    public int isNullable(int column) throws SQLException {
        return getColumn(column).allowsNull() ? ResultSetMetaData.columnNullable : ResultSetMetaData.columnNoNulls;
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        return SIGNED_TYPES.contains(getColumnType(column));
    }

    /**
     * The maximum width of the text this driver returns for one value of the column, or zero when the column
     * has no bounded width: an unbounded VARCHAR and a composite value have no useful value to report, and a
     * made-up constant would be read by tools as a declaration.
     */
    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        ColumnDescriptor descriptor = getColumn(column);
        return switch (descriptor.sqlType()) {
            case Types.BOOLEAN -> BOOLEAN_DISPLAY_SIZE;
            case Types.TINYINT -> 4;
            case Types.SMALLINT -> 6;
            case Types.INTEGER -> INTEGER_DISPLAY_SIZE;
            case Types.BIGINT -> BIGINT_DISPLAY_SIZE;
            case Types.REAL -> REAL_DISPLAY_SIZE;
            case Types.DOUBLE -> DOUBLE_DISPLAY_SIZE;
            case Types.DECIMAL -> descriptor.precision() + (descriptor.scale() > 0 ? 1 : 0) + 1;
            case Types.VARCHAR, Types.CHAR, Types.BINARY, Types.VARBINARY -> descriptor.precision();
            case Types.DATE -> 10;
            case Types.TIME -> fractionalWidth(8, descriptor.scale());
            case Types.TIMESTAMP -> fractionalWidth(TIMESTAMP_BASE_WIDTH, descriptor.scale());
            case Types.TIMESTAMP_WITH_TIMEZONE -> fractionalWidth(TIMESTAMP_BASE_WIDTH,
                    descriptor.scale()) + UTC_OFFSET_WIDTH;
            case Types.OTHER -> "UUID".equals(descriptor.sqlTypeName()) ? UUID_DISPLAY_SIZE : 0;
            default -> 0;
        };
    }

    private static int fractionalWidth(int base, int scale) {
        return scale > 0 ? base + 1 + scale : base;
    }

    @Override
    public String getSchemaName(int column) { return ""; }

    @Override
    public int getPrecision(int column) throws SQLException {
        return getColumn(column).precision();
    }

    @Override
    public int getScale(int column) throws SQLException {
        return getColumn(column).scale();
    }

    @Override
    public String getTableName(int column) { return ""; }

    @Override
    public String getCatalogName(int column) { return ""; }

    @Override
    public boolean isReadOnly(int column) { return true; }

    @Override
    public boolean isWritable(int column) { return false; }

    @Override
    public boolean isDefinitelyWritable(int column) { return false; }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
    }

    private ColumnDescriptor getColumn(int column) throws SQLException {
        if (column < 1 || column > columns.size()) {
            throw new SQLException("Column index out of range: " + column
                    + ", column count: " + columns.size());
        }
        return columns.get(column - 1);
    }
}
