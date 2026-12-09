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
import java.util.UUID;

/**
 * JDBC ResultSetMetaData backed by a list of {@link ColumnDescriptor}s.
 * Contains no Arrow imports — metadata is populated by {@code pangrova-transport}.
 */
public final class PangrovaResultSetMetaData implements ResultSetMetaData {

    /** Default width when the type has no specific presentation width. */
    private static final int DEFAULT_DISPLAY_SIZE = 20;
    private static final int UUID_DISPLAY_SIZE = 36;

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
        return getColumn(column).typeName();
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        ColumnDescriptor descriptor = getColumn(column);
        if (descriptor.sqlType() == Types.OTHER && descriptor.typeName().equals("UUID")) {
            return UUID.class.getName();
        }
        var vectorClass = descriptor.vectorArrayClass();
        if (vectorClass.isPresent()) return vectorClass.orElseThrow().getName();
        if (descriptor.arrayElement().isPresent()) return List.class.getName();
        return switch (getColumnType(column)) {
            case Types.BOOLEAN -> Boolean.class.getName();
            case Types.TINYINT -> Byte.class.getName();
            case Types.SMALLINT -> Short.class.getName();
            case Types.INTEGER -> Integer.class.getName();
            case Types.BIGINT -> Long.class.getName();
            case Types.FLOAT, Types.DOUBLE -> Double.class.getName();
            case Types.DECIMAL -> BigDecimal.class.getName();
            case Types.BINARY, Types.VARBINARY -> byte[].class.getName();
            case Types.DATE -> LocalDate.class.getName();
            case Types.TIME -> LocalTime.class.getName();
            case Types.TIMESTAMP -> LocalDateTime.class.getName();
            case Types.TIMESTAMP_WITH_TIMEZONE -> OffsetDateTime.class.getName();
            case Types.VARCHAR -> String.class.getName();
            default -> Object.class.getName();
        };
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
        int type = getColumnType(column);
        return type == Types.TINYINT || type == Types.SMALLINT || type == Types.INTEGER || type == Types.BIGINT
                || type == Types.FLOAT || type == Types.DOUBLE || type == Types.DECIMAL;
    }

    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        ColumnDescriptor descriptor = getColumn(column);
        int type = descriptor.sqlType();
        if (type == Types.DATE || type == Types.TIME || type == Types.TIMESTAMP
                || type == Types.TIMESTAMP_WITH_TIMEZONE) {
            return 0; // Arrow supplies temporal units, not a declared character display width.
        }
        return type == Types.OTHER && descriptor.typeName().equals("UUID")
                ? UUID_DISPLAY_SIZE : DEFAULT_DISPLAY_SIZE;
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
