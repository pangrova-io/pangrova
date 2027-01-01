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

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Independently owned, read-only JDBC view of an ordinary SQL ARRAY. */
final class ListSqlArray implements Array {
    private final ColumnDescriptor element;
    private Object[] values;

    ListSqlArray(ColumnDescriptor element, List<?> values) {
        this.element = element;
        this.values = values.stream().map(ListSqlArray::copyValue).toArray();
    }

    @Override
    public String getBaseTypeName() throws SQLException {
        requireOpen();
        return element.sqlTypeName();
    }

    @Override
    public int getBaseType() throws SQLException {
        requireOpen();
        return element.sqlType();
    }

    @Override
    public Object getArray() throws SQLException {
        requireOpen();
        return getArray(1, values.length);
    }

    @Override
    public Object getArray(Map<String, Class<?>> map) throws SQLException {
        return getArray();
    }

    @Override
    public Object getArray(long index, int count) throws SQLException {
        int start = sliceStart(index, count);
        Object[] result = new Object[count];
        for (int i = 0; i < count; i++) result[i] = copyValue(values[start + i]);
        return result;
    }

    @Override
    public Object getArray(long index, int count, Map<String, Class<?>> map) throws SQLException {
        return getArray(index, count);
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        requireOpen();
        return getResultSet(1, values.length);
    }

    @Override
    public ResultSet getResultSet(Map<String, Class<?>> map) throws SQLException {
        return getResultSet();
    }

    @Override
    public ResultSet getResultSet(long index, int count) throws SQLException {
        int start = sliceStart(index, count);
        List<Object[]> rows = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            rows.add(new Object[] {index + i, copyValue(values[start + i])});
        }
        return new StaticResultSet(List.of("INDEX", "VALUE"), List.of(Types.BIGINT, element.sqlType()), rows,
                List.of(Long.class.getName(), detachedElementClassName()));
    }

    private String detachedElementClassName() {
        if (element.vectorArrayClass().isPresent()) return element.vectorArrayClass().orElseThrow().getName();
        if (element.arrayElement().isPresent()) return Object[].class.getName();
        return JdbcColumnSemantics.className(element.sqlType(), element.sqlTypeName());
    }

    @Override
    public ResultSet getResultSet(long index, int count, Map<String, Class<?>> map) throws SQLException {
        return getResultSet(index, count);
    }

    @Override
    public void free() {
        values = null;
    }

    private int sliceStart(long index, int count) throws SQLException {
        requireOpen();
        if (index < 1 || count < 0 || index > values.length + 1L || count > values.length - (index - 1)) {
            throw new SQLException("ARRAY slice is out of range");
        }
        return Math.toIntExact(index - 1);
    }

    private void requireOpen() throws SQLException {
        if (values == null) throw new SQLException("ARRAY has been freed");
    }

    /** Recursively detach nested collections and byte/vector buffers from the current result row. */
    private static Object copyValue(Object value) {
        if (value instanceof List<?> list) {
            return list.stream().map(ListSqlArray::copyValue).toArray();
        }
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            map.forEach((key, item) -> copy.put(copyValue(key), copyValue(item)));
            return copy;
        }
        if (value instanceof Object[] array) {
            return java.util.Arrays.stream(array).map(ListSqlArray::copyValue).toArray();
        }
        if (value instanceof byte[] bytes) return bytes.clone();
        if (value instanceof float[] floats) return floats.clone();
        if (value instanceof double[] doubles) return doubles.clone();
        return value;
    }
}
