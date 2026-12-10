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

import org.pangrova.client.jdbc.JdbcParameterProjections.Projection;

import java.sql.ParameterMetaData;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * Parameter metadata read from what the driver will actually send.
 *
 * <p>This driver substitutes parameters client-side, so the server never reports a parameter's type. It does not
 * need to: the SQL literal the substitutor writes is decided by the bound Java class, or by the target type the
 * caller declared for a SQL null. {@link JdbcParameterProjections} turns that decision into the same canonical
 * declarations a result schema and catalog metadata report, so a caller that binds a {@code long} reads BIGINT
 * here rather than the VARCHAR this surface used to answer for every parameter.</p>
 *
 * <p>Nullability is reported as unknown because the driver neither sees the target column nor asks the server.
 * A parameter with neither a bound value nor a declared target type is reported as unknown rather than assumed
 * to be a string.</p>
 */
final class PangrovaParameterMetaData implements ParameterMetaData {

    private final int parameterCount;
    private final Map<Integer, Object> parameters;
    private final Map<Integer, Integer> declaredTypes;
    private final Map<Integer, Integer> declaredWidths;

    PangrovaParameterMetaData(int parameterCount, Map<Integer, Object> parameters,
            Map<Integer, Integer> declaredTypes, Map<Integer, Integer> declaredWidths) {
        this.parameterCount = parameterCount;
        // A SQL null is a bound value, so this map holds nulls, which Map.copyOf refuses. Sorted copy keeps the
        // defensive copy cheap and ordered the way the statement's own binding map is.
        this.parameters = Collections.unmodifiableMap(new TreeMap<>(parameters));
        this.declaredTypes = Map.copyOf(declaredTypes);
        this.declaredWidths = Map.copyOf(declaredWidths);
    }

    @Override
    public int getParameterCount() {
        return parameterCount;
    }

    @Override
    public int isNullable(int param) throws SQLException {
        projection(param);
        return ParameterMetaData.parameterNullableUnknown;
    }

    @Override
    public boolean isSigned(int param) throws SQLException {
        return projection(param).signed();
    }

    @Override
    public int getPrecision(int param) throws SQLException {
        return projection(param).precision();
    }

    @Override
    public int getScale(int param) throws SQLException {
        return projection(param).scale();
    }

    @Override
    public int getParameterType(int param) throws SQLException {
        return projection(param).sqlType();
    }

    @Override
    public String getParameterTypeName(int param) throws SQLException {
        return projection(param).typeName();
    }

    @Override
    public String getParameterClassName(int param) throws SQLException {
        return projection(param).className();
    }

    @Override
    public int getParameterMode(int param) throws SQLException {
        projection(param);
        return ParameterMetaData.parameterModeIn;
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
    }

    private Projection projection(int param) throws SQLException {
        if (param < 1 || param > parameterCount) {
            throw new SQLException("Parameter index " + param + " out of range [1, " + parameterCount + "]",
                    "07009");
        }
        return JdbcParameterProjections.project(parameters.get(param),
                declaredTypes.getOrDefault(param, 0), declaredWidths.getOrDefault(param, 0));
    }
}
