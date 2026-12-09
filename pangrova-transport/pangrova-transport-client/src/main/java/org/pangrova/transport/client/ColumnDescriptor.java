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
package org.pangrova.transport.client;

import io.substrait.proto.Type;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.LogicalType;

import java.sql.JDBCType;
import java.sql.Types;
import java.util.Objects;
import java.util.Optional;

/**
 * Type-erased column descriptor carrying metadata needed for JDBC ResultSetMetaData.
 * Populated by {@link ArrowBatchDecoder} from the Arrow schema; contains no Arrow types.
 *
 * @param name      column name
 * @param sqlType   JDBC SQL type constant from {@link java.sql.Types}
 * @param typeName  server-side type name string
 * @param precision column precision (0 if not applicable)
 * @param scale     column scale (0 if not applicable)
 * @param allowsNull nullability declared by the actual Arrow field
 * @param logicalType complete canonical declaration when the field is a VECTOR
 * @param arrayElement recursively declared element for an ordinary SQL ARRAY, never a VECTOR
 */
public record ColumnDescriptor(String name, int sqlType, String typeName, int precision, int scale,
                               boolean allowsNull, Optional<LogicalType> logicalType,
                               Optional<ColumnDescriptor> arrayElement) {
    /** Requires VECTOR presentation metadata to agree with its complete schema declaration. */
    public ColumnDescriptor {
        Objects.requireNonNull(logicalType, "logicalType");
        Objects.requireNonNull(arrayElement, "arrayElement");
        if (logicalType.isPresent()) {
            LogicalType declaration = logicalType.orElseThrow();
            int dimension = VectorLogicalType.requireStorageDimension(declaration);
            boolean vectorAllowsNull = declaration.getSubstraitType().getList().getNullability()
                    == Type.Nullability.NULLABILITY_NULLABLE;
            if (sqlType != Types.ARRAY || arrayElement.isPresent() || !declaration.getCanonicalSql().equals(typeName)
                    || precision != dimension || scale != 0 || allowsNull != vectorAllowsNull) {
                throw new IllegalArgumentException("VECTOR metadata differs from its canonical declaration");
            }
        } else if (typeName.startsWith("VECTOR(")) {
            throw new IllegalArgumentException("VECTOR metadata requires its canonical declaration");
        } else if ((sqlType == Types.ARRAY) != arrayElement.isPresent()) {
            throw new IllegalArgumentException("Ordinary ARRAY metadata requires its declared element");
        }
    }

    /** JDBC name of a declared element, including nested ARRAY or provider-neutral UUID. */
    public String jdbcTypeName() {
        if (sqlType == Types.DECIMAL && precision > 0) {
            return "DECIMAL(" + precision + "," + scale + ")";
        }
        return sqlType == Types.ARRAY || sqlType == Types.OTHER
                ? typeName : JDBCType.valueOf(sqlType).getName();
    }

    /** Java array representation actually emitted by the decoder for an annotated VECTOR column. */
    public Optional<Class<?>> vectorArrayClass() {
        return logicalType.map(declaration -> {
            var element = declaration.getSubstraitType().getList().getType();
            if (element.hasFp64()) {
                return element.getFp64().getNullability() == Type.Nullability.NULLABILITY_NULLABLE
                        ? Double[].class : double[].class;
            }
            return element.getFp32().getNullability() == Type.Nullability.NULLABILITY_NULLABLE
                    ? Float[].class : float[].class;
        });
    }

}
