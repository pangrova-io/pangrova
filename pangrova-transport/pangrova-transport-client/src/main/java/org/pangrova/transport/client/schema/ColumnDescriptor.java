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
package org.pangrova.transport.client.schema;

import java.sql.JDBCType;
import java.sql.Types;
import java.util.Objects;
import java.util.Optional;

/**
 * Type-erased column descriptor carrying metadata needed for JDBC ResultSetMetaData.
 * Populated from the Arrow schema by the transport decoder; contains no Arrow types.
 *
 * @param name      column name
 * @param sqlType   JDBC SQL type constant from {@link java.sql.Types}
 * @param typeName  server-side type name string
 * @param precision column precision (0 if not applicable)
 * @param scale     column scale (0 if not applicable)
 * @param allowsNull nullability declared by the actual Arrow field
 * @param vector storage contract when the field is a VECTOR
 * @param arrayElement recursively declared element for an ordinary SQL ARRAY, never a VECTOR
 */
public record ColumnDescriptor(String name, int sqlType, String typeName, int precision, int scale,
                               boolean allowsNull, Optional<VectorDeclaration> vector,
                               Optional<ColumnDescriptor> arrayElement) {
    /** Requires VECTOR presentation metadata to agree with its declared storage contract. */
    public ColumnDescriptor {
        Objects.requireNonNull(vector, "vector");
        Objects.requireNonNull(arrayElement, "arrayElement");
        if (vector.isPresent()) {
            VectorDeclaration declaration = vector.orElseThrow();
            if (sqlType != Types.ARRAY || arrayElement.isPresent()
                    || !declaration.canonicalSql().equals(typeName)
                    || precision != declaration.dimension() || scale != 0
                    || allowsNull != declaration.allowsNull()) {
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
        return vector.map(declaration ->
                declaration.elementType().arrayClass(declaration.elementAllowsNull()));
    }

}
