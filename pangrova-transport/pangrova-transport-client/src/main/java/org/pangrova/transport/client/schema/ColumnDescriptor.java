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

import java.sql.Types;
import java.util.Objects;
import java.util.Optional;

/**
 * Type-erased column descriptor carrying metadata needed for JDBC ResultSetMetaData.
 * Populated from the Arrow schema by the transport decoder; contains no Arrow types.
 *
 * @param name      column name
 * @param sqlType   JDBC SQL type constant from {@link java.sql.Types}
 * @param typeName  canonical SQL name composed by the decoder, including composite parameters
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
        } else if (sqlType == Types.DECIMAL && precision > 0
                && !typeName.equals("DECIMAL(" + precision + "," + scale + ")")) {
            // A decimal name without its declared parameters makes a CAST that changes the value domain.
            throw new IllegalArgumentException("DECIMAL metadata requires its declared precision and scale");
        } else if (sqlType == Types.REAL && !"FLOAT".equals(typeName)) {
            throw new IllegalArgumentException("Thirty-two bit float metadata requires the engine spelling FLOAT");
        } else if (sqlType == Types.NULL && !"NULL_ONLY".equals(typeName)) {
            throw new IllegalArgumentException("Null-typed metadata requires its canonical name NULL_ONLY");
        }
    }

    /**
     * The canonical SQL declaration of this column, which is the one place a client reads its spelling from.
     *
     * <p>The decoder composes this name after inspecting the real storage, so it carries the parameters the
     * engine declared: {@code TIME(6)} rather than the bare JDBC constant name {@code TIME}, {@code TIMESTAMP_TZ(6)}
     * rather than {@code TIMESTAMP_WITH_TIMEZONE}, and {@code FLOAT} rather than {@code REAL} for a 32-bit float.
     * Nothing here may restate the name from the JDBC type table, which cannot express a parameterized or
     * engine-spelled declaration.</p>
     */
    public String sqlTypeName() {
        return typeName;
    }

    /** Java array representation actually emitted by the decoder for an annotated VECTOR column. */
    public Optional<Class<?>> vectorArrayClass() {
        return vector.map(declaration ->
                declaration.elementType().arrayClass(declaration.elementAllowsNull()));
    }

}
