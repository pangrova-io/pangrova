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

import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.transport.client.schema.enums.VectorElementType;

import java.util.Objects;

/**
 * Declared VECTOR storage contract, expressed without Coordinator wire types.
 *
 * <p>Result transport is a client SDK boundary: a driver must be able to read a vector column without
 * protobuf-generated classes on its compile classpath. The canonical name is derived from the declared
 * precision and dimension, so a descriptor cannot expose a name that contradicts its own contract.</p>
 *
 * @param dimension         fixed coordinate count
 * @param elementType       coordinate precision
 * @param allowsNull        whether a row may omit the vector
 * @param elementAllowsNull whether an individual coordinate may be null
 */
public record VectorDeclaration(int dimension, VectorElementType elementType,
                                boolean allowsNull, boolean elementAllowsNull) {

    public VectorDeclaration {
        if (dimension < 1 || dimension > VectorLogicalType.MAX_DIMENSION) {
            throw new IllegalArgumentException("VECTOR dimension must be in [1, "
                    + VectorLogicalType.MAX_DIMENSION + "]: " + dimension);
        }
        Objects.requireNonNull(elementType, "elementType");
    }

    /** Canonical SQL name of this declaration, as surfaced through {@code ResultSetMetaData}. */
    public String canonicalSql() {
        return canonicalSql(elementType, dimension);
    }

    /** Canonical name of a storage contract, the single form producers and descriptors must agree on. */
    public static String canonicalSql(VectorElementType elementType, int dimension) {
        return elementType == VectorElementType.FLOAT64
                ? "VECTOR(" + dimension + ",DOUBLE)" : "VECTOR(" + dimension + ")";
    }
}
