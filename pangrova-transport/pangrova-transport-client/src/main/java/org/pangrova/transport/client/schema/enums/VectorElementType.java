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
package org.pangrova.transport.client.schema.enums;

/**
 * Coordinate precision a client must use to read a declared VECTOR column.
 *
 * <p>Names match the cross-runtime storage contract so a driver can compare the precision it received
 * against the SQL type it exposes, without importing the Coordinator's wire types.</p>
 */
public enum VectorElementType {
    FLOAT32,
    FLOAT64;

    /** Java array class the decoder materializes for this precision at the requested nullability. */
    public Class<?> arrayClass(boolean nullable) {
        return switch (this) {
            case FLOAT32 -> nullable ? Float[].class : float[].class;
            case FLOAT64 -> nullable ? Double[].class : double[].class;
        };
    }
}
