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

import java.math.BigDecimal;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * The Java-facing semantics of a JDBC type code, read by every metadata surface this driver publishes.
 *
 * <p>Result-set metadata, parameter metadata and catalog metadata describe the same column domain, so whether a
 * code is signed and which class a value of it arrives as must have one answer. A surface that kept its own table
 * eventually disagreed with the others about a column the same client had just read.</p>
 */
final class JdbcColumnSemantics {

    /** Numeric columns whose values carry a sign, so a caller can plan a fixed-width column. */
    private static final Set<Integer> SIGNED_TYPES = Set.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER,
            Types.BIGINT, Types.REAL, Types.DOUBLE, Types.DECIMAL, Types.NUMERIC);

    private JdbcColumnSemantics() {
    }

    static boolean isSigned(int sqlType) {
        return SIGNED_TYPES.contains(sqlType);
    }

    /**
     * The class this driver hands a value of this code to and accepts from a caller, which is the temporal
     * {@code java.time} type rather than its {@code java.sql} alias wherever the engine has an exact domain.
     */
    static String className(int sqlType) {
        return switch (sqlType) {
            case Types.BOOLEAN, Types.BIT -> Boolean.class.getName();
            case Types.TINYINT -> Byte.class.getName();
            case Types.SMALLINT -> Short.class.getName();
            case Types.INTEGER -> Integer.class.getName();
            case Types.BIGINT -> Long.class.getName();
            case Types.REAL -> Float.class.getName();
            case Types.DOUBLE -> Double.class.getName();
            case Types.DECIMAL, Types.NUMERIC -> BigDecimal.class.getName();
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY -> byte[].class.getName();
            case Types.DATE -> LocalDate.class.getName();
            case Types.TIME -> LocalTime.class.getName();
            case Types.TIMESTAMP -> LocalDateTime.class.getName();
            case Types.TIMESTAMP_WITH_TIMEZONE -> OffsetDateTime.class.getName();
            case Types.VARCHAR, Types.CHAR, Types.NVARCHAR, Types.NCHAR, Types.LONGVARCHAR,
                    Types.LONGNVARCHAR -> String.class.getName();
            case Types.ARRAY -> List.class.getName();
            default -> Object.class.getName();
        };
    }

    /** The class a caller sees for a column whose code cannot describe it, which is known only by name. */
    static String className(int sqlType, String sqlTypeName) {
        if (sqlType == Types.OTHER && "UUID".equals(sqlTypeName)) {
            return UUID.class.getName();
        }
        return className(sqlType);
    }
}
