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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Types;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins that the client reads a declared type from the engine's own declaration grammar and from nothing else:
 * every published spelling resolves, nested declarations keep their parameters, and text the engine never
 * authors is refused rather than mapped to the nearest-looking type.
 */
class CanonicalTypeDeclarationsTest {

    @ParameterizedTest
    @CsvSource({
            "BOOLEAN, 16, BOOLEAN, 0, 0",
            "TINYINT, -6, TINYINT, 0, 0",
            "SMALLINT, 5, SMALLINT, 0, 0",
            "INTEGER, 4, INTEGER, 0, 0",
            "BIGINT, -5, BIGINT, 0, 0",
            "FLOAT, 7, FLOAT, 0, 0",
            "DOUBLE, 8, DOUBLE, 0, 0",
            "'DECIMAL(10,2)', 3, 'DECIMAL(10,2)', 10, 2",
            "VARCHAR, 12, VARCHAR, 0, 0",
            "'VARCHAR(64)', 12, 'VARCHAR(64)', 64, 0",
            "'CHAR(8)', 1, 'CHAR(8)', 8, 0",
            "VARBINARY, -3, VARBINARY, 0, 0",
            "'BINARY(5)', -2, 'BINARY(5)', 5, 0",
            "DATE, 91, DATE, 0, 0",
            "'TIME(3)', 92, 'TIME(3)', 3, 3",
            "'TIMESTAMP(6)', 93, 'TIMESTAMP(6)', 6, 6",
            "UUID, 1111, UUID, 16, 0",
            "NULL_ONLY, 0, NULL_ONLY, 0, 0"
    })
    void resolvesEachPublishedSpellingToItsJdbcIdentity(String declaration, int sqlType, String name,
            int precision, int scale) {
        ColumnDescriptor column = CanonicalTypeDeclarations.describe("c", declaration);
        assertThat(column.sqlType()).as(declaration).isEqualTo(sqlType);
        assertThat(column.sqlTypeName()).as(declaration).isEqualTo(name);
        assertThat(column.precision()).as(declaration).isEqualTo(precision);
        assertThat(column.scale()).as(declaration).isEqualTo(scale);
    }

    @ParameterizedTest
    @ValueSource(strings = {"VARCHAR", "CHAR", "VARBINARY", "BINARY"})
    void declaredWidthKeepsTheExactIntegerDomain(String base) {
        for (int width : new int[] {1, Integer.MAX_VALUE}) {
            String declaration = base + "(" + width + ")";
            ColumnDescriptor column = CanonicalTypeDeclarations.describe("c", declaration);
            assertThat(column.sqlTypeName()).isEqualTo(declaration);
            assertThat(column.precision()).isEqualTo(width);
        }
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", base + "(0)"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(base + " length");
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", base + "(2147483648)"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(base + " parameter");
    }

    @Test
    void nanosecondStorageIsPublishedAsItsDeclaration() {
        ColumnDescriptor named = CanonicalTypeDeclarations.describe("c", "TIMESTAMP_NS");
        assertThat(named.sqlType()).isEqualTo(Types.TIMESTAMP);
        assertThat(named.sqlTypeName()).isEqualTo("TIMESTAMP(9)");
        assertThat(named.scale()).isEqualTo(9);
        ColumnDescriptor fixed = CanonicalTypeDeclarations.describe("c", "FIXED");
        assertThat(fixed.sqlType()).isEqualTo(Types.BINARY);
        assertThat(fixed.sqlTypeName()).isEqualTo("FIXED");
        assertThat(fixed.precision()).isZero();
    }

    /**
     * The type model's display name for a 32-bit float is the SQL-standard {@code REAL}; it is a declaration
     * this engine authors, and it must resolve to the published spelling rather than to JDBC's
     * double-precision {@code Types.FLOAT}.
     */
    @Test
    void typeModelRealSpellingResolvesToThePublishedFloat() {
        ColumnDescriptor real = CanonicalTypeDeclarations.describe("c", "REAL");
        assertThat(real.sqlType()).isEqualTo(Types.REAL);
        assertThat(real.sqlTypeName()).isEqualTo("FLOAT");
        ColumnDescriptor nested = CanonicalTypeDeclarations.describe("c", "ARRAY(REAL)");
        assertThat(nested.sqlTypeName()).isEqualTo("ARRAY(FLOAT)");
        assertThat(nested.arrayElement().orElseThrow().sqlType()).isEqualTo(Types.REAL);
    }

    @Test
    void temporalDeclarationWithoutParametersKeepsTheStorageScale() {
        for (String declaration : java.util.List.of("TIME", "TIMESTAMP")) {
            ColumnDescriptor column = CanonicalTypeDeclarations.describe("c", declaration);
            assertThat(column.scale()).as(declaration).isEqualTo(6);
            assertThat(column.sqlTypeName()).as(declaration).isEqualTo(declaration + "(6)");
        }
    }

    @Test
    void zonedSpellingsResolveToTheSameDeclaration() {
        ColumnDescriptor standard = CanonicalTypeDeclarations.describe("c", "TIMESTAMP WITH TIME ZONE");
        ColumnDescriptor abbreviated = CanonicalTypeDeclarations.describe("c", "TIMESTAMP_TZ");
        ColumnDescriptor parameterized = CanonicalTypeDeclarations.describe("c", "TIMESTAMP_TZ(3)");
        assertThat(standard.sqlType()).isEqualTo(Types.TIMESTAMP_WITH_TIMEZONE);
        assertThat(standard.sqlTypeName()).isEqualTo(abbreviated.sqlTypeName()).isEqualTo("TIMESTAMP_TZ(6)");
        assertThat(parameterized.sqlTypeName()).isEqualTo("TIMESTAMP_TZ(3)");
        assertThat(parameterized.scale()).isEqualTo(3);
    }

    @Test
    void nestedDeclarationsKeepTheirOwnParameters() {
        ColumnDescriptor column = CanonicalTypeDeclarations.describe("payload",
                "ARRAY(ROW(a DECIMAL(10,2),b TIMESTAMP_TZ(3)))");
        assertThat(column.sqlTypeName()).isEqualTo("ARRAY(ROW(a DECIMAL(10,2),b TIMESTAMP_TZ(3)))");
        ColumnDescriptor row = column.arrayElement().orElseThrow();
        assertThat(row.sqlType()).isEqualTo(Types.OTHER);
        assertThat(row.sqlTypeName()).isEqualTo("ROW(a DECIMAL(10,2),b TIMESTAMP_TZ(3))");
        ColumnDescriptor map = CanonicalTypeDeclarations.describe("counts", "MAP(VARCHAR,DECIMAL(20,4))");
        assertThat(map.sqlTypeName()).isEqualTo("MAP(VARCHAR,DECIMAL(20,4))");
    }

    @Test
    void vectorDeclarationCarriesItsStorageContract() {
        ColumnDescriptor float32 = CanonicalTypeDeclarations.describe("embedding", "VECTOR(384)");
        assertThat(float32.sqlType()).isEqualTo(Types.ARRAY);
        assertThat(float32.precision()).isEqualTo(384);
        assertThat(float32.sqlTypeName()).isEqualTo("VECTOR(384)");
        assertThat(float32.vector()).isPresent();
        assertThat(float32.arrayElement()).isEmpty();
        ColumnDescriptor float64 = CanonicalTypeDeclarations.describe("scores", "VECTOR(8,DOUBLE)");
        assertThat(float64.sqlTypeName()).isEqualTo("VECTOR(8,DOUBLE)");
        assertThat(float64.precision()).isEqualTo(8);
    }

    /** The aliases a hand-written table accepted are exactly the ones the engine never publishes. */
    @ParameterizedTest
    @ValueSource(strings = {"LONG", "I64", "I32", "I16", "I8", "INT", "BOOL", "BOOLEAN UNSIGNED", "BYTES",
            "STRING", "TEXT", "LIST", "FLOAT32", "FLOAT64", "NUMERIC", "DECIMAL", "BINARY", "CHAR",
            "VARIANT", "GEOMETRY", "GEOGRAPHY", "FILE", "UNKNOWN", "STRUCT(a INTEGER)", "ROW(a)"})
    void undeclaredTextIsRefused(String declaration) {
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", declaration))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Not a type declaration this engine publishes");
        assertThat(CanonicalTypeDeclarations.isPublished(declaration)).isFalse();
    }

    @Test
    void aMissingDeclarationIsReportedAsMissing() {
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("A type declaration is required");
    }

    @Test
    void malformedParametersAreRefused() {
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "DECIMAL(40,2)"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "DECIMAL(10,11)"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "ARRAY()"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "ROW(a INTEGER,a BIGINT)"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTypeDeclarations.describe("c", "VARCHAR(64) EXTRA"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publishedVocabularyResolvesAndCoversEveryClientFacingFamily() {
        var published = CanonicalTypeDeclarations.published();
        assertThat(published).hasSameSizeAs(CanonicalTypeDeclarations.publishedDeclarations());
        assertThat(published).allSatisfy(column ->
                assertThat(CanonicalTypeDeclarations.isPublished(column.sqlTypeName())).isTrue());
        assertThat(published.stream().map(ColumnDescriptor::sqlType).toList()).contains(
                Types.BOOLEAN, Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.REAL,
                Types.DOUBLE, Types.DECIMAL, Types.VARCHAR, Types.CHAR, Types.VARBINARY, Types.BINARY,
                Types.DATE, Types.TIME, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE, Types.OTHER,
                Types.ARRAY, Types.NULL);
        assertThat(CanonicalTypeDeclarations.describe("c", "VECTOR(1)").sqlTypeName())
                .isEqualTo("VECTOR(1)");
    }
}
