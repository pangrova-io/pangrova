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
import org.pangrova.transport.client.schema.enums.VectorElementType;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Reads the engine's canonical SQL type declaration back into the {@link ColumnDescriptor} that describes it.
 *
 * <p>The engine authors this text where it publishes a type it declares rather than a type it stores: the
 * result schema the decoder turns into {@link ColumnDescriptor}s, and the relation returned by
 * {@code DESCRIBE}. Both follow one grammar, so a client that needs a declared type it did not just receive as
 * a result schema — catalog metadata, parameter binding, a DDL echo — reads the declaration here instead of
 * keeping its own name table. The grammar is closed: a declaration this class cannot read is reported, not
 * approximated. The behavior this replaces accepted vendor aliases ({@code LONG}, {@code STRING},
 * {@code BOOL}, {@code BYTES}, {@code FLOAT32}, {@code I64}) and so mapped a column onto a type the engine
 * never publishes, and it read precision out of any text that happened to contain parentheses.</p>
 *
 * <p>Accepted declarations are {@code BOOLEAN}, {@code TINYINT}, {@code SMALLINT}, {@code INTEGER},
 * {@code BIGINT}, {@code FLOAT}, {@code REAL}, {@code DOUBLE}, {@code DECIMAL(p,s)}, {@code VARCHAR} and
 * {@code VARCHAR(n)}, {@code CHAR(n)}, {@code VARBINARY}, {@code BINARY(n)}, {@code DATE}, {@code TIME}[{@code (p)}],
 * {@code TIMESTAMP}[{@code (p)}], {@code TIMESTAMP_TZ}[{@code (p)}], {@code TIMESTAMP WITH TIME ZONE},
 * {@code UUID}, {@code NULL_ONLY}, {@code ARRAY(<decl>)}, {@code ROW(<name> <decl>,...)},
 * {@code MAP(<decl>,<decl>)} and {@code VECTOR(n[,DOUBLE])}.</p>
 */
public final class CanonicalTypeDeclarations {

    /** Fractional digits a temporal declaration defaults to, which is the storage this engine keeps. */
    private static final int DEFAULT_TEMPORAL_SCALE = 6;

    /** A character or binary type without a declared length has no bound for a client to report. */
    private static final int UNBOUNDED = 0;

    /** Byte width of the fixed-size storage this engine uses for a UUID. */
    private static final int UUID_BYTE_WIDTH = 16;

    /** Largest DECIMAL precision this engine publishes; a larger declaration is not this engine's type. */
    private static final int MAX_DECIMAL_PRECISION = 38;

    /** A temporal scale counts fractional digits, so it is bounded by nanosecond storage. */
    private static final int MAX_TEMPORAL_SCALE = 9;

    /** Fractional digits of nanosecond temporal storage, which the engine also publishes as TIMESTAMP_NS. */
    private static final int NANOSECOND_SCALE = 9;

    /** Largest accepted declared character or binary width. */
    private static final int MAX_DECLARED_LENGTH = Integer.MAX_VALUE;

    /** The engine's published vocabulary, in the order a driver should enumerate it. */
    private static final List<String> PUBLISHED_DECLARATIONS = List.of(
            "BOOLEAN", "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "FLOAT", "DOUBLE",
            "DECIMAL(" + MAX_DECIMAL_PRECISION + ",0)", "VARCHAR", "CHAR(1)", "VARBINARY", "BINARY(1)",
            "DATE", "TIME(" + DEFAULT_TEMPORAL_SCALE + ")", "TIMESTAMP(" + DEFAULT_TEMPORAL_SCALE + ")",
            "TIMESTAMP_TZ(" + DEFAULT_TEMPORAL_SCALE + ")", "UUID", "ARRAY(INTEGER)", "ROW(a INTEGER)",
            "MAP(VARCHAR,INTEGER)", "VECTOR(1)", "NULL_ONLY");

    /** Each code this engine has a domain for, and the declaration root that names it. */
    private static final Map<Integer, String> DECLARATION_ROOTS = Map.ofEntries(
            Map.entry(Types.BIT, "BOOLEAN"), Map.entry(Types.BOOLEAN, "BOOLEAN"),
            Map.entry(Types.TINYINT, "TINYINT"), Map.entry(Types.SMALLINT, "SMALLINT"),
            Map.entry(Types.INTEGER, "INTEGER"), Map.entry(Types.BIGINT, "BIGINT"),
            Map.entry(Types.FLOAT, "DOUBLE"), Map.entry(Types.REAL, "FLOAT"),
            Map.entry(Types.DOUBLE, "DOUBLE"), Map.entry(Types.NUMERIC, "DECIMAL"),
            Map.entry(Types.DECIMAL, "DECIMAL"),
            Map.entry(Types.CHAR, "CHAR"), Map.entry(Types.NCHAR, "CHAR"),
            Map.entry(Types.VARCHAR, "VARCHAR"), Map.entry(Types.NVARCHAR, "VARCHAR"),
            Map.entry(Types.LONGVARCHAR, "VARCHAR"), Map.entry(Types.LONGNVARCHAR, "VARCHAR"),
            Map.entry(Types.CLOB, "VARCHAR"), Map.entry(Types.NCLOB, "VARCHAR"),
            Map.entry(Types.BINARY, "BINARY"), Map.entry(Types.VARBINARY, "VARBINARY"),
            Map.entry(Types.LONGVARBINARY, "VARBINARY"), Map.entry(Types.BLOB, "VARBINARY"),
            Map.entry(Types.DATE, "DATE"), Map.entry(Types.TIME, "TIME"),
            Map.entry(Types.TIMESTAMP, "TIMESTAMP"),
            Map.entry(Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_TZ"),
            Map.entry(Types.ARRAY, "ARRAY"), Map.entry(Types.NULL, "NULL_ONLY"));

    private CanonicalTypeDeclarations() {
    }

    /**
     * Resolves one canonical declaration into the descriptor of a column.
     *
     * @param columnName  name the descriptor carries; metadata callers pass the column's own name
     * @param declaration canonical declaration text authored by this engine
     * @return a descriptor whose name, JDBC code, precision and scale agree with the declaration
     * @throws IllegalArgumentException when the text is not a declaration this engine authors
     */
    public static ColumnDescriptor describe(String columnName, String declaration) {
        if (declaration == null || declaration.isBlank()) {
            throw new IllegalArgumentException("A type declaration is required");
        }
        var parser = new Parser(declaration.trim());
        ColumnDescriptor descriptor = parser.parse(columnName);
        parser.requireConsumed();
        return descriptor;
    }

    /** True when the text is a declaration this engine authors, for callers that must not throw. */
    public static boolean isPublished(String declaration) {
        try {
            describe("c", declaration);
            return true;
        } catch (IllegalArgumentException expected) {
            return false;
        }
    }

    /**
     * The engine's published vocabulary as descriptors, in the order a driver should report them.
     *
     * <p>Composite entries show the shape only: {@code ARRAY(INTEGER)} stands for the array family, whose
     * element type is declared per column.</p>
     */
    public static List<ColumnDescriptor> published() {
        var result = new ArrayList<ColumnDescriptor>(PUBLISHED_DECLARATIONS.size());
        for (String declaration : PUBLISHED_DECLARATIONS) {
            result.add(describe(declaration, declaration));
        }
        return List.copyOf(result);
    }

    /** The canonical declaration text of each published vocabulary entry. */
    public static List<String> publishedDeclarations() {
        return PUBLISHED_DECLARATIONS;
    }

    /**
     * The declaration root a declared JDBC type code denotes, empty when this engine has no such domain.
     *
     * <p>A caller that knows a code but not its parameters — a declared target type, or a {@code setNull} —
     * composes its declaration text from this root, so the code-to-name table exists in one place instead of
     * beside each driver surface that reports a type. {@code Types.FLOAT} and {@code Types.REAL} follow the JDBC
     * specification, in which {@code FLOAT} is double precision and {@code REAL} is this engine's 32-bit
     * {@code FLOAT}; a code with no engine domain, such as {@code OTHER} or {@code REF}, is reported as absent
     * rather than mapped onto a similar-looking type.</p>
     */
    public static Optional<String> declarationRoot(int sqlType) {
        return Optional.ofNullable(DECLARATION_ROOTS.get(sqlType));
    }

    /**
     * Recursive-descent reader for the closed declaration grammar.
     *
     * <p>A grammar reader rather than a regular expression because declarations nest: an element type is
     * itself a declaration, so {@code ARRAY(ROW(a DECIMAL(10,2),b TIMESTAMP_TZ(3)))} cannot be split on
     * parentheses without inventing a second, weaker grammar.</p>
     */
    private static final class Parser {
        private final String text;
        private int cursor;

        private Parser(String text) {
            this.text = text;
        }

        /** Reads one declaration and names the resulting descriptor. */
        private ColumnDescriptor parse(String name) {
            String base = parseName().toUpperCase(Locale.ROOT);
            return switch (base) {
                case "BOOLEAN" -> scalar(name, Types.BOOLEAN, "BOOLEAN", UNBOUNDED, UNBOUNDED);
                case "TINYINT" -> scalar(name, Types.TINYINT, "TINYINT", UNBOUNDED, UNBOUNDED);
                case "SMALLINT" -> scalar(name, Types.SMALLINT, "SMALLINT", UNBOUNDED, UNBOUNDED);
                case "INTEGER" -> scalar(name, Types.INTEGER, "INTEGER", UNBOUNDED, UNBOUNDED);
                case "BIGINT" -> scalar(name, Types.BIGINT, "BIGINT", UNBOUNDED, UNBOUNDED);
                case "FLOAT" -> scalar(name, Types.REAL, "FLOAT", UNBOUNDED, UNBOUNDED);
                // The type model spells the 32-bit float domain REAL, which is the SQL-standard name for it,
                // while the engine publishes FLOAT; both denote one column, so REAL resolves to that spelling
                // rather than to Types.FLOAT, which JDBC defines as double precision.
                case "REAL" -> scalar(name, Types.REAL, "FLOAT", UNBOUNDED, UNBOUNDED);
                case "DOUBLE" -> scalar(name, Types.DOUBLE, "DOUBLE", UNBOUNDED, UNBOUNDED);
                case "DECIMAL" -> decimal(name);
                case "VARCHAR" -> lengthBearing(name, Types.VARCHAR, "VARCHAR", false);
                case "VARBINARY" -> lengthBearing(name, Types.VARBINARY, "VARBINARY", false);
                case "CHAR" -> lengthBearing(name, Types.CHAR, "CHAR", true);
                case "BINARY" -> lengthBearing(name, Types.BINARY, "BINARY", true);
                case "DATE" -> scalar(name, Types.DATE, "DATE", UNBOUNDED, UNBOUNDED);
                case "TIME" -> temporal(name, Types.TIME, "TIME");
                case "TIMESTAMP" -> timestamp(name, base);
                case "TIMESTAMP_TZ" -> temporal(name, Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_TZ");
                // Nanosecond storage is published by name as well as by declaration, and both denote one
                // domain, so the declaration form is the one a client is given.
                case "TIMESTAMP_NS" -> fixedScale(name, Types.TIMESTAMP, NANOSECOND_SCALE);
                // A fixed-width binary column whose width the connector never declared keeps its published
                // name; only its family is knowable.
                case "FIXED" -> scalar(name, Types.BINARY, "FIXED", UNBOUNDED, UNBOUNDED);
                case "UUID" -> scalar(name, Types.OTHER, "UUID", UUID_BYTE_WIDTH, UNBOUNDED);
                case "NULL_ONLY" -> scalar(name, Types.NULL, "NULL_ONLY", UNBOUNDED, UNBOUNDED);
                case "ARRAY" -> array(name);
                case "ROW" -> row(name);
                case "MAP" -> map(name);
                case "VECTOR" -> vector(name);
                default -> throw refuse(base);
            };
        }

        /**
         * Reads {@code TIMESTAMP}, admitting the SQL-standard zoned spelling the type model authors and the
         * engine's own {@code TIMESTAMP_TZ} abbreviation as the same declaration.
         */
        private ColumnDescriptor timestamp(String name, String base) {
            if ("TIMESTAMP".equals(base) && acceptWords("WITH TIME ZONE")) {
                return temporal(name, Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_TZ");
            }
            return temporal(name, Types.TIMESTAMP, base);
        }

        private ColumnDescriptor scalar(String name, int sqlType, String declaration, int precision, int scale) {
            return new ColumnDescriptor(name, sqlType, declaration, precision, scale, true,
                    Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor decimal(String name) {
            expect("(");
            int precision = integer("DECIMAL");
            expect(",");
            int scale = integer("DECIMAL");
            expect(")");
            if (precision < 1 || precision > MAX_DECIMAL_PRECISION || scale < 0 || scale > precision) {
                throw refuse("DECIMAL parameters");
            }
            return new ColumnDescriptor(name, Types.DECIMAL, "DECIMAL(" + precision + "," + scale + ")",
                    precision, scale, true, Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor lengthBearing(String name, int sqlType, String base, boolean required) {
            if (!peek("(")) {
                if (required) {
                    throw refuse(base + " requires its declared width");
                }
                return scalar(name, sqlType, base, UNBOUNDED, UNBOUNDED);
            }
            expect("(");
            int length = integer(base);
            expect(")");
            if (length < 1 || length > MAX_DECLARED_LENGTH) {
                throw refuse(base + " length");
            }
            return new ColumnDescriptor(name, sqlType, base + "(" + length + ")", length, UNBOUNDED, true,
                    Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor temporal(String name, int sqlType, String base) {
            int scale = DEFAULT_TEMPORAL_SCALE;
            if (peek("(")) {
                expect("(");
                scale = integer(base);
                expect(")");
                if (scale < 0 || scale > MAX_TEMPORAL_SCALE) {
                    throw refuse(base + " scale");
                }
            }
            return new ColumnDescriptor(name, sqlType, base + "(" + scale + ")", scale, scale, true,
                    Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor array(String name) {
            expect("(");
            ColumnDescriptor element = parse("item");
            expect(")");
            return new ColumnDescriptor(name, Types.ARRAY, "ARRAY(" + element.sqlTypeName() + ")",
                    UNBOUNDED, UNBOUNDED, true, Optional.empty(), Optional.of(element));
        }

        private ColumnDescriptor row(String name) {
            expect("(");
            var fields = new LinkedHashMap<String, ColumnDescriptor>();
            do {
                String field = parseName();
                ColumnDescriptor type = parse(field);
                if (fields.putIfAbsent(field, type) != null) {
                    throw refuse("duplicate ROW field " + field);
                }
            } while (optional(","));
            expect(")");
            return new ColumnDescriptor(name, Types.OTHER, rowName(fields), UNBOUNDED, UNBOUNDED, true,
                    Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor map(String name) {
            expect("(");
            ColumnDescriptor key = parse("key");
            expect(",");
            ColumnDescriptor value = parse("value");
            expect(")");
            return new ColumnDescriptor(name, Types.OTHER,
                    "MAP(" + key.sqlTypeName() + "," + value.sqlTypeName() + ")", UNBOUNDED, UNBOUNDED, true,
                    Optional.empty(), Optional.empty());
        }

        private ColumnDescriptor vector(String name) {
            expect("(");
            int dimension = integer("VECTOR");
            VectorElementType elementType = VectorElementType.FLOAT32;
            if (optional(",")) {
                String spelling = parseName();
                if ("DOUBLE".equalsIgnoreCase(spelling)) {
                    elementType = VectorElementType.FLOAT64;
                } else {
                    throw refuse("VECTOR coordinate type " + spelling);
                }
            }
            expect(")");
            if (dimension < 1) {
                throw refuse("VECTOR dimension");
            }
            var declaration = new VectorDeclaration(dimension, elementType, true, false);
            return new ColumnDescriptor(name, Types.ARRAY, declaration.canonicalSql(), dimension, UNBOUNDED,
                    true, Optional.of(declaration), Optional.empty());
        }

        private String rowName(Map<String, ColumnDescriptor> fields) {
            var joined = new StringBuilder("ROW(");
            var separator = "";
            for (var entry : fields.entrySet()) {
                joined.append(separator).append(entry.getKey()).append(' ')
                        .append(entry.getValue().sqlTypeName());
                separator = ",";
            }
            return joined.append(')').toString();
        }

        /** Advances past separators, which the engine authors as nothing but which a caller may add. */
        private void skipSpaces() {
            while (cursor < text.length() && Character.isWhitespace(text.charAt(cursor))) {
                cursor++;
            }
        }

        /** A temporal declaration whose fractional digits come from storage rather than the declaration. */
        private ColumnDescriptor fixedScale(String name, int sqlType, int scale) {
            String declaration = sqlType == Types.TIMESTAMP_WITH_TIMEZONE ? "TIMESTAMP_TZ" : "TIMESTAMP";
            return new ColumnDescriptor(name, sqlType, declaration + "(" + scale + ")", scale, scale, true,
                    Optional.empty(), Optional.empty());
        }

        /**
         * Reads one identifier verbatim.
         *
         * <p>Type keywords are matched case-insensitively, but a ROW field name is published exactly as the
         * engine declared it, so the reader must not fold case: {@code ROW(a INTEGER)} and {@code ROW(A INTEGER)}
         * are two different shapes.</p>
         */
        private String parseName() {
            skipSpaces();
            int start = cursor;
            while (cursor < text.length() && (Character.isLetterOrDigit(text.charAt(cursor))
                    || text.charAt(cursor) == '_')) {
                cursor++;
            }
            if (start == cursor) {
                throw refuse("type or field name");
            }
            return text.substring(start, cursor);
        }

        private boolean acceptWords(String words) {
            skipSpaces();
            int lookahead = cursor;
            for (String word : words.split(" ")) {
                int end = lookahead + word.length();
                if (end > text.length()
                        || !text.regionMatches(true, lookahead, word, 0, word.length())) {
                    return false;
                }
                lookahead = end;
                while (lookahead < text.length() && Character.isWhitespace(text.charAt(lookahead))) {
                    lookahead++;
                }
            }
            cursor = lookahead;
            return true;
        }

        private int integer(String subject) {
            skipSpaces();
            int start = cursor;
            while (cursor < text.length() && Character.isDigit(text.charAt(cursor))) {
                cursor++;
            }
            if (start == cursor) {
                throw refuse(subject + " parameter");
            }
            try {
                return Integer.parseInt(text.substring(start, cursor));
            } catch (NumberFormatException overflow) {
                throw refuse(subject + " parameter");
            }
        }

        private void expect(String literal) {
            skipSpaces();
            if (!text.startsWith(literal, cursor)) {
                throw refuse("expected " + literal);
            }
            cursor += literal.length();
        }

        private boolean optional(String literal) {
            skipSpaces();
            if (!text.startsWith(literal, cursor)) {
                return false;
            }
            cursor += literal.length();
            return true;
        }

        private boolean peek(String literal) {
            skipSpaces();
            return text.startsWith(literal, cursor);
        }

        private void requireConsumed() {
            skipSpaces();
            if (cursor != text.length()) {
                throw refuse("trailing text " + text.substring(cursor));
            }
        }

        private IllegalArgumentException refuse(String subject) {
            return new IllegalArgumentException(
                    "Not a type declaration this engine publishes: " + text + " (" + subject + ")");
        }
    }
}
