package org.pangrova.client.http;

import org.pangrova.common.text.SqlNumericLiterals;
import org.pangrova.common.text.SqlText;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Client-side positional value binding. Identifiers and SQL syntax belong to the template. */
public final class SqlParameters {
    private SqlParameters() {}

    /** Replaces positional value markers exactly once and rejects any mismatch in arity. */
    public static String bind(String sql, List<?> parameters) {
        if (sql.isBlank()) throw new IllegalArgumentException("SQL must not be blank");
        var values = parameters.iterator();
        var result = new StringBuilder(sql.length());
        int start = 0;
        for (int marker; (marker = SqlText.nextParameterMarker(sql, start)) >= 0; start = marker + 1) {
            if (!values.hasNext()) throw new IllegalArgumentException("Missing SQL parameter");
            result.append(sql, start, marker);
            appendLiteral(result, sql, marker, literal(values.next()));
        }
        if (values.hasNext()) throw new IllegalArgumentException("Too many SQL parameters");
        return result.append(sql, start, sql.length()).toString();
    }

    /** Preserve lexer boundaries, including subtraction of a negative number and adjacent quotes. */
    public static void appendLiteral(StringBuilder target, String sql, int marker, String literal) {
        if (marker > 0 && needsSeparator(sql.charAt(marker - 1))) target.append(' ');
        target.append(literal);
        if (marker + 1 < sql.length() && needsSeparator(sql.charAt(marker + 1))) target.append(' ');
    }

    private static boolean needsSeparator(char c) {
        return Character.isLetterOrDigit(c) || "?-_.$'\"`".indexOf(c) >= 0;
    }

    /** Renders one scalar without accepting arbitrary object or numeric subtype formatting. */
    public static String literal(Object value) {
        if (value == null) return "NULL";
        if (value instanceof byte[] bytes) {
            return "X'" + HexFormat.of().formatHex(bytes) + "'";
        }
        if (value instanceof UUID uuid) {
            return "UUID '" + uuid + "'";
        }
        if (value instanceof Boolean b) {
            return b ? "TRUE" : "FALSE";
        }
        if (value instanceof Number number) {
            return toNumericLiteral(number);
        }
        if (value instanceof String s) {
            return "'" + s.replace("'", "''") + "'";
        }
        throw new IllegalArgumentException("Unsupported SQL parameter type: " + value.getClass().getName());
    }

    private static String toNumericLiteral(Number value) {
        Class<?> type = value.getClass();
        if (type == BigDecimal.class) {
            return exactDecimalLiteral((BigDecimal) value);
        }
        if (type == BigInteger.class) {
            BigInteger integer = (BigInteger) value;
            // The canonical parser's integer alternative is signed BIGINT.
            return integer.bitLength() <= Long.SIZE - 1
                    ? integer.toString() : exactDecimalLiteral(new BigDecimal(integer));
        }
        if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
            return value.toString();
        }
        if (type == Float.class || type == Double.class) {
            if (!Double.isFinite(value.doubleValue())) {
                throw new ArithmeticException("Non-finite numeric parameters have no SQL numeric literal");
            }
            return value.toString();
        }
        // Number (including BigDecimal/BigInteger) can be subclassed. Its virtual
        // rendering methods must never be allowed to produce executable SQL.
        throw new IllegalArgumentException("Unsupported numeric parameter type: " + type.getName());
    }

    private static String exactDecimalLiteral(BigDecimal value) {
        try {
            return SqlNumericLiterals.decimal(value);
        } catch (IllegalArgumentException invalid) {
            throw new ArithmeticException("Decimal parameter exceeds DECIMAL(38) precision or scale");
        }
    }
}
