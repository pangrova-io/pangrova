package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/** Restores Connect's declared binary floating values without changing exact decimal parsing. */
final class DebeziumFloatingValues {
    private static final float NEGATIVE_FLOAT_ZERO = -0.0f;
    private static final double NEGATIVE_DOUBLE_ZERO = -0.0d;

    private final JsonFactory factory;
    private final byte[] encoded;
    private Set<JsonPointer> negativeZeros;

    DebeziumFloatingValues(JsonFactory factory, byte[] encoded) {
        this.factory = factory;
        this.encoded = encoded;
    }

    Float asFloat(JsonNode value, JsonPointer path) throws IOException {
        requireNumber(value);
        float restored = value.floatValue();
        if (!Float.isFinite(restored)) {
            throw unrepresentable("FLOAT32");
        }
        return restored == 0 && negativeZero(value, path) ? NEGATIVE_FLOAT_ZERO : restored;
    }

    Double asDouble(JsonNode value, JsonPointer path) throws IOException {
        requireNumber(value);
        double restored = value.doubleValue();
        if (!Double.isFinite(restored)) {
            throw unrepresentable("FLOAT64");
        }
        return restored == 0 && negativeZero(value, path) ? NEGATIVE_DOUBLE_ZERO : restored;
    }

    private static void requireNumber(JsonNode value) {
        // Preserve the original rejection of textual/non-finite numeric target inputs.
        if (!value.isNumber()) {
            throw unrepresentable("floating-point");
        }
    }

    private static CdcRecordConversionException unrepresentable(String domain) {
        return new CdcRecordConversionException("Declared CDC " + domain + " has no finite numeric value", null);
    }

    private boolean negativeZero(JsonNode value, JsonPointer path) throws IOException {
        // BigDecimal does not carry the sign of zero. Only a declared zero needs
        // the original token, and the lazy streaming scan never builds another tree.
        if (value.decimalValue().signum() != 0) {
            return false;
        }
        if (negativeZeros == null) {
            negativeZeros = readNegativeZeros();
        }
        return negativeZeros.contains(path);
    }

    private Set<JsonPointer> readNegativeZeros() throws IOException {
        Set<JsonPointer> result = new HashSet<>();
        try (var parser = factory.createParser(encoded)) {
            for (var token = parser.nextToken(); token != null; token = parser.nextToken()) {
                if (!token.isNumeric()) {
                    continue;
                }
                if (parser.getText().startsWith("-") && parser.getDecimalValue().signum() == 0) {
                    result.add(parser.getParsingContext().pathAsPointer());
                } else if (!result.isEmpty()) {
                    // Match the tree's last-value behavior for a repeated property.
                    result.remove(parser.getParsingContext().pathAsPointer());
                }
            }
        }
        return result;
    }
}
