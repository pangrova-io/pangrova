package org.pangrova.client.cli;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.pangrova.client.http.SqlParameters;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Binds one bounded SQL template before hashing, recording intent or contacting the server. */
final class SqlBatchInput {
    private static final int MAX_BYTES = 8 * 1024 * 1024;
    private static final int MAX_PARAMETERS = 65_536;

    private SqlBatchInput() {}

    static String read(Path file, Path parameters) throws IOException {
        String sql = LocalReceiptStore.readExact(file, MAX_BYTES);
        if (sql.isBlank()) throw new IllegalArgumentException("SQL file must not be blank");
        if (parameters == null) return sql;
        LocalReceiptStore.requireDistinct(file, parameters);
        try {
            String bound = SqlParameters.bind(sql, readParameters(parameters));
            if (bound.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
                throw new IllegalArgumentException("Bound SQL exceeds the byte limit");
            }
            return bound;
        } catch (ArithmeticException invalid) {
            throw new IllegalArgumentException("Numeric SQL parameter outside supported range");
        }
    }

    private static List<Object> readParameters(Path file) {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("SQL parameters require a regular file");
        }
        try (var input = new BoundedRequestInput(Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS), MAX_BYTES);
                var parser = JsonMapperFactory.shared().getFactory().createParser(input)) {
            if (parser.nextToken() != JsonToken.START_ARRAY) throw new IOException("Expected array");
            var values = new ArrayList<>();
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                if (parser.currentToken() == null || values.size() == MAX_PARAMETERS) {
                    throw new IOException("Missing array end or too many parameters");
                }
                values.add(scalar(parser));
            }
            if (parser.nextToken() != null) throw new IOException("Trailing data");
            return values;
        } catch (IOException | IllegalArgumentException invalid) {
            // Parser diagnostics can include parameter values.
            throw new IllegalArgumentException("Expected one bounded JSON array of scalar SQL parameters");
        }
    }

    private static Object scalar(JsonParser parser) throws IOException {
        return switch (parser.currentToken()) {
            case VALUE_TRUE, VALUE_FALSE -> parser.getBooleanValue();
            case VALUE_NULL -> null;
            case VALUE_STRING -> parser.getText();
            case VALUE_NUMBER_INT -> parser.getBigIntegerValue();
            case VALUE_NUMBER_FLOAT -> parser.getDecimalValue();
            default -> throw new IOException("Expected a scalar value");
        };
    }
}
