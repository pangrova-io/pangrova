package org.pangrova.parser.lexical;

import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.Token;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.parser.api.syntax.enums.KeywordCategory;
import org.pangrova.parser.build.antlr.PangrovaSqlLexer;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** Column slots in the existing physical partition transforms; other arguments remain SQL tokens. */
@Internal
public final class PartitionTransformColumnTokens {
    private PartitionTransformColumnTokens() {}

    /** Returns zero for identity or for a named shape outside the supported column-first forms. */
    public static int columnTokenCount(String functionName, List<String> arguments) {
        if (functionName == null || arguments.isEmpty()) {
            return 0;
        }
        int size = arguments.size();
        return switch (functionName.toLowerCase(Locale.ROOT)) {
            case "year", "month", "day", "hour" -> size == 1 ? 1 : 0;
            case "bucket" -> size == 1 || unsignedIntegerToken(arguments.get(size - 1)) ? Math.max(1, size - 1) : 0;
            case "truncate" -> size == 1 || size == 2 && unsignedIntegerToken(arguments.get(1)) ? 1 : 0;
            default -> 0;
        };
    }

    /**
     * Converts named single-token columns to their connector names. Do not decode a part of
     * a qualified name or expression, or reinterpret a quoted numeral in the width slot.
     */
    public static List<String> connectorArguments(String functionName, List<String> arguments) {
        int columns = columnTokenCount(functionName, arguments);
        if (columns == 0) {
            return arguments;
        }
        List<String> result = new ArrayList<>(arguments.size());
        for (int i = 0; i < columns; i++) {
            var name = singleIdentifier(arguments.get(i));
            if (name.isEmpty()) {
                return arguments;
            }
            result.add(name.orElseThrow());
        }
        result.addAll(arguments.subList(columns, arguments.size()));
        return List.copyOf(result);
    }

    private static Optional<String> singleIdentifier(String text) {
        var lexer = new PangrovaSqlLexer(CharStreams.fromString(text));
        lexer.removeErrorListeners();
        Token token = lexer.nextToken();
        if (!text.equals(token.getText()) || lexer.nextToken().getType() != Token.EOF) {
            return Optional.empty();
        }
        return switch (token.getType()) {
            case PangrovaSqlLexer.QUOTED_IDENTIFIER -> Optional.of(
                    text.substring(1, text.length() - 1).replace("\"\"", "\""));
            case PangrovaSqlLexer.BACKTICK_IDENTIFIER -> Optional.of(
                    text.substring(1, text.length() - 1).replace("``", "`"));
            case PangrovaSqlLexer.IDENTIFIER, PangrovaSqlLexer.DOLLAR_IDENTIFIER ->
                    ReservedWordPolicy.INSTANCE.isReserved(text) ? Optional.empty() : Optional.of(text);
            default -> ReservedWordPolicy.INSTANCE.classify(text) == KeywordCategory.NON_RESERVED
                    ? Optional.of(text) : Optional.empty();
        };
    }

    private static boolean unsignedIntegerToken(String text) {
        return !text.isEmpty() && text.chars().allMatch(c -> c >= '0' && c <= '9');
    }
}
