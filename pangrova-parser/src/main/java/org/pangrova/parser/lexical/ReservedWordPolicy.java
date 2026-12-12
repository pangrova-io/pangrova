package org.pangrova.parser.lexical;

import org.pangrova.parser.api.syntax.enums.KeywordCategory;
import org.pangrova.parser.api.enums.SqlDialect;

import org.pangrova.parser.build.antlr.PangrovaSqlLexer;
import org.pangrova.parser.build.antlr.PangrovaSqlParser;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Classifies SQL keywords as {@link KeywordCategory#RESERVED} or {@link KeywordCategory#NON_RESERVED}
 * according to the Pangrova SQL grammar ({@code PangrovaSql.g4}).
 *
 * <h3>Terminology</h3>
 * <ul>
 *   <li><b>Reserved keyword</b>: cannot be used as an unquoted identifier; the parser
 *       treats it as syntax. Example: {@code SELECT}, {@code FROM}, {@code WHERE}.
 *       To use a reserved keyword as an identifier, it must be quoted
 *       (double-quotes or backticks, depending on dialect).</li>
 *   <li><b>Non-reserved keyword</b>: recognized as a keyword in certain syntactic
 *       positions but can also be used as an unquoted identifier. Example:
 *       {@code CATALOG}, {@code REFRESH}, {@code STATUS}.
 *       The grammar's {@code nonReservedKeyword} rule lists these.</li>
 * </ul>
 *
 * <h3>ANSI SQL comparison</h3>
 * <p>The SQL:2016 standard (Part 2, Section 5.2) distinguishes reserved words from
 * non-reserved words. Pangrova's reserved set is intentionally minimal — only keywords
 * that are structurally ambiguous with identifiers are reserved.</p>
 *
 * <h3>Thread safety</h3>
 * <p>This class is immutable and thread-safe. The singleton {@link #INSTANCE} can be
 * shared across threads without synchronization.</p>
 *
 * @see SqlDialect
 */
public final class ReservedWordPolicy {

    /** Singleton instance — the keyword classification is derived from the grammar. */
    public static final ReservedWordPolicy INSTANCE = new ReservedWordPolicy();

    private static final Map<String, KeywordCategory> KEYWORD_MAP = buildKeywordMap();

    private static Map<String, KeywordCategory> buildKeywordMap() {
        var grammar = PangrovaSqlParser._ATN;
        var identifiers = grammar.nextTokens(grammar.ruleToStartState[PangrovaSqlParser.RULE_identifier]);
        Map<String, KeywordCategory> keywords = new LinkedHashMap<>();
        // The grammar declares its keyword tokens before the operators, starting with SELECT.
        for (int token = PangrovaSqlLexer.SELECT; token < PangrovaSqlLexer.AT_SIGN; token++) {
            String symbol = PangrovaSqlLexer.VOCABULARY.getSymbolicName(token);
            String word = switch (token) {
                case PangrovaSqlLexer.STRING_TYPE -> "STRING";
                case PangrovaSqlLexer.FILE_TYPE_KW -> "FILE";
                default -> symbol.endsWith("_KW") ? symbol.substring(0, symbol.length() - 3) : symbol;
            };
            keywords.put(word, identifiers.contains(token) ? KeywordCategory.NON_RESERVED : KeywordCategory.RESERVED);
        }
        return Collections.unmodifiableMap(keywords);
    }

    private ReservedWordPolicy() {
    }

    /**
     * Returns whether the given word is a reserved keyword. Reserved keywords
     * cannot be used as unquoted identifiers — they must be quoted.
     *
     * <p>The check is case-insensitive.</p>
     *
     * @param word the word to check
     * @return true if the word is a reserved keyword
     */
    public boolean isReserved(String word) {
        return classify(word) == KeywordCategory.RESERVED;
    }

    /**
     * Returns whether the given word is a non-reserved keyword. Non-reserved
     * keywords can be used as unquoted identifiers.
     *
     * <p>The check is case-insensitive.</p>
     *
     * @param word the word to check
     * @return true if the word is a non-reserved keyword
     */
    public boolean isNonReserved(String word) {
        return classify(word) == KeywordCategory.NON_RESERVED;
    }

    /**
     * Returns whether the given word is any keyword (reserved or non-reserved).
     *
     * <p>The check is case-insensitive.</p>
     *
     * @param word the word to check
     * @return true if the word is a keyword
     */
    public boolean isKeyword(String word) {
        return classify(word) != null;
    }

    /**
     * Returns the category of a keyword, or {@code null} if the word is not
     * a keyword.
     *
     * <p>The check is case-insensitive.</p>
     *
     * @param word the word to check
     * @return the category, or null if not a keyword
     */
    public KeywordCategory classify(String word) {
        if (word == null || word.isEmpty()) {
            return null;
        }
        return KEYWORD_MAP.get(word.toUpperCase(Locale.ROOT));
    }

    /**
     * Returns an unmodifiable set of all reserved keywords (upper-case).
     */
    public Set<String> reservedWords() {
        return KEYWORD_MAP.entrySet().stream()
                .filter(entry -> entry.getValue() == KeywordCategory.RESERVED)
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Returns an unmodifiable set of all non-reserved keywords (upper-case).
     */
    public Set<String> nonReservedWords() {
        return KEYWORD_MAP.entrySet().stream()
                .filter(entry -> entry.getValue() == KeywordCategory.NON_RESERVED)
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Returns an unmodifiable set of all keywords (both reserved and
     * non-reserved), upper-case.
     */
    public Set<String> allKeywords() {
        return KEYWORD_MAP.keySet();
    }

    /**
     * Returns the full keyword map: keyword (upper-case) to category.
     */
    public Map<String, KeywordCategory> keywordMap() {
        return KEYWORD_MAP;
    }

    /**
     * Quotes an identifier if it conflicts with a reserved keyword, using
     * the quoting style appropriate for the given dialect.
     *
     * <p>If the identifier is not a reserved keyword, it is returned unchanged.
     * If the dialect supports double-quotes (ANSI, TRINO, PANGROVA), the identifier
     * is double-quoted. If the dialect only supports backticks (SPARK), it is
     * backtick-quoted.</p>
     *
     * @param identifier the identifier to conditionally quote
     * @param dialect    the SQL dialect to determine quoting style
     * @return the identifier, quoted if it is a reserved keyword
     */
    public String quoteIfReserved(String identifier, SqlDialect dialect) {
        if (!isReserved(identifier)) {
            return identifier;
        }
        if (dialect.allowsDoubleQuotes()) {
            return "\"" + identifier.replace("\"", "\"\"") + "\"";
        }
        return "`" + identifier.replace("`", "``") + "`";
    }
}
