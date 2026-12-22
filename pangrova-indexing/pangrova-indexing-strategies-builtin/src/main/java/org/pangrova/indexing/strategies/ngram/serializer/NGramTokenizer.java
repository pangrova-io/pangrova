package org.pangrova.indexing.strategies.ngram.serializer;

import java.util.Locale;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Splits strings into character n-grams for N-gram bloom filter indexing.
 */
public final class NGramTokenizer {

    private NGramTokenizer() {}

    /**
     * Extracts all character n-grams of the specified size from the input string.
     *
     * @param text     input string
     * @param ngramSize n-gram size (e.g., 3 for trigrams)
     * @return lazy grams so a long value never retains every overlapping substring
     */
    public static Stream<String> tokenize(String text, int ngramSize) {
        if (ngramSize <= 0) {
            throw new IllegalArgumentException("ngram.size must be positive");
        }
        if (text == null || text.length() < ngramSize) {
            return Stream.empty();
        }
        String lower = text.toLowerCase(Locale.ROOT);
        return IntStream.rangeClosed(0, lower.length() - ngramSize)
                .mapToObj(i -> lower.substring(i, i + ngramSize));
    }
}
