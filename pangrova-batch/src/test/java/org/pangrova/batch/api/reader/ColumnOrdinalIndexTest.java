package org.pangrova.batch.api.reader;

import org.junit.jupiter.api.Test;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnOrdinalIndexTest {
    @Test
    void wideReorderedSchemaKeepsOriginalFirstOccurrenceAndMissingOrdinals() {
        List<String> names = new ArrayList<>();
        for (int index = 0; index < 512; index++) {
            if (index != 255) names.add("column_" + index);
        }
        Collections.reverse(names);
        names.add("column_17");
        var original = List.copyOf(names);
        var source = new LinkedList<>(names);
        var index = ColumnOrdinalIndex.firstOccurrences(source);

        for (int target = 0; target < 512; target++) {
            String name = "column_" + target;
            assertThat(index.ordinal(name)).isEqualTo(original.indexOf(name));
        }
        assertThat(index.ordinal("missing")).isEqualTo(-1);
        assertThat(index.ordinal("column_17")).isLessThan(names.size() - 1);
        source.clear();
        assertThat(index.ordinal("column_0")).isEqualTo(original.indexOf("column_0"));
    }

    @Test
    void indexesSourceNamesInOnePassNoMatterHowManyTargetLookups() {
        var names = java.util.stream.IntStream.range(0, 512)
                .mapToObj(column -> "column_" + column).toList();
        var reads = new AtomicInteger();
        var counted = new AbstractList<String>() {
            @Override public String get(int index) {
                reads.incrementAndGet();
                return names.get(index);
            }

            @Override public int size() { return names.size(); }
        };
        var index = ColumnOrdinalIndex.firstOccurrences(counted);
        for (String name : names) {
            assertThat(index.ordinal(name)).isGreaterThanOrEqualTo(0);
        }
        assertThat(reads.get()).isEqualTo(names.size());
    }

    @Test
    void emptySchemaHasNoOriginalOrdinal() {
        assertThat(ColumnOrdinalIndex.firstOccurrences(List.of()).ordinal("id")).isEqualTo(-1);
    }
}
