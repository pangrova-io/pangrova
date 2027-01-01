package org.pangrova.testing.integration.catalog;

import org.pangrova.types.value.TypedRow;

import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Original F01 retained fixed-primary-key generations, independent of how the SDK rows were opened. */
public final class PaimonOriginalPrimaryKeyRows {
    private PaimonOriginalPrimaryKeyRows() {}

    public static Map<Long, Long> verify(int generation, Iterable<TypedRow> rows) {
        if (generation < 0 || generation > 3) {
            throw new IllegalArgumentException("Unexpected fixed-primary-key generation " + generation);
        }
        var values = new TreeMap<Long, Long>();
        for (var row : rows) {
            var id = row.getLong("id");
            var payload = row.getLong("payload");
            assertThat(id).isNotNull();
            assertThat(payload).isNotNull();
            assertThat(values).doesNotContainKey(id);
            values.put(id, payload);
        }
        var expected = new TreeMap<Long, Long>();
        for (long id = 0; id < (generation == 0 ? 16L : 24L); id++) {
            if (generation >= 2 && id >= 4L && id < 12L) continue;
            expected.put(id, id * 10 + (generation > 0 && id >= 8L ? 1 : 0));
        }
        if (generation == 3) {
            expected.remove(0L);
            expected.remove(1L);
            expected.put(2L, 222L);
            expected.put(30L, 10L);
            expected.put(40L, 400L);
        }
        assertThat(values).containsExactlyEntriesOf(expected);
        return values;
    }
}
