package org.pangrova.connector.paimon;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonRetainedLogicalRowsTest {
    @Test
    void returnsRowsOnlyWhileTheOriginalReadStaysOpen() throws Exception {
        var reader = new Reader(() -> {});
        List<Integer> rows = new ArrayList<>();
        assertThat(PaimonRetainedLogicalRows.consume(reader, 1, () -> {}, row -> rows.add(row.getInt(0))))
                .isOne();
        assertThat(rows).containsExactly(3);
        assertThat(reader.batches).isEqualTo(2);
        assertThat(reader.released).isOne();
    }

    @Test
    void returnedBatchIsReleasedWithoutDeliveringRowsWhenTheOriginalReadEndsDuringFetch() {
        var current = new AtomicBoolean(true);
        var reader = new Reader(() -> current.set(false));
        List<Integer> rows = new ArrayList<>();
        assertThatThrownBy(() -> PaimonRetainedLogicalRows.consume(reader, 1, () -> {
            if (!current.get()) throw new IllegalStateException("Original read ended");
        }, row -> rows.add(row.getInt(0)))).hasMessage("Original read ended");
        assertThat(rows).isEmpty();
        assertThat(reader.batches).isOne();
        assertThat(reader.released).isOne();
    }

    @Test
    void eofCannotCompleteAReadWhoseOriginalOwnerEndsDuringTheFinalFetch() {
        var current = new AtomicBoolean(true);
        var reader = new Reader(() -> {}, () -> current.set(false));
        List<Integer> rows = new ArrayList<>();
        assertThatThrownBy(() -> PaimonRetainedLogicalRows.consume(reader, 1, () -> {
            if (!current.get()) throw new IllegalStateException("Original read ended");
        }, row -> rows.add(row.getInt(0)))).hasMessage("Original read ended");
        assertThat(rows).containsExactly(3);
        assertThat(reader.batches).isEqualTo(2);
        assertThat(reader.released).isOne();
    }

    @Test
    void rejectsNegativePhysicalRowsBeforeReadingAnySdkBatch() {
        var reader = new Reader(() -> {});
        List<Integer> rows = new ArrayList<>();
        assertThatThrownBy(() -> PaimonRetainedLogicalRows.consume(reader, -1, () -> {},
                row -> rows.add(row.getInt(0))))
                .isInstanceOf(IOException.class).hasMessageContaining("physical row bound");
        assertThat(reader.batches).isZero();
        assertThat(rows).isEmpty();
    }

    @Test
    void preservesDeliveryFailureWhenSdkBatchReleaseAlsoFails() {
        var delivery = new IllegalArgumentException("Cannot decode the retained value");
        var cleanup = new IllegalStateException("Cannot release the SDK batch");
        var reader = new Reader(() -> {}, () -> {}, () -> { throw cleanup; });
        assertThatThrownBy(() -> PaimonRetainedLogicalRows.consume(reader, 1, () -> {}, row -> {
            throw delivery;
        })).isSameAs(delivery);
        assertThat(delivery.getSuppressed()).containsExactly(cleanup);
        assertThat(reader.released).isOne();
    }

    @Test
    void mergedLogicalCountCanBeLessThanPhysicalInputs() throws IOException {
        var reader = new Reader(() -> {});
        List<Integer> rows = new ArrayList<>();
        assertThat(PaimonRetainedLogicalRows.consume(reader, 3, () -> {}, row -> rows.add(row.getInt(0))))
                .isOne();
        assertThat(rows).containsExactly(3);
    }

    private static final class Reader implements RecordReader<InternalRow> {
        private final Runnable duringFetch;
        private final Runnable duringEof;
        private final Runnable onRelease;
        private int batches;
        private int released;

        private Reader(Runnable duringFetch) {
            this(duringFetch, () -> {});
        }

        private Reader(Runnable duringFetch, Runnable duringEof) {
            this(duringFetch, duringEof, () -> {});
        }

        private Reader(Runnable duringFetch, Runnable duringEof, Runnable onRelease) {
            this.onRelease = onRelease;
            this.duringFetch = duringFetch;
            this.duringEof = duringEof;
        }

        @Override
        public RecordIterator<InternalRow> readBatch() {
            if (++batches > 1) {
                duringEof.run();
                return null;
            }
            duringFetch.run();
            return new RecordIterator<>() {
                private boolean delivered;

                @Override public InternalRow next() {
                    if (delivered) return null;
                    delivered = true;
                    return GenericRow.of(3);
                }

                @Override public void releaseBatch() {
                    released++;
                    onRelease.run();
                }
            };
        }

        @Override public void close() {}
    }
}
