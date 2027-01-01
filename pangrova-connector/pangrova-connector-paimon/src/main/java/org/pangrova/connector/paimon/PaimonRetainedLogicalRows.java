package org.pangrova.connector.paimon;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;

import java.io.Closeable;
import java.io.IOException;
import java.util.function.Consumer;

/** Shared delivery boundary for already accepted Paimon logical SDK batches. */
final class PaimonRetainedLogicalRows {
    private PaimonRetainedLogicalRows() {}

    static long consume(RecordReader<InternalRow> reader, long physical,
            Runnable checkpoint, Consumer<InternalRow> rows) throws IOException {
        if (physical < 0) {
            throw new IOException("Retained Paimon physical row bound is negative");
        }
        long logical = 0;
        for (;;) {
            checkpoint.run();
            var batch = reader.readBatch();
            if (batch == null) {
                checkpoint.run();
                return logical;
            }
            Closeable release = batch::releaseBatch;
            try (release) {
                // An SDK fetch can block; its returned rows still belong to the original owner.
                checkpoint.run();
                for (var row = batch.next(); row != null; row = batch.next()) {
                    if (logical == physical || !row.getRowKind().isAdd()) {
                        throw new IOException("Retained Paimon logical rows differ from the physical bound");
                    }
                    rows.accept(row);
                    logical++;
                }
            }
        }
    }
}
