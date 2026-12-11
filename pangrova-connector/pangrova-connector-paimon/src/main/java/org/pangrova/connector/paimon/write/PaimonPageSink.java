package org.pangrova.connector.paimon.write;

import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.apache.paimon.table.FileStoreTable;

/** Writes ordinary append or fixed-key Paimon pages through the official SDK layout. */
public class PaimonPageSink extends AbstractPaimonPageSink {

    PaimonPageSink(FileStoreTable table, PaimonOutputTableHandle output, String tempDir) {
        super(new PaimonPageSinkContext(table, output, table.newBatchWriteBuilder(), tempDir));
    }
}
