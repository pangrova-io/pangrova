package org.pangrova.connector.api.index;

import org.pangrova.common.api.annotation.Experimental;

import java.io.Closeable;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;

/**
 * SPI contract for reading column values from a data file.
 *
 * <p>Implementations bridge the indexing module to connector-specific data
 * formats (e.g. Parquet, ORC) to extract column values for index building.</p>
 */
@Experimental
public interface ColumnValueReader extends AutoCloseable {

    /**
     * Reads the specified columns from a data file, returning an owned cursor
     * over rows where each row is a list of column values in the requested order.
     *
     * @param dataFilePath absolute path to the data file
     * @param columnNames  columns to read (order preserved in output rows)
     * @return caller-owned cursor; close after consuming, abandoning, or failing
     * @throws IOException              if the file cannot be read
     * @throws IllegalArgumentException if any column does not exist in the file
     */
    RowCursor readColumns(String dataFilePath, List<String> columnNames)
            throws IOException;

    /**
     * A single-file cursor owned by its caller, independently of the borrowed
     * reader. Successful close is idempotent and releases the cursor-owned
     * resources, including on partial consumption. Exhausted cursors retain
     * no resources. A close failure is not drain proof, even if a later
     * idempotent close returns without error.
     */
    interface RowCursor extends Iterator<List<Comparable<?>>>, Closeable {
        /** True only after successful release of all cursor-owned resources; a pure observation. */
        boolean isDrained();

        @Override
        void close() throws IOException;
    }
}
