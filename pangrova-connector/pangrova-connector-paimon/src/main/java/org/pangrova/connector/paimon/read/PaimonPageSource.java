package org.pangrova.connector.paimon.read;

import java.io.Closeable;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.connector.api.enums.PageOutputFormat;
import org.pangrova.types.value.TypedRow;
import org.pangrova.batch.api.page.NativePage;
import org.pangrova.batch.codec.ConnectorBinaryPageCodec;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Reads Paimon data files via RecordReader and produces Pages of rows.
 * Paimon SDK handles LSM merge semantics transparently.
 *
 * <p>Preferred output is columnar {@link NativePage} via {@link #getNextNativePage()}.
 * Both page formats consume the same selected SDK reader.</p>
 */
public final class PaimonPageSource implements ConnectorPageSource {

    /** Default read batch size. Configurable via constructor. */
    public static final int DEFAULT_BATCH_SIZE = 1024;

    private final RecordReader<InternalRow> reader;
    private final Closeable lease;
    private final int[] projectedOrdinals;
    private final DataType[] projectedTypes;
    private final List<String> columnNames;
    private final PageOutputFormat preferredFormat;
    private final int batchSize;
    private RecordReader.RecordIterator<InternalRow> currentBatch;
    private boolean finished;

    /** Creates a page source reading from the given record reader. */
    public PaimonPageSource(
            RecordReader<InternalRow> reader,
            List<PaimonColumnHandle> projectedColumns,
            RowType rowType,
            int batchSize,
            Closeable lease) {
        this.reader = reader;
        this.lease = java.util.Objects.requireNonNull(lease, "lease");
        var columns = List.copyOf(projectedColumns);
        this.columnNames = columns.stream().map(PaimonColumnHandle::name).toList();
        this.batchSize = batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
        this.finished = false;
        List<DataField> fields = rowType.getFields();
        Map<Integer, Integer> ordinalMap = new java.util.HashMap<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            ordinalMap.put(fields.get(i).id(), i);
        }
        this.projectedOrdinals = new int[columns.size()];
        this.projectedTypes = new DataType[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            var column = columns.get(i);
            Integer ordinal = ordinalMap.get(column.fieldId());
            if (ordinal == null) {
                throw new IllegalArgumentException("Field ID not found: " + column.fieldId());
            }
            projectedOrdinals[i] = ordinal;
            projectedTypes[i] = fields.get(ordinal).type();
        }
        // Select the existing lossless JVM page representation before consuming any rows.
        this.preferredFormat = !columnNames.isEmpty() && java.util.Arrays.stream(projectedTypes)
                .map(PaimonRowExtractor::canonicalValueClass).allMatch(ConnectorBinaryPageCodec::supportsRawClass)
                ? PageOutputFormat.NATIVE : PageOutputFormat.ROW;
    }

    @Override
    public Page getNextPage() {
        if (finished) {
            return null;
        }
        List<TypedRow> rows = readBatch();
        if (rows.isEmpty()) {
            finished = true;
            return null;
        }
        return new Page(columnNames, rows);
    }

    @Override
    public PageOutputFormat preferredFormat() {
        return preferredFormat;
    }

    @Override
    public NativePage getNextNativePage() {
        if (finished || preferredFormat != PageOutputFormat.NATIVE) {
            return null;
        }
        List<TypedRow> rows = readBatch();
        if (rows.isEmpty()) {
            finished = true;
            return null;
        }
        Page page = new Page(columnNames, rows);
        return ConnectorBinaryPageCodec.fromPage(page);
    }

    @Override
    public boolean isFinished() {
        return finished;
    }

    @Override
    public void close() {
        finished = true;
        releaseBatch();
        try {
            lease.close();
        } catch (IOException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                    "Failed to close Paimon reader", failure);
        }
    }

    private List<TypedRow> readBatch() {
        try {
            return doReadBatch();
        } catch (IOException e) {
            finished = true;
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                    "Failed to read Paimon data", e);
        }
    }

    private List<TypedRow> doReadBatch() throws IOException {
        List<TypedRow> rows = new ArrayList<>();
        while (rows.size() < batchSize) {
            InternalRow row = nextRow();
            if (row == null) {
                break;
            }
            rows.add(extractRow(row));
        }
        if (rows.isEmpty()) {
            finished = true;
        }
        return rows;
    }

    private InternalRow nextRow() throws IOException {
        while (true) {
            if (currentBatch != null) {
                InternalRow row = currentBatch.next();
                if (row != null) {
                    return row;
                }
                currentBatch.releaseBatch();
                currentBatch = null;
            }
            currentBatch = reader.readBatch();
            if (currentBatch == null) {
                return null;
            }
        }
    }

    private TypedRow extractRow(InternalRow row) {
        TypedRow.Builder builder = TypedRow.builder();
        for (int i = 0; i < projectedOrdinals.length; i++) {
            builder.put(columnNames.get(i),
                    PaimonRowExtractor.getColumnValue(row, projectedOrdinals[i], projectedTypes[i]));
        }
        return builder.build();
    }

    private void releaseBatch() {
        if (currentBatch != null) {
            currentBatch.releaseBatch();
            currentBatch = null;
        }
    }

}
