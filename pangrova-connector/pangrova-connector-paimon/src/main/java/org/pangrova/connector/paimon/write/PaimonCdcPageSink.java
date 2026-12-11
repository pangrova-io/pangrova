package org.pangrova.connector.paimon.write;

import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.types.value.TypedRow;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.RowKind;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

/** Paimon CDC sink preserving source row kinds in one MERGE commit fragment. */
public class PaimonCdcPageSink extends AbstractPaimonPageSink implements ConnectorCdcPageSink {

    private final List<Column> targetKey;

    PaimonCdcPageSink(FileStoreTable table, PaimonOutputTableHandle output, String tempDir) {
        super(new PaimonPageSinkContext(table, output, resolveWriteBuilder(table), tempDir,
                isDynamicBucket(table) || isPostponeBucket(table)));
        targetKey = observeTargetKey(table);
    }

    @Override
    public List<Column> targetKeyColumns() {
        return targetKey;
    }

    private static List<Column> observeTargetKey(FileStoreTable table) {
        var rowType = table.rowType();
        var columns = new ArrayList<Column>();
        for (String key : table.primaryKeys()) {
            var field = rowType.getFields().stream().filter(candidate -> candidate.name().equals(key))
                    .findFirst().orElse(null);
            if (field == null) {
                return List.of();
            }
            try {
                columns.add(new Column(key, PaimonTypeMapper.toPangrovaType(field.type(), key, table.options()),
                        OptionalInt.of(field.id()),
                        PaimonTypeMapper.toParameterizedType(field.type(), key, table.options())));
            } catch (IllegalArgumentException unsupportedKeyType) {
                // An unsupported key observation does not change ordinary single-range CDC.
                return List.of();
            }
        }
        return List.copyOf(columns);
    }

    @Override
    public void appendRow(TypedRow row, CdcRowKind kind) {
        appendRowKind(row, switch (kind) {
            case INSERT -> RowKind.INSERT;
            case UPDATE_BEFORE -> RowKind.UPDATE_BEFORE;
            case UPDATE_AFTER -> RowKind.UPDATE_AFTER;
            case DELETE -> RowKind.DELETE;
        });
    }

    @Override
    protected CommitEventType commitEventType() {
        return CommitEventType.MERGE;
    }

    private static BatchWriteBuilder resolveWriteBuilder(FileStoreTable table) {
        if (isPostponeBucket(table)) {
            return table.copy(Map.of("bucket", "1")).newBatchWriteBuilder();
        }
        return table.newBatchWriteBuilder();
    }

    private static boolean isDynamicBucket(FileStoreTable table) {
        return "-1".equals(table.options().get("bucket"));
    }

    private static boolean isPostponeBucket(FileStoreTable table) {
        return "-2".equals(table.options().get("bucket"));
    }
}
