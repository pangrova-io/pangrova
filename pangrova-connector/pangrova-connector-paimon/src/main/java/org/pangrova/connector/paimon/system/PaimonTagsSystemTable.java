package org.pangrova.connector.paimon.system;

import java.util.ArrayList;
import java.util.List;
import java.util.Comparator;

import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.TagManager;

/**
 * Exposes Paimon tags via {@code table$tags}.
 *
 * <p>Each row represents a named tag with its associated snapshot ID
 * and creation time.</p>
 */
public final class PaimonTagsSystemTable implements ConnectorSystemTable {

    private static final List<String> COLUMNS = List.of(
            "tag_name", "snapshot_id", "create_time");

    private final Table table;

    public PaimonTagsSystemTable(Table table) {
        this.table = table;
    }

    @Override
    public List<String> columns() {
        return List.copyOf(COLUMNS);
    }

    @Override
    public List<TypedRow> rows() {
        if (!(table instanceof FileStoreTable fst)) {
            return List.of();
        }
        TagManager tagManager = fst.tagManager();
        var tags = new ArrayList<>(tagManager.tagObjects());
        tags.sort(Comparator.comparingLong(
                (Pair<Tag, String> tag) -> tag.getLeft().id())
                .thenComparing(Pair::getRight));
        List<TypedRow> rows = new ArrayList<>();
        for (var entry : tags) {
            var tag = entry.getLeft();
            var created = tag.getTagCreateTime();
            // No-TTL SDK tags contain only snapshot metadata. The actual
            // tag creation time is unknown, not the original snapshot time.
            Long createMillis = created == null ? null : Timestamp.fromLocalDateTime(created).getMillisecond();
            rows.add(TypedRow.builder()
                    .putString("tag_name", entry.getRight())
                    .putLong("snapshot_id", tag.id())
                    .putRaw("create_time", createMillis)
                    .build());
        }
        return List.copyOf(rows);
    }
}
