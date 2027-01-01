package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.value.ColumnValue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/** Pre-issued SQL literal outputs for one top-level BIGINT identity transform.
 * A tuple comes from the actual sealed SQL plan, not a path supplied by a Worker. */
@Internal
public record IcebergIdentityAppendRoster(int specId, int sourceId, int fieldId, List<Tuple> tuples) {
    public static final int MAX_FILES = 64;
    private static final byte[] DOMAIN = "pangrova.iceberg.identity-append.member.v1"
            .getBytes(StandardCharsets.US_ASCII);

    /** Null is a distinct native tuple. Row multiplicities include all repeated VALUES occurrences. */
    public record Tuple(Long value, long rows) {
        public Tuple {
            if (rows < 1 || rows > 65536) throw invalid();
        }
    }

    public IcebergIdentityAppendRoster {
        tuples = List.copyOf(tuples);
        if (specId < 0 || sourceId <= 0 || fieldId <= 0
                || tuples.isEmpty() || tuples.size() > MAX_FILES) throw invalid();
        var order = Comparator.nullsFirst(Comparator.<Long>naturalOrder());
        long rows = 0;
        for (int i = 0; i < tuples.size(); i++) {
            var tuple = tuples.get(i);
            if (i > 0 && order.compare(tuples.get(i-1).value(), tuple.value()) >= 0) throw invalid();
            rows = Math.addExact(rows, tuple.rows());
        }
        if (rows > 65536) throw invalid();
    }

    /** The caller obtained the layout and source field name from the same official SDK output handle. */
    public static IcebergIdentityAppendRoster fromTask(TaskRequest task, int specId, int sourceId, int fieldId,
            String sourceName) {
        IcebergWriteTaskContract.prefix(task); // foreground SQL only: one real stage/attempt, no data/CDC/MV source
        var output = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle();
        var columns = output.getWriteColumnNamesList();
        if (columns.stream().filter(sourceName::equals).count() != 1) throw invalid();
        var counts = new TreeMap<Long,Long>(Comparator.nullsFirst(Comparator.naturalOrder()));
        for (var row : InsertLiteralRows.decode(task.getSubstraitPlan(),columns)) {
            if (!row.containsColumn(sourceName)) throw invalid();
            var field = row.get(sourceName);
            Long value;
            if (field instanceof ColumnValue.NullValue) value = null;
            else if (field instanceof ColumnValue.LongValue n) value = n.value();
            else if (field instanceof ColumnValue.IntValue n) value = (long)n.value();
            else throw invalid(); // Never round floating point, parse text or silently materialize a missing field.
            counts.merge(value,1L,Math::addExact);
            if (counts.size() > MAX_FILES) throw invalid();
        }
        var tuples = new ArrayList<Tuple>(counts.size());
        counts.forEach((value,count) -> tuples.add(new Tuple(value,count)));
        return new IcebergIdentityAppendRoster(specId,sourceId,fieldId,tuples);
    }

    /** A bounded binary value; a null has a zero payload but a distinct presence byte. */
    public byte[] encode() {
        var out = ByteBuffer.allocate(4 * Integer.BYTES + tuples.size() * (1 + 2 * Long.BYTES));
        out.putInt(specId).putInt(sourceId).putInt(fieldId).putInt(tuples.size());
        for (var tuple : tuples) out.put((byte)(tuple.value() == null ? 0 : 1))
                .putLong(tuple.value() == null ? 0 : tuple.value()).putLong(tuple.rows());
        return out.array();
    }

    public static IcebergIdentityAppendRoster decode(byte[] bytes) {
        if (bytes == null || bytes.length < 16 || bytes.length > 16 + 17 * MAX_FILES) throw invalid();
        var in = ByteBuffer.wrap(bytes);
        int spec = in.getInt(), source = in.getInt(), field = in.getInt(), count = in.getInt();
        if (count < 1 || count > MAX_FILES || in.remaining() != 17 * count) throw invalid();
        var tuples = new ArrayList<Tuple>(count);
        for (int i=0; i<count; i++) {
            int present = in.get();
            long value = in.getLong(), rows = in.getLong();
            if (present != 1 && (present != 0 || value != 0)) throw invalid();
            tuples.add(new Tuple(present == 0 ? null : value,rows));
        }
        return new IcebergIdentityAppendRoster(spec,source,field,tuples);
    }

    /** Original task allocation + exact spec/field identities + typed value, never path rendering or a prefix. */
    public String uri(IcebergIssuedWrite original, Tuple tuple) {
        Objects.requireNonNull(original);
        if (!tuples.contains(tuple)) throw invalid();
        var digest = Sha256Digests.sha256();
        digest.update(DOMAIN);
        digest.update(HexFormat.of().parseHex(original.allocationSha256()));
        digest.update(ByteBuffer.allocate(3 * Integer.BYTES + 1 + 2 * Long.BYTES)
                .putInt(specId).putInt(sourceId).putInt(fieldId).put((byte)(tuple.value() == null ? 0 : 1))
                .putLong(tuple.value() == null ? 0 : tuple.value()).putLong(tuple.rows()).array());
        return original.scope().tableRoot() + "/data/attempt-" + HexFormat.of().formatHex(digest.digest()) + ".parquet";
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Incomplete exact Iceberg identity-partition literal roster");
    }
}
