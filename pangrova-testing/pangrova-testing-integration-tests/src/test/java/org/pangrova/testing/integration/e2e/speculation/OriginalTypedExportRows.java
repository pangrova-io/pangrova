package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.pangrova.protocol.v2.ArtifactObject;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Independently reads physical Native export bytes returned by the exact-version fixture SDK. */
final class OriginalTypedExportRows {
    private record Member(String work, int ordinal, String object) {}
    private record Row(long id, List<Integer> bits) {}

    // This is the immutable generation's existing logical object order, not SDK
    // listing order or the order in which Workers happen to complete their reports.
    private static final Comparator<Member> ORDER = Comparator.comparing(Member::work)
            .thenComparingInt(Member::ordinal).thenComparing(Member::object);

    private final int dimension;
    private final Map<Member, List<Row>> objects = new TreeMap<>(ORDER);

    OriginalTypedExportRows(int dimension) {
        this.dimension = dimension;
    }

    void add(ArtifactObject object, byte[] bytes) throws IOException {
        var rows = new ArrayList<Row>();
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
                var input = new ByteArrayInputStream(bytes);
                var arrow = new ArrowStreamReader(input, allocator)) {
            var root = arrow.getVectorSchemaRoot();
            var schema = root.getSchema();
            assertThat(schema.getFields()).extracting(field -> field.getName()).containsExactly("id", "embedding");
            assertThat(schema.findField("id").getType()).isEqualTo(new ArrowType.Int(64, true));
            var vector = schema.findField("embedding");
            // Native files use the physical Arrow list; public Flight independently
            // checks the logical VECTOR extension on the transported schema.
            assertThat(vector.getType()).isEqualTo(ArrowType.List.INSTANCE);
            assertThat(vector.getChildren()).singleElement().satisfies(child ->
                    assertThat(child.getType()).isEqualTo(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)));
            while (arrow.loadNextBatch()) {
                assertThat(root.getRowCount()).isPositive();
                for (int i = 0; i < root.getRowCount(); i++) {
                    var id = (Long) root.getVector("id").getObject(i);
                    assertThat(id).isNotNull();
                    var values = (List<?>) root.getVector("embedding").getObject(i);
                    assertThat(values).hasSize(dimension);
                    var bits = new ArrayList<Integer>(dimension);
                    for (var value : values) {
                        assertThat(value).isInstanceOf(Float.class);
                        bits.add(Float.floatToRawIntBits((Float) value));
                    }
                    rows.add(new Row(id, List.copyOf(bits)));
                }
            }
            assertThat(input.available()).as("complete physical IPC stream").isZero();
        }
        assertThat((long) rows.size()).as(object.getObjectId() + " native row count").isEqualTo(object.getRowCount());
        var member = new Member(object.getSourceObjectId(), object.getOrdinal(), object.getObjectId());
        assertThat(objects.putIfAbsent(member, List.copyOf(rows))).as("unique physical chunk").isNull();
    }

    void requireRowCount(long count) {
        var rows = orderedRows();
        assertThat((long) rows.size()).isEqualTo(count);
        assertThat(new HashSet<>(rows.stream().map(Row::id).toList())).hasSize(rows.size());
    }

    void requireExactRows(Map<Long, List<Integer>> expected, List<Long> order) {
        requireRowCount(expected.size());
        var rows = orderedRows();
        for (var row : rows) {
            assertThat(row.bits()).as("original FP32 vector for id " + row.id()).isEqualTo(expected.get(row.id()));
        }
        assertThat(rows.stream().map(Row::id).toList()).containsExactlyElementsOf(order);
    }

    private List<Row> orderedRows() {
        return objects.values().stream().flatMap(List::stream).toList();
    }
}
