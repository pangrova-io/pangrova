package org.pangrova.indexing.pruning;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AvailabilityWindowPropertyTest {
    private static final String SOURCE = "lake.public.records";

    @Property
    void distinctTypedSnapshotsCannotEnterAnExactRead(@ForAll long input) {
        long positive = input & Long.MAX_VALUE;
        long id = positive == 0 ? 1 : positive;
        long other = id == Long.MAX_VALUE ? id - 1 : id + 1;
        for (String connector : List.of("iceberg", "paimon")) {
            assertThat(qualifies(split(connector, SOURCE, id, id), Long.toString(id))).isTrue();
            assertThat(qualifies(split(connector, SOURCE, other, other), Long.toString(id))).isFalse();
            assertThat(qualifies(split(connector, SOURCE, id, other), Long.toString(id))).isFalse();
        }
    }

    @Test
    void unboundLegacyPropertiesWrongTableAndMismatchedTypedEvidenceAreNotAuthority() {
        ConnectorSplit legacy = new ConnectorSplit() {
            @Override public Map<String, String> splitProperties() {
                return Map.of("paimon.snapshot_id", "7", "file_path", "data");
            }
        };
        assertThat(qualifies(legacy, "7")).isFalse();
        assertThat(qualifies(split("iceberg", SOURCE, 7, 7), null)).isFalse();
        assertThat(qualifies(split("iceberg", SOURCE, 7, 7), "0007")).isFalse();
        assertThat(qualifies(split("paimon", "another.public.records", 7, 7), "7")).isFalse();
        assertThat(qualifies(split("paimon", "records", 7, 7), "7")).isFalse();
        assertThat(qualifies(split("paimon", SOURCE, 7, 7), "7")).isTrue();
    }

    private static ConnectorSplit split(String connector, String source, long outer, long inner) {
        var file = FileSplitDetail.newBuilder();
        if (connector.equals("iceberg")) {
            file.setIceberg(IcebergSplitDetail.newBuilder().setSnapshotId(inner)
                    .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT));
        } else {
            file.setPaimon(PaimonSplitDetail.newBuilder().setSnapshotId(inner)
                    .setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND));
        }
        return new CanonicalConnectorSplit() {
            @Override public DataSplit toDataSplit() {
                return DataSplit.newBuilder().setConnectorId(connector).setSourceId(source)
                        .setSourceSnapshot(Long.toString(outer)).setFileDetail(file).build();
            }
            @Override public List<String> dataFilePaths() { return List.of("data"); }
        };
    }

    private static boolean qualifies(ConnectorSplit split, String query) {
        var descriptor = new IndexDescriptor("index", "idx", "lake", "public", "records", List.of("id"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.READY, null, 0, "7", "7",
                Instant.EPOCH, Instant.EPOCH, "default");
        var hint = new IndexHint(descriptor, new EqualTo("id", 1L));
        return IndexSplitSourceProof.qualifies(List.of(split), List.of(hint), query);
    }
}
