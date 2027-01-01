package org.pangrova.connector.iceberg;

import com.sun.management.ThreadMXBean;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK manifests; original object revisions are controlled positive planning fixtures, not cloud reads. */
class IcebergRetainedFileScanTest {
    private static final String WAREHOUSE = "s3://fixture-bucket/warehouse";
    private static final String ROOT = WAREHOUSE + "/table";
    private static final String METADATA = ROOT + "/metadata/original.json";
    private static final String SHA = "a".repeat(64);
    private static final long FILE_BYTES = 256L * 1024 * 1024;
    private static final int FILES = 8193;
    private static final int BATCH = 127;
    @TempDir Path warehouse;

    @Test
    void exactManagedRouteRequiresTheDeclaredProviderAndWarehouse() {
        var settings = new HashMap<>(Map.of("warehouse", WAREHOUSE, "type", "meta",
                "native.storage.s3.endpoint", "https://storage.example.com",
                "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true"));
        var deployment = new SourceCatalogDeployment("lake", "original", 1);
        var managed = new SourceCatalogDeclaration(deployment, "iceberg", settings, Set.of());
        assertThat(IcebergReservedWritePlan.location(managed, ROOT).baseKey()).isEqualTo("warehouse/table");
        assertThatThrownBy(() -> IcebergReservedWritePlan.location(managed, "s3://fixture-bucket/other/table"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergReservedWritePlan.location(
                new SourceCatalogDeclaration(deployment, "paimon", settings, Set.of()), ROOT))
                .isInstanceOf(IllegalArgumentException.class);
        settings.put("catalog-type", "jdbc");
        assertThatThrownBy(() -> IcebergReservedWritePlan.location(
                new SourceCatalogDeclaration(deployment, "iceberg", settings, Set.of()), ROOT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exactFileSourceConvertsOnlyRequestedBatchesFromTheOriginalSnapshot() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("raw", "source"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var retained = appendOriginalFiles(table);
            table.newAppend().appendFile(file("new-generation.parquet")).commit();

            var closed = new AtomicInteger();
            var first = IcebergRetainedFileScan.source(retained, table, null, null,
                    SplitPlanningBudget.standard(), closed::incrementAndGet);
            try {
                assertThat(first.isFinished()).isFalse();
                assertThat(first.getNextBatch(BATCH)).hasSize(BATCH);
                assertThat(closed).hasValue(0);
            } finally {
                first.close();
            }
            assertThat(closed).hasValue(1);

            var positions = new HashSet<String>();
            var source = IcebergRetainedFileScan.source(retained, table, null, null,
                    SplitPlanningBudget.standard(), closed::incrementAndGet);
            var allocation = (ThreadMXBean) ManagementFactory.getThreadMXBean();
            long before = allocation.getCurrentThreadAllocatedBytes();
            long firstPageBytes = 0;
            long maximumDescriptorBytes = 0;
            long maximumBatchRows = 0;
            try {
                while (!source.isFinished()) {
                    var batch = source.getNextBatch(BATCH);
                    if (positions.isEmpty()) firstPageBytes = allocation.getCurrentThreadAllocatedBytes() - before;
                    maximumBatchRows = Math.max(maximumBatchRows, batch.size());
                    long bytes = 0;
                    for (var item : batch) {
                        var split = CanonicalConnectorSplit.from(item);
                        assertThat(split.getSourceSnapshot()).isEqualTo(Long.toString(retained.snapshot()));
                        var uri = split.getOpaqueLocation();
                        assertThat(positions.add(uri)).isTrue();
                        assertThat(ExactSourceReadContract.require(split)).isEqualTo(retained.members().get(uri).revision());
                        bytes += split.getSerializedSize();
                    }
                    maximumDescriptorBytes = Math.max(maximumDescriptorBytes, bytes);
                }
            } finally {
                source.close();
            }
            assertThat(closed).hasValue(2);
            assertThat(positions).containsExactlyInAnyOrderElementsOf(retained.members().keySet().stream()
                    .filter(uri -> !METADATA.equals(uri)).toList());
            assertThat(maximumBatchRows).isEqualTo(BATCH);
            System.out.printf("Retained SDK split enumeration: files=%d logicalBytes=%d "
                            + "maxBatch=%d maxEncodedBatchBytes=%d firstPageThreadAllocatedBytes=%d "
                            + "totalThreadAllocatedBytes=%d%n", FILES, FILE_BYTES * FILES, maximumBatchRows,
                    maximumDescriptorBytes, firstPageBytes, allocation.getCurrentThreadAllocatedBytes() - before);
        }
    }

    private static RetainedIcebergSnapshot appendOriginalFiles(BaseTable table) {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                "iceberg", Map.of("type", "jdbc", "warehouse", WAREHOUSE,
                        "native.storage.s3.endpoint", "https://storage.example.com",
                        "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true"), Set.of());
        var location = IcebergReservedWritePlan.location(declaration, ROOT);
        var members = new HashMap<String, RetainedIcebergSnapshot.Member>();
        var append = table.newAppend();
        for (int i = 0; i < FILES; i++) {
            String name = "file-" + i + ".parquet";
            append.appendFile(file(name));
            members.put(ROOT + "/" + name, new RetainedIcebergSnapshot.Member(
                    location.exactRevision(name, "original-" + i, FILE_BYTES), SHA));
        }
        append.commit();
        var snapshot = table.currentSnapshot();
        members.put(METADATA, new RetainedIcebergSnapshot.Member(
                location.exactRevision("metadata/original.json", "original-metadata", 1), SHA));
        return new RetainedIcebergSnapshot(declaration, new SourceTableKey("tenant", new SchemaTableName("raw", "source")),
                UUID.fromString(table.operations().current().uuid()), ROOT, METADATA, snapshot.snapshotId(),
                snapshot.sequenceNumber(), SHA, members);
    }

    private static org.apache.iceberg.DataFile file(String name) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath(ROOT + "/" + name)
                .withFormat("PARQUET").withRecordCount(1_000_000).withFileSizeInBytes(FILE_BYTES).build();
    }
}
