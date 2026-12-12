package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.RetainedReadContract;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.RetainedReadRelease;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual local SDK metadata CAS and immutable intent re-observation, not a public cleanup route. */
class IcebergRetainedReadReleaseTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "events");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void hadoopCatalogCannotMutateUnqualifiedRetainedRole() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2"));
            table.newAppend().appendFile(write(table, 1)).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var request = hold(provider, table, "BEFORE");
            assertThatThrownBy(() -> provider.releaseRetainedRead(request)).hasMessageContaining("original JDBC");
            assertThat(provider.resolveExactSnapshot(request.pin()).snapshotId())
                    .hasValue(request.selectedSnapshot());
        }
    }

    static void verifyPublicOriginalFullEligibility(String jdbcUrl, String user, String password, Path warehouse)
            throws Exception {
        String name = "original_full_" + UUID.randomUUID();
        try (var catalog = catalog(name, jdbcUrl, user, password, warehouse.resolve("jdbc"))) {
            var table = create(catalog);
            table.newAppend().appendFile(write(table, 1)).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var selected = IcebergReadBinder.bindData(table,
                    IcebergTableHandleFactory.fromTable("db", "events", table), null);
            var snapshot = provider.describeOriginalRetainedFull(SOURCE, "fixture", selected, "fixture-policy")
                    .orElseThrow();
            assertThat(provider.originalRetainedReadContract())
                    .contains(RetainedReadContract.ORIGINAL_ICEBERG_ROLE_HOLDS_V1);
            assertThat(provider.recognizesExactReadToken(snapshot)).isTrue();
            var pin = provider.pin(SOURCE, "fixture", snapshot,
                    "materialization-retained-v1:" + UUID.randomUUID() + ":TARGET");
            var physical = selected.schemaIdentity().orElseThrow().tableIdentity();
            var request = new RetainedReadRelease.Request(UUID.randomUUID(), pin, selected.snapshotId().orElseThrow(),
                    selected.sourceIdentity(), UUID.fromString(physical.formatTableUuid()), table.location());
            assertThat(provider.resolveExactSnapshot(pin).snapshotId()).hasValue(request.selectedSnapshot());
            table.refresh();
            table.newAppend().appendFile(write(table, 2)).commit();
            assertThat(provider.resolveExactSnapshot(pin).snapshotId()).hasValue(request.selectedSnapshot());
            var historical = IcebergReadBinder.bindData(table,
                    IcebergTableHandleFactory.fromTable("db", "events", table)
                            .withSnapshotId(request.selectedSnapshot()), null);
            assertThat(provider.describeOriginalRetainedFull(SOURCE, "fixture", historical, "fixture-policy"))
                    .isEmpty();
            assertThat(provider.describeSelected(SOURCE, "fixture", historical, "fixture-policy").snapshotToken())
                    .isEqualTo(Long.toString(request.selectedSnapshot()));
            assertThat(provider.releaseRetainedRead(request).matches(request)).isTrue();
        }
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.resolve("hadoop").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA);
            table.newAppend().appendFile(write(table, 1)).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var selected = IcebergReadBinder.bindData(table,
                    IcebergTableHandleFactory.fromTable("db", "events", table), null);
            assertThat(provider.describeOriginalRetainedFull(SOURCE, "fixture", selected, "fixture-policy"))
                    .isEmpty();
            assertThat(provider.describeSelected(SOURCE, "fixture", selected, "fixture-policy").snapshotToken())
                    .isEqualTo(Long.toString(selected.snapshotId().orElseThrow()));
        }
    }

    static void verifyJdbcReplay(String jdbcUrl, String user, String password, Path warehouse) throws Exception {
        RetainedReadRelease.Request request;
        long first;
        String name = "retained_release_" + UUID.randomUUID();
        try (var catalog = catalog(name, jdbcUrl, user, password, warehouse)) {
            var table = create(catalog);
            table.newAppend().appendFile(write(table, 1)).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            request = hold(provider, table, "BEFORE");
            first = request.selectedSnapshot();
            table.refresh();
            table.newAppend().appendFile(write(table, 2)).commit();
            var independent = hold(provider, table, "TARGET");
            assertThat(independent.selectedSnapshot()).isNotEqualTo(first);
            var released = provider.releaseRetainedRead(request);
            assertThat(released.matches(request)).isTrue();
            table.refresh();
            table.expireSnapshots().expireSnapshotId(first).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(first)).isNull(); // only fixture metadata expiry, no data deletion
            assertThat(provider.resolveExactSnapshot(independent.pin()).snapshotId())
                    .hasValue(independent.selectedSnapshot());
        }
        try (var reopened = catalog(name, jdbcUrl, user, password, warehouse)) {
            var provider = new IcebergMaterializationSourceProvider("lake", reopened);
            var replay = provider.releaseRetainedRead(request);
            assertThat(replay.matches(request)).isTrue();
            assertThat(reopened.loadTable(TABLE).snapshot(first)).isNull();
            var different = new RetainedReadRelease.Request(request.intentId(), request.pin(),
                    request.selectedSnapshot(), request.sourceIdentity(), UUID.randomUUID(), request.tableLocation());
            assertThatThrownBy(() -> provider.releaseRetainedRead(different)).hasMessageContaining("identity");
            var notLocal = new RetainedReadRelease.Request(request.intentId(), request.pin(),
                    request.selectedSnapshot(), request.sourceIdentity(), request.tableUuid(), "s3://unqualified/local-fixture");
            assertThatThrownBy(() -> provider.releaseRetainedRead(notLocal)).hasMessageContaining("original JDBC");
        }
    }

    static void verifyJdbcConcurrent(String jdbcUrl, String user, String password, Path warehouse) throws Exception {
        String name = "retained_release_" + UUID.randomUUID();
        try (var first = catalog(name, jdbcUrl, user, password, warehouse);
                var second = catalog(name, jdbcUrl, user, password, warehouse)) {
            var table = create(first);
            table.newAppend().appendFile(write(table, 1)).commit();
            var owner = new IcebergMaterializationSourceProvider("lake", first);
            var other = new IcebergMaterializationSourceProvider("lake", second);
            var intent = hold(owner, table, "BEFORE");
            var independent = hold(owner, table, "TARGET");
            // Independently committed ordinary metadata must invalidate the frozen
            // base of this exact tag-removal transaction.
            var operations = ((HasTableOperations) first.loadTable(TABLE)).operations();
            var frozen = operations.refresh();
            second.loadTable(TABLE).updateProperties().set("release.fixture.revision", "new").commit();
            String tag = IcebergMaterializationPins.tagName(intent.pin().pinOwner(), intent.selectedSnapshot());
            assertThatThrownBy(() -> IcebergRetainedReadRelease.removeObservedReference(
                    operations, frozen, intent, tag)).hasMessageContaining("no confirmed outcome");
            assertThat(second.loadTable(TABLE).properties()).containsEntry("release.fixture.revision", "new");
            assertThat(owner.resolveExactSnapshot(intent.pin()).snapshotId()).hasValue(intent.selectedSnapshot());
            var pool = Executors.newFixedThreadPool(2);
            try {
                var a = pool.submit(() -> removeOrProveAfterConflict(owner, intent));
                var b = pool.submit(() -> removeOrProveAfterConflict(other, intent));
                assertThat(List.of(a.get(30, TimeUnit.SECONDS), b.get(30, TimeUnit.SECONDS)))
                        .allMatch(receipt -> receipt.matches(intent));
            } finally {
                pool.shutdownNow();
            }
            assertThat(owner.resolveExactSnapshot(independent.pin()).snapshotId())
                    .hasValue(independent.selectedSnapshot());
            assertThat(owner.releaseRetainedRead(intent).matches(intent)).isTrue();
            assertThatThrownBy(() -> owner.resolveExactSnapshot(intent.pin()))
                    .isInstanceOf(MaterializationSourceException.class);
        }
    }

    private static RetainedReadRelease.Receipt removeOrProveAfterConflict(
            IcebergMaterializationSourceProvider provider, RetainedReadRelease.Request intent) {
        try {
            return provider.releaseRetainedRead(intent);
        } catch (MaterializationSourceException conflict) {
            // The first transport outcome is not accepted. Fresh exact
            // observation of the same physical identity completes the retry.
            return provider.releaseRetainedRead(intent);
        }
    }

    private static JdbcCatalog catalog(String name, String url, String user, String password, Path warehouse) {
        var properties = Map.of("type", "jdbc", "uri", url, "warehouse", warehouse.toUri().toString(),
                "jdbc.user", user, "jdbc.password", password, "jdbc.schema-version", "V1");
        return (JdbcCatalog) CatalogUtil.buildIcebergCatalog(name, properties, new Configuration());
    }

    private static Table create(JdbcCatalog catalog) {
        catalog.createNamespace(Namespace.of("db"));
        return catalog.createTable(TABLE, SCHEMA, org.apache.iceberg.PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
    }

    private static RetainedReadRelease.Request hold(IcebergMaterializationSourceProvider provider, Table table,
            String role) {
        table.refresh();
        var selected = IcebergReadBinder.bindData(table,
                IcebergTableHandleFactory.fromTable("db", "events", table), null);
        var snapshot = provider.describeExactSelected(SOURCE, "fixture", selected, "fixture-policy");
        var pin = provider.pin(SOURCE, "fixture", snapshot,
                "materialization-retained-v1:" + UUID.randomUUID() + ':' + role);
        var physical = selected.schemaIdentity().orElseThrow().tableIdentity();
        return new RetainedReadRelease.Request(UUID.randomUUID(), pin, selected.snapshotId().orElseThrow(),
                selected.sourceIdentity(), UUID.fromString(physical.formatTableUuid()), table.location());
    }

    private static DataFile write(Table table, long id) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            writer.write(row);
        }
        return writer.toDataFile();
    }
}
