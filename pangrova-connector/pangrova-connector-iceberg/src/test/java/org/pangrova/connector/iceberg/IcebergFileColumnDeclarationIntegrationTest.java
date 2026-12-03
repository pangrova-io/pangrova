package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Iceberg SDK schema and adjacent metadata history; no managed payload or Native data route. */
class IcebergFileColumnDeclarationIntegrationTest {
    private static final String FILE = FileColumnDeclaration.COLUMN_PREFIX;
    private static final String STORAGE = FileColumnDeclaration.STORAGE_PREFIX;
    private static final SchemaTableName NAME = new SchemaTableName("db", "corpus");
    private static final TableIdentifier ID = TableIdentifier.of("db", "corpus");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "fixture"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };

    @TempDir Path warehouse;

    @Test
    void actualCurrentAndHistoricalFileDeclarationsDoNotBorrowLatestOrOpenPayloads() throws Exception {
        try (var catalog = catalog()) {
            var metadata = new IcebergMetadata(catalog, "lake");
            metadata.createTable(SESSION, declaration(NAME, properties()));
            var table = catalog.loadTable(ID);
            var io = (IcebergReadSelectionIntegrationTest.CountingFileIO) table.io();
            var original = metadata.getTableHandle(SESSION, NAME);
            assertThat(metadata.getFileColumnDeclarations(SESSION, original)).containsExactly(
                    new FileColumnDeclaration("managed", FileColumnStorageMode.MANAGED),
                    new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL));
            String dataPath = appendWithExistingSummary(table);
            long version = table.currentSnapshot().snapshotId();
            assertThat(table.currentSnapshot().summary()).doesNotContainKeys(FILE + "managed", STORAGE + "managed");
            table.updateProperties().remove(FILE + "managed").remove(STORAGE + "managed")
                    .set(STORAGE + "external", "MANAGED").commit();
            table.refresh();
            var live = metadata.getTableHandle(SESSION, NAME);
            var historical = live.withTimeTravelSnapshot(Long.toString(version));
            Set<String> predecessors = ((HasTableOperations) table).operations().current().previousFiles().stream()
                    .map(entry -> entry.file()).collect(Collectors.toUnmodifiableSet());
            long beforeMetadata = io.reads(predecessors);
            long beforeData = io.reads(Set.of(dataPath));

            // Existing generated/vector declaration selection keeps its old, metadata-summary-only I/O.
            assertThat(metadata.getTableReadMetadata(SESSION, historical).declarationEvidence())
                    .isEqualTo(TableDeclarationEvidence.EXACT);
            assertThat(io.reads(predecessors)).isEqualTo(beforeMetadata);
            assertThat(metadata.getFileColumnDeclarations(SESSION, live)).containsExactly(
                    new FileColumnDeclaration("external", FileColumnStorageMode.MANAGED));
            assertThat(metadata.getFileColumnDeclarations(SESSION, historical)).containsExactly(
                    new FileColumnDeclaration("managed", FileColumnStorageMode.MANAGED),
                    new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL));
            assertThat(io.reads(predecessors)).isGreaterThan(beforeMetadata);
            assertThat(io.reads(Set.of(dataPath))).isEqualTo(beforeData);
        }
    }

    @Test
    void oldSummaryWithoutAdjacentMetadataCannotProveFileAbsence() throws Exception {
        try (var catalog = catalog()) {
            var metadata = new IcebergMetadata(catalog, "lake");
            metadata.createTable(SESSION, declaration(NAME, properties()));
            var table = catalog.loadTable(ID);
            table.updateProperties().set(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1")
                    .set(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").commit();
            appendWithExistingSummary(table);
            long version = table.currentSnapshot().snapshotId();
            table.updateProperties().remove(FILE + "managed").remove(STORAGE + "managed").commit();
            table.updateProperties().set("fixture.revision", "later").commit();
            var live = metadata.getTableHandle(SESSION, NAME);
            var historical = live.withTimeTravelSnapshot(Long.toString(version));
            assertThat(metadata.getFileColumnDeclarations(SESSION, live)).containsExactly(
                    new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL));
            assertThat(metadata.getTableReadMetadata(SESSION, historical).declarationEvidence())
                    .isEqualTo(TableDeclarationEvidence.EXACT);
            assertThatThrownBy(() -> metadata.getFileColumnDeclarations(SESSION, historical))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("Historical FILE declaration");
            var selected = metadata.bindRead(SESSION, historical);
            assertThat(selected.declaration().declarationEvidence()).isEqualTo(TableDeclarationEvidence.EXACT);
            assertThatThrownBy(() -> metadata.getFileColumnDeclarations(SESSION, selected.handle()))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("Historical FILE declaration");
        }
    }

    @Test
    void malformedFileCreateIsRejectedBeforeAnySdkTable() throws Exception {
        try (var catalog = catalog()) {
            var metadata = new IcebergMetadata(catalog, "lake");
            assertThatThrownBy(() -> metadata.createTable(SESSION, declaration(NAME,
                    Map.of(FILE + "id", "true", STORAGE + "id", "MANAGED"))))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical FILE");
            assertThat(catalog.tableExists(ID)).isFalse();
        }
    }

    private HadoopCatalog catalog() {
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        var catalog = new HadoopCatalog();
        catalog.setConf(configuration);
        catalog.initialize("lake", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString(),
                CatalogProperties.FILE_IO_IMPL, IcebergReadSelectionIntegrationTest.CountingFileIO.class.getName()));
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Map<String, String> properties() {
        return Map.of(FILE + "managed", "true", STORAGE + "managed", "MANAGED", FILE + "external", "true");
    }

    private static ConnectorTableMetadata declaration(SchemaTableName name, Map<String, String> properties) {
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                file("managed"), file("external"), file("plain"));
        return new ConnectorTableMetadata(name, columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                columns, properties);
    }

    private static ConnectorTableMetadata.Column file(String name) {
        return new ConnectorTableMetadata.Column(name, PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
    }

    private static String appendWithExistingSummary(Table table) throws Exception {
        var output = table.io().newOutputFile(table.location() + "/data/fixture-row.parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var record = GenericRecord.create(table.schema());
            record.setField("id", 1L); // All FILE values are null; only format metadata is tested.
            writer.write(record);
        }
        var data = writer.toDataFile();
        var update = table.newAppend().appendFile(data);
        IcebergSnapshotDeclarations.properties(table.properties()).forEach(update::set);
        update.commit();
        return data.path().toString();
    }
}
