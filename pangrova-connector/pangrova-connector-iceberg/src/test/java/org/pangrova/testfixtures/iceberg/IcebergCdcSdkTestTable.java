package org.pangrova.testfixtures.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.testing.testkit.tableformat.CdcSdkTestTable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Real pinned Iceberg JDBC and independent official historical snapshot oracle. */
public final class IcebergCdcSdkTestTable implements CdcSdkTestTable {
    private static final TableIdentifier TABLE = TableIdentifier.of("raw", "events");
    private final String catalogName;
    private final Map<String, String> configuration;
    private final IcebergConnectorFactory factory = new IcebergConnectorFactory();

    public IcebergCdcSdkTestTable(String catalogName, Path warehouse, String url, String user, String password) {
        this.catalogName = catalogName;
        configuration = Map.of("type", "jdbc", "warehouse", warehouse.toUri().toString(),
                "uri", url, "jdbc.user", user, "jdbc.password", password, "jdbc.schema-version", "V1");
    }

    @Override
    public Map<String, String> configuration() { return configuration; }

    @Override
    public ConnectorStorageContract storageContract() { return factory.storageContract(); }

    @Override
    public Connector openConnector(String name) {
        return factory.create(name, configuration, Optional::empty);
    }

    @Override
    public long initialize() throws Exception {
        try (var catalog = openCatalog()) {
            catalog.createNamespace(TABLE.namespace());
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "region", Types.StringType.get()),
                    Types.NestedField.required(3, "value", Types.IntegerType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("region").build();
            var table = catalog.createTable(TABLE, schema, spec, Map.of("format-version", "2"));
            var partition = new PartitionData(spec.partitionType());
            partition.set(0, "x");
            var outputs = OutputFileFactory.builderFor(table, 0, 0L).format(FileFormat.PARQUET).build();
            var writer = Parquet.writeData(outputs.newOutputFile(partition)).schema(schema)
                    .withSpec(spec).withPartition(partition).createWriterFunc(GenericParquetWriter::create)
                    .<Record>build();
            try (writer) {
                writer.write(GenericRecord.create(schema).copy(Map.of("id", 1L, "region", "x", "value", 4)));
                writer.write(GenericRecord.create(schema).copy(Map.of("id", 2L, "region", "x", "value", 8)));
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            return catalog.loadTable(TABLE).currentSnapshot().snapshotId();
        }
    }

    @Override
    public long latestSnapshot() throws Exception {
        try (var catalog = openCatalog()) {
            return catalog.loadTable(TABLE).currentSnapshot().snapshotId();
        }
    }

    @Override
    public OptionalLong publishedSnapshot(String fingerprint) throws Exception {
        try (var catalog = openCatalog()) {
            var selected = OptionalLong.empty();
            for (var snapshot : catalog.loadTable(TABLE).snapshots()) {
                if (fingerprint.equals(snapshot.summary().get("pangrova.commit.fingerprint"))) {
                    if (selected.isPresent()) {
                        throw new IllegalStateException("Multiple snapshots for the original CDC fingerprint");
                    }
                    selected = OptionalLong.of(snapshot.snapshotId());
                }
            }
            return selected;
        }
    }

    @Override
    public List<String> rows(long snapshot) throws Exception {
        try (var catalog = openCatalog()) {
            var rows = new ArrayList<String>();
            try (var reader = IcebergGenerics.read(catalog.loadTable(TABLE)).useSnapshot(snapshot).build()) {
                for (var row : reader) {
                    rows.add(row.getField("id") + ":" + row.getField("region") + ":" + row.getField("value"));
                }
            }
            return List.copyOf(rows);
        }
    }

    private JdbcCatalog openCatalog() {
        var hadoop = new Configuration();
        hadoop.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        hadoop.setBoolean("fs.file.impl.disable.cache", true);
        return (JdbcCatalog) CatalogUtil.buildIcebergCatalog(catalogName, configuration, hadoop);
    }
}
