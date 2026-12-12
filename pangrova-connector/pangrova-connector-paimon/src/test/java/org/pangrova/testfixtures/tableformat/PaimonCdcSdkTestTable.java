package org.pangrova.testfixtures.tableformat;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.testing.testkit.tableformat.CdcSdkTestTable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Real pinned Paimon JDBC data and independent SDK snapshot oracle for component integration tests. */
public final class PaimonCdcSdkTestTable implements CdcSdkTestTable {
    private static final Identifier TABLE = Identifier.create("raw", "events");
    private final Map<String, String> configuration;
    private final PaimonConnectorFactory factory = new PaimonConnectorFactory();

    public PaimonCdcSdkTestTable(Path warehouse, String url, String user, String password) {
        configuration = Map.of("warehouse", warehouse.toUri().toString(), "metastore", "jdbc",
                "uri", url, "jdbc.user", user, "jdbc.password", password,
                "temp-dir", warehouse.resolve("spill").toString());
    }

    @Override
    public Map<String, String> configuration() { return configuration; }

    @Override
    public ConnectorStorageContract storageContract() { return factory.storageContract(); }

    @Override
    public Connector openConnector(String name) {
        return factory.create(name, configuration, Optional::empty);
    }

    /** Creates an isolated real SDK table and returns its first published snapshot. */
    @Override
    public long initialize() throws Exception {
        try (var catalog = openCatalog()) {
            catalog.createDatabase(TABLE.getDatabaseName(), false);
            catalog.createTable(TABLE, Schema.newBuilder()
                    .column("id", DataTypes.BIGINT()).column("region", DataTypes.STRING())
                    .column("value", DataTypes.INT()).primaryKey("id").option("bucket", "1").build(), false);
            var builder = table(catalog).newBatchWriteBuilder();
            try (var writer = builder.newWrite(); var committer = builder.newCommit()) {
                writer.write(GenericRow.of(1L, BinaryString.fromString("x"), 4));
                writer.write(GenericRow.of(2L, BinaryString.fromString("x"), 8));
                committer.commit(writer.prepareCommit());
            }
            return table(catalog).latestSnapshot().orElseThrow().id();
        }
    }

    @Override
    public long latestSnapshot() throws Exception {
        try (var catalog = openCatalog()) {
            return table(catalog).latestSnapshot().orElseThrow().id();
        }
    }

    @Override
    public OptionalLong publishedSnapshot(String fingerprint) throws Exception {
        try (var catalog = openCatalog()) {
            var result = table(catalog).snapshotManager().latestSnapshotOfUser(fingerprint);
            return result.isPresent() ? OptionalLong.of(result.orElseThrow().id()) : OptionalLong.empty();
        }
    }

    /** Reads only the supplied immutable snapshot using a fresh official SDK catalog. */
    @Override
    public List<String> rows(long snapshot) throws Exception {
        try (var catalog = openCatalog()) {
            var reader = table(catalog).copy(Map.of("scan.snapshot-id", Long.toString(snapshot)))
                    .newReadBuilder().withProjection(new int[]{0, 1, 2});
            var rows = new ArrayList<String>();
            try (var iterator = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                while (iterator.hasNext()) {
                    var row = iterator.next();
                    rows.add(row.getLong(0) + ":" + row.getString(1) + ":" + row.getInt(2));
                }
            }
            return List.copyOf(rows);
        }
    }

    private Catalog openCatalog() {
        var options = new Options();
        configuration.forEach(options::setString);
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static FileStoreTable table(Catalog catalog) throws Catalog.TableNotExistException {
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
