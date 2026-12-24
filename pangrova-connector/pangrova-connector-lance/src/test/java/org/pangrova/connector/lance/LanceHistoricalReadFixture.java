package org.pangrova.connector.lance;

import org.apache.arrow.memory.RootAllocator;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static org.pangrova.connector.lance.LanceHistoricalReadTestData.CATALOG;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TABLE;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.authority;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.fileHistory;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.sdkPage;

/** Shared actual Java Lance SDK + imported historical PG fixture for cross-format metadata planning tests. */
public final class LanceHistoricalReadFixture implements AutoCloseable {
    private final String catalog;
    private final SchemaTableName table;
    private final Connector connector;
    private final AutoCloseable resources;

    private LanceHistoricalReadFixture(String catalog, SchemaTableName table, Connector connector, AutoCloseable resources) {
        this.catalog = catalog;
        this.table = table;
        this.connector = connector;
        this.resources = resources;
    }

    public static LanceHistoricalReadFixture open(DataSource source, Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return open(source, warehouse, catalogWire, false);
    }

    public static LanceHistoricalReadFixture openFile(DataSource source, Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return open(source, warehouse, catalogWire, true);
    }

    private static LanceHistoricalReadFixture open(DataSource source, Path warehouse,
            Function<String, byte[]> catalogWire, boolean file) throws Exception {
        Files.createDirectories(warehouse);
        var data = new LanceHistoricalReadTestData(warehouse);
        Path uri = warehouse.resolve("file-declaration.lance");
        List<LanceHistoricalReadTestData.Observed> history;
        if (file) {
            history = fileHistory(uri);
        } else {
            var pair = data.sdkPair(true);
            history = List.of(pair.before(), pair.after());
        }
        var deployment = data.installHistoricalFixture(source, history);
        var fixture = authority(source, deployment);
        byte[] catalog = catalogWire.apply(CATALOG);
        var allocator = new RootAllocator(64L * 1024 * 1024);
        try {
            var control = LanceScanTestSupport.control(
                    (reference, after, limit) -> sdkPage(allocator, reference, catalog, after, limit));
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(fixture.catalog()));
            var resources = file ? holdData(allocator, uri, warehouse) : allocator;
            return new LanceHistoricalReadFixture(CATALOG, TABLE, connector, resources);
        } catch (Exception | Error failure) {
            allocator.close();
            throw failure;
        }
    }

    /** Keeps the actual fixture's row payload outside the original dataset path during a metadata-only test. */
    private static AutoCloseable holdData(AutoCloseable owner, Path uri, Path warehouse) throws IOException {
        var data = uri.resolve("data");
        var held = warehouse.resolve("held-data");
        Files.move(data, held);
        return () -> {
            try {
                owner.close();
            } finally {
                Files.move(held, data);
            }
        };
    }

    /** Independent official SDK verification of the pinned, pre-rename source contents. */
    public static void verifyHistoricalRows(String path) throws Exception {
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = com.lancedb.lance.Dataset.open(allocator, path,
                        new com.lancedb.lance.ReadOptions.Builder().setVersion(1).build())) {
            LanceHistoricalReadTestData.assertRows(sdk, "label");
        }
    }

    public String catalog() { return catalog; }
    public SchemaTableName table() { return table; }
    public Connector connector() { return connector; }

    @Override public void close() throws Exception { resources.close(); }
}
