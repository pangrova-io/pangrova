package org.pangrova.connector.lance;

import org.apache.arrow.memory.RootAllocator;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static org.pangrova.connector.lance.LanceHistoricalReadTestData.CATALOG;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TABLE;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TENANT;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.fileHistory;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.sdkPage;

/** Shared Java Lance SDK and immutable historical fixture for cross-format metadata planning tests. */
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

    public static LanceHistoricalReadFixture open(Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return open(warehouse, catalogWire, false);
    }

    public static LanceHistoricalReadFixture openFile(Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return open(warehouse, catalogWire, true);
    }

    private static LanceHistoricalReadFixture open(Path warehouse,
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
        byte[] catalog = catalogWire.apply(CATALOG);
        var binding = CatalogExecutionBinding.parseFrom(catalog);
        if (!CATALOG.equals(binding.getCatalogName()) || !"lance".equals(binding.getConnectorProvider())) {
            throw new IllegalArgumentException("Expected the Lance fixture deployment");
        }
        var deployment = new SourceCatalogDeployment(CATALOG,
                binding.getCatalogIncarnationId(), binding.getCatalogRevision());
        var view = readOnly(deployment, history);
        var allocator = new RootAllocator(64L * 1024 * 1024);
        try {
            var control = LanceScanTestSupport.control(
                    (reference, after, limit) -> sdkPage(allocator, reference, catalog, after, limit));
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(view));
            var resources = file ? holdData(allocator, uri, warehouse) : allocator;
            return new LanceHistoricalReadFixture(CATALOG, TABLE, connector, resources);
        } catch (Exception | Error failure) {
            allocator.close();
            throw failure;
        }
    }

    static ManagedSourceCatalog readOnly(SourceCatalogDeployment deployment,
            List<LanceHistoricalReadTestData.Observed> history) throws IOException {
        var rows = new java.util.LinkedHashMap<Long, SourceSnapshot>();
        for (var entry : history) {
            if (!history.isEmpty()) {
                var base = history.get(0).state();
                var selected = entry.state();
                if (!selected.key().equals(base.key()) || !selected.tableId().equals(base.tableId())
                        || !selected.datasetUri().equals(base.datasetUri())
                        || selected.generation() != base.generation() || selected.version() != rows.size() + 1L) {
                    throw new IllegalArgumentException("SDK history must follow a single table incarnation");
                }
            }
            var row = entry.snapshot(deployment);
            if (rows.putIfAbsent(row.table().version(), row) != null) {
                throw new IllegalArgumentException("Duplicate SDK snapshot version");
            }
        }
        var head = history.get(history.size() - 1).state();
        return (ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "deployment" -> deployment;
                    case "load" -> head.key().equals(args[0]) ? Optional.of(head) : Optional.empty();
                    case "schemaExists" -> TENANT.equals(args[0]) && TABLE.schema().equals(args[1]);
                    case "listSchemas" -> TENANT.equals(args[0]) && (args[1] == null
                            || TABLE.schema().compareTo((String) args[1]) > 0) ? List.of(TABLE.schema()) : List.of();
                    case "listTables" -> TENANT.equals(args[0]) && args[2] == null
                            && (Optional.empty().equals(args[1]) || Optional.of(TABLE.schema()).equals(args[1]))
                            ? List.of(TABLE) : List.of();
                    case "snapshot" -> {
                        var selected = (SourceTableState) args[0];
                        var original = rows.get(selected.version());
                        if (original == null || !matches(original.table(), selected)
                                && !matches(projectedSelector(head, selected.version()), selected)) {
                            throw new IllegalStateException("Selected source differs from the observed SDK snapshot");
                        }
                        yield original;
                    }
                    default -> throw new AssertionError("Unexpected historical catalog operation " + method);
                });
    }

    private static SourceTableState projectedSelector(SourceTableState head, long version) {
        var live = LanceCatalogStore.decode(head);
        return LanceCatalogStore.state((LanceTableHandle) live.withTimeTravelSnapshot(Long.toString(version)));
    }

    private static boolean matches(SourceTableState observed, SourceTableState selected) {
        return observed.key().equals(selected.key()) && observed.tableId().equals(selected.tableId())
                && observed.datasetUri().equals(selected.datasetUri())
                && observed.generation() == selected.generation() && observed.revision() == selected.revision()
                && observed.version() == selected.version() && observed.rows() == selected.rows()
                && java.util.Arrays.equals(observed.schemaSha256(), selected.schemaSha256())
                && java.util.Arrays.equals(observed.payload(), selected.payload());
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
