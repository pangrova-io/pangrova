package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.function.Function;

/** Shared actual Java Lance SDK + imported historical PG fixture for cross-format metadata planning tests. */
public final class LanceHistoricalReadFixture implements AutoCloseable {
    private final String catalog;
    private final SchemaTableName table;
    private final Connector connector;
    private final AutoCloseable resources;

    LanceHistoricalReadFixture(String catalog, SchemaTableName table, Connector connector, AutoCloseable resources) {
        this.catalog = catalog;
        this.table = table;
        this.connector = connector;
        this.resources = resources;
    }

    public static LanceHistoricalReadFixture open(DataSource source, Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return LancePublishedSchemaEvolutionAuthorityTest.openHistoricalFixture(
                source, warehouse, catalogWire, false);
    }

    public static LanceHistoricalReadFixture openFile(DataSource source, Path warehouse,
            Function<String, byte[]> catalogWire) throws Exception {
        return LancePublishedSchemaEvolutionAuthorityTest.openHistoricalFixture(
                source, warehouse, catalogWire, true);
    }

    /** Keeps the actual fixture's row payload outside the original dataset path during a metadata-only test. */
    static AutoCloseable holdData(AutoCloseable owner, Path uri, Path warehouse) throws java.io.IOException {
        var data = uri.resolve("data");
        var held = warehouse.resolve("held-data");
        java.nio.file.Files.move(data, held);
        return () -> {
            try {
                owner.close();
            } finally {
                java.nio.file.Files.move(held, data);
            }
        };
    }

    public String catalog() { return catalog; }
    public SchemaTableName table() { return table; }
    public Connector connector() { return connector; }

    @Override public void close() throws Exception { resources.close(); }
}
