package org.pangrova.client.cli;

import org.pangrova.client.http.CatalogMetadataClient;
import org.pangrova.client.http.CatalogMetadataCursor;
import org.pangrova.client.http.CatalogMetadataRow;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;

/** A completed stream ends with a confirmed query receipt, even for an empty relation. */
record NativeCatalogCommand(Reader reader, MetadataTableIdentifier table) implements CatalogMetadataCommand {
    @FunctionalInterface
    interface Reader {
        CatalogMetadataCursor<CatalogMetadataRow> open(CatalogMetadataClient metadata,
                MetadataTableIdentifier table, Duration timeout);
    }

    static final Map<String, Reader> READERS = Map.of(
            "branches", CatalogMetadataClient::listBranches,
            "tags", CatalogMetadataClient::listTags,
            "snapshots", CatalogMetadataClient::listSnapshots,
            "files", CatalogMetadataClient::listDataFiles,
            "manifests", CatalogMetadataClient::listManifests,
            "partitions", CatalogMetadataClient::listPartitions,
            "indexes", CatalogMetadataClient::listIndexes);

    @Override
    public void execute(PangrovaRestClient client, Duration timeout, Consumer<Object> output) {
        try (var cursor = reader.open(client.catalogMetadata(), table, timeout)) {
            var columns = cursor.columns().stream()
                    .map(column -> Map.of("name", column.name(), "type", column.sqlTypeName(),
                            "precision", column.precision(), "scale", column.scale(),
                            "nullable", column.allowsNull()))
                    .toList();
            output.accept(Map.of("event", "schema", "columns", columns));
            long count = 0;
            while (cursor.next()) {
                output.accept(Map.of("event", "row", "values", cursor.row().values()));
                count = Math.incrementExact(count);
            }
            var terminal = cursor.awaitDrained();
            output.accept(Map.of("event", "complete", "rows", count, "query_id", terminal.queryId()));
        }
    }
}
