package org.pangrova.client.cli;

import org.pangrova.client.http.PangrovaRestClient;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** REST namespace receipts and native catalog streams through the configured client. */
sealed interface CatalogMetadataCommand permits CatalogMetadataCommand.ListCatalogs,
        CatalogMetadataCommand.ListSchemas, CatalogMetadataCommand.ListTables, NativeCatalogCommand {
    String ACTION = "--catalog-action";
    String CATALOG_NAME = "--catalog-name";
    String SCHEMA_NAME = "--schema-name";
    String TABLE_NAME = "--table-name";
    Set<String> OPTIONS = Set.of(ACTION, CATALOG_NAME, SCHEMA_NAME, TABLE_NAME);

    void execute(PangrovaRestClient client, Duration timeout, Consumer<Object> output);

    static CatalogMetadataCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException(ACTION + " is required for catalog metadata");
            }
            return null;
        }
        return switch (action) {
            case "list" -> {
                requireOnly(params, Set.of(ACTION));
                yield new ListCatalogs();
            }
            case "schemas" -> {
                requireOnly(params, Set.of(ACTION, CATALOG_NAME));
                yield new ListSchemas(requireCatalog(params));
            }
            case "tables" -> {
                requireOnly(params, Set.of(ACTION, CATALOG_NAME, SCHEMA_NAME));
                yield new ListTables(requireCatalog(params), requireSchema(params));
            }
            default -> {
                var reader = NativeCatalogCommand.READERS.get(action);
                if (reader == null) throw new IllegalArgumentException("Unknown catalog action: " + action);
                var allowed = new java.util.HashSet<>(OPTIONS);
                allowed.addAll(DatasetExportCommand.READ_OPTIONS);
                requireOnly(params, allowed);
                String table = params.get(TABLE_NAME);
                if (table == null || table.isBlank()) {
                    throw new IllegalArgumentException(TABLE_NAME + " is required for this catalog action");
                }
                yield new NativeCatalogCommand(reader, new org.pangrova.common.client.metadata.MetadataTableIdentifier(
                        List.of(requireCatalog(params), requireSchema(params)), table));
            }
        };
    }

    private static void requireOnly(Map<String, String> params, Set<String> allowed) {
        for (String option : params.keySet()) {
            if (!allowed.contains(option) && !PangrovaCli.CONNECTION_OPTIONS.contains(option)) {
                throw new IllegalArgumentException("Catalog metadata does not accept " + option);
            }
        }
    }

    private static String requireCatalog(Map<String, String> params) {
        String catalog = params.get(CATALOG_NAME);
        if (catalog == null || catalog.isBlank()) {
            throw new IllegalArgumentException(CATALOG_NAME + " is required for this catalog action");
        }
        return catalog;
    }

    private static String requireSchema(Map<String, String> params) {
        String schema = params.get(SCHEMA_NAME);
        if (schema == null || schema.isBlank()) {
            throw new IllegalArgumentException(SCHEMA_NAME + " is required for this catalog action");
        }
        return schema;
    }

    record ListCatalogs() implements CatalogMetadataCommand {
        @Override public void execute(PangrovaRestClient client, Duration timeout, Consumer<Object> output) {
            output.accept(client.listCatalogs());
        }
    }

    record ListSchemas(String catalog) implements CatalogMetadataCommand {
        @Override public void execute(PangrovaRestClient client, Duration timeout, Consumer<Object> output) {
            output.accept(client.listSchemas(catalog));
        }
    }

    record ListTables(String catalog, String schema) implements CatalogMetadataCommand {
        @Override public void execute(PangrovaRestClient client, Duration timeout, Consumer<Object> output) {
            output.accept(client.listTables(catalog + "\u001f" + schema));
        }
    }
}
