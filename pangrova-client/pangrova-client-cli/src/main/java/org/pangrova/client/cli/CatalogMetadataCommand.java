package org.pangrova.client.cli;

import org.pangrova.client.http.PangrovaRestClient;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** CLI catalog metadata listing through the Coordinator REST namespace endpoints. */
sealed interface CatalogMetadataCommand {
    String ACTION = "--catalog-action";
    String CATALOG_NAME = "--catalog-name";
    String SCHEMA_NAME = "--schema-name";
    Set<String> OPTIONS = Set.of(ACTION, CATALOG_NAME, SCHEMA_NAME);

    Object execute(PangrovaRestClient client);

    static CatalogMetadataCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.containsKey(CATALOG_NAME) || params.containsKey(SCHEMA_NAME)) {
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
            default -> throw new IllegalArgumentException("Unknown catalog action: " + action);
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
        @Override public List<String> execute(PangrovaRestClient client) {
            return client.listCatalogs();
        }
    }

    record ListSchemas(String catalog) implements CatalogMetadataCommand {
        @Override public List<String> execute(PangrovaRestClient client) {
            return client.listSchemas(catalog);
        }
    }

    record ListTables(String catalog, String schema) implements CatalogMetadataCommand {
        @Override public List<?> execute(PangrovaRestClient client) {
            return client.listTables(catalog + "\u001f" + schema);
        }
    }
}
