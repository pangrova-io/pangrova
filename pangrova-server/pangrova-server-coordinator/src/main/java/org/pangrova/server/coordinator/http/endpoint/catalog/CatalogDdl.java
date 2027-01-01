package org.pangrova.server.coordinator.http.endpoint.catalog;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.UpdatePropertiesResponse;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** Encode only public catalog declarations. The SQL journal must never contain provider credentials. */
final class CatalogDdl {
    private static final Set<String> PUBLIC_PROPERTIES = Set.of(
            "connector", "type", "catalog-type", "warehouse", "owner", "comment", "description");

    private CatalogDdl() {}

    static String create(String catalog, Map<String, String> properties) {
        if (properties.isEmpty() || !properties.containsKey("connector")) {
            throw new IllegalArgumentException("A catalog needs a connector");
        }
        var assignments = new TreeMap<String, String>();
        properties.forEach((key, value) -> {
            if (!publicProperty(key, value)) {
                throw new IllegalArgumentException("Only public catalog properties may be supplied through REST");
            }
            assignments.put(key, literal(value));
        });
        return "CREATE CATALOG " + identifier(catalog) + " WITH (" + properties(assignments) + ")";
    }

    static String drop(String catalog) {
        return "DROP CATALOG " + identifier(catalog);
    }

    static UpdatePropertiesResponse alter(Consumer<String> submit, CatalogDescriptor prior,
            Map<String, String> updates, List<String> removals) {
        var assignments = new TreeMap<String, String>();
        var removed = new ArrayList<String>();
        var missing = new ArrayList<String>();
        updates.forEach((key, value) -> {
            if (!mutable(key) || !publicProperty(key, value)) {
                throw new IllegalArgumentException("Unknown or protected catalog property");
            }
            assignments.put(key, literal(value));
        });
        for (var key : new LinkedHashSet<>(removals)) {
            if (updates.containsKey(key)) throw new IllegalArgumentException("Conflicting property changes");
            if (!mutable(key)) {
                if (PUBLIC_PROPERTIES.contains(key)) throw new IllegalArgumentException("Protected catalog property");
                missing.add(key);
                continue;
            }
            if (prior.properties().containsKey(key)) {
                assignments.put(key, "NULL");
                removed.add(key);
            } else {
                missing.add(key);
            }
        }
        if (!assignments.isEmpty()) {
            assignments.put("pangrova.expected-deployment", literal(prior.incarnationId() + "/" + prior.revision()));
            submit.accept("ALTER CATALOG " + identifier(prior.name()) + " SET PROPERTIES (" + properties(assignments) + ")");
        }
        return new UpdatePropertiesResponse(List.copyOf(updates.keySet()), removed, missing);
    }

    static Map<String, String> visible(Map<String, String> properties) {
        var visible = new TreeMap<String, String>();
        properties.forEach((key, value) -> {
            if (publicProperty(key, value)) visible.put(key, value);
        });
        return Map.copyOf(visible);
    }

    private static boolean mutable(String key) {
        return "owner".equals(key) || "comment".equals(key) || "description".equals(key);
    }

    private static boolean publicProperty(String key, String value) {
        if (!PUBLIC_PROPERTIES.contains(key) || value == null || value.chars().anyMatch(Character::isISOControl)) {
            return false;
        }
        return !"warehouse".equals(key) || !value.contains("@") && !value.contains("?") && !value.contains("#");
    }

    private static String identifier(String name) {
        return "\"" + CatalogRestResource.validateIdentifier(name, "catalog").replace("\"", "\"\"") + "\"";
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static String properties(Map<String, String> values) {
        return values.entrySet().stream().map(entry -> literal(entry.getKey()) + "=" + entry.getValue())
                .collect(Collectors.joining(", "));
    }
}
