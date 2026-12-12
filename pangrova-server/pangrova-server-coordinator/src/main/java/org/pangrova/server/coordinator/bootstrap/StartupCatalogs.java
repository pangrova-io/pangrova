package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.api.catalog.CatalogStartupSeeds;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Explicit first deployment, never a reconciliation loop against a mutable filesystem. */
final class StartupCatalogs {
    private static final int MAX_CATALOGS = 256;
    private static final int MAX_FILE_BYTES = 64 * 1024;
    private static final int MAX_DEPTH = 8;
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,62}");
    private static final Pattern REFERENCE = Pattern.compile("\\$\\{[A-Z]+:[^{}]+}");
    private static final Set<String> KEYS = Set.of("connector", "properties", "allowed-tenants", "allow-all-tenants");

    private StartupCatalogs() {}

    static void install(Path directory, CatalogStartupSeeds deployments, ConnectorHandleFactory factory) {
        for (CatalogDescriptor seed : read(directory)) {
            var previous = deployments.findStartupSeed(seed.name());
            if (previous.isPresent()) {
                if (!seed.sameDefinition(previous.orElseThrow())) {
                    throw new IllegalArgumentException("Startup catalog definition differs: " + seed.name());
                }
                // A replay must not resolve the original credentials after ALTER or DROP.
                continue;
            }
            CatalogDescriptor sealed = factory.sealForPublication(seed);
            factory.create(sealed).shutdown();
            deployments.seedCatalog(sealed);
        }
    }

    static List<CatalogDescriptor> read(Path directory) {
        try {
            Path root = directory.toRealPath();
            try (var entries = Files.list(root)) {
                var paths = entries.filter(path -> seedFileName(path).endsWith(".yml"))
                        .limit(MAX_CATALOGS + 1L).sorted().toList();
                if (paths.isEmpty() || paths.size() > MAX_CATALOGS) {
                    throw new IllegalArgumentException("Catalog seed directory must contain 1 to " + MAX_CATALOGS
                            + " .yml files");
                }
                List<CatalogDescriptor> seeds = new ArrayList<>();
                for (Path path : paths) {
                    String file = seedFileName(path);
                    String name = file.substring(0, file.length() - ".yml".length());
                    Path target = path.toRealPath();
                    if (!NAME.matcher(name).matches() || !target.startsWith(root) || !Files.isRegularFile(target)) {
                        throw new IllegalArgumentException("Invalid catalog seed name or file: " + file);
                    }
                    try (var input = Files.newInputStream(target)) {
                        byte[] bytes = input.readNBytes(MAX_FILE_BYTES + 1);
                        if (bytes.length > MAX_FILE_BYTES) {
                            throw new IllegalArgumentException("Oversized seed: " + name);
                        }
                        seeds.add(parse(name, bytes));
                    }
                }
                return List.copyOf(seeds);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read configured catalog seeds", failure);
        }
    }

    private static String seedFileName(Path path) {
        Path fileName = path.getFileName();
        if (fileName == null) {
            throw new IllegalArgumentException("Catalog seed entry must have a file name");
        }
        return fileName.toString();
    }

    private static CatalogDescriptor parse(String name, byte[] bytes) {
        LoaderOptions limits = new LoaderOptions();
        limits.setAllowDuplicateKeys(false);
        limits.setMaxAliasesForCollections(0);
        limits.setNestingDepthLimit(MAX_DEPTH);
        limits.setCodePointLimit(MAX_FILE_BYTES);
        Object parsed;
        try {
            parsed = new Yaml(new SafeConstructor(limits)).load(new java.io.ByteArrayInputStream(bytes));
        } catch (YAMLException failure) {
            // A marked exception may contain raw credentials from the input line.
            throw new IllegalArgumentException("Invalid YAML in catalog seed: " + name);
        }
        if (!(parsed instanceof Map<?, ?> root) || !KEYS.containsAll(root.keySet())
                || !(root.get("connector") instanceof String provider) || !NAME.matcher(provider).matches()
                || !(root.get("properties") instanceof Map<?, ?> props)) {
            throw new IllegalArgumentException("Invalid catalog seed schema: " + name);
        }
        Map<String, String> properties = new HashMap<>();
        for (var entry : props.entrySet()) {
            if (!(entry.getKey() instanceof String key) || key.isBlank() || !(entry.getValue() instanceof String value)
                    || value.isBlank() || "connector".equalsIgnoreCase(key)
                    || (sensitive(key) && !REFERENCE.matcher(value).matches())) {
                throw new IllegalArgumentException("Invalid property or inline credential in catalog seed: " + name);
            }
            properties.put(key, value);
        }
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                properties, "", tenants(root, name));
    }

    private static Set<String> tenants(Map<?, ?> root, String name) {
        if (!root.containsKey("allowed-tenants") && Boolean.TRUE.equals(root.get("allow-all-tenants"))) {
            return Set.of();
        }
        if (root.containsKey("allow-all-tenants")
                || !(root.get("allowed-tenants") instanceof List<?> list) || list.isEmpty()) {
            throw new IllegalArgumentException("An explicit catalog tenant policy is required: " + name);
        }
        Set<String> tenants = new HashSet<>();
        for (var item : list) {
            if (!(item instanceof String tenant) || tenant.isBlank() || !tenant.equals(tenant.trim())
                    || !tenants.add(tenant)) {
                throw new IllegalArgumentException("Invalid or duplicate catalog tenant: " + name);
            }
        }
        return tenants;
    }

    private static boolean sensitive(String key) {
        String flat = key.toLowerCase(Locale.ROOT).replace("-", "").replace("_", "").replace(".", "");
        return flat.contains("password") || flat.contains("secret") || flat.endsWith("credential")
                || flat.endsWith("credentials") || flat.endsWith("token") || flat.endsWith("accesskey")
                || flat.endsWith("accesskeyid") || flat.endsWith("privatekey") || flat.endsWith("apikey");
    }
}
