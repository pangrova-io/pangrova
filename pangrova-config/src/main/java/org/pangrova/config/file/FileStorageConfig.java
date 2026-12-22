package org.pangrova.config.file;

import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.FileStorageOptions;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** One immutable shared storage configuration; the provider property view uses its existing SPI keys. */
public record FileStorageConfig(Map<String, String> properties) {
    private static final Set<String> STORAGE_KEYS = FileStorageOptions.all().stream()
            .map(option -> option.key().substring("worker.".length())).collect(Collectors.toUnmodifiableSet());

    public FileStorageConfig {
        properties = Map.copyOf(properties);
        if (!STORAGE_KEYS.containsAll(properties.keySet())) {
            throw new IllegalArgumentException("FILE storage configuration contains non-storage properties");
        }
        String maxBytes = properties.get("file.stage-import.max-bytes");
        if (maxBytes != null && Long.parseLong(maxBytes) <= 0) {
            throw new IllegalArgumentException("FILE Stage import size ceiling must be positive");
        }
    }

    /** Identifies keys from the shared provider/Stage configuration contract. */
    public static boolean isStorageProperty(String key) { return STORAGE_KEYS.contains(key); }

    /** A Worker without configured FILE storage does not select any provider. */
    public static FileStorageConfig unconfigured() {
        return new FileStorageConfig(Map.of());
    }

    /** Reads the sole current deployment namespace, never the AI plugin configuration. */
    public static FileStorageConfig from(PangrovaConfiguration config) {
        for (String key : config.toMap().keySet()) {
            if (key.startsWith("worker.ai.file.storage-") || key.startsWith("worker.ai.file.storage.")
                    || key.equals("worker.ai.file.capability-secret-reference")
                    || key.startsWith("worker.ai.file.stage-import.")) {
                throw new IllegalArgumentException(
                        "FILE storage options belong to worker.file.*, not worker.ai.file.*");
            }
        }
        // Defaults such as provider timeouts are meaningful only when this deployment
        // supplied FILE settings. A private task listener alone does not select storage.
        if (FileStorageOptions.all().stream().noneMatch(option -> config.toMap().containsKey(option.key()))) {
            return unconfigured();
        }
        var properties = new HashMap<String, String>();
        for (var option : FileStorageOptions.all()) {
            config.getOptional(option).ifPresent(value -> properties.put(
                    option.key().substring("worker.".length()), value.toString()));
        }
        return new FileStorageConfig(properties);
    }

    @Override public Map<String, String> properties() { return Map.copyOf(properties); }

    /** Only the storage backend's existing property contract; Stage-only policy stays with the host. */
    public Map<String, String> providerProperties() {
        return properties.entrySet().stream().filter(entry -> !entry.getKey().startsWith("file.stage-import."))
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /** Packaged YAML includes empty provider keys and tuning defaults even with FILE disabled. */
    public boolean hasStorageSettings() {
        return FileStorageOptions.all().stream().anyMatch(option -> {
            var value = properties.get(option.key().substring("worker.".length()));
            return value != null && !value.isBlank()
                    && (!option.hasDefaultValue() || !value.equals(option.defaultValue().toString()));
        });
    }

    public Optional<String> stagingRoot() {
        return Optional.ofNullable(properties.get("file.storage-staging-root")).filter(s -> !s.isBlank());
    }

    public Optional<String> capabilitySecretReference() {
        return Optional.ofNullable(properties.get("file.capability-secret-reference"))
                .filter(s -> !s.isBlank());
    }

    public long stageImportMaxBytes() {
        return Long.parseLong(properties.getOrDefault("file.stage-import.max-bytes",
                FileStorageOptions.STAGE_IMPORT_MAX_BYTES.defaultValue().toString()));
    }

    public Set<String> stageImportMimeTypes() {
        return Arrays.stream(properties.getOrDefault("file.stage-import.allowed-mime-types",
                FileStorageOptions.STAGE_IMPORT_ALLOWED_MIME_TYPES.defaultValue()).split(","))
                .map(String::trim).collect(Collectors.toUnmodifiableSet());
    }

    @Override public String toString() {
        boolean configured = !properties.getOrDefault("file.storage-backend", "").isBlank();
        return "FileStorageConfig[configured=" + configured + ", properties=REDACTED]";
    }
}
