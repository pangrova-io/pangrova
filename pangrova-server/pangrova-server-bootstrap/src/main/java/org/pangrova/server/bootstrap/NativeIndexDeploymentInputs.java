package org.pangrova.server.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

/** Shared typed local settings and existing secret-provider SPI for independent Native index roles. */
public final class NativeIndexDeploymentInputs {
    private static final int MAX_SETTINGS_BYTES = 32 * 1024;
    private static final int MAX_CREDENTIAL_CHARS = 16 * 1024;
    private static final Set<String> CREDENTIAL_KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    private NativeIndexDeploymentInputs() {}

    public record Settings(String tenant, String root, StorageType provider, String endpoint, String region,
            Map<String, String> routingOptions, byte[] catalogBinding, long readBytes, long writeBytes,
            String credentialRef) {
        public Settings {
            routingOptions = Map.copyOf(routingOptions);
            catalogBinding = catalogBinding.clone();
        }

        @Override
        public Map<String, String> routingOptions() {
            return Map.copyOf(routingOptions);
        }

        @Override
        public byte[] catalogBinding() {
            return catalogBinding.clone();
        }

        public NativeIndexOutputConfiguration geometry() throws IOException {
            return new NativeIndexOutputConfiguration(tenant, root, provider, endpoint, region, routingOptions,
                    CatalogExecutionBinding.parseFrom(catalogBinding), readBytes, writeBytes);
        }
    }

    /** The existing catalog owner supplies writer credentials; this role accepts only non-secret geometry. */
    public record OutputSettings(String tenant, String root, StorageType provider, String endpoint, String region,
            Map<String, String> routingOptions, byte[] catalogBinding, long readBytes, long writeBytes) {
        public OutputSettings {
            routingOptions = Map.copyOf(routingOptions);
            catalogBinding = catalogBinding.clone();
        }

        @Override
        public Map<String, String> routingOptions() {
            return Map.copyOf(routingOptions);
        }

        @Override
        public byte[] catalogBinding() {
            return catalogBinding.clone();
        }

        public NativeIndexOutputConfiguration geometry() throws IOException {
            return new NativeIndexOutputConfiguration(tenant, root, provider, endpoint, region, routingOptions,
                    CatalogExecutionBinding.parseFrom(catalogBinding), readBytes, writeBytes);
        }
    }

    public static Settings readSettings(Path path) throws IOException {
        var settings = mapper().readValue(read(path), Settings.class);
        SecretReference.parse(settings.credentialRef());
        return settings;
    }

    public static OutputSettings readOutputSettings(Path path) throws IOException {
        return readTypedSettings(path, OutputSettings.class);
    }

    public static <T> T readTypedSettings(Path path, Class<T> type) throws IOException {
        return mapper().readValue(read(path), type);
    }

    private static byte[] read(Path path) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("Invalid Native index deployment settings");
        try (var stream = Files.newInputStream(path)) {
            var bytes = stream.readNBytes(MAX_SETTINGS_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SETTINGS_BYTES) {
                throw new IOException("Native index deployment settings are outside their size bound");
            }
            return bytes;
        }
    }

    /** Reconstructs the only authorized durable job identity from the frozen attempt geometry. */
    public static String requireOriginalJobId(
            String root, String tenant, String artifactId, String generation, String uri) {
        if (!component(artifactId) || !generation.matches("0|[1-9][0-9]{0,9}")) throw invalidIndexAttempt();
        String tenantScope = org.pangrova.common.crypto.Sha256Digests.sha256Hex(tenant).substring(0, 32);
        String base = root + "/v2/tenants/" + tenantScope + "/artifacts/" + artifactId;
        String end = "/generation-" + generation;
        String job = "index-build:tenant-" + tenantScope + ":" + artifactId + ":generation:" + generation;
        if (!uri.equals(base + end)) {
            String start = base + "/attempt-";
            if (!uri.startsWith(start) || !uri.endsWith(end) || uri.length() <= start.length() + end.length()) {
                throw invalidIndexAttempt();
            }
            String attempt = uri.substring(start.length(), uri.length() - end.length());
            if (!component(attempt) || attempt.equals("submission")) throw invalidIndexAttempt();
            job += ":attempt:" + attempt;
        }
        return job;
    }

    private static boolean component(String value) {
        return value.matches("[A-Za-z0-9_:.~-]{1,255}") && !value.equals(".") && !value.contains("..");
    }

    private static IllegalArgumentException invalidIndexAttempt() {
        return new IllegalArgumentException("Native index storage differs from the original publication attempt");
    }

    /** Fingerprint the independently enrolled Worker, read route and named credential. */
    public static String readConfigurationSha256(
            String workerId, NativeIndexOutputConfiguration geometry, String credentialRef) {
        if (!workerId.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
                || !credentialRef.matches("[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}")) {
            throw new IllegalArgumentException("Native index read requires exact Worker and credential references");
        }
        SecretReference.parse(credentialRef);
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        for (String field : java.util.List.of("pangrova.native-index.read-configuration.v1",
                workerId, geometry.sha256(), credentialRef)) {
            org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(digest, field);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    /** Resolve one tenant-scoped secret through the original provider SPI. */
    public static Map<String, String> resolve(SecretResolver resolver, String tenant, String reference) {
        String value = resolver.resolve(SecretReference.parse(reference).withTenant(tenant));
        if (value == null || value.isEmpty() || value.length() > MAX_CREDENTIAL_CHARS) {
            throw invalidCredentials();
        }
        try {
            Map<String, String> values = mapper().readValue(value, new TypeReference<Map<String, String>>() {});
            if (values == null || !CREDENTIAL_KEYS.containsAll(values.keySet())
                    || values.values().stream().anyMatch(v -> v == null || v.isBlank())
                    || !values.containsKey("access-key-id") || !values.containsKey("secret-access-key")) {
                throw invalidCredentials();
            }
            return Map.copyOf(values);
        } catch (IOException failure) {
            // Parser diagnostics may contain secret input; do not chain that exception.
            throw invalidCredentials();
        }
    }

    private static IllegalArgumentException invalidCredentials() {
        return new IllegalArgumentException("Invalid explicit Native index deployment credential");
    }

    private static com.fasterxml.jackson.databind.ObjectMapper mapper() {
        return JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    }
}
