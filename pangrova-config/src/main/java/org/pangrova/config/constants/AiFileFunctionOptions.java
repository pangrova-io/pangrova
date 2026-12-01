package org.pangrova.config.constants;

import org.pangrova.config.ConfigOption;
import org.pangrova.config.ConfigOptions;

/** AI FILE function input limits and HTTPS import policy; storage is configured separately. */
public final class AiFileFunctionOptions {

    private AiFileFunctionOptions() {}

    public static final ConfigOption<Long> MAX_BYTES = longOption(
            "worker.ai.file.max-bytes", 64L * 1024 * 1024,
            "Maximum decoded bytes accepted for one governed FILE");
    public static final ConfigOption<String> ALLOWED_MIME_TYPES = stringOption(
            "worker.ai.file.allowed-mime-types",
            "image/jpeg,image/png,image/webp,application/pdf,text/plain,"
                    + "audio/mpeg,audio/wav,video/mp4",
            "Comma-separated exact MIME allowlist for governed FILE content");
    public static final ConfigOption<String> URL_ALLOWED_HOSTS = stringOption(
            "worker.ai.file.url.allowed-hosts", "",
            "Comma-separated exact DNS host allowlist for FILE_FROM_URL");
    public static final ConfigOption<Long> URL_CONNECT_TIMEOUT_MS = longOption(
            "worker.ai.file.url.connect-timeout-ms", 5_000L,
            "FILE_FROM_URL HTTPS connection deadline in milliseconds");
    public static final ConfigOption<Long> URL_READ_TIMEOUT_MS = longOption(
            "worker.ai.file.url.read-timeout-ms", 30_000L,
            "FILE_FROM_URL total response deadline in milliseconds");
    public static final ConfigOption<Long> URL_MAX_WIRE_BYTES = longOption(
            "worker.ai.file.url.max-wire-bytes", 64L * 1024 * 1024,
            "Maximum compressed bytes downloaded by FILE_FROM_URL");
    public static final ConfigOption<Long> URL_MAX_DECODED_BYTES = longOption(
            "worker.ai.file.url.max-decoded-bytes", 64L * 1024 * 1024,
            "Maximum decompressed bytes persisted by FILE_FROM_URL");
    public static final ConfigOption<Integer> URL_MAX_CONNECTIONS = integerOption(
            "worker.ai.file.url.max-connections", 256,
            "Maximum pooled FILE import connections");
    public static final ConfigOption<Integer> URL_MAX_CONNECTIONS_PER_ROUTE = integerOption(
            "worker.ai.file.url.max-connections-per-route", 32,
            "Maximum pooled FILE import connections per origin");
    public static final ConfigOption<Long> URL_CONNECTION_TTL_MS = longOption(
            "worker.ai.file.url.connection-ttl-ms", 60_000L,
            "FILE import pooled connection lifetime in milliseconds");
    public static final ConfigOption<Long> URL_IDLE_EVICTION_MS = longOption(
            "worker.ai.file.url.idle-eviction-ms", 30_000L,
            "FILE import idle connection eviction age in milliseconds");

    private static ConfigOption<String> stringOption(
            String key, String defaultValue, String description) {
        var builder = ConfigOptions.key(key).stringType();
        if (defaultValue != null) {
            builder.defaultValue(defaultValue);
        }
        return builder.withDescription(description).build();
    }

    private static ConfigOption<Long> longOption(
            String key, long defaultValue, String description) {
        return ConfigOptions.key(key).longType().defaultValue(defaultValue)
                .withDescription(description).build();
    }

    private static ConfigOption<Integer> integerOption(
            String key, int defaultValue, String description) {
        return ConfigOptions.key(key).intType().defaultValue(defaultValue)
                .withDescription(description).build();
    }
}
