package org.pangrova.config.constants;

import org.pangrova.config.ConfigOption;
import org.pangrova.config.ConfigOptions;

import java.util.List;

/** Shared Worker FILE storage configuration, independent of AI function policy. */
public final class FileStorageOptions {

    private FileStorageOptions() {}

    public static final ConfigOption<String> STORAGE_BACKEND = stringOption(
            "worker.file.storage-backend", null,
            "Required governed FILE production storage backend");
    public static final ConfigOption<String> STORAGE_STAGING_ROOT = stringOption(
            "worker.file.storage-staging-root", null,
            "Worker-local governed FILE staging directory");
    public static final ConfigOption<String> LOCAL_ROOT = stringOption(
            "worker.file.storage.local.root", null,
            "Persistent administrator-controlled governed FILE filesystem root");
    public static final ConfigOption<String> CAPABILITY_SECRET_REFERENCE = stringOption(
            "worker.file.capability-secret-reference", null,
            "External reference for the shared FILE capability signing key");
    public static final ConfigOption<String> S3_BUCKET = stringOption(
            "worker.file.storage.s3.bucket", null, "Governed FILE S3 bucket");
    public static final ConfigOption<String> S3_REGION = stringOption(
            "worker.file.storage.s3.region", null, "Governed FILE S3 region");
    public static final ConfigOption<String> S3_ENDPOINT = stringOption(
            "worker.file.storage.s3.endpoint", "", "S3-compatible HTTPS origin");
    public static final ConfigOption<String> S3_PREFIX = stringOption(
            "worker.file.storage.s3.prefix", "pangrova/ai-files",
            "Tenant-partitioned governed FILE object prefix");
    public static final ConfigOption<String> S3_SSE = stringOption(
            "worker.file.storage.s3.sse", null, "Required S3 server-side encryption");
    public static final ConfigOption<String> S3_KMS_KEY_ID = stringOption(
            "worker.file.storage.s3.kms-key-id", "", "Expected S3 KMS key id or ARN");
    public static final ConfigOption<String> S3_EXPECTED_BUCKET_OWNER = stringOption(
            "worker.file.storage.s3.expected-bucket-owner", "",
            "Expected twelve-digit S3 bucket owner");
    public static final ConfigOption<Boolean> S3_PATH_STYLE_ACCESS =
            ConfigOptions.key("worker.file.storage.s3.path-style-access")
            .booleanType().defaultValue(false)
            .withDescription("Use path-style S3-compatible addressing").build();
    public static final ConfigOption<Long> STAGE_IMPORT_MAX_BYTES = longOption(
            "worker.file.stage-import.max-bytes", 5L * 1024 * 1024 * 1024,
            "Independent managed Stage storage transfer size ceiling");
    public static final ConfigOption<String> STAGE_IMPORT_ALLOWED_MIME_TYPES = stringOption(
            "worker.file.stage-import.allowed-mime-types",
            "application/octet-stream,image/jpeg,image/png,image/webp,application/pdf,text/plain,"
                    + "text/csv,application/json,audio/mpeg,audio/wav,video/mp4",
            "Storage MIME allowlist independent of media-function input policy");
    public static final ConfigOption<String> OSS_BUCKET = stringOption(
            "worker.file.storage.oss.bucket", null, "Governed FILE OSS never-versioned bucket");
    public static final ConfigOption<String> OSS_REGION = stringOption(
            "worker.file.storage.oss.region", null, "Governed FILE OSS signing region");
    public static final ConfigOption<String> OSS_ENDPOINT = stringOption(
            "worker.file.storage.oss.endpoint", null, "Explicit OSS HTTPS origin");
    public static final ConfigOption<String> OSS_PREFIX = stringOption(
            "worker.file.storage.oss.prefix", "pangrova/ai-files", "Tenant-partitioned FILE OSS object prefix");
    public static final ConfigOption<String> OSS_SSE = stringOption(
            "worker.file.storage.oss.sse", null, "Required OSS server-side encryption: AES256 or KMS");
    public static final ConfigOption<String> OSS_KMS_KEY_ID = stringOption(
            "worker.file.storage.oss.kms-key-id", "", "Exact OSS KMS key id");
    public static final ConfigOption<Boolean> OSS_PATH_STYLE_ACCESS =
            ConfigOptions.key("worker.file.storage.oss.path-style-access").booleanType().defaultValue(false)
                    .withDescription("Use path-style OSS addressing").build();
    public static final ConfigOption<Long> OSS_CONNECT_TIMEOUT_MS = longOption(
            "worker.file.storage.oss.connect-timeout-ms", 5_000L, "OSS connection timeout in milliseconds");
    public static final ConfigOption<Long> OSS_READ_TIMEOUT_MS = longOption(
            "worker.file.storage.oss.read-timeout-ms", 20_000L, "OSS socket read timeout in milliseconds");

    /** Canonical shared storage options; consumers project this one set into the provider SPI. */
    public static List<ConfigOption<?>> all() {
        return List.of(
                STORAGE_BACKEND, STORAGE_STAGING_ROOT, LOCAL_ROOT, CAPABILITY_SECRET_REFERENCE,
                S3_BUCKET, S3_REGION, S3_ENDPOINT, S3_PREFIX,
                S3_SSE, S3_KMS_KEY_ID, S3_EXPECTED_BUCKET_OWNER, S3_PATH_STYLE_ACCESS,
                STAGE_IMPORT_MAX_BYTES, STAGE_IMPORT_ALLOWED_MIME_TYPES, OSS_BUCKET, OSS_REGION,
                OSS_ENDPOINT, OSS_PREFIX, OSS_SSE, OSS_KMS_KEY_ID,
                OSS_PATH_STYLE_ACCESS, OSS_CONNECT_TIMEOUT_MS, OSS_READ_TIMEOUT_MS);
    }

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

}
