package org.pangrova.server.meta.backup;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.config.ConfigOptions;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.HashMap;

/** Explicit local trusted profile and service bounds; no provider credential enters the wire. */
record MetaBackupProviderSettings(MetaDeploymentSettings meta, String logicalId, Path processState,
        Path readinessDirectory, Path stagingDirectory, String bindHost, int port, ObjectLocation location,
        int maxOperations, long maxObjectBytes, Duration callCap) {
    private static final int MAX_PORT = 65_535;

    static MetaBackupProviderSettings from(PangrovaConfiguration config) throws java.io.IOException {
        var meta = MetaDeploymentSettings.from(config);
        String role = required(config, "meta.backup-provider.id");
        if (role.length() > 128 || role.indexOf('\0') >= 0) throw new IllegalArgumentException("Invalid provider ID");
        var processState = protectedDirectory(required(config, "meta.backup-provider.process-state"));
        var readiness = protectedDirectory(required(config, "meta.backup-provider.enrollment-ready-directory"));
        var staging = protectedDirectory(required(config, "meta.backup-provider.staging-directory"));
        if (!staging.getParent().equals(processState) || readiness.equals(staging) || processState.equals(readiness)) {
            throw new IllegalArgumentException("Backup spool must be a private child of the same process-locked root");
        }
        if (Files.getPosixFilePermissions(staging, LinkOption.NOFOLLOW_LINKS).stream()
                .anyMatch(mode -> mode.name().startsWith("GROUP_") || mode.name().startsWith("OTHERS_"))) {
            throw new IllegalArgumentException("Backup spool must be private to the process owner");
        }
        int port = positiveInt(config, "meta.backup-provider.port");
        if (port > MAX_PORT) throw new IllegalArgumentException("Invalid backup listener port");
        int operations = positiveInt(config, "meta.backup-provider.max-operations");
        if (operations > 128) throw new IllegalArgumentException("Backup provider concurrency exceeds local cap");
        long maxBytes = positiveLong(config, "meta.backup-provider.max-object-bytes");
        long spoolQuota = positiveLong(config, "meta.backup-provider.max-spool-bytes");
        if (Math.multiplyExact(operations, maxBytes) > spoolQuota
                || maxBytes > 5L * 1024 * 1024 * 1024) {
            throw new IllegalArgumentException("Backup provider cannot guarantee its bounded single-PUT spool");
        }
        long callMillis = positiveLong(config, "meta.backup-provider.max-call-ms");
        if (callMillis > Duration.ofMinutes(10).toMillis()) throw new IllegalArgumentException("Invalid provider cap");
        var location = location(config);
        if (!Sha256Digests.equalSha256(required(config, "meta.backup-provider.storage.scope-sha256"),
                location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Configured backup object scope differs from the exact original route");
        }
        return new MetaBackupProviderSettings(meta, role, processState, readiness, staging,
                required(config, "meta.backup-provider.bind-host"), port, location, operations, maxBytes,
                Duration.ofMillis(callMillis));
    }

    /** Read-only operator diagnostic using the same original canonical provider scope hash. */
    static String inspectScope(PangrovaConfiguration config) {
        return location(config).revisionScopeSha256();
    }

    static void requirePrivateFile(Path path) throws java.io.IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).stream()
                        .anyMatch(mode -> mode.name().startsWith("GROUP_") || mode.name().startsWith("OTHERS_"))) {
            throw new IllegalArgumentException("Backup credential material must be a private regular file");
        }
    }

    private static ObjectLocation location(PangrovaConfiguration config) {
        String prefix = "meta.backup-provider.storage.";
        StorageType type = StorageType.valueOf(required(config, prefix + "provider"));
        if (type != StorageType.S3 && type != StorageType.OSS) {
            throw new IllegalArgumentException("Backup provider requires exact versioned S3 or OSS");
        }
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", required(config, prefix + "access-key-id"));
        credentials.put("secret-access-key", required(config, prefix + "secret-access-key"));
        var token = optional(config, prefix + "session-token");
        if (token != null) credentials.put("session-token", token);
        var options = new HashMap<String, String>();
        String route = required(config, prefix + "path-style-access");
        if (!route.equals("true") && !route.equals("false")) {
            throw new IllegalArgumentException("Invalid storage route");
        }
        options.put("path-style-access", route);
        options.put("sse-type", required(config, prefix + "sse-type"));
        var kms = optional(config, prefix + "sse-kms-key-id");
        if (kms != null) options.put("sse-kms-key-id", kms);
        if (type == StorageType.S3) options.put("expected-bucket-owner", required(config, prefix + "expected-owner"));
        String endpoint = required(config, prefix + "endpoint");
        if (!"https".equals(java.net.URI.create(endpoint).getScheme())) {
            throw new IllegalArgumentException("Backup storage endpoint requires HTTPS");
        }
        return ObjectLocation.forRoot(required(config, prefix + "scope-name"), type,
                required(config, prefix + "root-uri"), endpoint, required(config, prefix + "region"),
                credentials, options);
    }

    private static Path protectedDirectory(String value) throws java.io.IOException {
        Path path = Path.of(value).toAbsolutePath().normalize();
        if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) || !path.equals(path.toRealPath())) {
            throw new IllegalArgumentException("Provider directory must be a canonical existing directory");
        }
        var mode = Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS);
        if (mode.contains(PosixFilePermission.GROUP_WRITE) || mode.contains(PosixFilePermission.OTHERS_WRITE)) {
            throw new IllegalArgumentException("Provider directory is writable by others");
        }
        return path;
    }

    private static String required(PangrovaConfiguration config, String key) {
        String value = optional(config, key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing explicit " + key);
        return value;
    }

    private static String optional(PangrovaConfiguration config, String key) {
        return config.getString(ConfigOptions.key(key).stringType()
                .withDescription("Explicit local backup provider").build());
    }

    private static int positiveInt(PangrovaConfiguration config, String key) {
        return Math.toIntExact(positiveLong(config, key));
    }

    private static long positiveLong(PangrovaConfiguration config, String key) {
        String value = required(config, key);
        if (!value.matches("[1-9][0-9]{0,18}")) throw new IllegalArgumentException("Invalid explicit " + key);
        return Long.parseLong(value);
    }

    @Override public String toString() { return "MetaBackupProviderSettings[explicit authorized route, redacted]"; }
}
