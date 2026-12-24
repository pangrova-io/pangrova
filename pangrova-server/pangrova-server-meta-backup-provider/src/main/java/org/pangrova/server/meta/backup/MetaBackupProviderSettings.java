package org.pangrova.server.meta.backup;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.ConfigOptions;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Explicit local trusted profile and service bounds; no provider credential enters the wire. */
record MetaBackupProviderSettings(MetaDeploymentSettings meta, String logicalId, Path processState,
        Path readinessDirectory, Path stagingDirectory, String bindHost, int port, ObjectLocation location,
        int maxOperations, long maxObjectBytes, long maxCapturedWitnessBytes, Duration callCap,
        List<ObjectLocation> capturedLocations) {
    MetaBackupProviderSettings {
        capturedLocations = List.copyOf(capturedLocations);
    }
    private static final int MAX_PORT = 65_535;

    private record ConfiguredScope(org.pangrova.common.enums.StorageType provider, String sha256) {}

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
        long witnessBytes = positiveLong(config, "meta.backup-provider.max-captured-witness-bytes");
        long spoolQuota = positiveLong(config, "meta.backup-provider.max-spool-bytes");
        if (witnessBytes != org.pangrova.metastore.client.MetaBackupAuthorityClient.MAX_CAPTURED_WITNESS_BYTES) {
            throw new IllegalArgumentException("Provider must reserve full canonical captured witness capacity");
        }
        if (maxBytes > 5L * 1024 * 1024 * 1024
                || Math.multiplyExact(operations, Math.max(maxBytes, witnessBytes)) > spoolQuota) {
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
                required(config, "meta.backup-provider.bind-host"), port, location, operations, maxBytes, witnessBytes,
                Duration.ofMillis(callMillis), capturedLocations(config, location));
    }

    private static List<String> capturedAliases(PangrovaConfiguration config) {
        String declaration = optional(config, "meta.backup-provider.captured-scopes");
        if (declaration == null) {
            throw new IllegalArgumentException("Missing explicit captured scope declaration");
        }
        if (declaration.isEmpty()) {
            return List.of();
        }
        if (declaration.length() > 128 * 64) {
            throw new IllegalArgumentException("Captured route declaration exceeds bound");
        }
        String[] aliases = declaration.split(",", -1);
        if (aliases.length > 128) {
            throw new IllegalArgumentException("Too many explicitly configured captured scopes");
        }
        var names = new HashSet<String>();
        for (String alias : aliases) {
            if (!alias.matches("[a-z0-9][a-z0-9-]{0,62}") || !names.add(alias)) {
                throw new IllegalArgumentException("Invalid or duplicate captured route alias");
            }
        }
        return List.of(aliases);
    }

    private static List<ObjectLocation> capturedLocations(PangrovaConfiguration config, ObjectLocation primary) {
        var aliases = capturedAliases(config);
        var scopes = new HashSet<ConfiguredScope>();
        scopes.add(new ConfiguredScope(primary.profile().type(), primary.revisionScopeSha256()));
        var locations = new ArrayList<ObjectLocation>(aliases.size());
        for (String alias : aliases) {
            var location = MetaPrivateObjectRouteSettings.readCapturedBackup(config, alias);
            String declared = required(config, "meta.backup-provider.captured." + alias + ".storage.scope-sha256");
            String actual = location.revisionScopeSha256();
            if (!Sha256Digests.equalSha256(declared, actual)
                    || !scopes.add(new ConfiguredScope(location.profile().type(), actual))) {
                throw new IllegalArgumentException("Captured route scope differs or duplicates configured route");
            }
            locations.add(location);
        }
        return List.copyOf(locations);
    }

    /** Read-only operator diagnostic using the same original canonical provider scope hash. */
    static String inspectScope(PangrovaConfiguration config) {
        return location(config).revisionScopeSha256();
    }

    static Map<String, String> inspectCapturedScopes(PangrovaConfiguration config) {
        var result = new TreeMap<String, String>();
        for (String alias : capturedAliases(config)) {
            result.put(alias, MetaPrivateObjectRouteSettings.readCapturedBackup(config, alias).revisionScopeSha256());
        }
        return Map.copyOf(result);
    }

    static void requirePrivateFile(Path path) throws java.io.IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).stream()
                        .anyMatch(mode -> mode.name().startsWith("GROUP_") || mode.name().startsWith("OTHERS_"))) {
            throw new IllegalArgumentException("Backup credential material must be a private regular file");
        }
    }

    private static ObjectLocation location(PangrovaConfiguration config) {
        return MetaPrivateObjectRouteSettings.read(config, MetaPrivateObjectRouteSettings.Purpose.BACKUP_PROVIDER);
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
