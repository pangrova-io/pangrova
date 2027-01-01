package org.pangrova.server.meta.backup;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaBackupProviderSettingsTest {
    @Test void explicitOriginalRouteAndBoundedPrivateSpoolOnly(@TempDir Path temp) throws Exception {
        Path directory = temp.toRealPath();
        var settings = input(directory);
        String digest = MetaBackupProviderSettings.inspectScope(PangrovaConfiguration.fromYaml(settings));
        settings.put("meta.backup-provider.storage.scope-sha256", digest);
        var valid = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(settings));
        assertEquals(digest, valid.location().revisionScopeSha256());
        assertEquals(1024, valid.maxObjectBytes());
        assertEquals(269485865, valid.maxCapturedWitnessBytes());
        assertEquals(4227072, valid.maxOriginalIntentBytes());
        assertEquals(java.time.Duration.ofDays(2), valid.maximumInitialRetention());
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.max-initial-retention-days", "0")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.max-initial-retention-days", "36501")));
        var missingRetention = new HashMap<>(settings);
        missingRetention.remove("meta.backup-provider.max-initial-retention-days");
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                PangrovaConfiguration.fromYaml(missingRetention)));
        assertTrue(valid.capturedLocations().isEmpty());
        assertTrue(valid.retentionExtensionScopes().isEmpty());
        assertTrue(valid.receiptIndexWriteScopes().isEmpty());
        assertTrue(valid.toString().contains("redacted"));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.storage.scope-sha256", "00".repeat(32))));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.max-spool-bytes", "1023")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.staging-directory", directory.getRoot().toString())));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.staging-directory", directory.toString())));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.storage.provider", "LOCAL")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.storage.endpoint", "http://storage.example")));
        var secret = Files.createFile(directory.resolve("secret"));
        Files.setPosixFilePermissions(secret, PosixFilePermissions.fromString("rw-------"));
        MetaBackupProviderSettings.requirePrivateFile(secret);
        Files.setPosixFilePermissions(secret, PosixFilePermissions.fromString("rw-r--r--"));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.requirePrivateFile(secret));
    }

    @Test void rejectsDirectoryBelowSymlinkedAncestor(@TempDir Path temp) throws Exception {
        Path directory = temp.toRealPath();
        var settings = input(directory);
        settings.put("meta.backup-provider.storage.scope-sha256",
                MetaBackupProviderSettings.inspectScope(PangrovaConfiguration.fromYaml(settings)));
        MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(settings));
        var alias = Files.createSymbolicLink(directory.resolve("alias"), directory);
        Path aliasedReady = alias.resolve("ready");
        assertTrue(Files.isSameFile(aliasedReady, directory.resolve("ready")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(settings, "meta.backup-provider.enrollment-ready-directory", aliasedReady.toString())));
    }

    @Test void capturedWitnessBudgetDoesNotRaiseOriginalObjectCap(@TempDir Path directory) throws Exception {
        var values = input(directory.toRealPath());
        values.put("meta.backup-provider.storage.scope-sha256",
                MetaBackupProviderSettings.inspectScope(PangrovaConfiguration.fromYaml(values)));
        values.put("meta.backup-provider.max-object-bytes", "8388608");
        values.put("meta.backup-provider.max-captured-witness-bytes", "269485865");
        values.put("meta.backup-provider.max-spool-bytes", "547425874");
        for (String invalid : java.util.List.of("0", "4227071", "4227073")) {
            assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                    changed(values, "meta.backup-provider.max-original-intent-bytes", invalid)));
        }
        var missingIntent = new HashMap<>(values);
        missingIntent.remove("meta.backup-provider.max-original-intent-bytes");
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                PangrovaConfiguration.fromYaml(missingIntent)));
        var valid = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(values));
        assertEquals(8388608, valid.maxObjectBytes());
        assertEquals(269485865, valid.maxCapturedWitnessBytes());
        assertEquals(4227072, valid.maxOriginalIntentBytes());
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.max-spool-bytes", "547425873")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.max-captured-witness-bytes", "269485866")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.max-captured-witness-bytes", "269485864")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.max-object-bytes", Long.toString(Long.MAX_VALUE))));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.max-operations", "129")));
    }

    @Test void capturedRoutesRequireExplicitUniqueExactReadScopes(@TempDir Path directory) throws Exception {
        var values = input(directory.toRealPath());
        String primary = MetaBackupProviderSettings.inspectScope(PangrovaConfiguration.fromYaml(values));
        values.put("meta.backup-provider.storage.scope-sha256", primary);
        var missing = new HashMap<>(values);
        missing.remove("meta.backup-provider.captured-scopes");
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                PangrovaConfiguration.fromYaml(missing)));
        String aliasPrefix = "meta.backup-provider.captured.archive.storage.";
        String originalPrefix = "meta.backup-provider.storage.";
        new HashMap<>(values).forEach((key, value) -> {
            if (key.startsWith(originalPrefix)) {
                values.put(aliasPrefix + key.substring(originalPrefix.length()), value);
            }
        });
        values.put("meta.backup-provider.captured-scopes", "archive");
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                PangrovaConfiguration.fromYaml(values))); // same exact primary is not an additional route
        values.put(aliasPrefix + "scope-name", "archive-provider");
        values.put(aliasPrefix + "root-uri", "s3://bucket/root/archive");
        String captured = org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings.readCapturedBackup(
                PangrovaConfiguration.fromYaml(values), "archive").revisionScopeSha256();
        assertEquals(Map.of("archive", captured),
                MetaBackupProviderSettings.inspectCapturedScopes(PangrovaConfiguration.fromYaml(values)));
        values.put(aliasPrefix + "scope-sha256", captured);
        var result = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(values));
        assertEquals(1, result.capturedLocations().size());
        assertEquals(captured, result.capturedLocations().get(0).revisionScopeSha256());
        assertTrue(result.retentionExtensionScopes().isEmpty());
        assertTrue(result.receiptIndexWriteScopes().isEmpty());
        values.put("meta.backup-provider.captured.archive.receipt-index-write", "true");
        var ordinary = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(values));
        assertEquals(java.util.Set.of(BackupProviderRoutes.scope(ordinary.capturedLocations().get(0))),
                ordinary.receiptIndexWriteScopes());
        values.put("meta.backup-provider.receipt-index-write", "true");
        ordinary = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(values));
        assertEquals(java.util.Set.of(BackupProviderRoutes.scope(ordinary.location()),
                BackupProviderRoutes.scope(ordinary.capturedLocations().get(0))), ordinary.receiptIndexWriteScopes());
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.captured.archive.receipt-index-write", "yes")));
        values.put("meta.backup-provider.coverage-retention-extension", "true");
        values.put("meta.backup-provider.captured.archive.coverage-retention-extension", "true");
        var optedIn = MetaBackupProviderSettings.from(PangrovaConfiguration.fromYaml(values));
        assertEquals(java.util.Set.of(BackupProviderRoutes.scope(optedIn.location()),
                BackupProviderRoutes.scope(optedIn.capturedLocations().get(0))), optedIn.retentionExtensionScopes());
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.captured.archive.coverage-retention-extension", "yes")));

        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.captured-scopes", "archive,archive")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, aliasPrefix + "scope-sha256", primary)));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.from(
                changed(values, "meta.backup-provider.captured-scopes", "../archive")));
        assertThrows(IllegalArgumentException.class, () -> MetaBackupProviderSettings.inspectCapturedScopes(
                changed(values, "meta.backup-provider.captured-scopes", "a".repeat(8193))));
    }

    private static PangrovaConfiguration changed(Map<String, String> values, String key, String replacement) {
        var copy = new HashMap<>(values);
        copy.put(key, replacement);
        return PangrovaConfiguration.fromYaml(copy);
    }

    private static Map<String, String> input(Path directory) throws Exception {
        var process = Files.createDirectory(directory.resolve("process"));
        var spool = Files.createDirectory(process.resolve("spool"));
        Files.setPosixFilePermissions(spool, PosixFilePermissions.fromString("rwx------"));
        var ready = Files.createDirectory(directory.resolve("ready"));
        var material = Files.createFile(directory.resolve("pem"));
        var values = new HashMap<String, String>();
        values.putAll(Map.ofEntries(Map.entry("meta.client.host", "127.0.0.1"),
                Map.entry("meta.client.tls-server-name", "localhost"), Map.entry("meta.client.port", "9876"),
                Map.entry("meta.client.cluster-incarnation", "01"), Map.entry("meta.client.group-id", "02"),
                Map.entry("meta.client.scope-id", java.util.HexFormat.of().formatHex(
                        "system/root-directory/v1".getBytes(java.nio.charset.StandardCharsets.UTF_8))),
                Map.entry("meta.client.owner-epoch", "1"), Map.entry("meta.client.directory-revision", "1"),
                Map.entry("meta.client.authority-epoch", "1"), Map.entry("meta.client.root-ca", material.toString()),
                Map.entry("meta.client.certificate-chain", material.toString()),
                Map.entry("meta.client.private-key", material.toString()),
                Map.entry("meta.client.peer-certificate-sha256", "ab".repeat(32))));
        values.putAll(Map.ofEntries(Map.entry("meta.backup-provider.id", "provider-id"),
                Map.entry("meta.backup-provider.process-state", process.toString()),
                Map.entry("meta.backup-provider.enrollment-ready-directory", ready.toString()),
                Map.entry("meta.backup-provider.staging-directory", spool.toString()),
                Map.entry("meta.backup-provider.bind-host", "localhost"), Map.entry("meta.backup-provider.port", "9877"),
                Map.entry("meta.backup-provider.max-operations", "2"),
                Map.entry("meta.backup-provider.max-object-bytes", "1024"),
                Map.entry("meta.backup-provider.max-spool-bytes", "547425874"),
                Map.entry("meta.backup-provider.max-captured-witness-bytes", "269485865"),
                Map.entry("meta.backup-provider.max-original-intent-bytes", "4227072"),
                Map.entry("meta.backup-provider.max-call-ms", "5000"),
                Map.entry("meta.backup-provider.max-initial-retention-days", "2"),
                Map.entry("meta.backup-provider.captured-scopes", ""),
                Map.entry("meta.backup-provider.storage.provider", "S3"),
                Map.entry("meta.backup-provider.storage.scope-name", "exact-provider"),
                Map.entry("meta.backup-provider.storage.root-uri", "s3://bucket/root"),
                Map.entry("meta.backup-provider.storage.endpoint", "https://storage.example"),
                Map.entry("meta.backup-provider.storage.region", "us-east-1"),
                Map.entry("meta.backup-provider.storage.path-style-access", "true"),
                Map.entry("meta.backup-provider.storage.sse-type", "AES256"),
                Map.entry("meta.backup-provider.storage.expected-owner", "123456789012"),
                Map.entry("meta.backup-provider.storage.access-key-id", "local-fixture-id"),
                Map.entry("meta.backup-provider.storage.secret-access-key", "local-fixture-secret")));
        return values;
    }
}
