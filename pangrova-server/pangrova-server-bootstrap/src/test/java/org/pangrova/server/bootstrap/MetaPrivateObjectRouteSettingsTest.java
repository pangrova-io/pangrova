package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.config.PangrovaConfiguration;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaPrivateObjectRouteSettingsTest {
    private static final String BACKUP = "meta.backup-provider.storage.";
    private static final String CATALOG = "meta.catalog-config-provider.storage.";
    private static final String SOURCE_FRAME = "meta.source-frame-provider.storage.";
    private static final String QUERY_JOURNAL = "meta.query-journal-provider.storage.";

    @Test
    void privateRoleRoutesAreExplicitDisjointAndPreserveOriginalProviderProfile() {
        var values = new HashMap<String, String>();
        values.putAll(route(BACKUP, "S3", "s3://bucket/backup"));
        var backup = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values),
                MetaPrivateObjectRouteSettings.Purpose.BACKUP_PROVIDER);
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.CATALOG_CONFIG_PROVIDER));
        values.putAll(route(CATALOG, "OSS", "oss://bucket/config"));
        var catalog = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values),
                MetaPrivateObjectRouteSettings.Purpose.CATALOG_CONFIG_PROVIDER);
        assertEquals(StorageType.S3, backup.profile().type());
        assertEquals(StorageType.OSS, catalog.profile().type());
        assertEquals("backup", backup.baseKey());
        assertEquals("config", catalog.baseKey());
        assertEquals("123456789012", backup.profile().expectedBucketOwner());
        assertNotEquals(backup.revisionScopeSha256(), catalog.revisionScopeSha256());
        values.remove(CATALOG + "secret-access-key");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.CATALOG_CONFIG_PROVIDER));
        values.put(CATALOG + "secret-access-key", "fixture-catalog-secret");
        values.put(CATALOG + "endpoint", "http://storage.example");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.CATALOG_CONFIG_PROVIDER));
        values.put(CATALOG + "endpoint", "https://storage.example");
        // The original source-frame provider is a third distinct private route, never a fallback role.
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.SOURCE_FRAME_PROVIDER));
        values.putAll(route(SOURCE_FRAME, "S3", "s3://bucket/frames"));
        var frames = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values),
                MetaPrivateObjectRouteSettings.Purpose.SOURCE_FRAME_PROVIDER);
        assertEquals(StorageType.S3, frames.profile().type());
        assertEquals("frames", frames.baseKey());
        assertNotEquals(backup.revisionScopeSha256(), frames.revisionScopeSha256());
        assertNotEquals(catalog.revisionScopeSha256(), frames.revisionScopeSha256());
        values.remove(SOURCE_FRAME + "root-uri");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.SOURCE_FRAME_PROVIDER));
        // The accepted query journal provider has its own disjoint private route.
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(values), MetaPrivateObjectRouteSettings.Purpose.QUERY_JOURNAL_PROVIDER));
        values.putAll(route(QUERY_JOURNAL, "S3", "s3://bucket/query-journal"));
        var journal = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values),
                MetaPrivateObjectRouteSettings.Purpose.QUERY_JOURNAL_PROVIDER);
        assertEquals(StorageType.S3, journal.profile().type());
        assertEquals("query-journal", journal.baseKey());
        assertNotEquals(backup.revisionScopeSha256(), journal.revisionScopeSha256());
        assertNotEquals(frames.revisionScopeSha256(), journal.revisionScopeSha256());
    }

    @Test
    void nativeAwsRegionalRoutesAreExplicitAndNeverReinterpretAnEndpointOverride() {
        String nativeProof = "meta.native-proof-reader.storage.";
        var config = new HashMap<>(route(nativeProof, "S3", "s3://bucket/native"));
        config.put(nativeProof + "route-mode", "aws-regional");
        config.put(nativeProof + "region", "us-east-1");
        var proof = MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER;
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(config), proof));
        config.remove(nativeProof + "endpoint");
        var official = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(config), proof);
        assertEquals("", official.profile().endpoint());
        assertEquals("us-east-1", official.profile().region());
        assertEquals("123456789012", official.profile().expectedBucketOwner());
        config.put(nativeProof + "expected-owner", "not-an-aws-account");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(config), proof));
        config.put(nativeProof + "provider", "OSS");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(config), proof));
        var unrelated = new HashMap<>(route(BACKUP, "S3", "s3://bucket/backup"));
        unrelated.remove(BACKUP + "endpoint");
        unrelated.put(BACKUP + "route-mode", "aws-regional");
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(unrelated),
                MetaPrivateObjectRouteSettings.Purpose.BACKUP_PROVIDER));
    }

    @Test
    void localNativeEvidenceCannotMixWithAwsOrNonNativeRoles() {
        String prefix = "meta.native-proof-reader.storage.";
        var values = new HashMap<>(route(prefix, "S3", "s3://bucket/native"));
        var purpose = MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER;
        values.put(prefix + "route-mode", "minio-qualification");
        values.put(prefix + "endpoint", "https://localhost:9443");
        assertThrows(IllegalArgumentException.class,
                () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values), purpose));
        values.remove(prefix + "expected-owner");
        values.remove(prefix + "sse-type");
        var location = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values), purpose);
        assertEquals("https://localhost:9443", location.profile().endpoint());
        for (String bad : java.util.List.of("https://example.test:9443", "http://localhost:9443",
                "https://localhost", "https://localhost:9443/path", "https://x@localhost:9443")) {
            values.put(prefix + "endpoint", bad);
            assertThrows(IllegalArgumentException.class,
                    () -> MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(values), purpose));
        }
        values.put(prefix + "endpoint", "https://localhost:9443");
        var backup = new HashMap<String, String>();
        values.forEach((k, v) -> backup.put(k.replace(prefix, BACKUP), v));
        assertThrows(IllegalArgumentException.class, () -> MetaPrivateObjectRouteSettings.read(
                PangrovaConfiguration.fromYaml(backup), MetaPrivateObjectRouteSettings.Purpose.BACKUP_PROVIDER));
    }

    private static Map<String, String> route(String prefix, String provider, String root) {
        return Map.ofEntries(Map.entry(prefix + "provider", provider),
                Map.entry(prefix + "scope-name", "fixture-private-route"),
                Map.entry(prefix + "root-uri", root),
                Map.entry(prefix + "endpoint", "https://storage.example"),
                Map.entry(prefix + "region", "region"), Map.entry(prefix + "path-style-access", "true"),
                Map.entry(prefix + "sse-type", "AES256"), Map.entry(prefix + "expected-owner", "123456789012"),
                Map.entry(prefix + "access-key-id", "fixture-key"),
                Map.entry(prefix + "secret-access-key", "fixture-secret"));
    }
}
