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
