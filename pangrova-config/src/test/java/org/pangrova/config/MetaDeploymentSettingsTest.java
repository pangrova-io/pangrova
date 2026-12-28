package org.pangrova.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.constants.MetaDeploymentOptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaDeploymentSettingsTest {
    @Test void explicitOneRouteDefensiveBytesAndNoUnknownDefault(@TempDir Path dir) throws Exception {
        var config = input(dir);
        var settings = MetaDeploymentSettings.from(PangrovaConfiguration.fromYaml(config));
        assertEquals("127.0.0.1", settings.host());
        assertEquals("localhost", settings.tlsServerName());
        assertEquals(9876, settings.port());
        assertEquals(-1L, settings.ownerEpoch()); // exact uint64 max; no signed narrowing.
        assertArrayEquals(new byte[]{1, 2}, settings.clusterIncarnation());
        settings.clusterIncarnation()[0] = 9;
        assertArrayEquals(new byte[]{1, 2}, settings.clusterIncarnation());
        assertTrue(settings.toString().contains("redacted"));
        for (String key : config.keySet()) {
            var missing = new HashMap<>(config);
            missing.remove(key);
            assertThrows(RuntimeException.class,
                    () -> MetaDeploymentSettings.from(PangrovaConfiguration.fromYaml(missing)), key);
        }
    }

    @Test void rejectsMixedNoncanonicalRouteAndMissingCredential(@TempDir Path dir) throws Exception {
        var config = input(dir);
        for (var invalid : Map.of("meta.client.cluster-incarnation", "AB", "meta.client.owner-epoch", "01",
                "meta.client.directory-revision", "0", "meta.client.authority-epoch", "18446744073709551616",
                "meta.client.peer-certificate-sha256", "AA".repeat(32), "meta.client.port", "65536").entrySet()) {
            var changed = new HashMap<>(config);
            changed.put(invalid.getKey(), invalid.getValue());
            assertThrows(RuntimeException.class,
                    () -> MetaDeploymentSettings.from(PangrovaConfiguration.fromYaml(changed)));
        }
        Files.delete(Path.of(config.get("meta.client.private-key")));
        assertThrows(RuntimeException.class, () -> MetaDeploymentSettings.from(PangrovaConfiguration.fromYaml(config)));
    }

    @Test
    void coordinatorEnrollmentDirectoryIsExplicitAndRoleSpecific(@TempDir Path directory) throws Exception {
        var option = MetaDeploymentOptions.COORDINATOR_ENROLLMENT_READY_DIRECTORY;
        assertEquals("meta.client.coordinator.enrollment-ready-directory", option.key());
        var defaults = PangrovaConfiguration.fromYaml(Map.of("metadata.enabled", "true"));
        assertTrue(defaults.getOptional(option).isEmpty());
        assertTrue(MetaDeploymentSettings.selectCoordinator(defaults).isEmpty());

        var yaml = Files.writeString(directory.resolve("standalone.yml"), """
                meta:
                  client:
                    coordinator:
                      enrollment-ready-directory: "coordinator-ready"
                    worker:
                      enrollment-ready-directory: "worker-ready"
                """);
        var partial = PangrovaConfiguration.fromYaml(YamlConfigLoader.load(yaml));
        assertEquals("coordinator-ready", partial.getString(option));
        assertEquals("worker-ready", partial.getString(MetaDeploymentOptions.WORKER_ENROLLMENT_READY_DIRECTORY));
        assertThrows(IllegalArgumentException.class, () -> MetaDeploymentSettings.selectCoordinator(partial));
    }

    @Test
    void coordinatorEnrollmentRequiresARealLeafWithoutChangingGenericRouteParsing(@TempDir Path directory)
            throws Exception {
        var values = new HashMap<>(input(directory));
        var ready = Files.createDirectory(directory.resolve("ready")).toRealPath();
        values.put(MetaDeploymentOptions.COORDINATOR_ENROLLMENT_READY_DIRECTORY.key(), ready.toString());
        var config = PangrovaConfiguration.fromYaml(values);
        var generic = MetaDeploymentSettings.from(config);
        assertThrows(IllegalArgumentException.class, () -> generic.coordinatorIdentity(ready));
        for (int length : new int[]{0, 256 * 1024 + 1}) {
            Files.write(generic.certificateChain(), new byte[length]);
            var failure = assertThrows(IllegalArgumentException.class,
                    () -> MetaDeploymentSettings.selectCoordinator(config));
            assertTrue(failure.getMessage().contains(MetaDeploymentOptions.CERTIFICATE_CHAIN.key()));
        }
    }

    private static Map<String, String> input(Path dir) throws Exception {
        var ca = Files.createFile(dir.resolve("ca.pem"));
        var cert = Files.createFile(dir.resolve("cert.pem"));
        var key = Files.createFile(dir.resolve("key.pem"));
        return Map.ofEntries(Map.entry("meta.client.host", "127.0.0.1"),
                Map.entry("meta.client.tls-server-name", "localhost"), Map.entry("meta.client.port", "9876"),
                Map.entry("meta.client.cluster-incarnation", "0102"), Map.entry("meta.client.group-id", "03"),
                Map.entry("meta.client.scope-id", "04"), Map.entry("meta.client.owner-epoch", "18446744073709551615"),
                Map.entry("meta.client.directory-revision", "2"), Map.entry("meta.client.authority-epoch", "3"),
                Map.entry("meta.client.root-ca", ca.toString()), Map.entry("meta.client.certificate-chain", cert.toString()),
                Map.entry("meta.client.private-key", key.toString()),
                Map.entry("meta.client.peer-certificate-sha256", "ab".repeat(32)));
    }
}
