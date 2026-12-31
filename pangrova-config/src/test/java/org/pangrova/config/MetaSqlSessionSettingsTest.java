package org.pangrova.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaSqlSessionSettingsTest {
    @Test
    void requiresBothDedicatedRolesAndReadableMaterial(@TempDir Path dir) throws Exception {
        var files = new HashMap<String, String>();
        for (String name : new String[]{"issuer-cert", "issuer-key", "journal-cert", "journal-key", "window-cert", "window-key"}) {
            files.put(name, Files.createFile(dir.resolve(name + ".pem")).toString());
        }
        var config = Map.of(
                "meta.client.authentication-issuer.certificate-chain", files.get("issuer-cert"),
                "meta.client.authentication-issuer.private-key", files.get("issuer-key"),
                "meta.client.query-journal-provider.certificate-chain", files.get("journal-cert"),
                "meta.client.query-journal-provider.private-key", files.get("journal-key"),
                "meta.client.task-window.certificate-chain", files.get("window-cert"),
                "meta.client.task-window.private-key", files.get("window-key"));
        var settings = MetaSqlSessionSettings.from(PangrovaConfiguration.fromYaml(config));
        assertEquals(Path.of(files.get("issuer-cert")), settings.authenticationIssuerCertificateChain());
        assertEquals(Path.of(files.get("journal-key")), settings.queryJournalProviderPrivateKey());
        assertEquals(Path.of(files.get("window-key")), settings.taskWindowPrivateKey());
        assertTrue(settings.toString().contains("redacted"));

        for (String key : config.keySet()) {
            var missing = new HashMap<>(config);
            missing.remove(key);
            assertThrows(IllegalArgumentException.class,
                    () -> MetaSqlSessionSettings.from(PangrovaConfiguration.fromYaml(missing)), key);
        }
        Files.delete(Path.of(files.get("journal-key")));
        assertThrows(IllegalArgumentException.class,
                () -> MetaSqlSessionSettings.from(PangrovaConfiguration.fromYaml(config)));
    }
}
