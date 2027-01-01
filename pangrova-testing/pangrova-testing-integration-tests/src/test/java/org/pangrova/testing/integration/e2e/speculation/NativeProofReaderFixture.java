// SPDX-License-Identifier: Apache-2.0
package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings;

/** Explicit read-only deployment of the native membership archive. Never copy other roles into a Worker. */
final class NativeProofReaderFixture {
    private static final String PREFIX = "meta.native-proof-reader.storage.";
    private static final Set<String> KEYS = Set.of("provider", "scope-name", "root-uri", "endpoint", "region",
            "access-key-id", "secret-access-key", "session-token", "path-style-access", "sse-type",
            "sse-kms-key-id", "expected-owner", "route-mode");

    private final Map<String, String> settings;
    private final ObjectLocation location;

    private NativeProofReaderFixture(Map<String, String> source) {
        var selected = new java.util.TreeMap<String, String>();
        for (var key : KEYS) {
            var full = PREFIX + key;
            if (source.containsKey(full)) selected.put(full, source.get(full));
        }
        location = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(selected),
                MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER);
        settings = Map.copyOf(selected);
    }

    static NativeProofReaderFixture configured() throws IOException {
        var path = System.getProperty("pangrova.e2e.iceberg.native-proof-reader-config");
        if (path == null || path.isBlank()) {
            throw new IllegalStateException("Original independent native proof reader is not provisioned");
        }
        var config = PangrovaConfiguration.fromYaml(YamlConfigLoader.load(Path.of(path)));
        return new NativeProofReaderFixture(config.toMap());
    }

    ObjectLocation location() {
        return location;
    }

    String deployment() throws IOException {
        var yaml = new StringBuilder("\n");
        for (var setting : settings.entrySet()) {
            yaml.append(setting.getKey()).append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(setting.getValue())).append('\n');
        }
        return yaml.toString();
    }
}
