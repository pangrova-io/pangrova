// SPDX-License-Identifier: Apache-2.0
package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metastore.client.ManagedNativeSlotLocator;
import org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings;

/** An archive reader never carries a writer capability. Only the issuing Coordinator receives the latter. */
final class NativeProofReaderFixture {
    private static final String READER_CONFIG = "pangrova.e2e.iceberg.native-proof-reader-config";
    private static final String WRITER_CONFIG = "pangrova.e2e.iceberg.native-proof-writer-config";
    private static final String READER = "meta.native-proof-reader.storage.";
    private static final String WRITER = "meta.native-proof-writer.storage.";
    private static final String PEER = "meta.native-slot-peer.";
    private static final Set<String> KEYS = Set.of("provider", "scope-name", "root-uri", "endpoint", "region",
            "access-key-id", "secret-access-key", "session-token", "path-style-access", "sse-type",
            "sse-kms-key-id", "expected-owner", "route-mode");

    private final Map<String, String> settings;
    private final ObjectLocation location;

    private NativeProofReaderFixture(Map<String, String> source) {
        settings = Map.copyOf(storage(source, READER));
        location = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(settings),
                MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER);
    }

    private static TreeMap<String, String> storage(Map<String, String> source, String prefix) {
        var selected = new TreeMap<String, String>();
        for (var key : KEYS) {
            var full = prefix + key;
            if (source.containsKey(full)) selected.put(full, source.get(full));
        }
        return selected;
    }

    private static Map<String, String> load(String property) throws IOException {
        var path = System.getProperty(property);
        if (path == null || path.isBlank() || !Files.isRegularFile(Path.of(path)) || !Files.isReadable(Path.of(path))) {
            throw new IOException("Supply -D" + property + "=<readable-role.yaml> for the original signed allocation. "
                    + "See docs/operations/native-fresh-qualification.md");
        }
        return PangrovaConfiguration.fromYaml(YamlConfigLoader.load(Path.of(path))).toMap();
    }

    static NativeProofReaderFixture configured() throws IOException {
        return new NativeProofReaderFixture(load(READER_CONFIG));
    }

    static NativeProofReaderFixture forPublication() throws IOException {
        var reader = load(READER_CONFIG);
        if (reader.keySet().stream().anyMatch(k -> k.startsWith(WRITER) || k.startsWith(PEER)
                || k.startsWith("meta.native-fresh-observer."))) {
            throw new IOException("Use a separate archive reader configuration without writer or observer roles");
        }
        requireRegional(reader, READER);
        return new NativeProofReaderFixture(reader);
    }

    /** No observer material or alternate address can be imported through this configuration. */
    Writer publicationWriter() throws IOException {
        var source = load(WRITER_CONFIG);
        if (!"writer".equals(source.get(PEER + "role")) || source.keySet().stream().anyMatch(
                k -> k.startsWith(READER) || k.startsWith("meta.native-fresh-observer.")
                        || k.startsWith(PEER) && !k.equals(PEER + "role") && !k.equals(PEER + "observer-url"))) {
            throw new IOException("Set meta.native-slot-peer.role=writer in the separate writer YAML; "
                    + "omit reader and observer storage roles");
        }
        requireRegional(source, WRITER);
        var selected = storage(source, WRITER);
        var writer = MetaPrivateObjectRouteSettings.read(PangrovaConfiguration.fromYaml(selected),
                MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_WRITER);
        if (!writer.revisionScopeSha256().equals(location.revisionScopeSha256())
                || settings.get(READER + "access-key-id").equals(selected.get(WRITER + "access-key-id"))) {
            throw new IOException("Provision distinct reader and writer credentials for the same signed proof scope");
        }
        var url = source.getOrDefault(PEER + "observer-url", "");
        final URI endpoint;
        try {
            endpoint = URI.create(url);
        } catch (IllegalArgumentException invalid) {
            throw observerRequired();
        }
        if (!"https".equals(endpoint.getScheme()) || endpoint.getHost() == null || endpoint.getRawUserInfo() != null
                || endpoint.getPort() < 1 || endpoint.getPort() > 65535 || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || !ManagedNativeSlotLocator.PATH.equals(endpoint.getRawPath())) {
            throw observerRequired();
        }
        selected.put(PEER + "role", "writer");
        selected.put(PEER + "observer-url", url);
        return new Writer(selected);
    }

    private static IOException observerRequired() {
        return new IOException("Set meta.native-slot-peer.observer-url=https://<enrolled-observer>:<private-port>"
                + ManagedNativeSlotLocator.PATH + " in the writer YAML");
    }

    private static void requireRegional(Map<String, String> source, String prefix) throws IOException {
        if (!"S3".equals(source.get(prefix + "provider"))
                || !"aws-regional".equals(source.get(prefix + "route-mode")) || source.containsKey(prefix + "endpoint")) {
            throw new IOException("Set " + prefix + "provider=S3 and route-mode=aws-regional without endpoint for the signed allocation");
        }
    }

    static final class Writer {
        private final Map<String, String> settings;

        private Writer(Map<String, String> settings) {
            this.settings = Map.copyOf(settings);
        }

        String deployment() throws IOException {
            return yaml(settings);
        }
    }

    ObjectLocation location() {
        return location;
    }

    String deployment() throws IOException {
        return yaml(settings);
    }

    private static String yaml(Map<String, String> settings) throws IOException {
        var yaml = new StringBuilder("\n");
        for (var setting : settings.entrySet()) {
            yaml.append(setting.getKey()).append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(setting.getValue())).append('\n');
        }
        return yaml.toString();
    }
}
