package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.coordinator.bootstrap.SdkCompactionFixtureManifest;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Test-only launch description for the packaged compaction Workers. */
record LocalCompactionWorker(List<String> arguments, Map<String, Object> settings) {
    LocalCompactionWorker {
        arguments = List.copyOf(arguments);
        settings = Map.copyOf(settings);
    }

    static LocalCompactionWorker prepare(Path root, Path coordinator, Path coordinatorLeaf, Path rootCa,
            Path token, URI origin, int taskTlsPort, boolean producer, long indexedSpillBytes) throws IOException {
        if (!"https".equals(origin.getScheme()) || origin.getHost() == null || origin.getPort() <= 0
                || taskTlsPort <= 0 || taskTlsPort > 65535
                || (indexedSpillBytes < 0 || (!producer && indexedSpillBytes != 0))) {
            throw new IllegalArgumentException("Expected exact private Lance fixture transport and role limits");
        }
        var cwd = root.toRealPath();
        var args = new ArrayList<String>();
        if (producer) {
            // The planner is separately verified even when co-located with the producer.
            args.addAll(roleArguments(cwd, "planner", "lance-planner-release.json", coordinator, coordinatorLeaf));
        }
        args.addAll(roleArguments(cwd, "finalizer",
                producer ? "lance-producer-release.json" : "lance-observer-release.json",
                coordinator, coordinatorLeaf));
        var settings = settings(cwd.resolve(producer ? "producer-drafts" : "observer-drafts"),
                rootCa, token, origin, "lance-ordinary");
        settings.put("worker.copy.task-tls-port", taskTlsPort);
        if (indexedSpillBytes > 0) {
            settings.put("worker.compaction.lance-indexed-finalizer.spill-directory",
                    Files.createDirectories(cwd.resolve("producer-indexed-spill")).toString());
            settings.put("worker.compaction.lance-indexed-finalizer.spill-bytes", indexedSpillBytes);
        }
        return new LocalCompactionWorker(args, settings);
    }

    static LocalCompactionWorker sdk(List<SdkCompactionFixtureManifest> formats, Path directory, Path rootCa,
            Path token, URI origin, boolean fixedMow) throws IOException {
        var arguments = new ArrayList<String>();
        for (var sdk : formats) {
            var drafts = Files.createDirectories(directory.resolve(sdk.format() + "-write"));
            arguments.addAll(List.of("--" + sdk.format() + "-write-drafts", drafts.toString()));
        }
        String roles = formats.stream()
                .map(sdk -> fixedMow && sdk == SdkCompactionFixtureManifest.PAIMON
                        ? "paimon-fixed-mow" : sdk.workerRole())
                .collect(java.util.stream.Collectors.joining(","));
        return new LocalCompactionWorker(arguments,
                settings(directory.resolve("compact"), rootCa, token, origin, roles));
    }

    private static Map<String, Object> settings(Path directory, Path rootCa, Path token, URI origin,
            String role) throws IOException {
        var settings = new LinkedHashMap<String, Object>();
        settings.put("worker.compaction.stage.enabled", true);
        settings.put("worker.compaction.stage.roles", role);
        settings.put("worker.compaction.stage.control-origin", origin.toString());
        settings.put("worker.compaction.stage.root-ca", rootCa.toRealPath().toString());
        settings.put("worker.compaction.stage.peer-credential-file", token.toRealPath().toString());
        settings.put("worker.compaction.stage.directory",
                Files.createDirectories(directory).toString());
        return settings;
    }

    private static List<String> roleArguments(Path root, String role, String manifest,
            Path coordinator, Path coordinatorLeaf) throws IOException {
        var prefix = "--lance-" + role;
        return List.of(prefix + "-trust-key", root.resolve("trust-key").toRealPath().toString(),
                prefix + "-release", root.resolve(manifest).toRealPath().toString(),
                prefix + "-coordinator-artifact", coordinator.toRealPath().toString(),
                prefix + "-coordinator-leaf", coordinatorLeaf.toRealPath().toString());
    }

    String yaml() throws IOException {
        var yaml = new StringBuilder();
        var mapper = JsonMapperFactory.shared();
        for (var entry : settings.entrySet()) {
            yaml.append(entry.getKey()).append(": ").append(mapper.writeValueAsString(entry.getValue())).append('\n');
        }
        return yaml.toString();
    }
}
