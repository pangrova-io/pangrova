package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.TestProjectPaths;

/** Runs the installed Python wheel in a separate process, preserving actual safe evidence. */
final class IndependentStagePilot {
    private static final String STAGE = "spec_catalog.default.landing";
    private static final String DESTINATION = "lance_pilot.default.imported";

    private IndependentStagePilot() { }

    record Worker(String id, String endpoint, long pid) { }

    record Deployment(String origin, long coordinatorPid, List<Worker> workers, String runtimeManifestSha256,
            Path flightCa, Path flightCertificate, Path flightKey, Path stageCa,
            UUID stageId, UUID destinationId) {
        Deployment {
            workers = List.copyOf(workers);
        }
    }

    static Path run(Deployment deployment, Path workspace) throws Exception {
        Path evidence = workspace.resolve("stage-storage-deployment.json");
        Path log = workspace.resolve("stage-storage-pilot.log");
        String revision = requireProperty("pangrova.e2e.local.source-commit");
        String image = requireProperty("pangrova.e2e.image-id");
        JsonMapperFactory.shared().writeValue(evidence.toFile(), Map.ofEntries(
                Map.entry("gitRevision", revision), Map.entry("imageDigest", image),
                Map.entry("coordinator", deployment.origin()), Map.entry("coordinatorPid", deployment.coordinatorPid()),
                Map.entry("workers", deployment.workers()), Map.entry("stage", STAGE),
                Map.entry("stageId", deployment.stageId().toString()), Map.entry("destinationTable", DESTINATION),
                Map.entry("destinationControlId", deployment.destinationId().toString()),
                Map.entry("runtimeManifestSha256", deployment.runtimeManifestSha256()),
                Map.entry("deploymentMode", "independent-same-source-runtime-processes")));
        Path script = TestProjectPaths.findProjectRoot().resolve(
                "pangrova-client/pangrova-client-python/acceptance/run_multimodal.sh").toRealPath();
        Path metrics = workspace.resolve("stage-storage-metrics.json");
        var command = new ArrayList<>(List.of("bash", script.toString(),
                "--stage", STAGE, "--stage-id", deployment.stageId().toString(),
                "--destination", DESTINATION, "--destination-id", deployment.destinationId().toString(),
                "--run-id", UUID.randomUUID().toString(), "--overwrite-import-id", UUID.randomUUID().toString(),
                "--deployment-evidence", evidence.toString(), "--upload-host", "localhost",
                "--metrics", metrics.toString()));
        for (Worker worker : deployment.workers()) {
            command.add("--worker-origin");
            command.add(worker.endpoint());
        }
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        configureClient(builder.environment(), deployment);
        Process process = builder.start();
        try {
            if (!process.waitFor(15, TimeUnit.MINUTES)) {
                stopOwnedTree(process);
                throw new IllegalStateException("Installed SDK Stage pilot exceeded its deadline; log: " + log);
            }
            if (process.exitValue() != 0) {
                throw new IllegalStateException("Installed SDK Stage pilot failed; log: " + log);
            }
            var report = JsonMapperFactory.shared().readTree(metrics.toFile());
            if (report == null || !report.isObject() || !report.path("fileStreams").isArray()
                    || report.path("fileStreams").isEmpty() || !report.path("projectionComparison").isArray()
                    || report.path("projectionComparison").isEmpty()
                    || !report.path("clientPeakRssBytes").isNumber()) {
                throw new IOException("Actual Python pilot did not retain its measured evidence");
            }
            for (var comparison : report.path("projectionComparison")) {
                if (!comparison.path("equivalent").asBoolean(false)) {
                    throw new IOException("Actual projection/filter comparison did not establish equivalence");
                }
            }
            return retainReport(metrics, evidence, deployment);
        } finally {
            if (process.isAlive()) stopOwnedTree(process);
        }
    }

    private static void configureClient(Map<String, String> environment, Deployment deployment) {
        environment.keySet().removeIf(key -> key.startsWith("AWS_") || key.startsWith("OSS_")
                || key.startsWith("PANGROVA_"));
        environment.put("PANGROVA_URL", deployment.origin());
        environment.put("PANGROVA_USERNAME", ProcessSecurityAuthority.USER);
        environment.put("PANGROVA_PASSWORD", ProcessSecurityAuthority.PASSWORD);
        // Explicit isolated local HTTP control/file endpoints; actual MinIO HTTPS and Flight mTLS remain mandatory.
        environment.put("PANGROVA_ALLOW_INSECURE", "1");
        environment.put("PANGROVA_FLIGHT_CA", deployment.flightCa().toString());
        environment.put("PANGROVA_FLIGHT_CERT", deployment.flightCertificate().toString());
        environment.put("PANGROVA_FLIGHT_KEY", deployment.flightKey().toString());
        environment.put("PANGROVA_STAGE_CA", deployment.stageCa().toString());
    }

    private static Path retainReport(Path metrics, Path evidence, Deployment deployment) throws IOException {
        Path output = Path.of("target", "surefire-reports", "stage-storage-pilot");
        Files.createDirectories(output);
        Path unique = Files.createTempDirectory(output, "run-");
        Files.copy(metrics, unique.resolve("client-metrics.json"));
        Files.copy(evidence, unique.resolve("deployment.json"));
        var processes = new java.util.LinkedHashMap<String, Object>();
        processes.put("coordinator", processEvidence(deployment.coordinatorPid()));
        for (Worker worker : deployment.workers()) {
            processes.put(worker.id(), processEvidence(worker.pid()));
        }
        JsonMapperFactory.shared().writeValue(unique.resolve("processes.json").toFile(), processes);
        return unique;
    }

    private static Map<String, Object> processEvidence(long pid) throws IOException {
        var process = ProcessHandle.of(pid).filter(ProcessHandle::isAlive).orElseThrow();
        var evidence = new java.util.LinkedHashMap<String, Object>();
        evidence.put("pid", pid);
        process.info().totalCpuDuration().map(Duration::toMillis).ifPresent(value -> evidence.put("cpuMillis", value));
        Path status = Path.of("/proc", Long.toString(pid), "status");
        if (Files.isRegularFile(status)) {
            for (String line : Files.readAllLines(status)) {
                if (line.startsWith("VmRSS:") || line.startsWith("VmHWM:")) {
                    String[] columns = line.strip().split("\\s+");
                    if (columns.length == 3 && "kB".equals(columns[2])) {
                        evidence.put(columns[0].equals("VmRSS:") ? "rssKiB" : "peakRssKiB",
                                Long.parseLong(columns[1]));
                    }
                }
            }
        }
        return evidence;
    }

    private static void stopOwnedTree(Process process) throws InterruptedException {
        List<ProcessHandle> children = process.descendants().toList();
        for (var child : children) child.destroy();
        process.destroy();
        process.waitFor(5, TimeUnit.SECONDS);
        for (var child : children) {
            if (child.isAlive()) child.destroyForcibly();
        }
        if (process.isAlive()) process.destroyForcibly();
        if (!process.waitFor(10, TimeUnit.SECONDS) || children.stream().anyMatch(ProcessHandle::isAlive)) {
            throw new IllegalStateException("Owned SDK pilot process tree did not exit");
        }
    }

    private static String requireProperty(String key) {
        String value = System.getProperty(key);
        if (value == null || value.isBlank()) throw new IllegalStateException("Required fixture property absent: " + key);
        return value;
    }
}
