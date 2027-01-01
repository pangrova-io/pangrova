package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.constants.ConnectorOptions;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.testing.testkit.runtime.PackagedRuntimeArtifacts;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Original production Worker JVM/JNI, enrolled from its own durable boot record, never a test HTTP
 * substitute.
 */
final class PackagedDatasetWorker implements AutoCloseable {
    private static final String WORKER = "original-dataset-worker";
    private static final Duration START = Duration.ofSeconds(90);
    private final Path dir;
    private final TestTlsAuthority tls;
    private final MetaOrdinaryFixture first;
    private MetaOrdinaryFixture live;
    private Process process;
    private OrdinaryFileDeployment.Roster roster;
    private WorkerSnapshot worker;

    private PackagedDatasetWorker(Path dir, TestTlsAuthority tls, MetaOrdinaryFixture first) {
        this.dir = dir;
        this.tls = tls;
        this.first = first;
    }

    static PackagedDatasetWorker start(Path parent, MetaLancePublication.PrepareTransport prepare)
            throws Exception {
        // Reject absent or mismatched packaged jars/JNI before creating any enrollment.
        var artifacts = PackagedRuntimeArtifacts.fromRequiredProperties();
        var dir =
                Files.createTempDirectory(
                                parent,
                                "native-cohort-",
                                PosixFilePermissions.asFileAttribute(
                                        PosixFilePermissions.fromString("rwx------")))
                        .toAbsolutePath();
        var tls = new TestTlsAuthority(dir);
        MetaOrdinaryFixture first;
        try {
            first = MetaOrdinaryFixture.open(Files.createDirectory(dir.resolve("meta")));
        } catch (Exception | Error failure) {
            tls.close();
            throw failure;
        }
        var result = new PackagedDatasetWorker(dir, tls, first);
        try {
            result.launch(artifacts, prepare);
            return result;
        } catch (Exception | Error failure) {
            try {
                result.close();
            } catch (Exception close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private void launch(
            PackagedRuntimeArtifacts artifacts, MetaLancePublication.PrepareTransport prepare)
            throws Exception {
        if (first.runtime().ordinaryLanceEnrolled() || first.configuredRoster().isPresent()) {
            throw new IllegalStateException(
                    "Native writes were available before any real worker enrollment");
        }
        var address = InetAddress.getByName("127.0.0.1");
        var leaf = tls.issue("original-worker", address, false);
        var server = tls.issue("original-coordinator", address, false);
        var ledger = Files.createDirectory(dir.resolve("worker-admission"));
        var staged = first.prepareWorker(WORKER);
        int custody;
        try (var socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(address, 0));
            custody = socket.getLocalPort();
        }
        var config = new LinkedHashMap<String, Object>();
        config.putAll(staged.entries());
        config.put("worker.id", WORKER);
        config.put("worker.admission.state-directory", ledger.toString());
        config.put("worker.host", address.getHostAddress());
        config.put("worker.advertised-host", address.getHostAddress());
        config.put("worker.port", 0);
        config.put("worker.transport.port", 0);
        config.put("worker.coordinator-url", "http://127.0.0.1:" + first.httpPort());
        config.put("worker.internal-auth-secret", first.nativeControlSecret());
        config.put("worker.transport.tls.enabled", true);
        config.put(
                "worker.transport.tls.certificate-chain-path", leaf.certificateChain().toString());
        config.put("worker.transport.tls.private-key-path", leaf.privateKey().toString());
        config.put("worker.transport.tls.root-ca-path", tls.root().toString());
        config.put("worker.transport.tls.identity", address.getHostAddress());
        config.put("worker.task.file-custody.coordinator-tls-port", custody);
        config.put("worker.memory.budget-bytes", 805306368L);
        config.put("worker.memory.system-reserved-bytes", 67108864);
        config.put("worker.memory.node-bytes", 1073741824L);
        config.put("worker.threads.query", 2);
        config.put("worker.threads.io", 2);
        config.put("worker.threads.scheduler", 1);
        config.put(
                "worker.spill.directory", Files.createDirectory(dir.resolve("spill")).toString());
        config.put("worker.shuffle.mode", "NATIVE");
        artifacts
                .workerPlugins()
                .ifPresent(
                        path ->
                                config.put(
                                        ConnectorOptions.PLUGIN_DIRECTORY.key(), path.toString()));
        var path = privateFile("run-", ".yaml");
        var yaml = new StringBuilder();
        for (var entry : config.entrySet()) {
            yaml.append(entry.getKey())
                    .append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(entry.getValue()))
                    .append('\n');
        }
        Files.writeString(path, yaml);
        var log = privateFile("worker-", ".log");
        var args =
                new ArrayList<>(
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-Xms128m",
                                "-Xmx768m",
                                "-XX:MaxDirectMemorySize=128m",
                                "-Dio.netty.maxDirectMemory=0",
                                "-Dpangrova.test.runtime-manifest=" + artifacts.manifestPath(),
                                "-Dpangrova.test.runtime-manifest-sha256="
                                        + artifacts.manifestSha256(),
                                "-Dpangrova.test.native-sha256=" + artifacts.nativeSha256()));
        for (String pkg :
                List.of("java.nio", "java.lang", "java.util", "java.util.concurrent", "sun.nio.ch"))
            args.add("--add-opens=java.base/" + pkg + "=ALL-UNNAMED");
        args.addAll(
                List.of(
                        "-cp",
                        artifacts.workerClasspath(),
                        "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain",
                        "--config",
                        path.toString()));
        process =
                new ProcessBuilder(args)
                        .directory(dir.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        var boot =
                waitFor(
                        () -> {
                            try {
                                return Optional.of(
                                        ProcessIncarnationStore.readPublishedIdentity(ledger));
                            } catch (NoSuchFileException | java.io.EOFException pending) {
                                return Optional.empty();
                            } catch (IOException failure) {
                                if ("Incomplete Process incarnation publication"
                                                .equals(failure.getMessage())
                                        || "Truncated Process incarnation ledger header"
                                                .equals(failure.getMessage()))
                                    return Optional.empty();
                                throw failure;
                            }
                        });
        first.confirmWorker(staged, ledger);
        var id =
                new WorkerRegistrationIdentity(
                        WORKER, boot.ownershipDomainId(), boot.incarnationId());
        worker =
                waitFor(
                        () ->
                                first.registry()
                                        .getWorker(WORKER)
                                        .filter(
                                                v ->
                                                        id.equals(v.registrationIdentity())
                                                                && v.httpPort() > 0
                                                                && v.resultServerPort() > 0
                                                                && v.transportPort() > 0
                                                                && v.host()
                                                                        .equals(
                                                                                address
                                                                                        .getHostAddress())
                                                                && CapabilityInventoryCodec.decode(
                                                                                        v
                                                                                                .capabilityInventory())
                                                                                .getCapabilitiesCount()
                                                                        > 0));
        String cert;
        try (var in = Files.newInputStream(leaf.certificateChain())) {
            cert =
                    Sha256Digests.sha256Hex(
                            CertificateFactory.getInstance("X.509")
                                    .generateCertificate(in)
                                    .getEncoded());
        }
        var rosterPath = privateFile("custody-", ".json");
        JsonMapperFactory.shared()
                .writeValue(
                        rosterPath.toFile(),
                        Map.of("version", 1, "port", custody, "peers", Map.of(cert, id)));
        roster = OrdinaryFileDeployment.readRoster(rosterPath);
        var transport =
                new CoordinatorBootstrapConfig.TransportConfig(
                        0,
                        CoordinatorBootstrapConfig.TransportConfig.DEFAULT_ALLOCATOR_LIMIT_BYTES,
                        address.getHostAddress(),
                        new ShuffleTlsConfig(
                                server.certificateChain(),
                                server.privateKey(),
                                tls.root(),
                                address.getHostAddress()),
                        Optional.of(rosterPath));
        int http = first.httpPort();
        live =
                first.replaceForNativeTransport(
                        transport, host -> host.configureNativePrepareTransport(prepare));
        if (live.httpPort() != http)
            throw new IOException("Worker callback address changed across handoff");
        worker =
                waitFor(
                        () ->
                                live.registry()
                                        .getWorker(WORKER)
                                        .filter(
                                                v ->
                                                        id.equals(v.registrationIdentity())
                                                                && v.httpPort() == worker.httpPort()
                                                                && v.resultServerPort()
                                                                        == worker
                                                                                .resultServerPort()));
    }

    private Path privateFile(String prefix, String suffix) throws IOException {
        return Files.createTempFile(
                dir,
                prefix,
                suffix,
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }

    @FunctionalInterface
    private interface Lookup<T> {
        Optional<T> read() throws Exception;
    }

    private <T> T waitFor(Lookup<T> lookup) throws Exception {
        long start = System.nanoTime();
        while (System.nanoTime() - start < START.toNanos() && process.isAlive()) {
            var result = lookup.read();
            if (result.isPresent()) return result.get();
            TimeUnit.MILLISECONDS.sleep(50);
        }
        throw new IOException(
                "Original Worker did not establish its live registration within the startup bound");
    }

    MetaOrdinaryFixture live() {
        return live;
    }

    WorkerSnapshot worker() {
        return worker;
    }

    OrdinaryFileDeployment.Roster roster() {
        return roster;
    }

    @Override
    public void close() throws Exception {
        try {
            if (process != null) {
                process.destroy();
                if (!process.waitFor(20, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    if (!process.waitFor(10, TimeUnit.SECONDS))
                        throw new IOException("Original Worker did not stop");
                }
            }
        } finally {
            try {
                if (live != null) live.close();
            } finally {
                try {
                    first.close();
                } finally {
                    tls.close();
                }
            }
        }
    }
}
