package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.testing.testkit.MetaFixtureProcess;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/** One signed Rust authority per scenario, with distinct mTLS enrollments and shared original object versions. */
public final class MetaCoordinatorFixture implements AutoCloseable {
    private static final String MAIN = "org.pangrova.metastore.client.LiveQueryAuthority";
    private static final Duration STARTUP = Duration.ofMinutes(3);
    private static final ObjectLocation JOURNAL = ObjectLocation.forRoot("query-journal", StorageType.S3,
            "s3://bucket/private/query-journal", "https://fixture.invalid", "us-east-1", Map.of(), Map.of());
    private final Storage storage;
    private final Path work;
    private final Process child;
    private final DataInputStream replies;
    private final DataOutputStream commands;
    private final List<CoordinatorBootstrap> hosts = new ArrayList<>();
    private PreparedWorker pendingWorker;
    private final CoordinatorMetaRuntimeTlsTest.FrameObjectProvider journal;
    private final CoordinatorMetaRuntimeTlsTest.FrameObjectProvider frames;
    private final CoordinatorMetaRuntimeTlsTest.FrameObjectProvider catalog;

    public MetaCoordinatorFixture(Path directory, int concurrency, boolean catalogWriter) throws IOException {
        this(directory, concurrency, catalogWriter, false);
    }

    static MetaCoordinatorFixture privileges(Path directory) throws IOException {
        return new MetaCoordinatorFixture(directory, 4, false, true);
    }

    private MetaCoordinatorFixture(Path directory, int concurrency, boolean catalogWriter, boolean privileges)
            throws IOException {
        storage = null;
        journal = new CoordinatorMetaRuntimeTlsTest.FrameObjectProvider();
        frames = new CoordinatorMetaRuntimeTlsTest.FrameObjectProvider();
        catalog = new CoordinatorMetaRuntimeTlsTest.FrameObjectProvider();
        work = Files.createTempDirectory(directory, "query-meta-").toRealPath();
        child = MetaFixtureProcess.start(work, MAIN, LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                LiveMetaQueryHost.CATALOG.revisionScopeSha256(), JOURNAL.revisionScopeSha256(), JOURNAL.baseKey(),
                Integer.toString(concurrency), Boolean.toString(catalogWriter), Boolean.toString(privileges));
        replies = new DataInputStream(child.getInputStream());
        commands = new DataOutputStream(child.getOutputStream());
    }

    record Storage(ObjectLocation frames, ObjectLocation catalog, ObjectLocation journal) {
        void configure(CoordinatorBootstrap host) {
            host.configureMetaQueryJournalProvider(journal, ObjectStoreProviders.openExplicit(journal.profile()));
            host.configureMetaCatalogConfigProvider(catalog, ObjectStoreProviders.openExplicit(catalog.profile()));
            host.configureMetaSourceFrameProvider(frames, ObjectStoreProviders.openExplicit(frames.profile()));
        }
    }

    MetaCoordinatorFixture(Path directory, Storage storage) throws IOException {
        this.storage = Objects.requireNonNull(storage);
        this.journal = null;
        this.frames = null;
        this.catalog = null;
        work = Files.createTempDirectory(directory, "ordinary-meta-").toRealPath();
        child = MetaFixtureProcess.start(work, "org.pangrova.metastore.client.LiveProcessAuthority",
                storage.frames().revisionScopeSha256(), storage.catalog().revisionScopeSha256(),
                storage.journal().revisionScopeSha256(), storage.journal().baseKey());
        replies = new DataInputStream(child.getInputStream());
        commands = new DataOutputStream(child.getOutputStream());
        try {
            // Query only, without streams, materializations, generated values or a Native application issuer.
            commands.writeBoolean(false);
            commands.writeBoolean(false);
            commands.writeBoolean(false);
            commands.writeBoolean(false);
            commands.writeBoolean(false);
            commands.writeInt(8);
            commands.writeUTF("tenant");
            commands.writeUTF("alice");
            commands.writeShort(1);
            commands.writeUTF("lake");
            commands.writeShort(1);
            commands.writeUTF("db");
            commands.writeShort(0);
            commands.writeUTF("ordinary-admin");
            commands.writeBoolean(false);
            commands.writeBoolean(false);
            commands.flush();
        } catch (IOException failure) {
            child.destroyForcibly();
            throw failure;
        }
    }

    private Map<String, String> request(int role, String name) throws IOException, InterruptedException {
        if (pendingWorker != null) throw new IllegalStateException("Complete the original Worker enrollment before another request");
        if (storage == null) {
            commands.write(role);
        } else {
            commands.write(1);
            commands.writeUTF(name);
            commands.writeUTF(role == 2 ? "WORKER" : "QUERY");
        }
        commands.flush();
        response();
        var entries = new HashMap<String, String>();
        int size = replies.readInt();
        if (size <= 0 || size > 128) throw new IOException("Invalid signed deployment entry count");
        for (int i = 0; i < size; i++) entries.put(replies.readUTF(), replies.readUTF());
        return entries;
    }

    record PreparedWorker(String workerId, Map<String, String> entries,
            MetaDeploymentSettings.WorkerIdentity identity, Path readyDirectory) {
        PreparedWorker { entries = Map.copyOf(entries); }
    }

    /** Begin the original authority handshake; the worker's process identity does not exist yet. */
    synchronized PreparedWorker prepareWorker(String workerId) throws IOException, InterruptedException {
        Objects.requireNonNull(storage, "Worker enrollment requires the process fleet");
        var entries = request(2, workerId);
        var configuration = PangrovaConfiguration.fromYaml(entries);
        var selected = MetaDeploymentSettings.selectWorker(configuration).orElseThrow();
        var ready = Path.of(configuration.getString(org.pangrova.config.constants.MetaDeploymentOptions.WORKER_ENROLLMENT_READY_DIRECTORY))
                .toAbsolutePath();
        if (!Files.isDirectory(ready, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Worker enrollment directory not established by original authority");
        }
        pendingWorker = new PreparedWorker(workerId, entries, selected, ready);
        return pendingWorker;
    }

    private synchronized MetaDeploymentSettings.WorkerIdentity finishWorker(PreparedWorker prepared,
            WorkerProcessIdentity identity) throws IOException, InterruptedException {
        if (pendingWorker != prepared || !prepared.workerId().equals(identity.getWorkerId())) {
            throw new SecurityException("Worker enrollment differs from the originally prepared leaf");
        }
        identity.writeDelimitedTo(commands);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new IOException("Worker enrollment failed");
        pendingWorker = null;
        return prepared.identity();
    }

    /** Bind the exact published real Worker incarnation, then permit that same process to start membership. */
    synchronized MetaDeploymentSettings.WorkerIdentity finishWorker(PreparedWorker prepared, Path workerLedger)
            throws IOException, InterruptedException {
        var actual = ProcessIncarnationStore.readPublishedIdentity(workerLedger);
        var worker = WorkerProcessIdentity.newBuilder().setWorkerId(prepared.workerId())
                .setAdmissionDomainId(actual.ownershipDomainId()).setIncarnationId(actual.incarnationId()).build();
        var selected = finishWorker(prepared, worker);
        Files.createFile(prepared.readyDirectory().resolve(actual.ownershipDomainId() + "." + actual.incarnationId()
                + "." + selected.leafSha256() + ".ready"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        return selected;
    }

    synchronized MetaDeploymentSettings.WorkerIdentity enroll(WorkerProcessIdentity worker)
            throws IOException, InterruptedException {
        return finishWorker(prepareWorker(worker.getWorkerId()), worker);
    }

    int historyReads() { return journal.reads.get(); }

    void beforeNextJournalPut(Runnable pause) {
        if (!journal.beforeNextPut.compareAndSet(null, pause)) throw new IllegalStateException("Already waiting");
    }

    private void response() throws IOException, InterruptedException {
        long start = System.nanoTime();
        while (replies.available() == 0) {
            if (System.nanoTime() - start >= STARTUP.toNanos() || child.waitFor(20, TimeUnit.MILLISECONDS)) {
                throw new IOException("Query MetaServer authority unavailable. See " + work.resolve("authority.log"));
            }
        }
    }

    public CoordinatorBootstrap start(CoordinatorBootstrapConfig config) throws Exception {
        return start(config, entries -> {});
    }

    CoordinatorBootstrap start(CoordinatorBootstrapConfig config, java.util.function.Consumer<Map<String, String>> edit)
            throws Exception {
        return start(config, edit, ignored -> {});
    }

    CoordinatorBootstrap start(CoordinatorBootstrapConfig config, java.util.function.Consumer<Map<String, String>> edit,
            java.util.function.Consumer<CoordinatorBootstrap> preStart) throws Exception {
        if (hosts.size() >= 3) throw new IllegalStateException("No unused enrollment");
        var entries = request(1, config.coordinatorId());
        edit.accept(entries);
        var deployment = PangrovaConfiguration.fromYaml(entries);
        var selected = MetaDeploymentSettings.selectCoordinator(deployment).orElseThrow();
        var ledger = work.resolve("owner-" + hosts.size());
        var host = new CoordinatorBootstrap(config, ledger);
        hosts.add(host);
        host.configureMetaDeployment(selected);
        host.configureMetaSqlSession(MetaSqlSessionSettings.from(deployment));
        if (storage == null) {
            host.configureMetaQueryJournalProvider(JOURNAL, journal);
            host.configureMetaCatalogConfigProvider(LiveMetaQueryHost.CATALOG, catalog);
            host.configureMetaSourceFrameProvider(LiveMetaQueryHost.FRAMES, frames);
        } else {
            storage.configure(host);
        }
        Objects.requireNonNull(preStart).accept(host);
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("query-meta-launch");
        try {
            var started = starter.submit(host::start);
            var identity = await().atMost(Duration.ofSeconds(15)).ignoreException(NoSuchFileException.class)
                    .until(() -> {
                        if (started.isDone()) {
                            started.get();
                            throw new AssertionError("Early startup before enrollment");
                        }
                        return ProcessIncarnationStore.readPublishedIdentity(ledger);
                    }, Objects::nonNull);
            CoordinatorProcessIdentity.newBuilder().setCoordinatorId(config.coordinatorId())
                    .setIncarnation(identity.incarnationId()).build().writeDelimitedTo(commands);
            commands.flush();
            response();
            if (!replies.readBoolean()) throw new IOException("Coordinator enrollment failed");
            Files.createFile(selected.enrollmentReadyDirectory().resolve(identity.ownershipDomainId()
                    + "." + identity.incarnationId() + "." + selected.leafSha256() + ".ready"),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            started.get(45, TimeUnit.SECONDS);
            return host;
        } finally {
            starter.shutdownNow();
            if (!starter.awaitTermination(10, TimeUnit.SECONDS)) throw new IOException("Coordinator startup stuck");
        }
    }

    @Override
    public void close() throws Exception {
        try {
            for (var host : hosts) if (host.isStarted()) host.shutdown();
        } finally {
            try (replies) {
                commands.close();
                if (!child.waitFor(60, TimeUnit.SECONDS) || child.exitValue() != 0) {
                    throw new IOException("Query authority failed. See " + work.resolve("authority.log"));
                }
            } finally {
                if (child.isAlive()) child.destroyForcibly();
            }
        }
    }
}
