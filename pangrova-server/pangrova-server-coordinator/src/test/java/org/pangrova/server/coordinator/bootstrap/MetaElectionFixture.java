package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.testing.testkit.MetaFixtureProcess;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Three independent Ready processes. Each holder uses its own certificate and process fence. */
public final class MetaElectionFixture implements AutoCloseable, DistributedLease {
    private static final String MAIN = "org.pangrova.metastore.client.LiveElectionAuthority";
    private static final String CONTROL = "coordinator_leader";
    private static final String MAINTENANCE = "maintenance-control";
    private final Map<String, Member> members = new LinkedHashMap<>();
    private final Process server;

    public MetaElectionFixture(Path directory) throws IOException, InterruptedException {
        this(directory, null);
    }

    MetaElectionFixture(Path directory, ProcessIncarnationStore.Identity original)
            throws IOException, InterruptedException {
        Path work = Files.createTempDirectory(directory, "election-meta-").toRealPath();
        server = original == null ? MetaFixtureProcess.start(work, MAIN)
                : MetaFixtureProcess.start(work, MAIN, original.incarnationId(),
                        LiveMetaQueryHost.FRAMES.revisionScopeSha256());
        var input = new DataInputStream(server.getInputStream());
        try {
            long start = System.nanoTime();
            while (input.available() == 0) {
                if (server.waitFor(20, TimeUnit.MILLISECONDS) || System.nanoTime() - start >= Duration.ofMinutes(3).toNanos()) {
                    throw new IOException("Election authority unavailable. See " + work.resolve("authority.log"));
                }
            }
            for (int i = 1; i <= 3; i++) {
                String id = input.readUTF();
                String incarnation = input.readUTF();
                if (!id.equals("coordinator-" + i)) throw new IOException("Unexpected Coordinator " + id);
                var node = open(input, Files.createDirectory(work.resolve(id)), id, incarnation);
                try {
                    var endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                    var member = new Member(node, endpoint,
                            MetaLeadershipLease.control(budget -> node.executionAnchorAuthority(8, budget)),
                            MetaLeadershipLease.maintenance(budget -> node.executionAnchorAuthority(8, budget)),
                            new MetaExecutionAnchorStore(budget -> node.executionAnchorAuthority(8, budget), 8,
                                    original != null && i == 1 ? original
                                            : new ProcessIncarnationStore.Identity(UUID.randomUUID().toString(), incarnation)));
                    members.put(id, member);
                    endpoint.start();
                    node.start(endpoint.getAddress().getPort());
                } finally {
                    if (!members.containsKey(id)) node.close();
                }
            }
        } catch (IOException | InterruptedException | RuntimeException | Error failed) {
            try {
                close();
            } catch (IOException | InterruptedException | RuntimeException cleanup) {
                failed.addSuppressed(cleanup);
                if (cleanup instanceof InterruptedException) Thread.currentThread().interrupt();
            }
            throw failed;
        }
    }

    static CoordinatorMetaRuntime open(DataInputStream input, Path work, String id, String incarnation) throws IOException {
        var hex = HexFormat.of();
        var settings = new MetaDeploymentSettings(input.readUTF(), input.readInt(), input.readUTF(),
                hex.parseHex(input.readUTF()), hex.parseHex(input.readUTF()), hex.parseHex(input.readUTF()),
                input.readLong(), input.readLong(), input.readLong(), Path.of(input.readUTF()), Path.of(input.readUTF()),
                Path.of(input.readUTF()), input.readUTF());
        var sql = new MetaSqlSessionSettings(Path.of(input.readUTF()), Path.of(input.readUTF()),
                Path.of(input.readUTF()), Path.of(input.readUTF()),
                Path.of(input.readUTF()), Path.of(input.readUTF()));
        return new CoordinatorMetaRuntime(settings.coordinatorIdentity(work), id, incarnation, "127.0.0.1",
                new WorkerShuffleDeployment("NATIVE", null), sql);
    }

    private record Member(CoordinatorMetaRuntime node, HttpServer endpoint, DistributedLease control,
            DistributedLease maintenance, ExecutionAnchorStore anchors) implements AutoCloseable {
        DistributedLease lease(String key) {
            return switch (key) {
                case CONTROL -> control;
                case MAINTENANCE -> maintenance;
                default -> throw new IllegalArgumentException("Unsupported lease " + key);
            };
        }

        String holder(String key) {
            var process = node.currentProcessFence();
            var id = process.getIdentity();
            return key.equals(MAINTENANCE) ? MetaLeadershipLease.maintenanceHolder(process)
                    : new ExecutionProcess(id.getCoordinatorId(), id.getIncarnation()).leaseHolderId();
        }

        @Override public void close() {
            try {
                node.close();
            } finally {
                endpoint.stop(0);
            }
        }
    }

    private Member member(String id) {
        var selected = members.get(id);
        if (selected == null) throw new IllegalArgumentException("Unregistered candidate " + id);
        return selected;
    }

    CoordinatorMetaRuntime runtime(String coordinator) { return member(coordinator).node(); }

    /** Use the live, enrolled process identity rather than a caller-constructed owner. */
    public ExecutionAnchor acquireExecution(String coordinator, String execution, String tenant, Duration duration) {
        var incarnation = runtime(coordinator).currentProcessFence().getIdentity().getIncarnation();
        return anchors(coordinator).tryAcquireLimitedQuery(execution, coordinator, incarnation, duration, tenant, 8)
                .orElseThrow().anchor();
    }

    public ExecutionAnchor takeOver(String coordinator, String execution, Duration duration) {
        var incarnation = runtime(coordinator).currentProcessFence().getIdentity().getIncarnation();
        return anchors(coordinator).tryAcquire(execution, coordinator, incarnation, duration).orElseThrow();
    }

    public DistributedLease tableLeases(String coordinator) {
        return MetaLeadershipLease.tables(budget -> runtime(coordinator).executionAnchorAuthority(8, budget));
    }

    public ExecutionAnchorStore anchors(String coordinator) {
        return member(coordinator).anchors();
    }

    /** Unlike current(), this independent observation includes yielded or retired grants. */
    public Optional<ExecutionAnchor> persisted(String coordinator, String queryId) {
        var reply = member(coordinator).node().executionOwner(8).read(queryId, Instant.now().plusSeconds(10));
        if (!reply.hasObservation()) throw new IllegalStateException("Missing ownership observation");
        var cut = reply.getObservation();
        if (cut.hasMissing()) return Optional.empty();
        if (!cut.hasOwner()) throw new IllegalStateException("Incomplete ownership observation");
        return Optional.of(MetaExecutionGrants.anchor(cut.getOwner().getAnchor()));
    }

    private LeaseEntry logical(LeaseEntry grant) {
        for (var entry : members.entrySet()) {
            if (entry.getValue().holder(grant.leaseKey()).equals(grant.holderId())) {
                return new LeaseEntry(grant.leaseKey(), entry.getKey(), grant.epoch(), grant.acquiredAt(), grant.expiresAt());
            }
        }
        throw new IllegalStateException("Grant belongs to an unknown or replaced process");
    }

    @Override public Optional<LeaseEntry> tryAcquire(String key, String id, Duration duration) {
        var selected = member(id);
        return selected.lease(key).tryAcquire(key, selected.holder(key), duration).map(this::logical);
    }

    @Override public boolean tryRenew(String key, String id, long epoch, Duration duration) {
        var selected = member(id);
        return selected.lease(key).tryRenew(key, selected.holder(key), epoch, duration);
    }

    @Override public boolean release(String key, String id, long epoch) {
        var selected = member(id);
        return selected.lease(key).release(key, selected.holder(key), epoch);
    }

    @Override public Optional<LeaseEntry> currentHolder(String key) {
        return member("coordinator-1").lease(key).currentHolder(key).map(this::logical);
    }

    @Override public void close() throws IOException, InterruptedException {
        try (var channel = server.getOutputStream(); var first = members.get("coordinator-1");
                var second = members.get("coordinator-2"); var third = members.get("coordinator-3")) {
            // Stop all renewal and registration before asking the authority to shut down.
        } finally {
            try {
                if (!server.waitFor(30, TimeUnit.SECONDS)) throw new IOException("Election authority failed to stop");
                if (server.exitValue() != 0) throw new IOException("Election authority exited " + server.exitValue());
            } finally {
                if (server.isAlive()) server.destroyForcibly();
            }
        }
    }
}
