package org.pangrova.metastore.client;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.server.coordinator.bootstrap.CoordinatorStatementCrashRecoveryTest;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The reader JVM receives the original HTTP handle, never the writer's local state or journal observations. */
public final class LiveHistoryProcess {
    private static final String PUBLISHED = "history-reader-awaiting-enrollment";

    private static final String CHECKED = "history-reader-verified-originals";

    private LiveHistoryProcess() {}

    private record Input(Path directory, MetaDeploymentSettings deployment, MetaSqlSessionSettings sessions,
            ObjectLocation journal, ObjectLocation catalog, ObjectLocation frames, boolean quality,
            LiveMetaQueryHost.QualityWrite write, String peerKey, String queryId, QueryOwnerEndpoint owner,
            LiveMetaQueryHost.Assignment assignment) {}

    static void verify(LiveMetaQueryHost.Configuration reader, LiveMetaQueryHost.Published original,
            Runnable removeVersion) throws Exception {
        var request = new Input(reader.directory(), reader.identity().deployment(), reader.sessions(),
                reader.routes().location(), reader.routes().catalog().orElse(null), reader.routes().frames().orElse(null), reader.routes().quality(),
                reader.routes().write(),
                original.receipts().peerKey(), original.journal().grant().executionId(),
                original.journal().originalEndpoint(), original.assignment());
        Path ledger = request.directory().resolve(LiveMetaQueryHost.READER);
        Path completed = request.directory().resolve("history-reader-completed");
        Path waiting = request.directory().resolve(PUBLISHED);
        Path checked = request.directory().resolve(CHECKED);
        assertTrue(Files.notExists(checked));
        assertTrue(Files.notExists(ledger) && Files.notExists(completed) && Files.notExists(waiting));
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m", "-XX:MaxDirectMemorySize=256m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                "-cp", cp, LiveHistoryProcess.class.getName())
                .redirectOutput(ProcessBuilder.Redirect.INHERIT).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            assertNotEquals(ProcessHandle.current().pid(), child.pid());
            try (var pipe = new DataOutputStream(child.getOutputStream())) {
                pipe.writeUTF(JsonMapperFactory.shared().writeValueAsString(request));
                pipe.flush();
                await().atMost(Duration.ofSeconds(30)).until(() -> Files.exists(waiting) || !child.isAlive());
                assertTrue(child.isAlive(), "Reader exited before publishing its process identity");
                var published = ProcessIncarnationStore.readPublishedIdentity(ledger);
                var identity = CoordinatorProcessIdentity.newBuilder().setCoordinatorId(LiveMetaQueryHost.READER)
                        .setIncarnation(published.incarnationId()).build();
                reader.enroll().accept(identity);
                identity.writeDelimitedTo(pipe);
                pipe.flush();
                await().atMost(Duration.ofSeconds(90)).until(() -> Files.exists(checked) || !child.isAlive());
                assertTrue(child.isAlive(), "Reader exited before confirming the original receipts");
                removeVersion.run();
                pipe.writeBoolean(true);
            }
            assertTrue(child.waitFor(90, TimeUnit.SECONDS), "Reader did not complete its HTTP checks and drain");
            assertEquals(0, child.exitValue(), "Reader process failed");
            assertEquals(Long.toString(child.pid()), Files.readString(completed));
            System.out.println("PASS reader in separate JVM, writer pid=" + ProcessHandle.current().pid()
                    + ", reader pid=" + child.pid());
        } finally {
            if (child.isAlive()) {
                child.destroy();
                if (!child.waitFor(5, TimeUnit.SECONDS)) {
                    child.destroyForcibly();
                    assertTrue(child.waitFor(10, TimeUnit.SECONDS), "Failed to terminate reader");
                }
            }
        }
    }

    static String crash(LiveMetaQueryHost.Configuration owner) throws Exception {
        var directory = owner.directory();
        var input = new Input(directory, owner.identity().deployment(), owner.sessions(),
                owner.routes().location(), null, null, false, owner.routes().write(),
                java.util.UUID.randomUUID().toString(), null, null, null);
        var id = CoordinatorStatementCrashRecoveryTest.OWNER;
        var waiting = directory.resolve(PUBLISHED);
        var ready = directory.resolve(CHECKED);
        assertTrue(Files.notExists(waiting) && Files.notExists(ready));
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m", "-XX:MaxDirectMemorySize=256m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                "-cp", cp, LiveHistoryProcess.class.getName(), "--query-recovery")
                .redirectOutput(ProcessBuilder.Redirect.INHERIT).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try (var pipe = new DataOutputStream(process.getOutputStream())) {
            pipe.writeUTF(JsonMapperFactory.shared().writeValueAsString(input));
            pipe.flush();
            await().atMost(Duration.ofSeconds(30)).until(() -> Files.exists(waiting) || !process.isAlive());
            assertTrue(process.isAlive());
            var published = ProcessIncarnationStore.readPublishedIdentity(directory.resolve(id));
            var identity = CoordinatorProcessIdentity.newBuilder().setCoordinatorId(id)
                    .setIncarnation(published.incarnationId()).build();
            owner.enroll().accept(identity);
            identity.writeDelimitedTo(pipe);
            pipe.flush();
            await().atMost(Duration.ofSeconds(90)).until(() -> Files.exists(ready) || !process.isAlive());
            assertTrue(process.isAlive());
            process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            return Files.readString(ready);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        try (var pipe = new DataInputStream(System.in)) {
            var input = JsonMapperFactory.shared().readValue(pipe.readUTF(), Input.class);
            var selected = input.deployment().coordinatorIdentity(input.directory());
            var routes = new LiveMetaQueryHost.Routes(input.journal(),
                    () -> ObjectStoreProviders.openExplicit(input.journal().profile()),
                    VersionedTestBucket::unusedProvider, java.util.Optional.ofNullable(input.frames()),
                    java.util.Optional.ofNullable(input.catalog()), input.quality(), input.write());
            var setup = new LiveMetaQueryHost.Configuration(input.directory(), selected, input.sessions(), routes,
                    identity -> requireEnrollment(pipe, input.directory(), identity));
            if (args.length == 1 && args[0].equals("--query-recovery")) {
                CoordinatorStatementCrashRecoveryTest.awaitCrash(setup, input.peerKey(), input.directory().resolve(CHECKED));
                throw new AssertionError("Crash host returned normally");
            }
            LiveMetaQueryHost.verifyHistory(setup, new LiveReceiptRecovery(input.peerKey()),
                    input.queryId(), input.owner(), input.assignment(),
                    () -> awaitVersionLoss(pipe, input.directory()));
            Files.writeString(input.directory().resolve("history-reader-completed"),
                    Long.toString(ProcessHandle.current().pid()));
        }
    }

    private static void awaitVersionLoss(DataInputStream pipe, Path directory) {
        try {
            Files.createFile(directory.resolve(CHECKED));
            assertTrue(pipe.readBoolean(), "Parent did not confirm exact version loss");
        } catch (IOException failure) {
            throw new UncheckedIOException("Missing exact version confirmation", failure);
        }
    }

    private static void requireEnrollment(DataInputStream pipe, Path directory, CoordinatorProcessIdentity published) {
        try {
            Files.createFile(directory.resolve(PUBLISHED));
            assertEquals(published, CoordinatorProcessIdentity.parseDelimitedFrom(pipe));
        } catch (IOException failure) {
            throw new UncheckedIOException("Reader enrollment confirmation failed", failure);
        }
    }
}
