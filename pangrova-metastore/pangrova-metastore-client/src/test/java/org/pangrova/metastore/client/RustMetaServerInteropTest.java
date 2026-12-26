package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real cross-language Java MetaClient <-> Rust meta-server mTLS integration proof (S05/S13/I1). */
final class RustMetaServerInteropTest {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final byte[] CLUSTER = "java-rust-interop-v17".getBytes(StandardCharsets.UTF_8);
    private static final byte[] GROUP = "root".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PROCESS_INC = "proc-0".getBytes(StandardCharsets.UTF_8);
    private static final Pattern APPLIED_INDEX = Pattern.compile("\"applied_index\":(\\d+)");

    @TempDir Path temporary;

    @Test
    void javaMetaClientInteroperatesWithLiveRustMetaServerOverPinnedMtlsAndRestart() throws Exception {
        Path binary = locateMetaServerBinary();
        if (binary == null || !Files.isExecutable(binary)) {
            if ("1".equals(System.getenv("PANGROVA_REQUIRE_META_INTEROP"))) {
                throw new IllegalStateException("Rust meta-server binary is required for Java interop tests "
                        + "when PANGROVA_REQUIRE_META_INTEROP=1; build meta-server and set "
                        + "-Dpangrova.meta.server.bin");
            }
            Assumptions.assumeTrue(false, "Rust meta-server binary not built in this Java-only environment; set -Dpangrova.meta.server.bin");
        }

        Path work = temporary.toRealPath();
        Files.setPosixFilePermissions(work, PosixFilePermissions.fromString("rwx------"));
        Path storageRoot = Files.createDirectory(work.resolve("node-0"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));

        int peerPort;
        int userPort;
        try (var p = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var u = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            peerPort = p.getLocalPort();
            userPort = u.getLocalPort();
        }
        try (var reservedProvider = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            int providerPort = reservedProvider.getLocalPort();

            try (var authority = new TestTlsAuthority(work)) {
                var loopback = InetAddress.getLoopbackAddress();
                var peerId = authority.issueForMappedEndpoint("peer-0", "localhost", loopback);
                var userId = authority.issueForMappedEndpoint("user-0", "localhost", loopback);
                var adminId = authority.issueForMappedEndpoint("admin", "localhost", loopback);
                var backupAdminId = authority.issueForMappedEndpoint("backup-admin", "localhost", loopback);
                var providerId = authority.issueForMappedEndpoint("provider", "localhost", loopback);
                var unauthId = authority.issueForMappedEndpoint("unauthorized", "localhost", loopback);

                String peerLeafHex = leafSha256Hex(peerId.certificateChain());
                String userLeafHex = leafSha256Hex(userId.certificateChain());
                String adminLeafHex = leafSha256Hex(adminId.certificateChain());
                String providerLeafHex = leafSha256Hex(providerId.certificateChain());

                // Pure JDK 17 Ed25519 operator key for offline manifest signing
                KeyPairGenerator kpg = KeyPairGenerator.getInstance("Ed25519");
                KeyPair operatorKeys = kpg.generateKeyPair();
                byte[] spki = operatorKeys.getPublic().getEncoded();
                byte[] rawPub = Arrays.copyOfRange(spki, spki.length - 32, spki.length);
                String opPubShaHex = Sha256Digests.sha256Hex(rawPub);
                Path opPubPath = writePrivate(work.resolve("operator.pub"), rawPub);

                long nowSec = Instant.now().getEpochSecond();
                String genesisSpec = "{"
                        + "\"cluster_incarnation_hex\":\"" + hex(CLUSTER) + "\","
                        + "\"group_id_hex\":\"" + hex(GROUP) + "\","
                        + "\"initializer_node_id\":0,"
                        + "\"operator_signer_sha256_hex\":\"" + opPubShaHex + "\","
                        + "\"minimum_distinct_voter_domains\":1,"
                        + "\"capability_set\":201,"
                        + "\"replicas\":[{"
                        + "\"node_id\":0,\"storage_generation\":1,\"failure_domain\":\"zone-0\","
                        + "\"peer_endpoint\":\"https://127.0.0.1:" + peerPort + "\","
                        + "\"peer_certificate_sha256_hex\":\"" + peerLeafHex + "\","
                        + "\"process_incarnation_hex\":\"" + hex(PROCESS_INC) + "\""
                        + "}],"
                        + "\"admin\":{"
                        + "\"certificate_sha256_hex\":\"" + adminLeafHex + "\","
                        + "\"logical_id\":\"admin\",\"process_incarnation\":\"admin-inc\""
                        + "},"
                        + "\"max_actors\":16,\"max_directory_bytes\":262144,"
                        + "\"max_receipt_count\":16,\"max_receipt_bytes\":131072,"
                        + "\"max_group_records\":512,\"max_group_bytes\":16777216,"
                        + "\"unreleased_max_log_entries\":128,\"unreleased_max_log_bytes\":268435456,"
                        + "\"clock_epoch_second\":" + nowSec + ","
                        + "\"not_before_epoch_second\":" + (nowSec - 5) + ","
                        + "\"expires_at_epoch_second\":" + (nowSec + 300) + ","
                        + "\"archive_provider\":\"s3\","
                        + "\"archive_scope_sha256_hex\":\"" + "07".repeat(32) + "\","
                        + "\"archive_key_prefix\":\"interop/root\","
                        + "\"min_hot_replay_millis\":1000,"
                        + "\"min_archive_protection_millis\":60000,"
                        + "\"max_object_bytes\":8388608,\"max_leaf_bytes\":8192"
                        + "}";
                Path specPath = writePrivate(work.resolve("genesis-spec.json"), genesisSpec.getBytes(StandardCharsets.UTF_8));
                Path genesisPath = work.resolve("genesis.bin");
                Path manifestBodyPath = work.resolve("manifest.body");

                Process prep = new ProcessBuilder(binary.toString(), "prepare-genesis",
                        specPath.toString(), genesisPath.toString(), manifestBodyPath.toString())
                        .redirectErrorStream(true).start();
                String prepOut = new String(prep.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                assertTrue(prep.waitFor(15, TimeUnit.SECONDS) && prep.exitValue() == 0,
                        "prepare-genesis failed: " + prepOut);

                byte[] manifestBody = Files.readAllBytes(manifestBodyPath);
                Signature signer = Signature.getInstance("Ed25519");
                signer.initSign(operatorKeys.getPrivate());
                signer.update(manifestBody);
                byte[] sig = signer.sign();
                assertEquals(64, sig.length);
                byte[] signedManifest = new byte[manifestBody.length + sig.length];
                System.arraycopy(manifestBody, 0, signedManifest, 0, manifestBody.length);
                System.arraycopy(sig, 0, signedManifest, manifestBody.length, sig.length);
                Path signedManifestPath = writePrivate(work.resolve("manifest.signed"), signedManifest);

                Path configPath = writePrivate(work.resolve("config-0.json"),
                        nodeConfigJson(storageRoot, peerPort, userPort, providerPort,
                                authority.root(), peerId, userId, backupAdminId, providerLeafHex)
                                .getBytes(StandardCharsets.UTF_8));

                // 1. Launch live Rust meta-server in fresh-root mode
                Process server1 = new ProcessBuilder(binary.toString(), "fresh-root",
                        configPath.toString(), hex(GROUP), hex(PROCESS_INC),
                        signedManifestPath.toString(), genesisPath.toString(),
                        opPubPath.toString(), opPubShaHex)
                        .start();
                try {
                    long genesisRev = awaitReadyIndex(server1, 30);
                    assertTrue(genesisRev >= 1);
                    MetaRoute rootRoute = new MetaRoute(CLUSTER, GROUP, ROOT_SCOPE.toByteArray(), 1, genesisRev, 1);

                    // 2. Authorized Java MetaClient resolves root route via real Rust ReadIndex
                    try (var adminClient = new MetaClient(new MetaClientConfig("localhost", userPort, CLUSTER, GROUP,
                            authority.root(), adminId.certificateChain(), adminId.privateKey(), userLeafHex))) {
                        Instant deadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        MetaRoute resolved = adminClient.resolveScopeRoute(rootRoute, ROOT_SCOPE, deadline);
                        assertArrayEquals(CLUSTER, resolved.clusterIncarnation());
                        assertArrayEquals(GROUP, resolved.groupId());
                        assertArrayEquals(ROOT_SCOPE.toByteArray(), resolved.scopeId());
                        assertEquals(genesisRev, resolved.directoryRevision());

                        // 2b. Operator root provisioning over the real Rust mTLS listener
                        RootRecoveryAuthorityClient rootAdmin =
                                adminClient.rootRecoveryAuthority(rootRoute, genesisRev);
                        Instant readDeadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        var current = rootAdmin.readAdministrator(readDeadline,
                                MetaCallDeadline.start(readDeadline, Duration.ofSeconds(10)));
                        assertTrue(current instanceof RootRecoveryAuthorityClient.Administrator,
                                "Expected current root administrator observation: " + current);
                        var administrator = (RootRecoveryAuthorityClient.Administrator) current;
                        assertArrayEquals(HexFormat.of().parseHex(adminLeafHex),
                                administrator.certificateSha256());
                        assertEquals(genesisRev, administrator.enrollmentRevision());
                        assertEquals("admin", administrator.logicalId());
                        assertEquals("admin-inc", administrator.processIncarnation());

                        byte[] backupOperation = "enroll-backup-provider-1".getBytes(StandardCharsets.UTF_8);
                        byte[] providerLeaf = HexFormat.of().parseHex(providerLeafHex);
                        var backupActor = RootEnrollActor.newBuilder()
                                .setCertificateSha256(ByteString.copyFrom(providerLeaf))
                                .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_BACKUP_PROVIDER)
                                .setLogicalId("backup-provider")
                                .setProcessIncarnation("provider-inc")
                                .addAllowedScopeIds(ROOT_SCOPE)
                                .setRegistryAuthorityEpoch(1)
                                .build();
                        Instant enrollDeadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        var enrolled = rootAdmin.enroll(backupOperation, backupActor, enrollDeadline,
                                MetaCallDeadline.start(enrollDeadline, Duration.ofSeconds(10)));
                        assertTrue(enrolled instanceof RootRecoveryAuthorityClient.ActorReceipt,
                                "Expected enrolled backup provider receipt: " + enrolled);
                        var actorReceipt = (RootRecoveryAuthorityClient.ActorReceipt) enrolled;
                        assertArrayEquals(backupOperation, actorReceipt.operationId());
                        assertTrue(actorReceipt.active());
                        assertArrayEquals(providerLeaf, actorReceipt.certificateSha256());
                        assertTrue(actorReceipt.appliedRevision() > genesisRev);
                        assertEquals(32, actorReceipt.intentSha256().length);

                        // Exact operator replay returns the identical committed receipt.
                        var replayed = rootAdmin.enroll(backupOperation, backupActor, enrollDeadline,
                                MetaCallDeadline.start(enrollDeadline, Duration.ofSeconds(10)));
                        assertTrue(replayed instanceof RootRecoveryAuthorityClient.ActorReceipt,
                                "Expected exact root enrollment replay: " + replayed);
                        var actorReplay = (RootRecoveryAuthorityClient.ActorReceipt) replayed;
                        assertEquals(actorReceipt.appliedRevision(), actorReplay.appliedRevision());
                        assertArrayEquals(actorReceipt.intentSha256(), actorReplay.intentSha256());

                        // Before root retention release, a non-provider role is explicitly denied.
                        byte[] workerOperation = "enroll-worker-before-release".getBytes(StandardCharsets.UTF_8);
                        byte[] unregisteredLeaf = HexFormat.of().parseHex(leafSha256Hex(backupAdminId.certificateChain()));
                        var workerActor = RootEnrollActor.newBuilder()
                                .setCertificateSha256(ByteString.copyFrom(unregisteredLeaf))
                                .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER)
                                .setLogicalId("worker-1")
                                .setProcessIncarnation("worker-inc")
                                .addAllowedScopeIds(ByteString.copyFromUtf8("system/worker-registry/v1"))
                                .setRegistryAuthorityEpoch(1)
                                .build();
                        Instant deniedDeadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        var deniedEnroll = rootAdmin.enroll(workerOperation, workerActor, deniedDeadline,
                                MetaCallDeadline.start(deniedDeadline, Duration.ofSeconds(10)));
                        assertTrue(deniedEnroll instanceof RootRecoveryAuthorityClient.Unavailable,
                                "Expected pre-release Worker enrollment denial: " + deniedEnroll);
                        assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                                ((RootRecoveryAuthorityClient.Unavailable) deniedEnroll).reason());

                        // A valid CA leaf with no Administrator enrollment cannot read root controls.
                        try (var unenrolledClient = new MetaClient(new MetaClientConfig("localhost", userPort,
                                CLUSTER, GROUP, authority.root(), unauthId.certificateChain(),
                                unauthId.privateKey(), userLeafHex))) {
                            var unenrolledRoot = unenrolledClient.rootRecoveryAuthority(rootRoute, genesisRev);
                            Instant unenrolledDeadline = Instant.now().plusSeconds(5)
                                    .truncatedTo(ChronoUnit.MICROS);
                            var unenrolledRead = unenrolledRoot.readAdministrator(unenrolledDeadline,
                                    MetaCallDeadline.start(unenrolledDeadline, Duration.ofSeconds(10)));
                            assertTrue(unenrolledRead instanceof RootRecoveryAuthorityClient.Unavailable);
                            assertEquals(
                                    RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                                    ((RootRecoveryAuthorityClient.Unavailable) unenrolledRead).reason());
                        }

                        // 2c. Revoke the enrolled provider with the exact accepted revision
                        byte[] revokeOperation = "revoke-backup-provider-1".getBytes(StandardCharsets.UTF_8);
                        Instant revokeDeadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        var revoked = rootAdmin.revoke(revokeOperation, providerLeaf,
                                actorReceipt.appliedRevision(), revokeDeadline,
                                MetaCallDeadline.start(revokeDeadline, Duration.ofSeconds(10)));
                        assertTrue(revoked instanceof RootRecoveryAuthorityClient.ActorReceipt,
                                "Expected revoked backup provider receipt: " + revoked);
                        var revokedReceipt = (RootRecoveryAuthorityClient.ActorReceipt) revoked;
                        assertFalse(revokedReceipt.active());
                        assertArrayEquals(providerLeaf, revokedReceipt.certificateSha256());
                        var revokeReplay = rootAdmin.revoke(revokeOperation, providerLeaf,
                                actorReceipt.appliedRevision(), revokeDeadline,
                                MetaCallDeadline.start(revokeDeadline, Duration.ofSeconds(10)));
                        assertTrue(revokeReplay instanceof RootRecoveryAuthorityClient.ActorReceipt,
                                "Expected exact revoke replay: " + revokeReplay);
                        assertEquals(revokedReceipt.appliedRevision(),
                                ((RootRecoveryAuthorityClient.ActorReceipt) revokeReplay).appliedRevision());

                        // 3. QueryJournalService is live on the Rust listener (returns PERMISSION_DENIED, never UNIMPLEMENTED)
                        MetaRoute execRoute = new MetaRoute(CLUSTER, GROUP,
                                "system/execution-owner/v1".getBytes(StandardCharsets.UTF_8), 1, genesisRev, 1);
                        var journal = adminClient.queryJournalAuthority(execRoute);
                        Instant jDeadline = Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
                        StatusRuntimeException deniedJournal = assertThrows(StatusRuntimeException.class,
                                () -> journal.currentProviderActor(jDeadline,
                                        MetaCallDeadline.start(jDeadline, Duration.ofSeconds(10))));
                        assertEquals(Status.Code.PERMISSION_DENIED, deniedJournal.getStatus().getCode(),
                                "QueryJournalService must be mounted on live Rust meta-server");
                    }

                    // 4. Unauthorized Java client (valid CA, unenrolled leaf) fails closed with UNAVAILABLE/PERMISSION_DENIED
                    try (var unauthClient = new MetaClient(new MetaClientConfig("localhost", userPort, CLUSTER, GROUP,
                            authority.root(), unauthId.certificateChain(), unauthId.privateKey(), userLeafHex))) {
                        StatusRuntimeException denied = assertThrows(StatusRuntimeException.class,
                                () -> unauthClient.resolveScopeRoute(rootRoute, ROOT_SCOPE,
                                        Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS)));
                        assertEquals(Status.Code.UNAVAILABLE, denied.getStatus().getCode());
                        assertTrue(denied.getStatus().getDescription().contains("PERMISSION_DENIED"),
                                denied.getStatus().toString());
                    }

                    // 5. Wrong server leaf pin in Java MetaPeerTrust rejects TLS handshake before any RPC
                    try (var wrongPinClient = new MetaClient(new MetaClientConfig("localhost", userPort, CLUSTER, GROUP,
                            authority.root(), adminId.certificateChain(), adminId.privateKey(), adminLeafHex))) {
                        StatusRuntimeException tlsFail = assertThrows(StatusRuntimeException.class,
                                () -> wrongPinClient.resolveScopeRoute(rootRoute, ROOT_SCOPE,
                                        Instant.now().plusSeconds(3).truncatedTo(ChronoUnit.MICROS)));
                        assertEquals(Status.Code.UNAVAILABLE, tlsFail.getStatus().getCode());
                    }

                    // 6. Clean SIGTERM and ordinary `serve` restart without signed bootstrap inputs
                    stopGracefully(server1);

                    Process server2 = new ProcessBuilder(binary.toString(), "serve",
                            configPath.toString(), hex(GROUP), hex(PROCESS_INC))
                            .start();
                    try {
                        awaitReadyIndex(server2, 30);
                        try (var adminAfter = new MetaClient(new MetaClientConfig("localhost", userPort, CLUSTER, GROUP,
                                authority.root(), adminId.certificateChain(), adminId.privateKey(), userLeafHex))) {
                            MetaRoute resolvedAfter = adminAfter.resolveScopeRoute(rootRoute, ROOT_SCOPE,
                                    Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS));
                            assertEquals(rootRoute, resolvedAfter);
                        }
                    } finally {
                        stopGracefully(server2);
                    }
                } finally {
                    if (server1.isAlive()) {
                        stopGracefully(server1);
                    }
                }
            }
        }
    }

    private static Path locateMetaServerBinary() {
        String configured = System.getProperty("pangrova.meta.server.bin");
        if (configured != null && !configured.isBlank()) {
            return Path.of(configured).toAbsolutePath().normalize();
        }
        Path base = Path.of("").toAbsolutePath().normalize();
        for (Path dir = base; dir != null; dir = dir.getParent()) {
            Path release = dir.resolve("pangrova-metastore/pangrova-metastore-server/target/release/meta-server");
            if (Files.isExecutable(release)) {
                return release;
            }
            Path debug = dir.resolve("pangrova-metastore/pangrova-metastore-server/target/debug/meta-server");
            if (Files.isExecutable(debug)) {
                return debug;
            }
        }
        return null;
    }

    private static long awaitReadyIndex(Process server, int timeoutSeconds) throws Exception {
        var ready = new CompletableFuture<Long>();
        Thread drainer = new Thread(() -> {
            StringBuilder log = new StringBuilder();
            try (var reader = new BufferedReader(new InputStreamReader(server.getErrorStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!ready.isDone()) {
                        log.append(line).append('\n');
                        if (line.contains("\"event\":\"listener_ready\"")) {
                            Matcher m = APPLIED_INDEX.matcher(line);
                            ready.complete(m.find() ? Long.parseLong(m.group(1)) : 0L);
                        } else if (line.contains("\"event\":\"startup_failed\"")) {
                            ready.completeExceptionally(new IllegalStateException("meta-server failed: " + log));
                        }
                    }
                }
                if (!ready.isDone()) {
                    ready.completeExceptionally(new IllegalStateException("meta-server exited early: " + log));
                }
            } catch (IOException e) {
                ready.completeExceptionally(e);
            }
        }, "meta-server-stderr");
        drainer.setDaemon(true);
        drainer.start();
        return ready.get(timeoutSeconds, TimeUnit.SECONDS);
    }

    private static void stopGracefully(Process server) throws Exception {
        if (!server.isAlive()) {
            return;
        }
        server.destroy(); // sends SIGTERM on POSIX
        assertTrue(server.waitFor(20, TimeUnit.SECONDS), "meta-server did not exit cleanly on SIGTERM");
        assertEquals(0, server.exitValue(), "meta-server exited non-zero on SIGTERM");
    }

    private static String leafSha256Hex(Path pem) throws Exception {
        try (var input = Files.newInputStream(pem)) {
            var cert = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(cert.getEncoded());
        }
    }

    private static Path writePrivate(Path path, byte[] bytes) throws IOException {
        Files.createFile(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        Files.write(path, bytes);
        return path;
    }

    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    private static String nodeConfigJson(
            Path storageRoot,
            int peerPort,
            int userPort,
            int providerPort,
            Path caPem,
            TestTlsAuthority.Identity peer,
            TestTlsAuthority.Identity user,
            TestTlsAuthority.Identity backupAdmin,
            String providerLeafHex) {
        long valueCap = 3L * 1024 * 1024;
        return "{"
                + "\"cluster_incarnation_hex\":\"" + hex(CLUSTER) + "\","
                + "\"storage_root\":\"" + storageRoot + "\","
                + "\"peer_bind\":\"127.0.0.1:" + peerPort + "\","
                + "\"tls\":{\"ca_pem\":\"" + caPem + "\",\"certificate_pem\":\"" + peer.certificateChain()
                + "\",\"private_key_pem\":\"" + peer.privateKey() + "\"},"
                + "\"authority\":{\"kind\":\"root\","
                + "\"user_listener\":{\"bind\":\"127.0.0.1:" + userPort + "\","
                + "\"tls\":{\"ca_pem\":\"" + caPem + "\",\"certificate_pem\":\"" + user.certificateChain()
                + "\",\"private_key_pem\":\"" + user.privateKey() + "\"},"
                + "\"requests\":8,\"per_connection\":4,\"admin_requests\":4,\"provider_control_requests\":2,"
                + "\"admission\":{\"max_connections\":8,\"worker_list_sessions\":4,\"worker_scan_bytes\":8388608,"
                + "\"catalog_sessions\":2,\"catalog_capture_records\":512,\"catalog_capture_bytes\":8388608,"
                + "\"catalog_total_bytes\":100663296,\"catalog_workflow_millis\":60000,"
                + "\"source_requests\":2,\"source_bootstrap_requests\":1,\"group_provision_requests\":1,\"query_journal_requests\":2,"
                + "\"task_window_requests\":2}},"
                + "\"backup_provider\":{\"https_uri\":\"https://127.0.0.1:" + providerPort + "\",\"dns_name\":\"127.0.0.1\","
                + "\"certificate_sha256_hex\":\"" + providerLeafHex + "\",\"ca_pem\":\"" + caPem + "\","
                + "\"admin_certificate_pem\":\"" + backupAdmin.certificateChain() + "\","
                + "\"admin_private_key_pem\":\"" + backupAdmin.privateKey() + "\","
                + "\"max_captured_witness_bytes\":269485865,\"captured_witness_spool_bytes\":1094851748,\"captured_witness_scope_bytes\":1094851748}},"
                + "\"host\":{\"max_groups\":2,\"blocking_workers\":4,\"peer_requests\":4,\"max_per_connection\":2,"
                + "\"max_raft_queue_slots\":128,\"max_buffered_payload_bytes\":4294967296,"
                + "\"connect_ms\":1000,\"peer_rpc_ms\":2000,\"startup_ms\":60000,\"shutdown_ms\":30000,"
                + "\"peer_recovery_requests\":2,\"peer_role_requests\":2,\"root_directory_requests\":4,\"provider_io_workers\":2,"
                + "\"recovery_operation_ms\":120000,\"ack_persistence_ms\":5000},"
                + "\"groups\":[{\"group_id_hex\":\"" + hex(GROUP) + "\",\"node_id\":0,\"storage_generation\":1,"
                + "\"directory_component\":\"group-root\","
                + "\"storage\":{\"batch_entries\":512,\"batch_key_bytes\":4096,\"batch_value_bytes\":4194304,\"batch_total_bytes\":67108864,"
                + "\"log_entries\":128,\"log_bytes\":8388608,\"log_page_entries\":2,\"log_page_bytes\":3145728,\"recovery_ms\":60000,"
                + "\"max_live_index\":4096,\"max_live_term\":1024,\"max_entry_payload_bytes\":2097408,\"max_command_bytes\":2097152,"
                + "\"supported_features\":201,"
                + "\"membership\":{\"max_configs\":4,\"max_voters_per_config\":16,\"max_nodes\":32,\"max_endpoint_bytes\":256,\"max_payload_bytes\":4096},"
                + "\"apply\":{\"max_anchors\":16,\"max_receipt_bytes\":32768,\"scan_records\":17,\"scan_bytes\":4194304},"
                + "\"snapshot\":{\"max_manifest_bytes\":65536,\"max_records\":512,\"max_stream_bytes\":16777216,\"max_key_bytes\":2048,\"max_value_bytes\":" + valueCap + "},"
                + "\"artifact\":{\"stage_records\":16,\"stage_bytes\":4194304,\"artifact_files\":32,\"artifact_bytes\":67108864,"
                + "\"max_inactive_records\":1024,\"max_inactive_bytes\":33554432,\"gc_records\":16,\"gc_bytes\":4194304,"
                + "\"uniqueness_records\":512,\"uniqueness_bytes\":16777216}},"
                + "\"raft\":{\"election_min_ms\":150,\"election_max_ms\":300,\"heartbeat_ms\":50,\"heartbeat_min_ms\":10,"
                + "\"install_snapshot_timeout_ms\":10000,\"max_payload_entries\":2,\"max_append_entries\":2,\"replication_lag_threshold\":64,"
                + "\"snapshot_logs_since_last\":64,\"snapshot_max_chunk_size\":65536,\"max_in_snapshot_log_to_keep\":16,\"purge_batch_size\":8,"
                + "\"api_channel_size\":16,\"api_batch_capacity\":2,\"api_batch_linger_ms\":0,\"notification_channel_size\":16,\"state_machine_channel_size\":16}}]"
                + "}";
    }
}
