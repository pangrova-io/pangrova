package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.RegistryDiscovery;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ActiveScope;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.AnchorReceipt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.NoPending;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.PendingScope;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ScopeAttempt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ScopeReadResult;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ScopeReceipt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.SnapshotReceipt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.SnapshotSlot;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cursor;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Member;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Snapshot;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegister;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CoordinatorRenew;
import org.pangrova.protocol.meta.v1.CoordinatorRetire;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ListWorkersResponse;
import org.pangrova.protocol.meta.v1.MetaBackupObjectProvider;
import org.pangrova.protocol.meta.v1.MetaBackupObjectRevision;
import org.pangrova.protocol.meta.v1.MetaBackupObjectTarget;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmission;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionReconcile;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionStart;
import org.pangrova.protocol.meta.v1.ProvisionRootScope;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.RenewWorker;
import org.pangrova.protocol.meta.v1.RootCatalogConfigProviderPolicy;
import org.pangrova.protocol.meta.v1.RootCoordinatorScopePolicy;
import org.pangrova.protocol.meta.v1.RootExecutionOwnerScopePolicy;
import org.pangrova.protocol.meta.v1.RootShuffleCustodyScopePolicy;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.RootScopeReceiptPolicy;
import org.pangrova.protocol.meta.v1.RootSecuritySourceScopePolicy;
import org.pangrova.protocol.meta.v1.RootSourceAuthorityCheckpoint;
import org.pangrova.protocol.meta.v1.RootSourceFramePolicy;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;
import org.pangrova.protocol.meta.v1.RootWorkerScopePolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerMutationReceipt;
import org.pangrova.protocol.meta.v1.WorkerMutationRejected;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;
import org.pangrova.protocol.meta.v1.WorkerWatchPage;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.net.InetAddress;
import java.net.ServerSocket;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Real live Java typed MetaClient Worker Registry List/Watch qualification
 * against the compiled production Rust meta-server over pinned mTLS. The
 * server is provisioned only through production root recovery, source
 * bootstrap and scope-recovery flows; no fake Registry or metadata server
 * stands in for the Rust listener.
 */
final class RustMetaServerWorkerRegistryWatchInteropTest {
    static final int LINEAGE_PAGE_PAIRS = 32;
    static final int LINEAGE_PAGE_COUNT = 2;
    private static final byte[] CLUSTER = "java-rust-interop-v17".getBytes(StandardCharsets.UTF_8);
    private static final byte[] GROUP = "root".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PROCESS = "proc-0".getBytes(StandardCharsets.UTF_8);
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final ByteString WORKER_SCOPE = ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final ByteString COORD_SCOPE = ByteString.copyFromUtf8("system/coordinator-registry/v1");
    private static final String DOMAIN = "00000000-0000-0000-0000-000000000001";
    private static final String FOREIGN_DOMAIN = "00000000-0000-0000-0000-000000000099";
    private static final String PROVIDER_LOGICAL = "backup-provider";
    private static final String PROVIDER_PROCESS = "00000000-0000-0000-0000-0000000000b0";
    private static final long FEATURES = 4079L;
    // The longest quality run has 12 journaled statements plus three restart reads.
    // Each statement persists submission and terminal audit events, each with a time index.
    private static final int HOST_AUDIT_ROWS = (12 + 3) * 2 * 2;
    private static final int MAX_PAGE_BYTES = 512 * 1024;
    private static final Duration WAIT = Duration.ofSeconds(60);

    @TempDir Path temporary;

    @Test
    void javaTypedClientQualifiesLiveWorkerRegistryListWatchProvisioningAndReconciliation() throws Exception {
        qualify(temporary, Optional.empty());
    }

    @Test
    void workerRequiresLiveTableFreeApprovalFromTheOriginalQuery() throws Exception {
        qualify(temporary, Optional.empty(), Scenario.READ_TASK);
    }

    @Test
    void workerWatchRequiresLiveReaderAndRelistsCompactedHistory() throws Exception {
        qualify(temporary, Optional.empty(), Scenario.WATCH);
    }

    @Test
    void taskWindowRequiresDedicatedEnrollmentForItsOriginalCoordinatorProcess() throws Exception {
        qualify(temporary, Optional.empty(), Scenario.TASK_WINDOW);
    }

    @Test
    void lanceAppendRequiresOriginalAcceptedSourceAndMatchingLiveWorker() throws Exception {
        qualify(temporary, Optional.empty(), Scenario.LANCE_APPEND);
    }

    private enum Scenario { REGISTRY, READ_TASK, WATCH, LANCE_APPEND, SHUFFLE, PLACEMENT, TASK_WINDOW }

    static void qualifyPlacement(Path directory) throws Exception {
        qualify(directory, Optional.empty(), Scenario.PLACEMENT);
    }

    /** Each qualification uses identical signed genesis, scope provisioning and real Rust process transitions. */
    static <T> void qualify(Path temporary, Optional<LiveQueryHostScenario<T>> host) throws Exception {
        qualify(temporary, host, Scenario.REGISTRY);
    }

    private static <T> void qualify(Path temporary, Optional<LiveQueryHostScenario<T>> host, Scenario workload)
            throws Exception {
        qualify(temporary, host, workload, Optional.empty());
    }

    @FunctionalInterface
    interface MaintenanceElection {
        void verify(ExecutionOwnerClient first, CoordinatorMembershipSession a,
                ExecutionOwnerClient second, CoordinatorMembershipSession b, Runnable successor);
    }

    @FunctionalInterface
    interface CutoverRestart {
        void verify(MetaClient coordinator, MetaClient issuer, MetaClient provider) throws Exception;
    }

    @FunctionalInterface
    interface MaintenanceCutover {
        CutoverRestart verify(MetaRoute registry, MetaRoute source, MetaRoute execution, MetaClient coordinator,
                MetaClient coordinatorTaskWindow, CoordinatorMembershipSession first, MetaClient peer,
                CoordinatorMembershipSession second, MetaClient issuer, MetaClient provider,
                ExecutionAnchor next) throws Exception;
    }

    record Election(String scope, String prefix, MaintenanceElection lease, MaintenanceCutover turnover) {}

    static void qualifyElection(Path directory, Election election) throws Exception {
        qualify(directory, Optional.empty(), Scenario.REGISTRY, Optional.of(election));
    }

    private static <T> void qualify(Path temporary, Optional<LiveQueryHostScenario<T>> host, Scenario workload,
            Optional<Election> election) throws Exception {
        var shuffle = host.flatMap(scenario -> scenario.participants() instanceof LiveQueryHostScenario.Fleet<?> fleet
                ? fleet.authority().shuffleService() : Optional.<LiveShuffleAuthority>empty());
        qualify(temporary, host, workload, election, shuffle);
    }

    static void qualifyShuffle(Path temporary, LiveShuffleAuthority fixture) throws Exception {
        qualify(temporary, Optional.empty(), Scenario.SHUFFLE, Optional.empty(), Optional.of(fixture));
    }

    private static <T> void qualify(Path temporary, Optional<LiveQueryHostScenario<T>> host, Scenario workload,
            Optional<Election> election, Optional<LiveShuffleAuthority> shuffle) throws Exception {
        Path binary = locateMetaServerBinary();
        if (binary == null || !Files.isExecutable(binary)) {
            if (host.isPresent() || shuffle.isPresent() || "1".equals(System.getenv("PANGROVA_REQUIRE_META_INTEROP"))) {
                throw new IllegalStateException("Rust meta-server binary is required for Java interop tests "
                        + "when PANGROVA_REQUIRE_META_INTEROP=1; build meta-server and set "
                        + "-Dpangrova.meta.server.bin");
            }
            Assumptions.assumeTrue(false, "Rust meta-server binary not built; set -Dpangrova.meta.server.bin");
        }

        byte[] inventory;
        try (var input = RustMetaServerWorkerRegistryWatchInteropTest.class
                .getResourceAsStream("/worker-capability-inventory.bin")) {
            assertNotNull(input, "Canonical worker capability inventory test resource required");
            inventory = input.readAllBytes();
        }
        Path work = temporary.toRealPath();
        Files.setPosixFilePermissions(work, PosixFilePermissions.fromString("rwx------"));
        Path storageRoot = Files.createDirectory(work.resolve("node-0"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        int peerPort;
        int userPort;
        int providerPort;
        try (var p = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var u = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             var prov = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            peerPort = p.getLocalPort();
            userPort = u.getLocalPort();
            providerPort = prov.getLocalPort();
        }

        List<LiveMetaServerProcess> processes = new ArrayList<>();
        List<MetaClient> clients = new ArrayList<>();
        List<AutoCloseable> resources = new ArrayList<>();
        try (var authority = new TestTlsAuthority(work)) {
            var loopback = InetAddress.getLoopbackAddress();
            var peerId = authority.issueForMappedEndpoint("peer-0", "localhost", loopback);
            var userId = authority.issueForMappedEndpoint("user-0", "localhost", loopback);
            var adminId = authority.issueForMappedEndpoint("admin", "localhost", loopback);
            var providerId = authority.issueForMappedEndpoint("provider", "localhost", loopback);
            var issuerId = authority.issueForMappedEndpoint("issuer", "localhost", loopback);
            var journalId = authority.issueForMappedEndpoint("query-journal", "localhost", loopback);
            var coordAId = authority.issueForMappedEndpoint("coord-a", "localhost", loopback);
            var coordBId = authority.issueForMappedEndpoint("coord-b", "localhost", loopback);
            var coordATaskWindowId = authority.issueForMappedEndpoint("coord-a-task-window", "localhost", loopback);
            var coordBTaskWindowId = authority.issueForMappedEndpoint("coord-b-task-window", "localhost", loopback);
            var coordANextTaskWindowId = authority.issueForMappedEndpoint("coord-a-next-task-window", "localhost", loopback);
            var staleTaskWindowId = workload == Scenario.TASK_WINDOW
                    ? authority.issueForMappedEndpoint("coord-a-task-window-stale", "localhost", loopback) : null;
            var successor = authority.issueForMappedEndpoint("coord-a-next", "localhost", loopback);
            var alphaId = authority.issueForMappedEndpoint("worker-alpha", "localhost", loopback);
            var betaId = authority.issueForMappedEndpoint("worker-beta", "localhost", loopback);
            var gammaId = authority.issueForMappedEndpoint("worker-gamma", "localhost", loopback);
            var deltaId = authority.issueForMappedEndpoint("worker-delta", "localhost", loopback);
            var foreignId = authority.issueForMappedEndpoint("worker-foreign", "localhost", loopback);
            var epsilonId = authority.issueForMappedEndpoint("worker-epsilon", "localhost", loopback);

            String userLeafHex = leafSha256Hex(userId.certificateChain());
            String adminLeafHex = leafSha256Hex(adminId.certificateChain());
            String providerLeafHex = leafSha256Hex(providerId.certificateChain());
            byte[] adminLeaf = HexFormat.of().parseHex(adminLeafHex);
            byte[] providerLeaf = HexFormat.of().parseHex(providerLeafHex);
            byte[] coordALeaf = HexFormat.of().parseHex(leafSha256Hex(coordAId.certificateChain()));
            byte[] coordBLeaf = HexFormat.of().parseHex(leafSha256Hex(coordBId.certificateChain()));
            byte[] coordATaskWindowLeaf = HexFormat.of().parseHex(leafSha256Hex(coordATaskWindowId.certificateChain()));
            byte[] coordBTaskWindowLeaf = HexFormat.of().parseHex(leafSha256Hex(coordBTaskWindowId.certificateChain()));
            byte[] coordANextTaskWindowLeaf = HexFormat.of().parseHex(
                    leafSha256Hex(coordANextTaskWindowId.certificateChain()));
            byte[] staleTaskWindowLeaf = staleTaskWindowId == null ? null
                    : HexFormat.of().parseHex(leafSha256Hex(staleTaskWindowId.certificateChain()));
            byte[] alphaLeaf = HexFormat.of().parseHex(leafSha256Hex(alphaId.certificateChain()));
            byte[] betaLeaf = HexFormat.of().parseHex(leafSha256Hex(betaId.certificateChain()));
            byte[] gammaLeaf = HexFormat.of().parseHex(leafSha256Hex(gammaId.certificateChain()));
            byte[] deltaLeaf = HexFormat.of().parseHex(leafSha256Hex(deltaId.certificateChain()));
            byte[] foreignLeaf = HexFormat.of().parseHex(leafSha256Hex(foreignId.certificateChain()));
            byte[] epsilonLeaf = HexFormat.of().parseHex(leafSha256Hex(epsilonId.certificateChain()));

            KeyPair operatorKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            byte[] operatorPub = rawPublic(operatorKeys);
            String operatorPubShaHex = Sha256Digests.sha256Hex(operatorPub);
            Path operatorPubPath = writePrivate(work.resolve("operator.pub"), operatorPub);
            KeyPair sourceKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            KeyPair catalogKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            byte[] sourcePub = rawPublic(sourceKeys);
            byte[] catalogPub = rawPublic(catalogKeys);

            long nowSec = Instant.now().getEpochSecond();
            // One reserved custody batch includes immutable 8 KiB metadata pages and original receipts.
            boolean fleet = host.isPresent()
                    && host.orElseThrow().participants() instanceof LiveQueryHostScenario.Fleet<?>;
            int groupRecords = fleet ? 65536 : shuffle.isPresent() ? 8192 : 4096;
            int groupBytes = fleet ? 268435456 : shuffle.isPresent() ? 134217728 : 67108864;
            Path userTrust = authority.root();
            if (shuffle.isPresent()) {
                userTrust = shuffle.orElseThrow().trust(authority.root());
            } else if (host.isPresent() && host.orElseThrow().participants() instanceof LiveQueryHostScenario.Fleet<?> selectedFleet) {
                userTrust = selectedFleet.authority().userTrust(authority.root(), work);
            }
            String genesisSpec = "{"
                    + "\"cluster_incarnation_hex\":\"" + hex(CLUSTER) + "\","
                    + "\"group_id_hex\":\"" + hex(GROUP) + "\","
                    + "\"initializer_node_id\":0,"
                    + "\"operator_signer_sha256_hex\":\"" + operatorPubShaHex + "\","
                    + "\"minimum_distinct_voter_domains\":1,"
                    + "\"capability_set\":" + FEATURES + ","
                    + "\"replicas\":[{"
                    + "\"node_id\":0,\"storage_generation\":1,\"failure_domain\":\"zone-0\","
                    + "\"peer_endpoint\":\"https://127.0.0.1:" + peerPort + "\","
                    + "\"peer_certificate_sha256_hex\":\"" + leafSha256Hex(peerId.certificateChain()) + "\","
                    + "\"process_incarnation_hex\":\"" + hex(PROCESS) + "\""
                    + "}],"
                    + "\"admin\":{"
                    + "\"certificate_sha256_hex\":\"" + adminLeafHex + "\","
                    + "\"logical_id\":\"admin\",\"process_incarnation\":\"admin-inc\""
                    + "},"
                    + "\"max_actors\":128,\"max_directory_bytes\":8388608,\"max_scopes\":8,"
                    + "\"max_receipt_count\":64,\"max_receipt_bytes\":262144,"
                    + "\"max_group_records\":" + groupRecords + ",\"max_group_bytes\":" + groupBytes + ","
                    + "\"unreleased_max_log_entries\":1024,\"unreleased_max_log_bytes\":536870912,"
                    + "\"clock_epoch_second\":" + nowSec + ","
                    + "\"not_before_epoch_second\":" + (nowSec - 5) + ","
                    + "\"expires_at_epoch_second\":" + (nowSec + 300) + ","
                    + "\"archive_provider\":\"s3\","
                    + "\"archive_scope_sha256_hex\":\"" + hex(fill(7)) + "\","
                    + "\"archive_key_prefix\":\"interop/root\","
                    + "\"min_hot_replay_millis\":1000,\"min_archive_protection_millis\":60000,"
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
            byte[] manifestSig = sign(operatorKeys.getPrivate(), manifestBody);
            assertEquals(64, manifestSig.length);
            byte[] signedManifest = new byte[manifestBody.length + manifestSig.length];
            System.arraycopy(manifestBody, 0, signedManifest, 0, manifestBody.length);
            System.arraycopy(manifestSig, 0, signedManifest, manifestBody.length, manifestSig.length);
            Path signedManifestPath = writePrivate(work.resolve("manifest.signed"), signedManifest);
            boolean recovery = host.isPresent()
                    && host.orElseThrow().participants() instanceof LiveQueryHostScenario.Recovery<?>;
            boolean peersSelected = recovery || host.isPresent()
                    && host.orElseThrow().participants() instanceof LiveQueryHostScenario.Peers<?>;
            Path configPath = writePrivate(work.resolve("config-0.json"),
                    nodeConfigJson(storageRoot, peerPort, userPort, providerPort, authority.root(), peerId, userId,
                            adminId, providerLeafHex, peersSelected, userTrust, groupRecords, groupBytes)
                            .getBytes(StandardCharsets.UTF_8));

            // 1. Real fresh-root process; operator root recovery authority provisions the root backup provider.
            LiveMetaServerProcess fresh = LiveMetaServerProcess.start(binary, List.of("fresh-root",
                    configPath.toString(), hex(GROUP), hex(PROCESS), signedManifestPath.toString(),
                    genesisPath.toString(), operatorPubPath.toString(), operatorPubShaHex));
            processes.add(fresh);
            long genesisRev = fresh.awaitListenerReady(Duration.ofSeconds(30));
            assertTrue(genesisRev >= 1, "fresh-root listener_ready applied index");
            MetaRoute rootRoute = new MetaRoute(CLUSTER, GROUP, ROOT_SCOPE.toByteArray(), 1, genesisRev, 1);
            var providerPeer = new LiveMetaBackupProviderPeer(
                    new LiveMetaBackupProviderPeer.PathContext(peerPort, userPort, providerPort, CLUSTER, GROUP,
                            authority.root(), userLeafHex), rootRoute, providerId, PROVIDER_LOGICAL, PROVIDER_PROCESS,
                    providerLeaf, adminLeaf);
            resources.add(providerPeer);
            MetaClient adminOne = client(clients, authority, adminId, userPort, userLeafHex);
            var rootAdminOne = adminOne.rootRecoveryAuthority(rootRoute, genesisRev);
            Instant rootDeadline = deadline(15);
            var observedAdmin = rootAdminOne.readAdministrator(rootDeadline, call(rootDeadline));
            var administrator = assertInstanceOf(RootRecoveryAuthorityClient.Administrator.class, observedAdmin);
            assertEquals("admin", administrator.logicalId());
            assertEquals("admin-inc", administrator.processIncarnation());
            long adminRev = administrator.enrollmentRevision();
            assertArrayEquals(adminLeaf, administrator.certificateSha256());
            enroll(rootAdminOne, RootEnrollActor.newBuilder().setCertificateSha256(ByteString.copyFrom(providerLeaf))
                    .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_BACKUP_PROVIDER)
                    .setLogicalId(PROVIDER_LOGICAL).setProcessIncarnation(PROVIDER_PROCESS)
                    .addAllowedScopeIds(ROOT_SCOPE).setRegistryAuthorityEpoch(1).build(),
                    "enroll-backup-provider", deadline(10));
            Instant anchorDeadline = deadline(10);
            byte[] anchorOperation = "acquire-root-recovery-anchor".getBytes(StandardCharsets.UTF_8);
            var anchor = assertInstanceOf(AnchorReceipt.class, rootAdminOne.acquireAnchor(
                    anchorOperation, 300_000, anchorDeadline, call(anchorDeadline)));
            Instant status = deadline(10);
            var savedAnchor = assertInstanceOf(AnchorReceipt.class, rootAdminOne.resolveAcquireAnchor(
                    anchorOperation, 300_000, anchorDeadline, status, call(status)));
            assertEquals(anchor.anchor(), savedAnchor.anchor());
            assertEquals(anchor.appliedRevision(), savedAnchor.appliedRevision());
            assertArrayEquals(anchor.intentSha256(), savedAnchor.intentSha256());
            var conflict = assertInstanceOf(RootRecoveryAuthorityClient.Unavailable.class,
                    rootAdminOne.resolveAcquireAnchor(anchorOperation, 299_999, anchorDeadline, status, call(status)));
            assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                    conflict.reason());
            var anchorFence = anchor.anchor();
            Instant recoveryExpiry = truncate(anchorFence.expiresAt().minusSeconds(2));
            var rootTarget = RootSnapshotTarget.newBuilder().setClusterIncarnation(ByteString.copyFrom(CLUSTER))
                    .setGroupId(ByteString.copyFrom(GROUP)).setNodeId(0).setStorageGeneration(1).build();
            var maximumTarget = RaftLogId.newBuilder().setTerm(1_000_000).setNodeId(0).setIndex(1_000_000).build();
            var empty = assertInstanceOf(SnapshotSlot.class, rootAdminOne.readRoleSlot(
                    rootRoute, NoPending.EXPECTED, deadline(10), call(deadline(10)))).observation();
            assertFalse(empty.hasCurrent() || empty.hasPending() || empty.hasOrdinaryScoped());
            var rootRole = snapshot(rootAdminOne.issueRole(null, anchorFence, 3, recoveryExpiry, rootRoute,
                    deadline(10), call(deadline(10))));
            var roleCut = assertInstanceOf(SnapshotSlot.class, rootAdminOne.readRoleSlot(
                    rootRoute, NoPending.EXPECTED, deadline(10), call(deadline(10)))).observation();
            assertArrayEquals(rootRole.recordSha256(), roleCut.getCurrent().getRecordSha256().toByteArray());
            assertEquals(3, roleCut.getCurrent().getRole().getCapabilities());
            assertEquals(rootRole.recordRevision(), roleCut.getCurrent().getChanged().getIndex());
            var rootGrant = snapshot(rootAdminOne.issueGrant(rootRoute, rootRole.recordSha256(), null, anchorFence,
                    rootTarget, maximumTarget, recoveryExpiry, deadline(10), call(deadline(10))));
            var wrongPlacement = rootTarget.toBuilder().setStorageGeneration(2).build();
            var denied = assertInstanceOf(RootRecoveryAuthorityClient.Unavailable.class,
                    rootAdminOne.readGrantSlot(rootRoute, wrongPlacement, NoPending.EXPECTED,
                            deadline(10), call(deadline(10))));
            assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_STALE_ROUTE, denied.reason());

            // 2. Production root-recover mode persists the initial root backup/release; restart after each scope recovery.
            adminOne.close();
            fresh.stopGracefully();
            LiveMetaServerProcess server = startRootRecover(binary, configPath, processes);
            server.awaitRelease(WAIT);
            providerPeer.assertInitialRecoveryConnections(adminLeaf,
                    HexFormat.of().parseHex(leafSha256Hex(peerId.certificateChain())));
            MetaClient adminTwo = client(clients, authority, adminId, userPort, userLeafHex);
            var rootAdmin = adminTwo.rootRecoveryAuthority(rootRoute, adminRev);
            assertInstanceOf(RootRecoveryAuthorityClient.Administrator.class,
                    rootAdmin.readAdministrator(deadline(10), call(deadline(10))));

            rejectBackupAsCoverage(providerPeer, providerLeaf,
                    adminTwo.backupAuthority(rootRoute, PROVIDER_LOGICAL, PROVIDER_PROCESS), adminLeaf);

            var grantAfterRestart = assertInstanceOf(SnapshotSlot.class, rootAdmin.readGrantSlot(
                    rootRoute, rootTarget, NoPending.EXPECTED, deadline(10), call(deadline(10)))).observation();
            assertArrayEquals(rootGrant.recordSha256(), grantAfterRestart.getCurrent().getRecordSha256().toByteArray());
            assertEquals(rootGrant.recordRevision(), grantAfterRestart.getCurrent().getChanged().getIndex());
            assertEquals(rootTarget, grantAfterRestart.getCurrent().getGrant().getTarget());
            assertEquals(maximumTarget, grantAfterRestart.getCurrent().getGrant().getMaximumTarget());

            // 3. Provision and activate the source scope with real signed bootstrap/catalog qualification flows.
            // Keep all ACL rows. Only the registry scenario signs the synthetic Iceberg descriptor.
            var catalogSeed = host.flatMap(LiveQueryHostScenario::seed);
            var queryScenario = System.getenv("PANGROVA_QUERY_HOST_SCENARIO");
            boolean embedding = host.isPresent()
                    && ("--embedding".equals(queryScenario) || "--generated-create".equals(queryScenario));
            var sourceRows = workload == Scenario.LANCE_APPEND ? LiveLanceTaskRegistration.history()
                    : catalogSeed.isPresent() ? catalogSeed.orElseThrow().initialRows()
                    : embedding ? LiveEmbeddingGrants.signedRows()
                    : recovery ? ((LiveQueryHostScenario.Recovery<?>) host.orElseThrow().participants()).rows()
                    : host.isPresent() ? LiveManagedIcebergCatalog.emptyCatalogRows() : LiveManagedIcebergCatalog.rows();
            if (peersSelected) {
                var signed = new java.util.ArrayList<>(sourceRows);
                signed.add(SourceBootstrapCodec.aclMember("tenant-a", "bob"));
                sourceRows = java.util.List.copyOf(signed);
            }
            var qualityPolicy = catalogSeed.isPresent() ? catalogSeed.orElseThrow().prepareReadPolicy()
                    : Optional.<SourceBootstrapCodec.Row>empty();
            if (qualityPolicy.isPresent()) {
                var signed = new java.util.ArrayList<>(sourceRows);
                signed.add(qualityPolicy.orElseThrow());
                sourceRows = java.util.List.copyOf(signed);
            }
            byte[] frameScope = host.map(scenario -> HexFormat.of().parseHex(scenario.frameScope()))
                    .orElseGet(() -> fill(11));
            byte[] configScope = host.map(scenario -> HexFormat.of().parseHex(scenario.catalogScope()))
                    .orElseGet(() -> fill(12));
            var summary = SourceBootstrapCodec.rosterSummary(sourceRows);
            // Quality retains measured rules, retired sessions and schedule receipts. Allow
            // the bounded per-query lineage stream, count and ready index when HTTP is enabled.
            boolean hasHistory = sourceRows.size() > 16;
            boolean withHistory = embedding || qualityPolicy.isPresent() || hasHistory && host.isPresent();
            int sourceRowsLimit = withHistory ? 96 + HOST_AUDIT_ROWS : 64;
            // Nine journaled SQL statements, each with submission and terminal audit rows plus both indexes.
            boolean materialization = host.filter(LiveQueryHostScenario::semantic).isPresent()
                    && ("--materialization".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"))
                            || "--materialization-refresh".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO")));
            boolean stream = host.filter(LiveQueryHostScenario::semantic).isPresent()
                    && ("--stream".equals(queryScenario) || "--stream-append".equals(queryScenario));
            if (stream && !withHistory) sourceRowsLimit += 9 * 2 * 2;
            // Each physical output has a durable reservation, including after retirement.
            int datasetOutputs = catalogSeed.filter(seed -> seed instanceof LiveFileAuthority file && file.datasetExport())
                    .isPresent() ? 257 : 0;
            sourceRowsLimit += datasetOutputs;
            if (peersSelected && "--sql-sessions".equals(queryScenario)) {
                // Nine opens each retain a head, revision zero and key. One successful SET adds
                // a revision and assignment. Six queries produce two indexed audit records apiece.
                sourceRowsLimit += 9 * 3 + 2;
                if (!withHistory) sourceRowsLimit += 6 * 2 * 2;
            }
            boolean backlog = host.isPresent() && "--lineage".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
            if (backlog) {
                // Acknowledged streams retain identities. Only one page needs live ready-index rows.
                sourceRowsLimit += LINEAGE_PAGE_PAIRS * (LINEAGE_PAGE_COUNT + 1);
            }
            // Process suites keep original terminal, lineage, audit and source records after client disconnect.
            if (fleet) sourceRowsLimit += 128 * 16;
            var fleetAuthority = catalogSeed.filter(LiveProcessAuthority.class::isInstance).map(LiveProcessAuthority.class::cast);
            var scopedRetirement = fleetAuthority.flatMap(LiveProcessAuthority::indexRetirement);
            var releasePin = fleetAuthority.flatMap(LiveProcessAuthority::nativeRelease)
                    .or(() -> scopedRetirement.map(LiveRetirementProvision::signerPin))
                    .orElseGet(() -> Sha256Digests.sha256().digest(sourcePub));
            var sourcePolicy = new SourceBootstrapCodec.SourcePolicy(sourceRowsLimit, 1_048_576, 128, 64, 262_144,
                    new SourceBootstrapCodec.FramePolicy(1, frameScope, "private/source-frame",
                            15 | (materialization ? 256 : stream ? 128 : host.filter(LiveQueryHostScenario::semantic).isPresent() ? 16 : 0)
                                    | (workload == Scenario.READ_TASK
                                            || host.filter(LiveQueryHostScenario::taskWindows).isPresent() ? 32 : 0)
                                    | (host.filter(LiveQueryHostScenario::qualityResults).isPresent() ? 64 : 0)
                                    | fleetAuthority.map(LiveProcessAuthority::definitionPurposes).orElse(0)),
                    new SourceBootstrapCodec.CatalogConfigPolicy(1, configScope, "private/catalog-config"),
                    releasePin, Sha256Digests.sha256().digest(sourcePub),
                    Sha256Digests.sha256().digest(sourcePub), Sha256Digests.sha256().digest(catalogPub),
                    new SourceBootstrapCodec.InitialAuthority(
                            new SourceBootstrapCodec.ManifestRef(1, fill(17),
                                    "private/import/fixture/source.pb", "fixture-v1", 1, summary.hash()),
                            summary.hash(), fill(18), summary.records(), summary.bytes(), 1, summary.maxKeyBytes(),
                            summary.maxValueBytes(), hasHistory ? 128 : 16, 65_536, 1));
            scopedRetirement.ifPresent(p->p.installOriginalOperator(sourcePolicy,operatorKeys));
            var sourceScope = scopeSpec(sourcePolicyProto(sourcePolicy), fill(21), "archive/source");
            if (datasetOutputs > 0) {
                // Per-object reservation and acknowledgment, plus one due-time update per batch.
                int maintenance = 2 * datasetOutputs + (datasetOutputs + 3) / 4;
                sourceScope = sourceScope.toBuilder().setReceipt(sourceScope.getReceipt().toBuilder()
                        .setMaxCount(sourceScope.getReceipt().getMaxCount() + maintenance)).build();
            }
            if (qualityPolicy.isPresent() || backlog) {
                // Six HTTP operations per query: append, lease and acknowledge START and terminal.
                int extraReceipts = 6 * (backlog ? LINEAGE_PAGE_PAIRS * LINEAGE_PAGE_COUNT : 16);
                sourceScope = sourceScope.toBuilder().setReceipt(sourceScope.getReceipt().toBuilder()
                        .setMaxCount(sourceScope.getReceipt().getMaxCount() + extraReceipts)).build();
            }
            var sourceProvision = provisionScope(rootAdmin, "provision-source-registry", sourceScope);
            MetaRoute sourceRoute = sourceProvision.provisionedRoute();
            assertEquals(SOURCE_SCOPE, ByteString.copyFrom(sourceRoute.scopeId()));
            var sourcePending = pending(rootAdmin.readScopeStatus(SOURCE_SCOPE, deadline(10), call(deadline(10))));
            assertEquals(sourceRoute, sourcePending.route());
            var pendingState = new SourceBootstrapCodec.Pending(sourceRoute,
                    logId(sourcePending.created()), logId(sourcePending.membership()),
                    sourcePending.groupDescriptorSha256());
            byte[] acceptanceBody = SourceBootstrapCodec.catalogConfigAcceptanceBody(sourcePolicy);
            byte[] catalogSignature = sign(catalogKeys.getPrivate(), acceptanceBody);
            Instant bootstrapDeadline = deadline(10);
            var bootstrap = adminTwo.sourceBootstrapAuthority(rootRoute, adminRev);
            byte[] qualificationId = "catalog-config-qualification".getBytes(StandardCharsets.UTF_8);
            var qualification = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class,
                    bootstrap.installCatalogConfigQualification(sourceRoute, qualificationId, sourcePolicy, catalogPub,
                            acceptanceBody, catalogSignature, bootstrapDeadline, call(bootstrapDeadline)));
            var catalogOutcome = assertInstanceOf(SourceBootstrapAuthorityClient.CatalogConfig.class,
                    qualification.outcome());
            assertArrayEquals(sourcePolicy.commitment(), catalogOutcome.policySha256());
            Instant qualificationStatus = deadline(10);
            var savedQualification = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class,
                    bootstrap.resolveCatalogConfigQualification(sourceRoute, qualificationId, sourcePolicy, catalogPub,
                            acceptanceBody, catalogSignature, bootstrapDeadline, qualificationStatus,
                            call(qualificationStatus)));
            assertEquals(qualification.appliedRevision(), savedQualification.appliedRevision());
            assertArrayEquals(catalogOutcome.acceptanceSha256(), assertInstanceOf(
                    SourceBootstrapAuthorityClient.CatalogConfig.class, savedQualification.outcome()).acceptanceSha256());
            if (workload == Scenario.READ_TASK) {
                Instant changed = bootstrapDeadline.minusMillis(1);
                Instant check = deadline(10);
                requireBootstrapDenied(bootstrap.installCatalogConfigQualification(sourceRoute, qualificationId,
                        sourcePolicy, catalogPub, acceptanceBody, catalogSignature, changed, call(changed)));
                requireBootstrapDenied(bootstrap.resolveCatalogConfigQualification(sourceRoute, qualificationId,
                        sourcePolicy, catalogPub, acceptanceBody, catalogSignature, changed, check, call(check)));
            }
            byte[] pageBody = SourceBootstrapCodec.pageSignedBody(pendingState, sourcePolicy,
                    sourcePolicy.initialAuthority(), 0, sourceRows);
            byte[] signedPage = SourceBootstrapCodec.encodePage(pendingState, sourcePolicy,
                    sourcePolicy.initialAuthority(), 0, sourceRows, sourcePub, sign(sourceKeys.getPrivate(), pageBody));
            Instant pageDeadline = deadline(10);
            var pageResult = bootstrap.importPage(sourceRoute, pendingState, sourcePolicy, 0, signedPage,
                    pageDeadline, call(pageDeadline));
            var importedPage = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class, pageResult,
                    pageResult::toString);
            Instant pageStatus = deadline(10);
            var savedPage = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class,
                    bootstrap.resolveImportPage(sourceRoute, pendingState, sourcePolicy, 0, signedPage,
                            pageDeadline, pageStatus, call(pageStatus)));
            assertEquals(importedPage.appliedRevision(), savedPage.appliedRevision());
            assertArrayEquals(importedPage.intentSha256(), savedPage.intentSha256());
            if (workload == Scenario.READ_TASK) {
                Instant check = deadline(10);
                requireBootstrapDenied(bootstrap.resolveImportPage(sourceRoute, pendingState, sourcePolicy, 0,
                        signedPage, pageDeadline.minusMillis(1), check, call(check)));
            }
            var observedCut = new SourceBootstrapCodec.LogId(sourcePending.created().getTerm(),
                    sourcePending.created().getNodeId(), sourcePending.created().getIndex());
            byte[] evidenceBody = SourceBootstrapCodec.evidenceSignedBody(pendingState, observedCut, sourcePolicy,
                    sourcePolicy.initialAuthority());
            byte[] signedEvidence = SourceBootstrapCodec.encodeEvidence(pendingState, observedCut, sourcePolicy,
                    sourcePolicy.initialAuthority(), sourcePub, sign(sourceKeys.getPrivate(), evidenceBody));
            Instant completeDeadline = deadline(10);
            var complete = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class,
                    bootstrap.verifyComplete(sourceRoute, pendingState, sourcePolicy, signedEvidence,
                            completeDeadline, call(completeDeadline)));
            Instant completeStatus = deadline(10);
            var savedComplete = assertInstanceOf(SourceBootstrapAuthorityClient.Receipt.class,
                    bootstrap.resolveVerifyComplete(sourceRoute, pendingState, sourcePolicy, signedEvidence,
                            completeDeadline, completeStatus, call(completeStatus)));
            assertEquals(complete.appliedRevision(), savedComplete.appliedRevision());
            assertArrayEquals(complete.intentSha256(), savedComplete.intentSha256());
            // Stage the source recovery role/grant; production root-recover activates it through real backup.
            stageRecovery(rootAdmin, SOURCE_SCOPE, sourceRoute, sourcePending.created(), anchorFence,
                    recoveryExpiry, rootTarget, maximumTarget);
            adminTwo.close();
            server.stopGracefully();
            server = startRootRecover(binary, configPath, processes);
            server.awaitRelease(WAIT);
            MetaClient adminThree = client(clients, authority, adminId, userPort, userLeafHex);
            rootAdmin = adminThree.rootRecoveryAuthority(rootRoute, adminRev);
            assertInstanceOf(ActiveScope.class, rootAdmin.readScopeStatus(SOURCE_SCOPE, deadline(10), call(deadline(10))));

            var qualified = assertInstanceOf(SnapshotSlot.class, rootAdmin.readRoleSlot(
                    sourceRoute, NoPending.EXPECTED, deadline(10), call(deadline(10)))).observation();
            assertTrue(qualified.getCurrent().hasQualified());
            assertEquals(sourcePending.created(), qualified.getCurrent().getQualified().getAttempt().getCreated());
            assertFalse(qualified.hasPending());

            // 4. Provision and activate the Worker Registry scope (source and pending worker both staged).
            var workerProvision = provisionScope(rootAdmin, rootRoute, "provision-worker-registry",
                    workerPolicyProto(300_000, 8, 8, 1_048_576, workload == Scenario.WATCH ? 5 : 256),
                    fill(22), "archive/worker");
            MetaRoute workerRoute = workerProvision.provisionedRoute();
            assertEquals(WORKER_SCOPE, ByteString.copyFrom(workerRoute.scopeId()));
            var workerPending = pending(rootAdmin.readScopeStatus(WORKER_SCOPE, deadline(10), call(deadline(10))));
            assertEquals(workerRoute, workerPending.route());
            stageRecovery(rootAdmin, WORKER_SCOPE, sourceRoute, workerPending.created(), anchorFence,
                    recoveryExpiry, rootTarget, maximumTarget);
            stageRecovery(rootAdmin, WORKER_SCOPE, workerRoute, workerPending.created(), anchorFence,
                    recoveryExpiry, rootTarget, maximumTarget);
            adminThree.close();
            server.stopGracefully();
            server = startRootRecover(binary, configPath, processes);
            server.awaitRelease(WAIT);
            MetaClient adminFour = client(clients, authority, adminId, userPort, userLeafHex);
            rootAdmin = adminFour.rootRecoveryAuthority(rootRoute, adminRev);
            assertInstanceOf(ActiveScope.class, rootAdmin.readScopeStatus(WORKER_SCOPE, deadline(10), call(deadline(10))));

            // 5. Provision and activate the Coordinator Registry scope (all active routes staged with the pending route).
            var coordProvision = provisionScope(rootAdmin, rootRoute, "provision-coordinator-registry",
                    coordinatorPolicyProto(300_000, 8, 8, 16, 1_048_576), fill(23), "archive/coordinator");
            MetaRoute coordRoute = coordProvision.provisionedRoute();
            assertEquals(COORD_SCOPE, ByteString.copyFrom(coordRoute.scopeId()));
            var coordPending = pending(rootAdmin.readScopeStatus(COORD_SCOPE, deadline(10), call(deadline(10))));
            assertEquals(coordRoute, coordPending.route());
            for (MetaRoute route : List.of(sourceRoute, workerRoute, coordRoute)) {
                stageRecovery(rootAdmin, COORD_SCOPE, route, coordPending.created(), anchorFence, recoveryExpiry,
                        rootTarget, maximumTarget);
            }
            adminFour.close();
            server.stopGracefully();
            server = startRootRecover(binary, configPath, processes);
            server.awaitRelease(WAIT);
            MetaClient adminFive = client(clients, authority, adminId, userPort, userLeafHex);
            rootAdmin = adminFive.rootRecoveryAuthority(rootRoute, adminRev);
            assertInstanceOf(ActiveScope.class, rootAdmin.readScopeStatus(COORD_SCOPE, deadline(10), call(deadline(10))));

            var journalSigner = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var executionPolicy = LiveTaskWindowRecovery.policy(
                    Sha256Digests.sha256().digest(rawPublic(journalSigner)));
            if (shuffle.isPresent() && !fleet) {
                executionPolicy = executionPolicy.toBuilder().setMaxLeaseMillis(300_000)
                        .setMaxAnchors(64).setMaxProtections(64).build();
            }
            if (host.isPresent() || election.isPresent()) {
                var scope = host.map(LiveQueryHostScenario::journalScope)
                        .orElseGet(() -> election.orElseThrow().scope());
                var prefix = host.map(LiveQueryHostScenario::journalPrefix)
                        .orElseGet(() -> election.orElseThrow().prefix());
                var provider = executionPolicy.getJournalProvider().toBuilder()
                        .setProviderScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(scope)))
                        .setExactKeyPrefix(prefix);
                var configured = executionPolicy.toBuilder().setJournalProvider(provider);
                if (election.isPresent()) {
                    // One independent compaction execution remains retained after its empty group closes.
                    // The eight ordinary execution identities and all active admission limits stay unchanged.
                    configured.setMaxAnchors(executionPolicy.getMaxAnchors() + 1);
                }
                if (host.isPresent()) {
                    // The remote quality scenario retains COUNT, RUN, a second CREATE and DROP,
                    // plus four child anchors across restart. Keep the active lease limit unchanged.
                    boolean remoteQuality = host.orElseThrow().qualityResults();
                    // Local quality instead retains SET TAG and UNSET TAG across restart.
                    int retained = 16 + (remoteQuality ? 8 : qualityPolicy.isPresent() ? 2 : 0);
                    if (fleet) {
                        retained = 128;
                        configured.setMaxTaskWindows(retained);
                    } else if (remoteQuality) {
                        configured.setMaxTaskWindows(5);
                    }
                    configured.setMaxAnchors(retained).setMaxProtections(retained)
                            .setMaxJournalRecords(fleet ? 512 : 64).setMaxJournalBytes(2 * 1024 * 1024);
                }
                executionPolicy = configured.build();
            }
            var executionSpec = scopeSpec(executionPolicy, fill(24), "archive/execution");
            var execution = provisionScope(rootAdmin, "provision-execution", executionSpec).provisionedRoute();
            var executionScope = LiveTaskWindowRecovery.SCOPE;
            var executionPending = pending(rootAdmin.readScopeStatus(executionScope, deadline(10), call(deadline(10))));
            assertEquals(execution, executionPending.route());
            LiveJournalQualification.qualify(new MetaClientConfig("localhost", userPort, "localhost",
                    CLUSTER, GROUP, authority.root(),
                    adminId.certificateChain(), adminId.privateKey(), userLeafHex),
                    executionSpec, executionPending, journalSigner, adminLeaf, adminRev);
            for (MetaRoute route : List.of(sourceRoute, workerRoute, coordRoute, execution)) {
                stageRecovery(rootAdmin, executionScope, route, executionPending.created(), anchorFence, recoveryExpiry,
                        rootTarget, maximumTarget);
            }
            adminFive.close();
            server.stopGracefully();
            server = startRootRecover(binary, configPath, processes);
            server.awaitRelease(WAIT);
            MetaClient adminFinal = client(clients, authority, adminId, userPort, userLeafHex);
            rootAdmin = adminFinal.rootRecoveryAuthority(rootRoute, adminRev);
            assertInstanceOf(ActiveScope.class, rootAdmin.readScopeStatus(executionScope, deadline(10), call(deadline(10))));

            record ShuffleEnrollment(MetaRoute custody, long revision) {}
            ShuffleEnrollment fleetShuffle = null;
            if (shuffle.isPresent()) {
                var fixture = shuffle.orElseThrow();
                var custodyId = RootSnapshotSlotChecks.SHUFFLE_SCOPE;
                var custodySpec = scopeSpec(RootShuffleCustodyScopePolicy.newBuilder()
                        .setMaxRecords(3072).setMaxBytes(32 * 1024 * 1024).build(), fill(25), "archive/shuffle");
                var custody = provisionScope(rootAdmin, "provision-custody", custodySpec).provisionedRoute();
                var pendingCustody = pending(rootAdmin.readScopeStatus(custodyId, deadline(10), call(deadline(10))));
                assertEquals(custody, pendingCustody.route());
                for (MetaRoute route : List.of(sourceRoute, workerRoute, coordRoute, execution, custody)) {
                    stageRecovery(rootAdmin, custodyId, route, pendingCustody.created(), anchorFence, recoveryExpiry,
                            rootTarget, maximumTarget);
                }
                adminFinal.close();
                server.stopGracefully();
                server = startRootRecover(binary, configPath, processes);
                server.awaitRelease(WAIT);
                MetaClient control = client(clients, authority, adminId, userPort, userLeafHex);
                rootAdmin = control.rootRecoveryAuthority(rootRoute, adminRev);
                assertInstanceOf(ActiveScope.class, rootAdmin.readScopeStatus(custodyId, deadline(10), call(deadline(10))));
                var service = enroll(rootAdmin, actor(HexFormat.of().parseHex(leafSha256Hex(fixture.certificate())),
                        RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SHUFFLE, "shuffle", "shuffle-1", null,
                        List.of(custodyId)), "enroll-shuffle", deadline(10));
                if (fleet) {
                    // Enroll the service alongside the real hosts. Only those hosts may create the query and anchors.
                    fleetShuffle = new ShuffleEnrollment(custody, service.appliedRevision());
                } else {
                    enroll(rootAdmin, actor(coordALeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                            "coordinator-a", "inc-one", null, List.of(COORD_SCOPE, executionScope, SOURCE_SCOPE, WORKER_SCOPE)),
                            "enroll-coord-a", deadline(10));
                    var backupEnrollment = enroll(rootAdmin, actor(coordBLeaf,
                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR, "coordinator-b", "inc-two", null,
                            List.of(COORD_SCOPE, executionScope, SOURCE_SCOPE, WORKER_SCOPE)),
                            "enroll-coord-b", deadline(10));
                    var standby = client(clients, authority, coordBId, userPort, userLeafHex);
                    var backup = readyCoordinator(standby, coordRoute, workload, "coordinator-b", "inc-two");
                    var coordinator = client(clients, authority, coordAId, userPort, userLeafHex);
                    var ready = readyCoordinator(coordinator, coordRoute, workload, "coordinator-a", "inc-one");
                    var issuerHash = HexFormat.of().parseHex(leafSha256Hex(issuerId.certificateChain()));
                    var journalHash = HexFormat.of().parseHex(leafSha256Hex(journalId.certificateChain()));
                    enroll(rootAdmin, actor(issuerHash, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER,
                            "issuer", "inc-issuer", null, List.of(SOURCE_SCOPE)), "enroll-issuer", deadline(10));
                    enroll(rootAdmin, actor(journalHash, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER,
                            "journal", "inc-journal", null, List.of(executionScope)), "enroll-journal", deadline(10));
                    var providerClient = client(clients, authority, journalId, userPort, userLeafHex);
                    var authenticationClient = client(clients, authority, issuerId, userPort, userLeafHex);
                    var journal = new LiveShuffleJournal(work, executionSpec.getExecutionOwner().getJournalProvider(),
                            sourceRoute, execution, custody, coordinator, ready, authenticationClient, providerClient,
                            standby, backupEnrollment.appliedRevision());
                    fixture.serve(userPort, custody, execution, service.appliedRevision(), journal,
                            coordinator.executionOwner(execution, ready.expectedPrivatePeerFence(), 8),
                            standby.executionOwner(execution, backup.expectedPrivatePeerFence(), 8));
                    clients.forEach(MetaClient::close);
                    clients.clear();
                    server.stopGracefully();
                    return;
                }
            }

            var workerRoles = qualifyScopedArchiveRole(rootAdmin, workerRoute, anchorFence, recoveryExpiry, adminLeaf);

            // 6. Enroll the exact Coordinator and Worker root actor identities through root recovery authority.
            List<ByteString> coordScopes = List.of(COORD_SCOPE, executionScope, SOURCE_SCOPE, WORKER_SCOPE);
            enroll(rootAdmin, actor(coordALeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                    "coordinator-a", "inc-one", null, coordScopes), "enroll-coord-a", deadline(10));
            enroll(rootAdmin, actor(coordATaskWindowLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                    "coordinator-a", "inc-one", null, List.of(executionScope)), "enroll-coord-a-task-window",
                    deadline(10));
            if (staleTaskWindowLeaf != null) {
                enroll(rootAdmin, actor(staleTaskWindowLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                        "coordinator-a", "inc-stale", null, List.of(executionScope)),
                        "enroll-coord-a-task-window-stale", deadline(10));
            }
            var coordinatorB = enroll(rootAdmin, actor(coordBLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                    "coordinator-b", "inc-two", null, coordScopes), "enroll-coord-b", deadline(10));
            enroll(rootAdmin, actor(coordBTaskWindowLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                    "coordinator-b", "inc-two", null, List.of(executionScope)), "enroll-coord-b-task-window",
                    deadline(10));
            var issuerLeaf = HexFormat.of().parseHex(leafSha256Hex(issuerId.certificateChain()));
            enroll(rootAdmin, actor(issuerLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER,
                    "issuer", "inc-issuer", null, List.of(SOURCE_SCOPE)), "enroll-issuer", deadline(10));
            var journalLeaf = HexFormat.of().parseHex(leafSha256Hex(journalId.certificateChain()));
            enroll(rootAdmin, actor(journalLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER,
                    "journal", "inc-journal", null, List.of(executionScope)), "enroll-journal", deadline(10));
            String alphaInc = "00000000-0000-0000-0000-000000000011";
            String betaInc = "00000000-0000-0000-0000-000000000012";
            String gammaInc = "00000000-0000-0000-0000-000000000013";
            String deltaInc = "00000000-0000-0000-0000-000000000014";
            String foreignInc = "00000000-0000-0000-0000-000000000015";
            String epsilonInc = "00000000-0000-0000-0000-000000000016";
            if (host.isEmpty()) {
                enroll(rootAdmin, actor(alphaLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                        "worker-alpha", alphaInc, DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-alpha", deadline(10));
            }
            var enrolledBeta = enroll(rootAdmin, actor(betaLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                    "worker-beta", betaInc, DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-beta", deadline(10));
            enroll(rootAdmin, actor(gammaLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                    "worker-gamma", gammaInc, DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-gamma", deadline(10));
            enroll(rootAdmin, actor(deltaLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                    "worker-delta", deltaInc, DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-delta", deadline(10));
            enroll(rootAdmin, actor(foreignLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                    "worker-alpha", foreignInc, FOREIGN_DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-foreign",
                    deadline(10));
            enroll(rootAdmin, actor(epsilonLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                    "worker-epsilon", epsilonInc, DOMAIN, List.of(WORKER_SCOPE)), "enroll-worker-epsilon",
                    deadline(10));

            if (host.isPresent()) {
                var enrolled = rootAdmin;
                Optional<TestTlsAuthority.Identity> catalogProvider = Optional.empty();
                if (host.orElseThrow().seed().isPresent()
                        || host.orElseThrow().participants() instanceof LiveQueryHostScenario.Recovery<?> fork
                                && fork.catalog()) {
                    var config = authority.issueForMappedEndpoint("catalog-config", "localhost", loopback);
                    var leaf = HexFormat.of().parseHex(leafSha256Hex(config.certificateChain()));
                    enroll(rootAdmin, actor(leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER,
                            "config", "inc-config", null, List.of(SOURCE_SCOPE)), "enroll-config", deadline(10));
                    if (host.orElseThrow().seed().isPresent()) {
                        var writer = client(clients, authority, coordAId, userPort, userLeafHex);
                        var registration = coordinatorRegistration("coordinator-a", "inc-one");
                        var membership = writer.coordinatorMembership(coordRoute, registration, Duration.ofSeconds(180));
                        host.orElseThrow().seed().orElseThrow().create(membership, sourceRoute, execution, writer,
                                client(clients, authority, issuerId, userPort, userLeafHex),
                                client(clients, authority, config, userPort, userLeafHex));
                    }
                    catalogProvider = Optional.of(config);
                }
                Optional<TestTlsAuthority.Identity> definition = Optional.empty();
                if (host.orElseThrow().semantic()) {
                    var semantic = authority.issueForMappedEndpoint("semantic-definition", "localhost", loopback);
                    var semanticLeaf = HexFormat.of().parseHex(leafSha256Hex(semantic.certificateChain()));
                    enroll(rootAdmin, actor(semanticLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER,
                            "semantic", "inc-semantic", null, List.of(SOURCE_SCOPE)), "enroll-semantic", deadline(10));
                    definition = Optional.of(semantic);
                }
                var workerTls = new MetaClientConfig("localhost", userPort, "localhost",
                        CLUSTER, GROUP, authority.root(),
                        alphaId.certificateChain(), alphaId.privateKey(), userLeafHex);
                Optional<TestTlsAuthority.Identity> results = Optional.empty();
                if (host.orElseThrow().qualityResults()) {
                    var result = authority.issueForMappedEndpoint("quality-result", "localhost", loopback);
                    var leaf = HexFormat.of().parseHex(leafSha256Hex(result.certificateChain()));
                    var role = RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUALITY_RESULT_PROVIDER;
                    enroll(rootAdmin, actor(leaf, role, "quality", "inc-quality", null, List.of(SOURCE_SCOPE)),
                            "enroll-quality-result", deadline(10));
                    results = Optional.of(result);
                }
                var participants = host.orElseThrow().participants();
                var worker = new LiveQueryHostScenario.WorkerDeployment(work, rootRoute, workerRoute, workerTls,
                        HexFormat.of().formatHex(alphaLeaf), ByteString.copyFrom(inventory),
                        identity -> enroll(enrolled, actor(alphaLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                                participants.workerId(), identity.getIncarnationId(), identity.getAdmissionDomainId(),
                                List.of(WORKER_SCOPE)), "enroll-worker-alpha", deadline(10)));
                var hostId = authority.issueForMappedEndpoint("query-host", "localhost", loopback);
                var hostTaskWindowId = authority.issueForMappedEndpoint("query-host-task-window", "localhost", loopback);
                var hostLeaf = HexFormat.of().parseHex(leafSha256Hex(hostId.certificateChain()));
                var hostTaskWindowLeaf = HexFormat.of().parseHex(
                        leafSha256Hex(hostTaskWindowId.certificateChain()));
                var coordinator = new MetaClientConfig("localhost", userPort, "localhost",
                        CLUSTER, GROUP, authority.root(),
                        hostId.certificateChain(), hostId.privateKey(), userLeafHex);
                var deployment = new LiveQueryHostScenario.Deployment(work, rootRoute, coordinator, issuerId, journalId,
                        hostTaskWindowId, catalogProvider, definition, results, identity -> {
                            enroll(enrolled, actor(hostLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                    identity.getCoordinatorId(), identity.getIncarnation(), null, coordScopes),
                                    "enroll-dedicated-host", deadline(10));
                            enroll(enrolled, actor(hostTaskWindowLeaf,
                                    RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                                    identity.getCoordinatorId(), identity.getIncarnation(), null,
                                    List.of(executionScope)), "enroll-dedicated-host-task-window", deadline(10));
                        });
                if (participants instanceof LiveQueryHostScenario.Fleet<T> enrolledFleet) {
                    var config = catalogProvider.orElseThrow();
                    enrolledFleet.authority().coordinatorRegistry(coordRoute);
                    if (enrolledFleet.authority().nativeRelease().isPresent()) {
                        // adminFinal may have closed during Shuffle scope bootstrap.
                        var issuer = client(clients, authority, adminId, userPort, userLeafHex);
                        var reader = client(clients, authority, coordBId, userPort, userLeafHex);
                        var registry = reader.coordinatorMembership(coordRoute,
                                coordinatorRegistration("coordinator-b", "inc-two"), Duration.ofSeconds(180));
                        enrolledFleet.authority().nativeIssuer(registry, () -> {
                            // A retired process cannot register again, even for a read-only baseline.
                            var id = authority.issueForMappedEndpoint("native-baseline", "localhost", loopback);
                            var digest = HexFormat.of().parseHex(leafSha256Hex(id.certificateChain()));
                            var replacement = coordinatorRegistration("coordinator-b", "inc-baseline");
                            enroll(enrolled, actor(digest, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                    replacement.getIdentity().getCoordinatorId(), replacement.getIdentity().getIncarnation(),
                                    null, coordScopes), "enroll-native-baseline", deadline(10));
                            return client(clients, authority, id, userPort, userLeafHex)
                                    .coordinatorMembership(coordRoute, replacement, Duration.ofSeconds(180));
                        }, (writerClient, writer, observer, baseline, step, in, out) ->
                                        LiveNativeQualification.issue(operatorKeys, sourcePolicy, issuer, adminLeaf,
                                                adminRev, rootRoute, sourceRoute, writerClient, writer, observer,
                                                baseline, step, in, out));
                    }
                    enrolledFleet.authority().lanceRules((name,original,mask,fields)->{
                        if(!"lance_physical".equals(name.catalog()) || !"default".equals(name.schema()) || !"records".equals(name.table())
                                || original.version()<=0 || (mask ? original.parent().isEmpty() : original.blobParent().isEmpty())) {
                            throw new IllegalArgumentException("Not the original F27 managed source");
                        }
                        var src=new SourcePublicationIntentCodec.SourceIdentity(name.tenant(),name.catalog(),name.schema(),name.table(),original.physicalId(),
                                original.uri(),name.catalogIncarnation(),original.generation(),name.catalogRevision(),original.storageScope());
                        var policy=new LanceProtectedRead.Specification(org.pangrova.metastore.client.codec.MetaWireCodec.encodeRoute(sourceRoute),src,
                                HexFormat.of().formatHex(original.schema().toByteArray()),Sha256Digests.sha256Hex(original.document().toByteArray()),
                                HexFormat.of().formatHex(adminLeaf),HexFormat.of().formatHex(operatorPub),original.version(),original.blobParent().isPresent(),
                                mask?original.parent().orElseThrow().fingerprint():original.blobParent().orElseThrow().fingerprint(),
                                mask?original.parent().orElseThrow().manifest().sha256():original.blobParent().orElseThrow().manifest().sha256(),name.authorizationRevision(),adminRev,
                                fields,new LanceProtectedRead.BigintOperand(fields.stream().filter(f->f.name().equals("id")).findFirst().orElseThrow().id(),"id",mask?44:101),mask?Optional.of(new LanceProtectedRead.BigintOperand(fields.stream().filter(f->f.name().equals("score")).findFirst().orElseThrow().id(),"score",0)):Optional.empty());
                        var signed=new LanceProtectedRead.Signed(policy,ByteString.copyFrom(sign(operatorKeys.getPrivate(),policy.signingBody())));
                        var until=deadline(10);return adminFinal.sourcePublicationAuthority(sourceRoute).lanceDeclarations().installProtected(signed,until,call(until));
                    });
                    // Finish the original catalog provider handshake before sending the service deployment.
                    if (fleetShuffle != null) {
                        shuffle.orElseThrow().writeDeployment(userPort, fleetShuffle.custody(), execution, fleetShuffle.revision());
                    }
                    enrolledFleet.authority().serve((name, sequence, processRole, application) -> {
                        String suffix = "fleet-" + sequence;
                        var certificate = application.isPresent() ? application.orElseThrow()
                                : authority.issueForMappedEndpoint(suffix, "localhost", loopback);
                        var leaf = HexFormat.of().parseHex(leafSha256Hex(certificate.certificateChain()));
                        var clientConfig = new MetaClientConfig("localhost", userPort, "localhost", CLUSTER, GROUP,
                                authority.root(), certificate.certificateChain(), certificate.privateKey(), userLeafHex);
                        if (processRole == LiveProcessAuthority.Role.WORKER) {
                            enrolledFleet.authority().worker(name, new LiveQueryHostScenario.WorkerDeployment(
                                    work, rootRoute, workerRoute, clientConfig, HexFormat.of().formatHex(leaf),
                                    ByteString.copyFrom(inventory), id -> enroll(enrolled, actor(leaf,
                                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER,
                                            name, id.getIncarnationId(), id.getAdmissionDomainId(),
                                            List.of(WORKER_SCOPE)), suffix, deadline(10))));
                        } else {
                            var taskWindow = authority.issueForMappedEndpoint(suffix + "-task-window", "localhost", loopback);
                            var taskWindowLeaf = HexFormat.of().parseHex(
                                    leafSha256Hex(taskWindow.certificateChain()));
                            enrolledFleet.authority().coordinator(name, new LiveQueryHostScenario.Deployment(
                                    work, rootRoute, clientConfig, issuerId, journalId, taskWindow,
                                    processRole == LiveProcessAuthority.Role.QUERY ? Optional.of(config) : Optional.empty(),
                                    Optional.empty(), processRole == LiveProcessAuthority.Role.COMBINED
                                            ? Optional.of(deployment.qualityProvider().orElseThrow()) : Optional.empty(),
                                    id -> {
                                        var coordinatorActor = enroll(enrolled, actor(leaf,
                                                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                                name, id.getIncarnation(), null, coordScopes), suffix, deadline(10));
                                        var windowActor = enroll(enrolled, actor(taskWindowLeaf,
                                                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                                                name, id.getIncarnation(), null, List.of(executionScope)),
                                                suffix + "-task-window", deadline(10));
                                        enrolledFleet.authority().nativeWriter(id, coordinatorActor, () -> {
                                            revokeActor(enrolled, windowActor, "revoke-window-" + suffix);
                                            revokeActor(enrolled, coordinatorActor, "revoke-writer-" + suffix);
                                        });
                                    }));
                        }
                    });
                    clients.forEach(MetaClient::close);
                    clients.clear();
                    server.stopGracefully();
                    return;
                }
                if (participants instanceof LiveQueryHostScenario.Recovery<T> trial) {
                    var deployments = new java.util.ArrayList<LiveQueryHostScenario.Deployment>();
                    for (var name : List.of("query-observer", "query-successor")) {
                        var certificate = authority.issueForMappedEndpoint(name, "localhost", loopback);
                        var taskWindow = authority.issueForMappedEndpoint(name + "-task-window", "localhost", loopback);
                        var digest = HexFormat.of().parseHex(leafSha256Hex(certificate.certificateChain()));
                        var taskWindowLeaf = HexFormat.of().parseHex(
                                leafSha256Hex(taskWindow.certificateChain()));
                        var clientConfig = new MetaClientConfig("localhost", userPort, "localhost", CLUSTER, GROUP,
                                authority.root(), certificate.certificateChain(), certificate.privateKey(), userLeafHex);
                        deployments.add(new LiveQueryHostScenario.Deployment(work, rootRoute, clientConfig,
                                issuerId, journalId, taskWindow, catalogProvider, definition, results,
                                identity -> {
                                    enroll(enrolled, actor(digest,
                                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                            identity.getCoordinatorId(), identity.getIncarnation(), null, coordScopes),
                                            "enroll-" + name, deadline(10));
                                    enroll(enrolled, actor(taskWindowLeaf,
                                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                                            identity.getCoordinatorId(), identity.getIncarnation(), null,
                                            List.of(executionScope)), "enroll-" + name + "-task-window", deadline(10));
                                }));
                    }
                    trial.verify().run(deployment, deployments.get(0), deployments.get(1));
                    clients.forEach(MetaClient::close);
                    clients.clear();
                    server.stopGracefully();
                    return;
                }
                if (participants instanceof LiveQueryHostScenario.Peers<T> peers) {
                    var ingress = authority.issueForMappedEndpoint("query-ingress", "localhost", loopback);
                    var ingressTaskWindow = authority.issueForMappedEndpoint("query-ingress-task-window",
                            "localhost", loopback);
                    var leaf = HexFormat.of().parseHex(leafSha256Hex(ingress.certificateChain()));
                    var ingressTaskWindowLeaf = HexFormat.of().parseHex(
                            leafSha256Hex(ingressTaskWindow.certificateChain()));
                    var peer = new MetaClientConfig("localhost", userPort, "localhost", CLUSTER, GROUP,
                            authority.root(), ingress.certificateChain(), ingress.privateKey(), userLeafHex);
                    peers.verify().run(deployment, new LiveQueryHostScenario.Deployment(work, rootRoute, peer,
                            issuerId, journalId, ingressTaskWindow, catalogProvider, definition, results,
                            identity -> {
                                enroll(enrolled, actor(leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                        identity.getCoordinatorId(), identity.getIncarnation(), null, coordScopes),
                                        "enroll-query-ingress", deadline(10));
                                enroll(enrolled, actor(ingressTaskWindowLeaf,
                                        RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                                        identity.getCoordinatorId(), identity.getIncarnation(), null,
                                        List.of(executionScope)), "enroll-query-ingress-task-window", deadline(10));
                            }), coordRoute);
                    clients.forEach(MetaClient::close);
                    clients.clear();
                    server.stopGracefully();
                    return;
                }
                if (participants instanceof LiveQueryHostScenario.Lifecycle<T> lifecycle) {
                    lifecycle.verify().run(deployment, worker);
                    clients.forEach(MetaClient::close);
                    clients.clear();
                    server.stopGracefully();
                    return;
                }
                var query = (LiveQueryHostScenario.Query<T>) participants;
                LiveMetaServerProcess restarted;
                try (var running = query.worker().start(worker)) {
                    assertNotNull(running);
                    var live = query.host().start(deployment);
                    var original = live.observe(deployment, coordRoute, sourceRoute, execution, deadline(10));
                    assertArrayEquals(hostLeaf, original.certificate().toByteArray());
                    adminFinal.close();
                    server.stopGracefully();
                    restarted = LiveMetaServerProcess.start(binary, List.of("serve",
                            configPath.toString(), hex(GROUP), hex(PROCESS)));
                    processes.add(restarted);
                    restarted.awaitListenerReady(Duration.ofSeconds(30));
                    assertEquals(original, live.observe(deployment, coordRoute, sourceRoute, execution, deadline(10)));

                    if (host.orElseThrow().seed().isPresent()) {
                        var audit = client(clients, authority, coordBId, userPort, userLeafHex);
                        var registration = coordinatorRegistration("coordinator-b", "inc-two");
                        var reader = audit.coordinatorMembership(coordRoute, registration, Duration.ofSeconds(180));
                        var authorityAfterRestart = client(clients, authority, adminId, userPort, userLeafHex)
                                .rootRecoveryAuthority(rootRoute, adminRev);
                        host.orElseThrow().seed().orElseThrow().verifyRestart(reader, audit, sourceRoute,
                                () -> revokeActor(authorityAfterRestart, coordinatorB, "revoke-quality-reader"));
                    }

                    var readerId = authority.issueForMappedEndpoint("query-reader", "localhost", loopback);
                    var readerTaskWindow = authority.issueForMappedEndpoint("query-reader-task-window",
                            "localhost", loopback);
                    var readerLeaf = HexFormat.of().parseHex(leafSha256Hex(readerId.certificateChain()));
                    var readerTaskWindowLeaf = HexFormat.of().parseHex(
                            leafSha256Hex(readerTaskWindow.certificateChain()));
                    assertFalse(java.util.Arrays.equals(hostLeaf, readerLeaf));
                    var reader = new MetaClientConfig("localhost", userPort, "localhost",
                            CLUSTER, GROUP, authority.root(),
                            readerId.certificateChain(), readerId.privateKey(), userLeafHex);
                    var admin = client(clients, authority, adminId, userPort, userLeafHex)
                            .rootRecoveryAuthority(rootRoute, adminRev);
                    live.history().verify(new LiveQueryHostScenario.Deployment(work, rootRoute, reader, issuerId, journalId,
                            readerTaskWindow, Optional.empty(), Optional.empty(), Optional.empty(),
                            identity -> {
                                enroll(admin, actor(readerLeaf,
                                        RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                                        identity.getCoordinatorId(), identity.getIncarnation(), null, coordScopes),
                                        "enroll-history-reader", deadline(10));
                                enroll(admin, actor(readerTaskWindowLeaf,
                                        RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                                        identity.getCoordinatorId(), identity.getIncarnation(), null,
                                        List.of(executionScope)), "enroll-history-reader-task-window", deadline(10));
                            }), original.journal());
                }
                // The reader and Worker have exited. Close the remaining seed, observer and
                // enrollment channels before terminating the last owner of the authority.
                clients.forEach(MetaClient::close);
                clients.clear();
                var postPublication = host.orElseThrow().seed()
                        .filter(LiveQueryHostScenario.CatalogSeed::restartAfterPublication);
                if (postPublication.isPresent()) {
                    restarted = restartRegistryServer(binary, configPath, processes, restarted);
                    var postId = authority.issueForMappedEndpoint("post-publication", "localhost", loopback);
                    var postTaskWindow = authority.issueForMappedEndpoint("post-publication-task-window",
                            "localhost", loopback);
                    var leaf = HexFormat.of().parseHex(leafSha256Hex(postId.certificateChain()));
                    var postTaskWindowLeaf = HexFormat.of().parseHex(
                            leafSha256Hex(postTaskWindow.certificateChain()));
                    var admin = client(clients, authority, adminId, userPort, userLeafHex)
                            .rootRecoveryAuthority(rootRoute, adminRev);
                    var reader = enroll(admin, actor(leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                            "publication-reader", "inc-read", null, coordScopes), "enroll-publication", deadline(10));
                    enroll(admin, actor(postTaskWindowLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                            "publication-reader", "inc-read", null, List.of(executionScope)),
                            "enroll-publication-task-window", deadline(10));
                    var verifier = client(clients, authority, postId, userPort, userLeafHex);
                    var registration = coordinatorRegistration("publication-reader", "inc-read");
                    var session = verifier.coordinatorMembership(coordRoute, registration, Duration.ofSeconds(180));
                    postPublication.orElseThrow().verifyRestart(session, verifier, sourceRoute,
                            () -> revokeActor(admin, reader, "revoke-publication"));
                    clients.forEach(MetaClient::close);
                    clients.clear();
                }
                restarted.stopGracefully();
                return;
            }

            // 7. Ready Coordinators require real catalog baseline read + MarkReady; Workers Register -> MarkReady.
            MetaClient coordAClient = client(clients, authority, coordAId, userPort, userLeafHex);
            MetaClient coordBClient = client(clients, authority, coordBId, userPort, userLeafHex);
            MetaClient coordATaskWindowClient = client(clients, authority, coordATaskWindowId, userPort, userLeafHex);
            MetaClient coordBTaskWindowClient = client(clients, authority, coordBTaskWindowId, userPort, userLeafHex);
            MetaClient alphaClient = client(clients, authority, alphaId, userPort, userLeafHex);
            MetaClient betaClient = client(clients, authority, betaId, userPort, userLeafHex);
            MetaClient gammaClient = client(clients, authority, gammaId, userPort, userLeafHex);
            MetaClient deltaClient = client(clients, authority, deltaId, userPort, userLeafHex);
            MetaClient foreignClient = client(clients, authority, foreignId, userPort, userLeafHex);

            var catalogId = authority.issueForMappedEndpoint("catalog-config", "localhost", loopback);
            var catalogLeaf = HexFormat.of().parseHex(leafSha256Hex(catalogId.certificateChain()));
            enroll(rootAdmin, actor(catalogLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER,
                    "config", "inc-config", null, List.of(SOURCE_SCOPE)), "enroll-config", deadline(10));
            var configClient = client(clients, authority, catalogId, userPort, userLeafHex);
            var coordSessionA = readyCoordinator(coordAClient, coordRoute, workload, "coordinator-a", "inc-one");
            var coordinatorTls = new MetaClientConfig("localhost", userPort, "localhost",
                    CLUSTER, GROUP, authority.root(),
                    coordAId.certificateChain(), coordAId.privateKey(), userLeafHex);
            var issuerClient = client(clients, authority, issuerId, userPort, userLeafHex);
            var journalClient = client(clients, authority, journalId, userPort, userLeafHex);
            LiveJournalQualification.requireReleasedProvider(execution, journalClient, journalLeaf, adminFinal);
            Duration hardLease = Duration.ofSeconds(180);
            if (workload == Scenario.TASK_WINDOW) {
                var fence = coordSessionA.expectedPrivatePeerFence();
                LiveTaskWindowRecovery.verify(execution, coordAClient, coordATaskWindowClient, alphaClient, fence);
                var probe = new org.pangrova.metastore.client.task.ExternalWriteReservation(
                        "interop-task-window-auth", ByteString.copyFromUtf8("identity-window"), 1, 1L,
                        ByteString.copyFrom(fill(31)), 0, "identity-task", 1,
                        ByteString.copyFrom(fill(32)).substring(0, 16));
                var allowed = coordATaskWindowClient.executionOwner(execution, fence, 8).taskWindows()
                        .prepare(probe, ByteString.copyFromUtf8("identity-probe"),
                                ByteString.copyFrom(fill(33)).substring(0, 16), 1, deadline(5));
                assertInstanceOf(TaskWindowRecovery.Absent.class, allowed, allowed::toString);
                var ordinary = coordAClient.executionOwner(execution, fence, 8).taskWindows()
                        .prepare(probe, ByteString.copyFromUtf8("identity-probe"),
                                ByteString.copyFrom(fill(33)).substring(0, 16), 1, deadline(5));
                assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED,
                        assertInstanceOf(TaskWindowRecovery.Unavailable.class, ordinary, ordinary::toString).reason());
                var stale = client(clients, authority, staleTaskWindowId, userPort, userLeafHex)
                        .executionOwner(execution, fence, 8).taskWindows()
                        .prepare(probe, ByteString.copyFromUtf8("identity-probe"),
                                ByteString.copyFrom(fill(33)).substring(0, 16), 1, deadline(5));
                assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED,
                        assertInstanceOf(TaskWindowRecovery.Unavailable.class, stale, stale::toString).reason());
                clients.forEach(MetaClient::close);
                clients.clear();
                server.stopGracefully();
                return;
            }
            if (workload == Scenario.LANCE_APPEND) {
                // Original writes require a Ready worker advertising the TLS copy endpoint.
                var writer = workerRegistration("worker-alpha", DOMAIN, alphaInc, inventory)
                        .setCopyTlsPort(8093).build();
                var alpha = alphaClient.workerMembership(workerRoute, writer, hardLease);
                alpha.register(Optional.empty(), deadline(10));
                assertEquals(WorkerLifecycle.WORKER_READY, alpha.markReady(deadline(10)).getLifecycle());
                LiveLanceSourceQualification.install(adminFinal, sourceRoute, sourcePolicy, sourceKeys, adminLeaf,
                        adminRev, Sha256Digests.sha256().digest(inventory));
                LiveLanceTaskRegistration.verify(work, sourceRoute, execution, coordAClient, coordSessionA,
                        issuerClient, alphaClient, alpha.current().orElseThrow());
                checkpointWorkerRoles(rootAdmin, workerRoute, rootTarget, workerRoles);
                for (var active : clients) {
                    active.close();
                }
                server.stopGracefully();
                return;
            }
            var coordSessionB = readyCoordinator(coordBClient, coordRoute, workload, "coordinator-b", "inc-two");
            if (workload == Scenario.PLACEMENT) {
                var alpha = workerSession(alphaClient, workerRoute, "worker-alpha", DOMAIN, alphaInc,
                        hardLease, inventory, true);
                try (var active = watchReader(coordAClient, workerRoute);
                        var standby = watchReader(coordBClient, workerRoute)) {
                    assertEquals(List.of("worker-alpha"), readyWorkers(active.resync(deadline(10))));
                    LiveWorkerRegistryAuthority.telemetry(alphaClient, workerRoute, active);
                    alpha.renew(deadline(10));
                    var beta = workerSession(betaClient, workerRoute, "worker-beta", DOMAIN, betaInc,
                            hardLease, inventory, true);
                    var both = active.follow(deadline(10));
                    assertEquals(List.of("worker-alpha", "worker-beta"), readyWorkers(both));
                    assertEquals(both.members(), standby.resync(deadline(10)).members());
                    alpha.beginDrain(deadline(10));
                    alpha.unregister(deadline(10));
                    assertEquals(List.of("worker-beta"), readyWorkers(active.follow(deadline(10))));
                    assertEquals(List.of("worker-beta"), readyWorkers(standby.resync(deadline(10))));
                    beta.beginDrain(deadline(10));
                    beta.unregister(deadline(10));
                    assertTrue(readyWorkers(active.follow(deadline(10))).isEmpty());
                    LiveWorkerRegistryAuthority.registerTwice(gammaClient, workerRoute,
                            workerRegistration("worker-gamma", DOMAIN, gammaInc, inventory).build());
                    assertEquals(1, standby.resync(deadline(10)).members().values().stream()
                            .filter(member -> member.workerId().equals("worker-gamma")).count());
                    var shortLived = workerSession(deltaClient, workerRoute, "worker-delta", DOMAIN, deltaInc,
                            Duration.ofMillis(500), inventory, true);
                    var grant = shortLived.current().orElseThrow();
                    var expiry = MetaWireCodec.decodeInstant(grant.getCommittedExpiresAt());
                    long remaining = Duration.between(Instant.now(), expiry).toNanos();
                    assertTrue(remaining > 0);
                    assertFalse(new CountDownLatch(1).await(remaining + Duration.ofMillis(20).toNanos(),
                            TimeUnit.NANOSECONDS));
                    var expired = active.point("worker-delta", grant.getFence(), null, deadline(10));
                    assertTrue(expired.hasObservation() && expired.getObservation().hasFenced());
                    assertFalse(shortLived.admissionOpen());
                }
                clients.forEach(MetaClient::close);
                clients.clear();
                server.stopGracefully();
                return;
            }
            if (election.isPresent()) {
                var alpha = workerSession(alphaClient, workerRoute, "worker-alpha", DOMAIN, alphaInc, hardLease,
                        inventory, true);
                workerSession(betaClient, workerRoute, "worker-beta", DOMAIN, betaInc, hardLease, inventory, true);
                workerSession(gammaClient, workerRoute, "worker-gamma", DOMAIN, gammaInc, hardLease, inventory, true);
                Snapshot finalRoster;
                try (var active = watchReader(coordAClient, workerRoute);
                        var standby = watchReader(coordBClient, workerRoute)) {
                    var initial = active.resync(deadline(10));
                    assertEquals(List.of("worker-alpha", "worker-beta", "worker-gamma"), readyWorkers(initial));
                    assertTrue(standby.selected().isEmpty());
                    election.orElseThrow().lease().verify(
                            coordAClient.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                            coordSessionA,
                            coordBClient.executionOwner(execution, coordSessionB.expectedPrivatePeerFence(), 8),
                            coordSessionB, () -> {
                                assertEquals(initial.members(), standby.resync(deadline(10)).members());
                                var first = coordSessionA.expectedPrivatePeerFence();
                                var second = coordSessionB.expectedPrivatePeerFence().getIdentity();
                                var limit = deadline(10);
                                var endpoint = coordAClient.coordinatorMembershipClient(coordRoute, first.getIdentity())
                                        .readEndpoint(first, new org.pangrova.execution.api.ownership.ExecutionProcess(
                                                second.getCoordinatorId(), second.getIncarnation()), limit, call(limit));
                                assertEquals("coordinator-b", endpoint.owner().coordinatorId());
                                assertEquals("inc-two", endpoint.owner().incarnation());
                                assertEquals("coordinator-b.coordinator.example", endpoint.owner().host());
                                assertEquals(8080, endpoint.owner().port());
                            });
                    workerSession(deltaClient, workerRoute, "worker-delta", DOMAIN, deltaInc, hardLease,
                            inventory, true);
                    assertEquals(List.of("worker-alpha", "worker-beta", "worker-delta", "worker-gamma"),
                            readyWorkers(standby.resync(deadline(10))));
                    alpha.beginDrain(deadline(10));
                    assertFalse(alpha.admissionOpen());
                    alpha.unregister(deadline(10));
                    assertFalse(alpha.admissionOpen());
                    finalRoster = standby.resync(deadline(10));
                    assertEquals(List.of("worker-beta", "worker-delta", "worker-gamma"), readyWorkers(finalRoster));
                }
                System.out.println("PASS successor discovered three exact Workers, scaled to four and drained one");
                var closed = LiveQueryJournal.verifyQuality(work,
                        executionSpec.getExecutionOwner().getJournalProvider(), sourceRoute, execution,
                        coordAClient, coordSessionA, issuerClient, journalClient);
                var pending = election.orElseThrow().turnover().verify(coordRoute, sourceRoute, execution,
                        coordAClient, coordATaskWindowClient, coordSessionA, coordBClient, coordSessionB,
                        issuerClient, journalClient, closed.scheduled().next());
                try (var beforeStop = watchReader(coordBClient, workerRoute)) {
                    assertEquals(finalRoster.members(), beforeStop.resync(deadline(10)).members());
                    for (var active : clients) active.close();
                    var disconnected = assertThrows(IllegalStateException.class,
                            () -> beforeStop.resync(deadline(10)));
                    assertTrue(disconnected.getMessage().contains("Meta endpoint is closed"));
                    assertTrue(beforeStop.selected().isEmpty());
                }
                var restarted = restartRegistryServer(binary, configPath, processes, server);
                var promoted = client(clients, authority, coordBId, userPort, userLeafHex);
                try (var recovered = watchReader(promoted, workerRoute)) {
                    assertTrue(recovered.selected().isEmpty());
                    assertEquals(finalRoster.members(), recovered.resync(deadline(10)).members());
                    var joined = client(clients, authority, epsilonId, userPort, userLeafHex);
                    workerSession(joined, workerRoute, "worker-epsilon", DOMAIN, epsilonInc, hardLease,
                            inventory, true);
                    assertEquals(List.of("worker-beta", "worker-delta", "worker-epsilon", "worker-gamma"),
                            readyWorkers(recovered.resync(deadline(10))));
                }
                System.out.println("PASS disconnected discovery fenced, exact roster and new join after Rust restart");
                var auditClient = client(clients, authority, coordAId, userPort, userLeafHex);
                var signer = client(clients, authority, issuerId, userPort, userLeafHex);
                var custody = client(clients, authority, journalId, userPort, userLeafHex);
                closed.verifyRestart(sourceRoute, execution, auditClient, signer, custody);
                pending.verify(auditClient, signer, custody);
                restarted.stopGracefully();
                return;
            }
            LiveCoordinatorAuthority.verifyReady(alphaClient, coordRoute, coordSessionA);
            LiveCoordinatorAuthority.verifyForeignInstallation(coordBClient, coordRoute,
                    coordSessionB.expectedPrivatePeerFence(), coordSessionA);
            var tenantMembership = LiveTenantMembership.verify(coordAClient.sourceCatalogAuthority(sourceRoute));
            if (workload == Scenario.READ_TASK) {
                var alpha = workerSession(alphaClient, workerRoute, "worker-alpha", DOMAIN, alphaInc, hardLease,
                        inventory, true);
                var beta = workerSession(betaClient, workerRoute, "worker-beta", DOMAIN, betaInc, hardLease,
                        inventory, true).current().orElseThrow();
                LiveWorkerAuthority.verifyScope(rootAdmin, alphaClient.rootRecoveryAuthority(rootRoute, adminRev),
                        workerRoute);
                var revoker = rootAdmin;
                var task = LiveReadTask.create(rootRoute, workerRoute, execution, alpha, alphaClient, betaClient,
                        beta, () -> LiveWorkerAuthority.verifyPeers(coordAClient,
                                coordSessionA.expectedPrivatePeerFence(), workerRoute, beta, betaLeaf, alphaLeaf,
                                () -> revokeActor(revoker, enrolledBeta, "revoke-worker-beta")), coordinatorTls);
                LiveQueryJournal.verify(work, executionSpec.getExecutionOwner().getJournalProvider(),
                        sourceRoute, execution, coordAClient, coordATaskWindowClient, coordSessionA,
                        issuerClient, journalClient, Optional.of(task));
                LiveCurrentAnchor.verify(execution, coordAClient, alphaClient,
                        coordAClient.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                        coordBClient.executionOwner(execution, coordSessionB.expectedPrivatePeerFence(), 8));
                LiveWorkerAuthority.verifyReceipt(alphaClient, workerRoute, alpha.current().orElseThrow(), hardLease);
                checkpointWorkerRoles(rootAdmin, workerRoute, rootTarget, workerRoles);
                for (var active : clients) {
                    active.close();
                }
                server.stopGracefully();
                return;
            }
            if (workload == Scenario.WATCH) {
                var maintenance = LiveMaintenanceTerm.verify(
                        coordAClient.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                        coordBClient.executionOwner(execution, coordSessionB.expectedPrivatePeerFence(), 8));
                var journal = LiveQueryJournal.verify(work, executionSpec.getExecutionOwner().getJournalProvider(),
                        sourceRoute, execution, coordAClient, coordATaskWindowClient, coordSessionA,
                        issuerClient, journalClient, Optional.empty());
                // A successful retirement must release the only tenant-a slot to the next query.
                LiveTenantCapacity.verify(
                        coordAClient.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                        coordBClient.executionOwner(execution, coordSessionB.expectedPrivatePeerFence(), 8),
                        coordinatorTls, execution);
                // Keep the original window probe before Worker registration. Its execution is independent
                // of the journal and catalog scenarios and uses the same Ready Coordinator and raw Worker TLS.
                var window = LiveTaskWindowRecovery.verify(execution, coordAClient, coordATaskWindowClient,
                        alphaClient, coordSessionA.expectedPrivatePeerFence());
                var lease = Duration.ofSeconds(180);
                var alpha = workerSession(alphaClient, workerRoute, "worker-alpha", DOMAIN, alphaInc, lease,
                        inventory, true);
                try (var lagging = watchReader(coordAClient, workerRoute);
                        var current = watchReader(coordAClient, workerRoute);
                        var retiring = watchReader(coordBClient, workerRoute)) {
                    var before = lagging.resync(deadline(15));
                    workerSession(betaClient, workerRoute, "worker-beta", DOMAIN, betaInc, lease, inventory, true);
                    workerSession(gammaClient, workerRoute, "worker-gamma", DOMAIN, gammaInc, lease, inventory, true);
                    requireWatchPage(coordAClient, workerRoute, before, 4);
                    // Three Register + Ready pairs overtake the signed five-event history.
                    workerSession(deltaClient, workerRoute, "worker-delta", DOMAIN, deltaInc, lease, inventory, true);
                    var restored = requireCompactedRelist(coordAClient, workerRoute, lagging, before);
                    assertEquals(restored.members(), current.resync(deadline(15)).members());
                    var renewed = alpha.renew(deadline(10));
                    var resumed = lagging.follow(deadline(15));
                    assertEquals(restored.cursor().after().orElseThrow().sequence() + 1,
                            resumed.cursor().after().orElseThrow().sequence());
                    var member = resumed.members().get("worker-alpha");
                    assertEquals(renewed.getRevision(), member.lease().revision());
                    assertEquals(restored.members().get("worker-alpha").registration(), member.registration());
                    assertEquals(resumed.members(), current.resync(deadline(15)).members());

                    var ready = retiring.resync(deadline(15));
                    requireWatchPage(coordBClient, workerRoute, ready, 0);
                    var end = deadline(15);
                    var prior = lagging.resync(end);
                    requireRetiredReaderDenied(coordBClient, workerRoute, retiring, ready, coordSessionB);
                    // A real Coordinator transition advances the log without changing any Worker event.
                    var later = current.resync(end);
                    assertTrue(Long.compareUnsigned(later.cut().applied().index(), prior.cut().applied().index()) > 0);
                    alignWorkerViews(prior, later, lagging::resync, current, end);
                    assertEquals(lagging.selected().orElseThrow().cut().applied(),
                            current.selected().orElseThrow().cut().applied());
                }
                var checkpoint = checkpointWorkerRoles(rootAdmin, workerRoute, rootTarget, workerRoles);
                for (var active : clients) {
                    active.close();
                }
                var restarted = restartRegistryServer(binary, configPath, processes, server);
                var adminAfter = client(clients, authority, adminId, userPort, userLeafHex);
                requireRestartedRoles(adminAfter.rootRecoveryAuthority(rootRoute, adminRev), workerRoute, checkpoint);
                var coordAfter = client(clients, authority, coordAId, userPort, userLeafHex);
                var taskWindowAfter = client(clients, authority, coordATaskWindowId, userPort, userLeafHex);
                var issuerAfter = client(clients, authority, issuerId, userPort, userLeafHex);
                var journalAfter = client(clients, authority, journalId, userPort, userLeafHex);
                journal.requirePersisted(coordAfter.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                        issuerAfter, journalAfter);
                LiveTenantCapacity.requirePersisted(
                        coordAfter.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8));
                window.requirePersisted(
                        coordAfter.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8),
                        taskWindowAfter.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8));
                maintenance.requirePersisted(
                        coordAfter.executionOwner(execution, coordSessionA.expectedPrivatePeerFence(), 8));
                restarted.stopGracefully();
                return;
            }
            journalClient.close();
            var change = LiveCatalogChange.publish(work, sourceRoute, execution, coordAClient, coordSessionA,
                    issuerClient, configClient, coordBClient, coordSessionB);
            configClient.close();
            var alpha = workerSession(alphaClient, workerRoute, "worker-alpha", DOMAIN, alphaInc, hardLease,
                    inventory, true);
            var beta = workerSession(betaClient, workerRoute, "worker-beta", DOMAIN, betaInc, hardLease,
                    inventory, true);
            var gamma = workerSession(gammaClient, workerRoute, "worker-gamma", DOMAIN, gammaInc, hardLease,
                    inventory, true);
            assertEquals(workerRoute, coordAClient.resolveScopeRoute(rootRoute, WORKER_SCOPE, deadline(10)));
            assertEquals(coordRoute, coordAClient.resolveScopeRoute(rootRoute, COORD_SCOPE, deadline(10)));
            verifyOriginalTaskSelectorIngress(coordAClient, alphaClient, sourceRoute);
            var closedSession = LiveSqlSession.verify(issuerClient.sourceIssuerAuthority(sourceRoute));
            issuerClient.close();
            var publications = LiveManagedIcebergCatalog.verify(coordAClient, alphaClient, sourceRoute, coordinatorTls);

            // 8. Fixed-cut paged List + Watch cursor/events, multiple clients, bounded ack, denials and restart.
            ListWorkersRequest freshList = freshList(workerRoute, deadline(15), 1);
            List<String> listed = new ArrayList<>();
            List<Long> pageApplied = new ArrayList<>();
            WorkerWatchCursor listCursor;
            try (RegistryListSession session = coordAClient.listWorkers(workerRoute, freshList, 16)) {
                int pages = 0;
                ListWorkersRequest firstContinuation = null;
                while (true) {
                    ListWorkersResponse response = session.nextPage();
                    assertTrue(response.hasPage(), "List page expected: " + response);
                    var page = response.getPage();
                    assertTrue(page.getMembersCount() <= 1);
                    assertEquals(MetaWireCodec.encodeRoute(workerRoute), page.getCut().getRoute());
                    pageApplied.add(page.getCut().getApplied().getIndex());
                    for (WorkerMemberObservation member : page.getMembersList()) {
                        listed.add(member.getRegistration().getIdentity().getWorkerId());
                        assertTrue(member.hasLease() && member.getLease().getLifecycle() == WorkerLifecycle.WORKER_READY);
                    }
                    pages++;
                    if (page.hasCompleteWatchCursor()) {
                        listCursor = page.getCompleteWatchCursor();
                        assertEquals(page.getCut().getApplied(), listCursor.getApplied());
                        assertFalse(listCursor.getSealedToken().isEmpty());
                        break;
                    }
                    assertTrue(page.hasNextPageToken() && !page.getNextPageToken().isEmpty());
                    if (firstContinuation == null) {
                        firstContinuation = freshList.toBuilder().setPageToken(page.getNextPageToken()).build();
                    }
                }
                assertEquals(3, pages, "fixed-cut List must page three committed Workers");
                // Canonical registration keys frame the Worker ID with its big-endian length first.
                assertEquals(List.of("worker-beta", "worker-alpha", "worker-gamma"), listed);
                assertEquals(1, pageApplied.stream().distinct().count(), "all List pages share one fixed cut");
                assertNotNull(firstContinuation);
                assertTrue(continueList(coordAClient, firstContinuation).hasResyncRequired(),
                        "A consumed List token must not be reusable on its original route");
            }
            // A stale route is a separate rejection from a consumed page token.
            ListWorkersResponse staleRouteResponse = listOnce(coordAClient, staleRoute(workerRoute), deadline(10));
            assertTrue(staleRouteResponse.hasResyncRequired(), "stale route List must resync: " + staleRouteResponse);
            // Worker mTLS identity is not a Coordinator for List/Watch or another Worker point read.
            ListWorkersResponse deniedList = listOnce(alphaClient, workerRoute, deadline(10));
            assertTrue(deniedList.hasUnavailable());
            assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, deniedList.getUnavailable().getReason());
            var deniedPoint = alphaClient.getWorker(workerRoute, GetWorkerRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(workerRoute)).setWorkerId("worker-beta")
                    .setAbsoluteDeadline(at(deadline(10))).build());
            assertTrue(deniedPoint.hasUnavailable());
            assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, deniedPoint.getUnavailable().getReason());
            // Foreign admission-domain Worker with the same logical id cannot read the member row.
            var foreignSelf = foreignClient.getWorker(workerRoute, GetWorkerRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(workerRoute)).setWorkerId("worker-alpha")
                    .setAbsoluteDeadline(at(deadline(10))).build());
            assertTrue(foreignSelf.hasUnavailable());
            assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, foreignSelf.getUnavailable().getReason());
            // Exact Worker self-read succeeds for its own live member without granting List/Watch.
            var exactSelf = alphaClient.getWorker(workerRoute, GetWorkerRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(workerRoute)).setWorkerId("worker-alpha")
                    .setAbsoluteDeadline(at(deadline(10))).build());
            assertTrue(exactSelf.hasObservation() && exactSelf.getObservation().hasMember());
            var selfMember = exactSelf.getObservation().getMember();
            assertTrue(selfMember.getTransportFenced() == false);
            assertEquals(WorkerLifecycle.WORKER_READY, selfMember.getLease().getLifecycle());

            // Two selected clients at the same fixed revision publish one exact roster.
            var discoveryA = coordAClient.registryDiscovery(workerRoute, 1, MAX_PAGE_BYTES, 16,
                    4 * 1024 * 1024, Duration.ofSeconds(30));
            var discoveryB = coordBClient.registryDiscovery(workerRoute, 1, MAX_PAGE_BYTES, 16,
                    4 * 1024 * 1024, Duration.ofSeconds(30));
            Instant listEnd = deadline(15);
            var firstA = discoveryA.resync(listEnd);
            var firstB = discoveryB.resync(listEnd);
            alignWorkerViews(firstA, firstB, discoveryA::resync, discoveryB, listEnd);
            Snapshot snapA = discoveryA.selected().orElseThrow();
            Snapshot snapB = discoveryB.selected().orElseThrow();
            assertEquals(snapA.cut().applied(), snapB.cut().applied());
            assertEquals(snapA.members(), snapB.members());
            assertEquals(List.of("worker-alpha", "worker-beta", "worker-gamma"),
                    snapA.members().keySet().stream().sorted().toList());
            assertTrue(snapA.members().get("worker-alpha").lease().lifecycle()
                    == WorkerRegistryWatchProjection.Lifecycle.READY);

            // New committed static + lease events after the list cut: register delta, renew alpha twice.
            var delta = workerSession(deltaClient, workerRoute, "worker-delta", DOMAIN, deltaInc, hardLease,
                    inventory, true);
            alpha.renew(deadline(10));
            alpha.renew(deadline(10));
            Instant watchEnd = deadline(15);
            Snapshot watchedA = discoveryA.follow(watchEnd);
            assertEquals(4, watchedA.members().size());
            assertTrue(watchedA.members().containsKey("worker-delta"));
            assertEquals(WorkerRegistryWatchProjection.Lifecycle.READY,
                    watchedA.members().get("worker-delta").lease().lifecycle());
            assertTrue(watchedA.cut().applied().index() > snapA.cut().applied().index());
            // Second client still holds its old fixed revision until an explicit fresh List.
            assertEquals(snapB.cut(), discoveryB.selected().orElseThrow().cut());
            assertEquals(3, discoveryB.selected().orElseThrow().members().size());
            var listedB = discoveryB.resync(watchEnd);
            alignWorkerViews(watchedA, listedB, discoveryA::follow, discoveryB, watchEnd);
            Snapshot reconciledB = discoveryB.selected().orElseThrow();
            assertEquals(discoveryA.selected().orElseThrow().cut().applied(), reconciledB.cut().applied());
            assertEquals(watchedA.members(), reconciledB.members());

            // Bounded slow-watch: one event per page, unacknowledged page cannot advance, ack then disconnect/resume.
            beta.renew(deadline(10));
            gamma.renew(deadline(10));
            WorkerWatchCursor cursorBeforeSlow = toWireCursor(reconciledB.cursor());
            WorkerWatchCursor afterFirstPage;
            long firstSequence;
            try (RegistryWatchSession slow = coordBClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(15), cursorBeforeSlow, 1))) {
                WatchWorkersResponse first = slow.nextPage();
                assertTrue(first.hasPage(), "Watch page expected: " + first);
                WorkerWatchPage page = first.getPage();
                assertEquals(1, page.getEventsCount());
                assertTrue(page.getHasMore());
                firstSequence = page.getEvents(0).getPosition().getSequence();
                assertThrows(IllegalStateException.class, slow::nextPage,
                        "next page before exact acknowledgement must fail closed");
                slow.acknowledge(page.getNext());
                afterFirstPage = slow.lastApplied();
                assertEquals(page.getNext(), afterFirstPage);
            }
            // Reconnect from the last acknowledged cursor after disconnect; consume remaining event without a gap.
            try (RegistryWatchSession resumed = coordBClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(15), afterFirstPage, 1))) {
                WatchWorkersResponse next = resumed.nextPage();
                assertTrue(next.hasPage(), "resumed Watch page expected: " + next);
                WorkerWatchPage page = next.getPage();
                assertEquals(1, page.getEventsCount());
                assertEquals(firstSequence + 1, page.getEvents(0).getPosition().getSequence());
                assertFalse(page.getHasMore());
                resumed.acknowledge(page.getNext());
                assertEquals(page.getNext(), resumed.lastApplied());
            }
            // Tampered sealed cursor fails closed with ResyncRequired, never parsed as authority.
            WorkerWatchCursor tampered = tamper(afterFirstPage);
            try (RegistryWatchSession bad = coordBClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(10), tampered, 1))) {
                WatchWorkersResponse response = bad.nextPage();
                assertTrue(response.hasResyncRequired(), "tampered cursor must resync: " + response);
            }
            // Worker TLS Watch is denied, not a cursor or read grant.
            try (RegistryWatchSession deniedWatch = alphaClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(10), afterFirstPage, 1))) {
                WatchWorkersResponse response = deniedWatch.nextPage();
                assertTrue(response.hasUnavailable());
                assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, response.getUnavailable().getReason());
            }
            // Watch is advisory: strong point read still enforces exact current fence; stale fence mutation is rejected.
            Snapshot caughtUp = discoveryA.resync(deadline(15));
            String alphaFenceId = caughtUp.members().get("worker-alpha").lease().fence().identity().workerId();
            assertEquals("worker-alpha", alphaFenceId);
            var latestAlpha = caughtUp.members().get("worker-alpha").lease().fence();
            WorkerProcessFence staleFence = latestAlpha.wireFence().toBuilder()
                    .setFencingToken(latestAlpha.token() + 1).build();
            GetWorkerResponse stalePoint = discoveryA.point("worker-alpha", staleFence, null, deadline(10));
            assertTrue(stalePoint.hasObservation() && stalePoint.getObservation().hasFenced(),
                    "stale expected fence must reselect Fenced: " + stalePoint);
            WorkerMutationRequest staleDraft = WorkerMutationRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(workerRoute))
                    .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                    .setAbsoluteDeadline(at(deadline(10)))
                    .setRenew(RenewWorker.newBuilder().setExpected(staleFence).setLeaseMillis(180_000)).build();
            var staleMutation = alphaClient.mutateWorker(workerRoute,
                    alphaClient.prepareWorkerMutation(workerRoute, staleDraft));
            assertTrue(staleMutation.hasReceipt(), "stale fence mutation expected typed receipt: " + staleMutation);
            WorkerMutationReceipt staleReceipt = staleMutation.getReceipt();
            assertTrue(staleReceipt.hasRejected());
            assertEquals(WorkerMutationRejected.Reason.FENCED, staleReceipt.getRejected().getReason());
            // Exact watchdog point read is still required and authoritative after Watch.
            GetWorkerResponse freshPoint = discoveryA.currentPoint("worker-delta", deadline(10));
            assertTrue(freshPoint.hasObservation() && freshPoint.getObservation().hasMember());
            assertEquals("worker-delta", freshPoint.getObservation().getMember().getRegistration()
                    .getIdentity().getWorkerId());

            // 9. Restart the real process; old process-local sealed cursor/list state fails closed, durable state survives.
            WorkerWatchCursor foreignCursor = toWireCursor(discoveryB.selected().orElseThrow().cursor());
            try (RegistryWatchSession foreign = coordAClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(10), foreignCursor, 1))) {
                assertTrue(foreign.nextPage().hasResyncRequired(), "a different Ready member cannot reuse B's seal");
            }
            LiveManagedIcebergCatalog.verifyDrain(coordBClient, coordSessionB, sourceRoute);
            tenantMembership.requireDenied(coordBClient.sourceCatalogAuthority(sourceRoute));
            LiveManagedIcebergCatalog.requirePersisted(coordAClient, sourceRoute, publications);
            // The exact same A cursor must resume before restart and fail after it.
            WorkerWatchCursor preRestartCursor = toWireCursor(discoveryA.resync(deadline(15)).cursor());
            alpha.renew(deadline(10));
            try (RegistryWatchSession sameMember = coordAClient.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(10), preRestartCursor, 1))) {
                var response = sameMember.nextPage();
                assertTrue(response.hasPage(), response::toString);
                assertEquals(1, response.getPage().getEventsCount());
                sameMember.acknowledge(response.getPage().getNext());
            }
            var pendingList = pendingListPage(coordAClient, alphaClient, workerRoute);
            var checkpoint = checkpointWorkerRoles(rootAdmin, workerRoute, rootTarget, workerRoles);
            coordAClient.close();
            coordBClient.close();
            adminFinal.close();
            var restarted = restartRegistryServer(binary, configPath, processes, server);
            MetaClient adminAfter = client(clients, authority, adminId, userPort, userLeafHex);
            requireRestartedRoles(adminAfter.rootRecoveryAuthority(rootRoute, adminRev), workerRoute, checkpoint);
            MetaClient coordAfter = client(clients, authority, coordAId, userPort, userLeafHex);
            assertTrue(continueList(coordAfter, pendingList).hasResyncRequired(),
                    "Restart must invalidate the unconsumed List token for its original Coordinator");
            change.verifyRestart(coordAfter, coordRoute);
            tenantMembership.requirePersisted(coordAfter.sourceCatalogAuthority(sourceRoute));
            var issuerAfter = client(clients, authority, issuerId, userPort, userLeafHex);
            LiveSqlSession.requireClosed(issuerAfter.sourceIssuerAuthority(sourceRoute), closedSession);
            LiveManagedIcebergCatalog.requirePersisted(coordAfter, sourceRoute, publications);
            try (RegistryWatchSession staleSeal = coordAfter.watchWorkers(workerRoute,
                    watchRequest(workerRoute, deadline(10), preRestartCursor, 1))) {
                WatchWorkersResponse response = staleSeal.nextPage();
                assertTrue(response.hasResyncRequired(), "restart must invalidate old sealed cursor: " + response);
            }
            var discoveryAfter = coordAfter.registryDiscovery(workerRoute, 1, MAX_PAGE_BYTES, 16,
                    4 * 1024 * 1024, Duration.ofSeconds(30));
            Snapshot afterRestart = discoveryAfter.resync(deadline(15));
            assertEquals(4, afterRestart.members().size());
            assertEquals(watchedA.members().keySet(), afterRestart.members().keySet());
            alpha.renew(deadline(10));
            Snapshot afterEvent = discoveryAfter.follow(deadline(15));
            assertTrue(afterEvent.cut().applied().index() > afterRestart.cut().applied().index());

            // Expired hard lease: the real elapsed deadline denies point/fence expectation and renewal.
            MetaClient epsilonClient = client(clients, authority, epsilonId, userPort, userLeafHex);
            var epsilon = workerSession(epsilonClient, workerRoute, "worker-epsilon", DOMAIN, epsilonInc,
                    Duration.ofMillis(500), inventory, true);
            var epsilonLease = epsilon.current().orElseThrow();
            Instant epsilonExpiry = MetaWireCodec.decodeInstant(epsilonLease.getCommittedExpiresAt());
            long remainingNanos = Duration.between(Instant.now(), epsilonExpiry).toNanos();
            assertTrue(remainingNanos > 0, "short Worker lease must still be live after MarkReady");
            var expiryTimer = new CountDownLatch(1);
            assertFalse(expiryTimer.await(remainingNanos + Duration.ofMillis(20).toNanos(), TimeUnit.NANOSECONDS),
                    "lease expiry timer must elapse without counting down");
            GetWorkerResponse expiredPoint = discoveryAfter.point("worker-epsilon",
                    epsilonLease.getFence(), null, deadline(10));
            assertTrue(expiredPoint.hasObservation() && expiredPoint.getObservation().hasFenced(),
                    "expired lease must reselect Fenced: " + expiredPoint);
            WorkerMutationRequest expiredDraft = WorkerMutationRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(workerRoute))
                    .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                    .setAbsoluteDeadline(at(deadline(10)))
                    .setRenew(RenewWorker.newBuilder().setExpected(epsilonLease.getFence())
                            .setLeaseMillis(180_000)).build();
            var expiredMutation = epsilonClient.mutateWorker(workerRoute,
                    epsilonClient.prepareWorkerMutation(workerRoute, expiredDraft));
            assertTrue(expiredMutation.hasReceipt(), "expired lease mutation expected typed receipt: " + expiredMutation);
            assertTrue(expiredMutation.getReceipt().hasRejected());
            assertEquals(WorkerMutationRejected.Reason.FENCED,
                    expiredMutation.getReceipt().getRejected().getReason());
            // 10. Enroll a distinct TLS process only after A's final authenticated Worker observation.
            var previous = coordSessionA.expectedPrivatePeerFence();
            var replacement = coordinatorRegistration(previous.getIdentity().getCoordinatorId(), "inc-next");
            var successorLeaf = HexFormat.of().parseHex(leafSha256Hex(successor.certificateChain()));
            enroll(adminAfter.rootRecoveryAuthority(rootRoute, adminRev),
                    actor(successorLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                            replacement.getIdentity().getCoordinatorId(), replacement.getIdentity().getIncarnation(),
                            null, coordScopes), "enroll-coord-a-next", deadline(10));
            enroll(adminAfter.rootRecoveryAuthority(rootRoute, adminRev),
                    actor(coordANextTaskWindowLeaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_TASK_WINDOW,
                            replacement.getIdentity().getCoordinatorId(), replacement.getIdentity().getIncarnation(),
                            null, List.of(executionScope)), "enroll-coord-a-next-task-window", deadline(10));
            var next = client(clients, authority, successor, userPort, userLeafHex);
            verifyCoordinatorReplacement(coordAfter, next, coordRoute, sourceRoute, previous, replacement,
                    tenantMembership);
            restarted.stopGracefully();
        } finally {
            for (AutoCloseable resource : resources) {
                try { resource.close(); } catch (Exception ignored) { }
            }
            for (MetaClient client : clients) {
                try { client.close(); } catch (RuntimeException ignored) { }
            }
            for (LiveMetaServerProcess process : processes) {
                try { process.stopGracefully(); } catch (Exception ignored) { }
            }
        }
    }

    // A real original backup and its committed admission are not a coverage
    // cursor. Both purposes must reach the live RPC and fail closed.
    private static void rejectBackupAsCoverage(LiveMetaBackupProviderPeer peer, byte[] providerLeaf,
            MetaBackupAuthorityClient administrator, byte[] adminLeaf) {
        var verified = peer.verifiedManifest;
        assertNotNull(verified);
        var original = verified.getRequest();
        var claim = original.getStarted().getClaim();
        var admission = original.getAdmission();
        assertEquals(ByteString.copyFrom(providerLeaf), admission.getProviderCertificateSha256());
        assertEquals(ByteString.copyFrom(adminLeaf), claim.getOwner().getCertificateSha256());
        var end = deadline(5);
        var start = MetaCoverageExtensionStart.newBuilder().setScopeRoute(claim.getRoute())
                .setExpectedProgressSha256(admission.getClaimId()).setSlotValue(1)
                .setOriginal(original.getOriginal()).setOriginalOwner(claim.getOwner())
                .setStartedAt(admission.getStartedAt()).setAbsoluteDeadline(at(end))
                .setPriorObservedAt(verified.getObservedAt()).setPriorRequiredThrough(original.getRequiredThrough())
                .setPriorRetainedThrough(verified.getRetainedThrough())
                .setRequiredThrough(at(MetaWireCodec.decodeInstant(verified.getRetainedThrough()).plusSeconds(1)))
                .build();
        var preview = MetaCoverageExtensionAuthorityRequest.newBuilder()
                .setOriginalPeerCertificateSha256(claim.getOwner().getCertificateSha256())
                .setPreviewStarted(start).build();
        var reconcile = preview.toBuilder().setReconcileAdmitted(MetaCoverageExtensionReconcile.newBuilder()
                .setOriginalStart(start).setCurrentOwner(claim.getOwner()).setAbsoluteDeadline(at(end))
                .setOriginalAdmission(MetaCoverageExtensionAdmission.newBuilder().setProviderAdmission(admission)
                        .setPriorProgressSha256(start.getExpectedProgressSha256()).setOriginalAbsoluteDeadline(at(end)))
                .setExpectedCurrentProgressSha256(verified.getObservedContentSha256())).build();
        for (var request : List.of(preview, reconcile)) {
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                    () -> peer.authority.readCoverage(request, admission.getProviderCertificateSha256(), call(end)))
                    .getStatus().getCode());
        }
        assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                () -> administrator.readCoverage(reconcile, ByteString.copyFrom(adminLeaf), call(end)))
                .getStatus().getCode());
    }

    private static MetaClient client(List<MetaClient> clients, TestTlsAuthority authority,
            TestTlsAuthority.Identity identity, int userPort, String userLeafHex) {
        var client = new MetaClient(new MetaClientConfig("localhost", userPort, "localhost",
                CLUSTER, GROUP, authority.root(),
                identity.certificateChain(), identity.privateKey(), userLeafHex));
        clients.add(client);
        return client;
    }

    static WorkerRegistration.Builder workerRegistration(String id, String domain,
            String incarnation, byte[] inventory) {
        return WorkerRegistration.newBuilder()
                .setIdentity(WorkerProcessIdentity.newBuilder().setWorkerId(id).setAdmissionDomainId(domain)
                        .setIncarnationId(incarnation))
                .setHost(id + ".worker.example").setHttpPort(8090).setTransportPort(8091)
                .setResultPort(0).setCopyTlsPort(0).setProtocolVersion(2).setCdcIngestSupported(false)
                .setCapabilityInventory(ByteString.copyFrom(inventory));
    }

    private static WorkerMembershipSession workerSession(MetaClient client, MetaRoute route, String id,
            String domain, String incarnation, Duration lease, byte[] inventory, boolean ready) throws Exception {
        var registration = workerRegistration(id, domain, incarnation, inventory).build();
        var session = client.workerMembership(route, registration, lease);
        session.register(Optional.empty(), deadline(10));
        if (ready) {
            var leaseReceipt = session.markReady(deadline(10));
            assertEquals(WorkerLifecycle.WORKER_READY, leaseReceipt.getLifecycle());
        }
        return session;
    }

    private static CoordinatorRegistration coordinatorRegistration(String id, String incarnation) {
        return CoordinatorRegistration.newBuilder()
                .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId(id)
                        .setIncarnation(incarnation))
                .setHost(id + ".coordinator.example").setHttpPort(8080).build();
    }

    private static CoordinatorMembershipSession readyCoordinator(MetaClient client, MetaRoute route,
            Scenario workload, String id, String incarnation) {
        var registration = coordinatorRegistration(id, incarnation);
        var session = client.coordinatorMembership(route, registration, Duration.ofSeconds(180));
        var registered = session.register(deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED, registered.getLifecycle());
        var self = client.coordinatorMembershipClient(route, registration.getIdentity()).readEnrollment(deadline(10));
        assertTrue(self.hasEnrollment());
        assertEquals(registered.getFence(), self.getEnrollment().getMemberFence());
        var baseline = session.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), deadline(10));
        if (workload == Scenario.LANCE_APPEND) {
            LiveLanceTaskRegistration.requireBaseline(baseline);
        } else {
            LiveManagedIcebergCatalog.requireBaseline(baseline);
        }
        var ready = session.markReady(baseline, deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY, ready.getLifecycle());
        assertTrue(session.readyLeaseLive());
        return session;
    }

    private static void verifyCoordinatorReplacement(MetaClient original, MetaClient successor, MetaRoute registry,
            MetaRoute source, CoordinatorProcessFence previous, CoordinatorRegistration registration,
            LiveTenantMembership tenants) {
        var next = successor.coordinatorMembershipClient(registry, registration.getIdentity());
        rejectLiveReplacement(next, registration, previous);
        tenants.requirePersisted(original.sourceCatalogAuthority(source));
        tenants.verifyDrain(original, registry, source, previous);
        rejectLiveReplacement(next, registration, previous);

        // Prepare a renewal under the old fence and send it only after replacement.
        var prior = original.coordinatorMembershipClient(registry, previous.getIdentity());
        var end = deadline(10);
        LiveCoordinatorAuthority.verifyDraining(prior, previous);
        var enrollment = prior.readEnrollment(end);
        assertTrue(enrollment.hasEnrollment(), enrollment::toString);
        assertEquals(previous, enrollment.getEnrollment().getMemberFence());
        var renewal = membershipAction().setRenew(CoordinatorRenew.newBuilder()
                .setExpected(previous).setLeaseMillis(180_000)).build();
        var stale = prior.prepare(renewal, enrollment.getEnrollment(), end);
        var retire = membershipAction().setRetire(CoordinatorRetire.newBuilder().setExpected(previous)).build();
        var retiring = prior.prepare(retire, enrollment.getEnrollment(), end);
        var differentDeadline = prior.prepare(retire, enrollment.getEnrollment(), end.minusMillis(1));
        var result = prior.mutate(retiring);
        assertTrue(result.hasReceipt(), result::toString);
        CoordinatorMembershipReceipt retired = result.getReceipt();
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, retired.getLifecycle());
        assertEquals(previous, retired.getFence());
        assertEquals(retiring.getOperationId(), differentDeadline.getOperationId());
        assertFalse(retiring.getIntentSha256().equals(differentDeadline.getIntentSha256()));
        var foreign = prior.resolve(differentDeadline, deadline(10));
        assertTrue(foreign.hasUnavailable(), foreign::toString);
        assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, foreign.getUnavailable().getReason());
        var resolved = prior.resolve(retiring, deadline(10));
        assertTrue(resolved.hasReceipt(), resolved::toString);
        assertEquals(retired, resolved.getReceipt());

        var predecessor = next.readEnrollment(deadline(10));
        assertTrue(predecessor.hasEnrollment(), predecessor::toString);
        assertEquals(previous, predecessor.getEnrollment().getMemberFence());
        var session = successor.coordinatorMembership(registry, registration, Duration.ofSeconds(180));
        var registered = session.register(deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED, registered.getLifecycle());
        assertEquals(registration.getIdentity(), registered.getFence().getIdentity());
        assertEquals(previous.getGeneration() + 1, registered.getFence().getGeneration());
        assertEquals(previous.getToken() + 1, registered.getFence().getToken());
        assertEquals(retired.getMemberVersion() + 1, registered.getMemberVersion());
        assertTrue(Long.compareUnsigned(registered.getAppliedRevision(), retired.getAppliedRevision()) > 0);
        assertFalse(session.readyLeaseLive());

        LiveCoordinatorAuthority.verifyDisplaced(original, registry, previous);
        var rejected = prior.mutate(stale);
        assertTrue(rejected.hasRejected(), rejected::toString);
        assertEquals(CoordinatorMembershipOutcome.Rejection.FENCED, rejected.getRejected().getReason());
        var displaced = prior.readEnrollment(deadline(10));
        assertTrue(displaced.hasEnrollment(), displaced::toString);
        assertEquals(registered.getFence(), displaced.getEnrollment().getMemberFence());
        assertThrows(IllegalArgumentException.class,
                () -> prior.prepare(renewal, displaced.getEnrollment(), deadline(10)));
        var selected = next.readEnrollment(deadline(10));
        assertTrue(selected.hasEnrollment(), selected::toString);
        assertEquals(registered.getFence(), selected.getEnrollment().getMemberFence());
        tenants.requireDenied(successor.sourceCatalogAuthority(source));

        var baseline = session.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), deadline(10));
        LiveManagedIcebergCatalog.requireBaseline(baseline, 2);
        var ready = session.markReady(baseline, deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY, ready.getLifecycle());
        assertEquals(registered.getFence(), ready.getFence());
        assertTrue(session.readyLeaseLive());
        tenants.requirePersisted(successor.sourceCatalogAuthority(source));
        tenants.requireDenied(original.sourceCatalogAuthority(source));
    }

    private static void rejectLiveReplacement(CoordinatorMembershipClient candidate,
            CoordinatorRegistration registration, CoordinatorProcessFence previous) {
        var end = deadline(10);
        var selected = candidate.readEnrollment(end);
        assertTrue(selected.hasEnrollment(), selected::toString);
        assertEquals(previous, selected.getEnrollment().getMemberFence());
        var action = membershipAction().setRegister(CoordinatorRegister.newBuilder()
                .setRegistration(registration).setLeaseMillis(180_000)).build();
        var request = candidate.prepare(action, selected.getEnrollment(), end);
        assertEquals(previous, request.getRegister().getExpected());
        var result = candidate.mutate(request);
        assertTrue(result.hasRejected(), result::toString);
        assertEquals(CoordinatorMembershipOutcome.Rejection.INVALID_TRANSITION, result.getRejected().getReason());
    }

    private static CoordinatorMembershipMutationRequest.Builder membershipAction() {
        return CoordinatorMembershipMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()));
    }

    private static ListWorkersRequest pendingListPage(MetaClient owner, MetaClient other, MetaRoute route) {
        var request = freshList(route, deadline(60), 1);
        try (var session = owner.listWorkers(route, request, 16)) {
            var first = session.nextPage();
            assertTrue(first.hasPage() && first.getPage().hasNextPageToken(), first::toString);
            var next = request.toBuilder().setPageToken(first.getPage().getNextPageToken()).build();
            var second = continueList(owner, next);
            assertTrue(second.hasPage() && second.getPage().hasNextPageToken(), second::toString);
            assertEquals(first.getPage().getCut(), second.getPage().getCut());
            var pending = request.toBuilder().setPageToken(second.getPage().getNextPageToken()).build();
            // The service checks the caller certificate before consuming a known handle.
            var denied = continueList(other, pending);
            assertTrue(denied.hasUnavailable(), denied::toString);
            assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, denied.getUnavailable().getReason());
            return pending;
        }
    }

    /** A typed List session only accepts a fresh start and owns its continuation internally. */
    private static ListWorkersResponse continueList(MetaClient client, ListWorkersRequest request) {
        assertTrue(request.hasPageToken() && !request.getPageToken().isEmpty());
        var budget = MetaCallDeadline.start(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()),
                Duration.ofSeconds(5));
        var response = WorkerRegistryServiceGrpc.newBlockingStub(client.channel())
                .withDeadlineAfter(budget.remainingNanos(), TimeUnit.NANOSECONDS).listWorkers(request);
        budget.requireLive();
        return RegistryReplyCodec.list(request, response);
    }

    private static ListWorkersResponse listOnce(MetaClient client, MetaRoute route, Instant deadline) {
        var request = ListWorkersRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(at(deadline)).setMaxMembers(1).setMaxResponseBytes(MAX_PAGE_BYTES)
                .setFresh(StartWorkerList.getDefaultInstance()).build();
        try (RegistryListSession session = client.listWorkers(route, request, 16)) {
            return session.nextPage();
        }
    }

    private static ListWorkersRequest freshList(MetaRoute route, Instant deadline, int maxMembers) {
        return ListWorkersRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(at(deadline)).setMaxMembers(maxMembers).setMaxResponseBytes(MAX_PAGE_BYTES)
                .setFresh(StartWorkerList.getDefaultInstance()).build();
    }

    // Independent ReadIndex calls may bracket unrelated floor or receipt maintenance. Compare the
    // original Worker views before advancing only the lagging reader, within the original deadline.
    private static void alignWorkerViews(Snapshot firstA, Snapshot firstB, Function<Instant, Snapshot> advanceA,
            RegistryDiscovery discoveryB, Instant deadline) {
        var budget = MetaCallDeadline.start(deadline, Duration.ofSeconds(15));
        budget.limit(firstA.cut().expiresAt());
        budget.limit(firstB.cut().expiresAt());
        Snapshot earlier = firstA;
        Snapshot later = firstB;
        boolean advanceFirst = true;
        while (true) {
            assertEquals(firstA.cut().route(), later.cut().route());
            assertEquals(firstA.cut().generation(), later.cut().generation());
            assertEquals(firstA.cut().activation(), later.cut().activation());
            assertEquals(firstA.cursor().after(), later.cursor().after());
            assertEquals(firstA.members(), later.members());
            var previous = earlier.cut().applied();
            var current = later.cut().applied();
            assertTrue(WorkerRegistryWatchProjection.covers(previous, current),
                    () -> "Worker observation regressed from " + previous + " to " + current);
            budget.requireLive();
            if (previous.equals(current)) return;
            earlier = later;
            later = advanceFirst ? advanceA.apply(deadline) : discoveryB.resync(deadline);
            advanceFirst = !advanceFirst;
        }
    }

    private static LiveMetaServerProcess restartRegistryServer(Path binary, Path configPath,
            List<LiveMetaServerProcess> processes, LiveMetaServerProcess server) throws Exception {
        server.stopGracefully();
        var restarted = LiveMetaServerProcess.start(binary, List.of("serve",
                configPath.toString(), hex(GROUP), hex(PROCESS)));
        processes.add(restarted);
        restarted.awaitListenerReady(Duration.ofSeconds(30));
        return restarted;
    }

    // Background maintenance can advance the floor while the workload runs. Validate that transition
    // against the independently selected voter grant, then require exact equality across the restart.
    private static RootSnapshotSlotObservation checkpointWorkerRoles(RootRecoveryAuthorityClient admin,
            MetaRoute route, RootSnapshotTarget target, RootSnapshotSlotObservation initial) {
        Instant end = deadline(10);
        var workflow = call(end);
        var result = admin.readRoleSlot(route, NoPending.EXPECTED, end, workflow);
        // A pending floor advance fences NoPending reads. Observe its activation under the
        // original deadline and require a new qualified role plus the matching voter grant.
        boolean advancing = result instanceof RootRecoveryAuthorityClient.Unavailable;
        while (result instanceof RootRecoveryAuthorityClient.Unavailable unavailable) {
            assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_STALE_ROUTE,
                    unavailable.reason());
            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(workflow.remainingNanos(),
                    TimeUnit.MILLISECONDS.toNanos(100)));
            assertFalse(Thread.currentThread().isInterrupted());
            workflow.requireLive();
            result = admin.readRoleSlot(route, NoPending.EXPECTED, end, workflow);
        }
        var observed = requireWorkerRoles(assertInstanceOf(SnapshotSlot.class, result).observation());
        if (advancing) assertTrue(observed.getCurrent().hasQualifiedAdvance(), observed::toString);
        var previous = initial.getCurrent();
        var current = observed.getCurrent();
        assertEquals(initial.getOrdinaryScoped(), observed.getOrdinaryScoped());
        if (current.hasQualified()) {
            assertEquals(previous, current);
        } else {
            assertTrue(current.hasQualifiedAdvance());
            assertEquals(previous.getCertificateSha256(), current.getCertificateSha256());
            assertEquals(previous.getRole(), current.getRole());
            var advance = current.getQualifiedAdvance();
            assertTrue(MetaWireCodec.later(initial.getApplied(), advance.getAttempt().getCreated()));
            assertTrue(MetaWireCodec.later(previous.getQualified().getFloor(), advance.getFloor()));
            assertTrue(MetaWireCodec.later(previous.getQualified().getActivated(), advance.getActivated()));
            var grant = assertInstanceOf(SnapshotSlot.class,
                    admin.readGrantSlot(route, target, NoPending.EXPECTED, end, workflow)).observation().getCurrent();
            assertTrue(grant.getActive() && grant.hasQualifiedAdvance(), grant::toString);
            assertEquals(target, grant.getGrant().getTarget());
            assertEquals(current.getRecordSha256(), grant.getGrant().getRoleSha256());
            assertEquals(current.getExpiresAt(), grant.getExpiresAt());
            assertEquals(advance, grant.getQualifiedAdvance());
        }
        return observed;
    }

    private static void requireRestartedRoles(RootRecoveryAuthorityClient admin, MetaRoute workerRoute,
            RootSnapshotSlotObservation workerRoles) {
        Instant roleDeadline = deadline(10);
        var retained = readWorkerRoles(admin, workerRoute, roleDeadline, call(roleDeadline));
        assertEquals(workerRoles.getCurrent(), retained.getCurrent());
        assertEquals(workerRoles.getOrdinaryScoped(), retained.getOrdinaryScoped());
        assertTrue(Long.compareUnsigned(retained.getApplied().getIndex(), workerRoles.getApplied().getIndex()) > 0);
    }

    private static List<String> readyWorkers(Snapshot snapshot) {
        return snapshot.members().entrySet().stream()
                .filter(entry -> entry.getValue().lease().lifecycle() == WorkerRegistryWatchProjection.Lifecycle.READY)
                .map(java.util.Map.Entry::getKey).sorted().toList();
    }

    private static RegistryDiscovery watchReader(MetaClient client, MetaRoute registry) {
        return client.registryDiscovery(registry, 1, MAX_PAGE_BYTES, 16, 4 * 1024 * 1024, Duration.ofSeconds(30));
    }

    private static void requireWatchPage(MetaClient client, MetaRoute registry, Snapshot before, int expected) {
        try (var session = client.watchWorkers(registry,
                watchRequest(registry, deadline(10), toWireCursor(before.cursor()), 5))) {
            var reply = session.nextPage();
            assertTrue(reply.hasPage(), reply::toString);
            assertEquals(expected, reply.getPage().getEventsCount());
            assertFalse(reply.getPage().getHasMore());
            session.acknowledge(reply.getPage().getNext());
        }
    }

    private static Snapshot requireCompactedRelist(MetaClient client, MetaRoute registry,
            RegistryDiscovery discovery, Snapshot before) {
        assertEquals(before, discovery.selected().orElseThrow());
        try (var stale = client.watchWorkers(registry,
                watchRequest(registry, deadline(10), toWireCursor(before.cursor()), 5))) {
            var reply = stale.nextPage();
            assertTrue(reply.hasResyncRequired(), reply::toString);
        }
        assertThrows(IllegalStateException.class, () -> discovery.follow(deadline(15)));
        assertTrue(discovery.selected().isEmpty());
        var restored = discovery.resync(deadline(15));
        assertEquals(before.cursor().after().orElseThrow().sequence() + 6,
                restored.cursor().after().orElseThrow().sequence());
        assertEquals(List.of("worker-alpha", "worker-beta", "worker-delta", "worker-gamma"),
                restored.members().keySet().stream().sorted().toList());
        return restored;
    }

    private static void requireRetiredReaderDenied(MetaClient client, MetaRoute registry, RegistryDiscovery discovery,
            Snapshot before, CoordinatorMembershipSession coordinator) {
        var fence = coordinator.expectedPrivatePeerFence();
        var draining = coordinator.beginDrain(deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING, draining.getLifecycle());
        assertEquals(fence, draining.getFence());
        var retired = coordinator.retire(deadline(10));
        assertEquals(CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED, retired.getLifecycle());
        assertEquals(fence, retired.getFence());
        assertEquals(before, discovery.selected().orElseThrow());
        try (var denied = client.watchWorkers(registry,
                watchRequest(registry, deadline(10), toWireCursor(before.cursor()), 5))) {
            var reply = denied.nextPage();
            assertTrue(reply.hasUnavailable(), reply::toString);
            assertEquals(WorkerUnavailable.Reason.PERMISSION_DENIED, reply.getUnavailable().getReason());
        }
        assertThrows(IllegalStateException.class, () -> discovery.follow(deadline(15)));
        assertTrue(discovery.selected().isEmpty());
        assertThrows(IllegalStateException.class, () -> discovery.resync(deadline(15)));
        assertTrue(discovery.selected().isEmpty());
    }

    private static WatchWorkersRequest watchRequest(MetaRoute route, Instant deadline, WorkerWatchCursor cursor,
            int maxEvents) {
        return WatchWorkersRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setAbsoluteDeadline(at(deadline)).setCursor(cursor).setMaxEvents(maxEvents)
                .setMaxResponseBytes(MAX_PAGE_BYTES).build();
    }

    private static WorkerWatchCursor toWireCursor(Cursor cursor) {
        var builder = WorkerWatchCursor.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(new MetaRoute(cursor.route().cluster().toByteArray(),
                        cursor.route().group().toByteArray(), cursor.route().scope().toByteArray(),
                        cursor.route().ownerEpoch(), cursor.route().directoryRevision(),
                        cursor.route().authorityEpoch())))
                .setGeneration(cursor.generation()).setActivationVersion(cursor.activation())
                .setApplied(wireLog(cursor.applied())).setSealedToken(cursor.sealedToken());
        cursor.after().ifPresent(position -> builder.setAfter(org.pangrova.protocol.meta.v1.WorkerWatchPosition
                .newBuilder().setSequence(position.sequence()).setProducingLog(wireLog(position.log()))));
        return builder.build();
    }

    private static WorkerWatchCursor tamper(WorkerWatchCursor cursor) {
        byte[] token = cursor.getSealedToken().toByteArray();
        token[0] ^= 1;
        return cursor.toBuilder().setSealedToken(ByteString.copyFrom(token)).build();
    }

    private static void verifyOriginalTaskSelectorIngress(
            MetaClient coordinator, MetaClient worker, MetaRoute sourceRoute) {
        String selector = Character.toString(0x1f680).repeat(32);
        assertEquals(128, ByteString.copyFromUtf8(selector).size());
        Instant end = deadline(10).truncatedTo(ChronoUnit.MILLIS);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(selector).setTaskId(selector).build();
        byte[] task = TaskRequest.newBuilder().setAttempt(attempt).setDeadlineEpochMs(end.toEpochMilli())
                .build().toByteArray();
        byte[] seal = TaskAdmissionSealRequest.newBuilder().setAttempt(attempt).setDeadlineEpochMs(end.toEpochMilli())
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(task))))
                .build().toByteArray();
        byte[] write = WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder().setWriteId("logical"))
                .build().toByteArray();
        var original = new SourcePublicationAuthorityClient.OriginalTaskRegistration(
                selector, selector, selector, task, seal, write, fill(31), registrationFrame(write),
                registrationFrame(task), List.of(new Partition(0, 0)), end);

        // Rust checks the exact wire frames before selecting the Coordinator certificate. Only the
        // enrolled Coordinator can then reach the deliberately stale route check. Neither can submit.
        MetaRoute stale = staleRoute(sourceRoute);
        var workflow = call(end);
        var denied = assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class,
                worker.sourcePublicationAuthority(stale).registerOriginalTask(original, workflow));
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
        var changed = assertInstanceOf(SourcePublicationAuthorityClient.Unavailable.class,
                coordinator.sourcePublicationAuthority(stale).registerOriginalTask(original, workflow));
        assertEquals(SourceAuthorityUnavailable.Reason.STALE_ROUTE, changed.reason());
    }

    private static TransferObject registrationFrame(byte[] bytes) {
        String digest = Sha256Digests.sha256Hex(bytes);
        return new TransferObject(new ExactObjectRevision(StorageType.S3, "11".repeat(32),
                "private/source-frames/" + digest + ".pb", "original-version", bytes.length), digest);
    }

    private static MetaRoute staleRoute(MetaRoute route) {
        return new MetaRoute(route.clusterIncarnation(), route.groupId(), route.scopeId(), route.ownerEpoch(),
                route.directoryRevision() + 1, route.authorityEpoch());
    }

    private static RaftLogId wireLog(WorkerRegistryWatchProjection.LogId log) {
        return RaftLogId.newBuilder().setTerm(log.term()).setNodeId(log.node()).setIndex(log.index()).build();
    }

    private static SourceBootstrapCodec.LogId logId(RaftLogId log) {
        return new SourceBootstrapCodec.LogId(log.getTerm(), log.getNodeId(), log.getIndex());
    }

    private static void requireBootstrapDenied(SourceBootstrapAuthorityClient.Resolution result) {
        assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                assertInstanceOf(SourceBootstrapAuthorityClient.Unavailable.class, result).reason());
    }

    private static RootEnrollActor actor(byte[] leaf, RootEnrollmentRole role, String logical, String process,
            String domain, List<ByteString> scopes) {
        var builder = RootEnrollActor.newBuilder().setCertificateSha256(ByteString.copyFrom(leaf)).setRole(role)
                .setLogicalId(logical).setProcessIncarnation(process).setRegistryAuthorityEpoch(1);
        if (domain != null) builder.setWorkerAdmissionDomainId(domain);
        for (ByteString scope : scopes) builder.addAllowedScopeIds(scope);
        return builder.build();
    }

    private static void revokeActor(RootRecoveryAuthorityClient admin,
            RootRecoveryAuthorityClient.ActorReceipt actor, String operationId) {
        var operation = operationId.getBytes(StandardCharsets.UTF_8);
        var deadline = deadline(10);
        RootRecoveryAuthorityClient.MutationResult result;
        try {
            result = admin.revoke(operation, actor.certificateSha256(), actor.appliedRevision(), deadline, call(deadline));
        } catch (StatusRuntimeException lost) {
            // Only an original receipt may settle a lost acknowledgement. Never send the mutation again.
            var code = lost.getStatus().getCode();
            if (code != Status.Code.DEADLINE_EXCEEDED && code != Status.Code.UNAVAILABLE) throw lost;
            result = null;
        }
        var status = deadline(10);
        var original = admin.resolveRevoke(operation, actor.certificateSha256(), actor.appliedRevision(),
                deadline, status, call(status));
        var saved = assertInstanceOf(RootRecoveryAuthorityClient.ActorReceipt.class, original, original::toString);
        assertFalse(saved.active());
        assertArrayEquals(actor.certificateSha256(), saved.certificateSha256());
        assertTrue(Long.compareUnsigned(saved.appliedRevision(), actor.appliedRevision()) > 0);
        if (result instanceof RootRecoveryAuthorityClient.ActorReceipt revoked) {
            assertFalse(revoked.active());
            assertArrayEquals(actor.certificateSha256(), revoked.certificateSha256());
            assertEquals(revoked.appliedRevision(), saved.appliedRevision());
            assertArrayEquals(revoked.intentSha256(), saved.intentSha256());
        }
    }

    private static RootRecoveryAuthorityClient.ActorReceipt enroll(RootRecoveryAuthorityClient admin,
            RootEnrollActor actor, String operation,
            Instant deadline) {
        var result = admin.enroll(operation.getBytes(StandardCharsets.UTF_8), actor, deadline, call(deadline));
        var receipt = assertInstanceOf(RootRecoveryAuthorityClient.ActorReceipt.class, result, () -> "enroll " + operation + ": " + result);
        assertTrue(receipt.active());
        assertArrayEquals(actor.getCertificateSha256().toByteArray(), receipt.certificateSha256());
        Instant status = deadline(10);
        var saved = assertInstanceOf(RootRecoveryAuthorityClient.ActorReceipt.class,
                admin.resolveEnroll(operation.getBytes(StandardCharsets.UTF_8), actor, deadline, status, call(status)));
        assertEquals(receipt.appliedRevision(), saved.appliedRevision());
        assertArrayEquals(receipt.intentSha256(), saved.intentSha256());
        return receipt;
    }

    private static RootSnapshotSlotObservation qualifyScopedArchiveRole(RootRecoveryAuthorityClient admin,
            MetaRoute target, RootRecoveryAuthorityClient.AnchorFence anchor, Instant expiry, byte[] administrator) {
        Instant d = deadline(10);
        var workflow = call(d);
        var selection = assertInstanceOf(SnapshotSlot.class,
                admin.readScopedArchiveRoleSlot(target, NoPending.EXPECTED, d, workflow));
        var before = selection.observation();
        assertTrue(before.hasScopedArchive() && before.hasPolicyRecordSha256());
        assertTrue(before.hasCurrent());
        assertFalse(before.hasOrdinaryScoped() || before.hasPending());
        var issued = snapshot(admin.issueScopedArchiveRole(selection, anchor, 2, expiry,
                target, NoPending.EXPECTED, d, workflow));
        assertFalse(issued.replay());
        // The identical intent would replay the first receipt. A different
        // expiry keeps the old empty CAS preimage but changes the intent.
        var stale = assertInstanceOf(RootRecoveryAuthorityClient.Unavailable.class,
                admin.issueScopedArchiveRole(selection, anchor, 2, expiry.minus(1, ChronoUnit.MICROS),
                        target, NoPending.EXPECTED, d, workflow));
        assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED, stale.reason());
        var observed = readWorkerRoles(admin, target, d, workflow);
        assertTrue(observed.getCurrent().hasQualified(), observed::toString);
        assertTrue(Long.compareUnsigned(observed.getApplied().getIndex(), issued.appliedRevision()) > 0);
        assertEquals(before.getCurrent(), observed.getCurrent());
        var role = observed.getOrdinaryScoped();
        assertEquals(role.getIssued(), role.getChanged());
        assertEquals(before.getScopedArchive(), role.getScopedOrdinary());
        assertArrayEquals(administrator, role.getCertificateSha256().toByteArray());
        assertArrayEquals(issued.recordSha256(), role.getRecordSha256().toByteArray());
        assertEquals(issued.recordRevision(), role.getChanged().getIndex());
        assertEquals(expiry, MetaWireCodec.decodeInstant(role.getExpiresAt()));
        return observed;
    }

    private static RootSnapshotSlotObservation readWorkerRoles(RootRecoveryAuthorityClient admin, MetaRoute target,
            Instant deadline, MetaCallDeadline workflow) {
        var result = admin.readRoleSlot(target, NoPending.EXPECTED, deadline, workflow);
        return requireWorkerRoles(assertInstanceOf(SnapshotSlot.class, result, result::toString).observation());
    }

    private static RootSnapshotSlotObservation requireWorkerRoles(RootSnapshotSlotObservation observed) {
        assertFalse(observed.hasScopedArchive() || observed.hasPolicyRecordSha256() || observed.hasPending());
        var install = observed.getCurrent();
        assertTrue(install.getActive() && (install.hasQualified() || install.hasQualifiedAdvance()),
                install::toString);
        assertEquals(1, install.getRole().getCapabilities());
        var retention = observed.getOrdinaryScoped();
        assertTrue(retention.getActive() && retention.hasScopedOrdinary());
        assertEquals(2, retention.getRole().getCapabilities());
        return observed;
    }

    private static void stageRecovery(RootRecoveryAuthorityClient admin, ByteString pendingScopeId,
            MetaRoute targetRoute, RaftLogId created, RootRecoveryAuthorityClient.AnchorFence anchor, Instant expiry,
            RootSnapshotTarget target, RaftLogId maximumTarget) {
        byte[] pendingId = pendingScopeId.toByteArray();
        Instant d = deadline(10);
        var role = snapshot(admin.issueRecoveryRole(pendingId, created, anchor, expiry, targetRoute, d, call(d)));
        var grant = snapshot(admin.issueRecoveryGrant(pendingId, created, targetRoute, role.recordSha256(), null,
                anchor, target, maximumTarget, expiry, d, call(d)));
        var expected = new ScopeAttempt(pendingScopeId, created);
        var roleCut = assertInstanceOf(SnapshotSlot.class,
                admin.readRoleSlot(targetRoute, expected, d, call(d))).observation();
        assertArrayEquals(role.recordSha256(), roleCut.getPending().getRecordSha256().toByteArray());
        var grantCut = assertInstanceOf(SnapshotSlot.class,
                admin.readGrantSlot(targetRoute, target, expected, d, call(d))).observation();
        assertArrayEquals(grant.recordSha256(), grantCut.getPending().getRecordSha256().toByteArray());
        assertEquals(roleCut.getPending().getRecordSha256(), grantCut.getPending().getGrant().getRoleSha256());
        var stale = assertInstanceOf(RootRecoveryAuthorityClient.Unavailable.class,
                admin.readRoleSlot(targetRoute, NoPending.EXPECTED, d, call(d)));
        assertEquals(RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_STALE_ROUTE, stale.reason());
    }

    private static SnapshotReceipt snapshot(RootRecoveryAuthorityClient.MutationResult result) {
        return assertInstanceOf(SnapshotReceipt.class, result, () -> "snapshot result: " + result);
    }

    private static ScopeReceipt provisionScope(RootRecoveryAuthorityClient admin, MetaRoute rootRoute,
            String operation, com.google.protobuf.Message policy, byte[] archiveScope, String archivePrefix) {
        return provisionScope(admin, operation, scopeSpec(policy, archiveScope, archivePrefix));
    }

    private static ProvisionRootScope scopeSpec(com.google.protobuf.Message policy, byte[] archiveScope,
            String archivePrefix) {
        var scope = ProvisionRootScope.newBuilder()
                .setReceipt(RootScopeReceiptPolicy.newBuilder().setMaxRosterAnchors(8).setMaxReceiptPayload(32768)
                        .setMaxCount(policy instanceof RootExecutionOwnerScopePolicy ? 384 : 128)
                        .setMaxBytes(4 * 1024 * 1024))
                .setArchive(RootScopeArchivePolicy.newBuilder().setProvider(RootScopeArchivePolicy.Provider.S3)
                        .setProviderScopeSha256(ByteString.copyFrom(archiveScope))
                        .setExactKeyPrefix(archivePrefix).setMinHotReplayMillis(1000)
                        .setMinArchiveProtectionMillis(60_000).setMaxObjectBytes(8 * 1024 * 1024)
                        .setMaxLeafBytes(8192));
        if (policy instanceof RootSecuritySourceScopePolicy source) scope.setSecuritySourcePublication(source);
        else if (policy instanceof RootWorkerScopePolicy worker) scope.setWorker(worker);
        else if (policy instanceof RootCoordinatorScopePolicy coordinator) scope.setCoordinator(coordinator);
        else if (policy instanceof RootExecutionOwnerScopePolicy execution) scope.setExecutionOwner(execution);
        else if (policy instanceof RootShuffleCustodyScopePolicy custody) scope.setShuffleCustody(custody);
        else throw new IllegalArgumentException("Unsupported provision scope policy");
        return scope.build();
    }

    private static ScopeReceipt provisionScope(RootRecoveryAuthorityClient admin, String operation,
            ProvisionRootScope original) {
        Instant d = deadline(10);
        byte[] id = operation.getBytes(StandardCharsets.UTF_8);
        var result = admin.provisionScope(id, original, d, call(d));
        var receipt = assertInstanceOf(ScopeReceipt.class, result, () -> "provision " + operation + ": " + result);
        Instant status = deadline(10);
        var saved = assertInstanceOf(ScopeReceipt.class, admin.resolveProvisionScope(id, original, d, status,
                call(status)));
        assertEquals(receipt.provisionedRoute(), saved.provisionedRoute());
        assertEquals(receipt.appliedRevision(), saved.appliedRevision());
        assertArrayEquals(receipt.intentSha256(), saved.intentSha256());
        return receipt;
    }

    private static RootSecuritySourceScopePolicy sourcePolicyProto(SourceBootstrapCodec.SourcePolicy policy) {
        var authority = policy.initialAuthority();
        var manifest = authority.manifest();
        return RootSecuritySourceScopePolicy.newBuilder()
                .setMaxRecords(policy.maximumRecords()).setMaxBytes(policy.maximumBytes())
                .setMaxWatchEvents(policy.watchEvents())
                .setCatalogBaselineMaxRecords(policy.catalogBaselineMaxRecords())
                .setCatalogBaselineMaxBytes(policy.catalogBaselineMaxBytes())
                .setFrameProvider(RootSourceFramePolicy.newBuilder().setProvider(RootScopeArchivePolicy.Provider.S3)
                        .setProviderScopeSha256(ByteString.copyFrom(policy.frame().scopeSha256()))
                        .setExactKeyPrefix(policy.frame().keyPrefix()).setPurposeMask(policy.frame().purposeMask()))
                .setCatalogConfigProvider(RootCatalogConfigProviderPolicy.newBuilder()
                        .setProvider(RootScopeArchivePolicy.Provider.S3)
                        .setProviderScopeSha256(ByteString.copyFrom(policy.catalogConfig().scopeSha256()))
                        .setExactKeyPrefix(policy.catalogConfig().keyPrefix()))
                .setNativeReleaseSignerSha256(ByteString.copyFrom(policy.nativeReleaseSignerSha256()))
                .setFrameProviderSignerSha256(ByteString.copyFrom(policy.frameProviderSignerSha256()))
                .setBootstrapAuthoritySignerSha256(ByteString.copyFrom(policy.bootstrapAuthoritySignerSha256()))
                .setCatalogConfigSignerSha256(ByteString.copyFrom(policy.catalogConfigSignerSha256()))
                .setInitialAuthority(RootSourceAuthorityCheckpoint.newBuilder()
                        .setExactManifest(MetaBackupObjectRevision.newBuilder()
                                .setTarget(MetaBackupObjectTarget.newBuilder()
                                        .setProvider(MetaBackupObjectProvider.META_BACKUP_OBJECT_PROVIDER_S3)
                                        .setProviderScopeSha256(ByteString.copyFrom(manifest.scopeSha256()))
                                        .setObjectKey(manifest.objectKey()).setSizeBytes(manifest.sizeBytes())
                                        .setContentSha256(ByteString.copyFrom(manifest.contentSha256())))
                                .setVersionId(manifest.versionId()))
                        .setSemanticRosterSha256(ByteString.copyFrom(authority.semanticRosterSha256()))
                        .setOriginAuthoritySha256(ByteString.copyFrom(authority.originAuthoritySha256()))
                        .setRecords(authority.records()).setBytes(authority.bytes())
                        .setAuthorizationRevision(authority.authorizationRevision())
                        .setMaxKeyBytes(authority.maxKeyBytes()).setMaxValueBytes(authority.maxValueBytes())
                        .setReferenceRecords(authority.referenceRecords())
                        .setReferenceBytes(authority.referenceBytes()).setPages(authority.pages()))
                .build();
    }

    private static RootWorkerScopePolicy workerPolicyProto(long maxLeaseMillis, int maxMembers,
            int maxRetired, long maxBytes, long maxWatchEvents) {
        return RootWorkerScopePolicy.newBuilder().setMaxLeaseMillis(maxLeaseMillis).setMaxMembers(maxMembers)
                .setMaxRetiredIdentities(maxRetired).setMaxBytes(maxBytes).setMaxWatchEvents(maxWatchEvents).build();
    }

    private static RootCoordinatorScopePolicy coordinatorPolicyProto(long maxLeaseMillis, int maxMembers,
            int maxRetired, int maxCredentials, long maxBytes) {
        return RootCoordinatorScopePolicy.newBuilder().setMaxLeaseMillis(maxLeaseMillis).setMaxMembers(maxMembers)
                .setMaxRetired(maxRetired).setMaxCredentials(maxCredentials).setMaxBytes(maxBytes).build();
    }

    private static PendingScope pending(ScopeReadResult result) {
        return assertInstanceOf(PendingScope.class, result, () -> "pending scope status: " + result);
    }

    private static LiveMetaServerProcess startRootRecover(Path binary, Path configPath,
            List<LiveMetaServerProcess> processes) throws Exception {
        var process = LiveMetaServerProcess.start(binary, List.of("root-recover", configPath.toString(),
                hex(GROUP), hex(PROCESS)));
        processes.add(process);
        return process;
    }

    private static Path locateMetaServerBinary() {
        String configured = System.getProperty("pangrova.meta.server.bin");
        if (configured != null && !configured.isBlank()) return Path.of(configured).toAbsolutePath().normalize();
        Path base = Path.of("").toAbsolutePath().normalize();
        for (Path dir = base; dir != null; dir = dir.getParent()) {
            for (String profile : new String[]{"release", "debug"}) {
                Path candidate = dir.resolve("pangrova-metastore/pangrova-metastore-server/target/"
                        + profile + "/meta-server");
                if (Files.isExecutable(candidate)) return candidate;
            }
        }
        return null;
    }

    private static String nodeConfigJson(Path storageRoot, int peerPort, int userPort, int providerPort,
            Path caPem, TestTlsAuthority.Identity peer, TestTlsAuthority.Identity user,
            TestTlsAuthority.Identity admin, String providerLeafHex, boolean twoQueryHosts,
            Path userTrust, int groupRecords, int groupBytes) {
        // Each Ready host has its own HTTP/2 channel. Share the existing eight source
        // slots using stream flow control and keep every caller's original deadline.
        int streams = twoQueryHosts ? 4 : 16;
        long valueCap = 5L * 1024 * 1024;
        return "{"
                + "\"cluster_incarnation_hex\":\"" + hex(CLUSTER) + "\","
                + "\"storage_root\":\"" + storageRoot + "\","
                + "\"peer_bind\":\"127.0.0.1:" + peerPort + "\","
                + "\"tls\":{\"ca_pem\":\"" + caPem + "\",\"certificate_pem\":\"" + peer.certificateChain()
                + "\",\"private_key_pem\":\"" + peer.privateKey() + "\"},"
                + "\"authority\":{\"kind\":\"root\","
                + "\"user_listener\":{\"bind\":\"127.0.0.1:" + userPort + "\","
                + "\"tls\":{\"ca_pem\":\"" + userTrust + "\",\"certificate_pem\":\"" + user.certificateChain()
                + "\",\"private_key_pem\":\"" + user.privateKey() + "\"},"
                + "\"requests\":32,\"per_connection\":" + streams + ",\"admin_requests\":16,\"provider_control_requests\":2,"
                + "\"admission\":{\"max_connections\":16,\"worker_list_sessions\":4,\"worker_scan_bytes\":8388608,"
                + "\"catalog_sessions\":2,\"catalog_capture_records\":512,\"catalog_capture_bytes\":8388608,"
                + "\"catalog_total_bytes\":100663296,\"catalog_workflow_millis\":60000,"
                + "\"source_requests\":8,\"source_bootstrap_requests\":2,\"group_provision_requests\":2,"
                + "\"query_journal_requests\":4,\"task_window_requests\":4}},"
                + "\"backup_provider\":{\"https_uri\":\"https://127.0.0.1:" + providerPort + "\",\"dns_name\":\"127.0.0.1\","
                + "\"certificate_sha256_hex\":\"" + providerLeafHex + "\",\"ca_pem\":\"" + caPem + "\","
                + "\"admin_certificate_pem\":\"" + admin.certificateChain() + "\","
                + "\"admin_private_key_pem\":\"" + admin.privateKey() + "\","
                + "\"max_captured_witness_bytes\":269485865,\"captured_witness_spool_bytes\":1094851748,"
                + "\"captured_witness_scope_bytes\":1094851748}},"
                + "\"host\":{\"max_groups\":2,\"blocking_workers\":8,\"peer_requests\":16,\"max_per_connection\":8,"
                + "\"max_raft_queue_slots\":256,\"max_buffered_payload_bytes\":8589934592,"
                + "\"connect_ms\":1000,\"peer_rpc_ms\":2000,\"startup_ms\":60000,\"shutdown_ms\":30000,"
                + "\"peer_recovery_requests\":2,\"peer_role_requests\":2,\"root_directory_requests\":4,"
                + "\"provider_io_workers\":2,\"recovery_operation_ms\":60000,\"ack_persistence_ms\":5000},"
                + "\"groups\":[{\"group_id_hex\":\"" + hex(GROUP) + "\",\"node_id\":0,\"storage_generation\":1,"
                + "\"directory_component\":\"group-root\","
                + "\"storage\":{\"batch_entries\":4096,\"batch_key_bytes\":32768,\"batch_value_bytes\":16777216,"
                + "\"batch_total_bytes\":536870912,\"log_entries\":1024,\"log_bytes\":134217728,"
                + "\"log_page_entries\":4,\"log_page_bytes\":16777216,\"recovery_ms\":60000,"
                + "\"max_live_index\":8192,\"max_live_term\":1024,\"max_entry_payload_bytes\":4750000,"
                + "\"max_command_bytes\":4700000,\"supported_features\":" + FEATURES + ","
                + "\"membership\":{\"max_configs\":4,\"max_voters_per_config\":16,\"max_nodes\":32,"
                + "\"max_endpoint_bytes\":256,\"max_payload_bytes\":4096},"
                + "\"apply\":{\"max_anchors\":16,\"max_receipt_bytes\":262144,\"scan_records\":512,\"scan_bytes\":8388608},"
                + "\"snapshot\":{\"max_manifest_bytes\":131072,\"max_records\":" + groupRecords + ",\"max_stream_bytes\":" + groupBytes + ","
                + "\"max_key_bytes\":16384,\"max_value_bytes\":" + valueCap + "},"
                + "\"artifact\":{\"stage_records\":64,\"stage_bytes\":16777216,\"artifact_files\":64,"
                + "\"artifact_bytes\":" + (4L * groupBytes) + ",\"max_inactive_records\":" + groupRecords + ",\"max_inactive_bytes\":" + (2L * groupBytes) + ","
                + "\"gc_records\":64,\"gc_bytes\":16777216,\"uniqueness_records\":" + groupRecords + ",\"uniqueness_bytes\":" + (2L * groupBytes) + "}},"
                + "\"raft\":{\"election_min_ms\":150,\"election_max_ms\":300,\"heartbeat_ms\":5,"
                + "\"heartbeat_min_ms\":1,\"install_snapshot_timeout_ms\":10000,\"max_payload_entries\":1,"
                + "\"max_append_entries\":1,\"replication_lag_threshold\":64,\"snapshot_logs_since_last\":64,"
                + "\"snapshot_max_chunk_size\":65536,\"max_in_snapshot_log_to_keep\":16,\"purge_batch_size\":8,"
                + "\"api_channel_size\":16,\"api_batch_capacity\":1,\"api_batch_linger_ms\":0,"
                + "\"notification_channel_size\":16,\"state_machine_channel_size\":16}}]"
                + "}";
    }

    static byte[] sign(PrivateKey key, byte[] body) throws Exception {
        Signature signer = Signature.getInstance("Ed25519");
        signer.initSign(key);
        signer.update(body);
        return signer.sign();
    }

    static byte[] rawPublic(KeyPair keys) {
        byte[] spki = keys.getPublic().getEncoded();
        return java.util.Arrays.copyOfRange(spki, spki.length - 32, spki.length);
    }

    private static String leafSha256Hex(Path pem) throws Exception {
        try (var input = Files.newInputStream(pem)) {
            var cert = java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(cert.getEncoded());
        }
    }

    private static Path writePrivate(Path path, byte[] bytes) throws Exception {
        Files.createFile(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        Files.write(path, bytes);
        return path;
    }

    private static byte[] fill(int value) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, (byte) value);
        return out;
    }

    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }

    private static Instant deadline(int seconds) {
        return Instant.now().plusSeconds(seconds).truncatedTo(ChronoUnit.MICROS);
    }

    private static Instant truncate(Instant value) { return value.truncatedTo(ChronoUnit.MICROS); }

    private static MetaCallDeadline call(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static org.pangrova.protocol.meta.v1.AnchorInstant at(Instant value) {
        return org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

}
