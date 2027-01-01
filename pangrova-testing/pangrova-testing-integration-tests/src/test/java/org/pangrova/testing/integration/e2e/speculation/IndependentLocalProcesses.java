package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import org.awaitility.Awaitility;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.config.constants.ConnectorOptions;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease.ArtifactIdentity;
import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity;
import org.pangrova.server.coordinator.bootstrap.LanceIndexedCompactionFixtureManifest;
import org.pangrova.server.coordinator.bootstrap.SdkCompactionFixtureManifest;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.server.coordinator.bootstrap.OriginalShuffleCoordinatorMain;
import org.pangrova.server.coordinator.bootstrap.RealtimeEventQualificationMain;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.pangrova.testing.integration.e2e.speculation.ProcessMetaAuthority.Role;
import org.pangrova.testing.testkit.TestProjectPaths;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Each production role runs in its own JVM. The test JVM never owns an engine. */
final class IndependentLocalProcesses implements AutoCloseable {
    private static final String COORDINATOR_HOST = "127.0.0.1";
    private static final Logger LOG = LoggerFactory.getLogger(IndependentLocalProcesses.class);
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(120);
    private final Path workspace;
    private final String internalSecret;
    private final Path warehouse;
    private final Path javaExecutable;
    private final LocalRuntimeArtifacts artifacts;
    private final org.pangrova.worker.function.NativeFunctionConfig functions;
    private final boolean indexing;
    private boolean scheduledMaterializations;
    private boolean materializationDefinitions;
    private final Inet4Address advertisedAddress;
    private final boolean speculation;
    private final String cdcKafkaBootstrap;
    private final ShuffleMode shuffleMode;
    private final ProcessSecurityAuthority security;
    private final boolean ownsSecurity;
    private final String nodeName;
    private IndependentLocalProcesses catalogPublisher;
    private final ProcessStatusReportRelay reports;
    private final TestTlsAuthority tls;
    private TestTlsAuthority.Identity coordinatorIdentity;
    private final java.util.Set<String> launchedShuffleRoles = new java.util.HashSet<>();
    private NativeProofReaderFixture nativeProofReader;
    private NativeProofReaderFixture.Writer nativeProofWriter;
    private NativeProofReaderFixture.Observer nativeObserverRole;
    private NativeProofRoles nativeAllocation;
    private IndependentLocalProcesses nativeObserver;
    private TestTlsAuthority.Identity publicationIdentity;
    private String installedNativeCatalog;
    private boolean enrollingNativeWorkers;
    private final TestTlsAuthority.Identity clientIdentity;
    private final Map<String, TestTlsAuthority.Identity> workerIdentities = new LinkedHashMap<>();
    private final Map<String, OwnedProcess> workers = new LinkedHashMap<>();
    private final Map<String, RegisteredWorker> acceptedWorkers = new LinkedHashMap<>();
    private final List<OwnedProcess> owned = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2)).build();
    private OwnedProcess coordinator;
    private URI lineageCollector;
    private IndependentStageStorage stageStorage;
    private boolean typedOssWriter;
    private List<String> datasetSourceCoordinatorArguments = List.of();
    private List<String> datasetSourceWorkerArguments = List.of();
    private boolean retainedExternalMediaQualification;
    private ProcessRemoteShuffle remoteShuffle;
    private boolean pairedShuffleServices;
    private final int coordinatorPort;
    private boolean closed;
    private boolean preserveDiagnostics;
    private boolean reportsClosed;
    private boolean securityClosed;
    private boolean tlsClosed;
    private boolean physicalDatasetQualification;
    private List<String> workerReleaseArguments = List.of();
    private List<String> extentOssReadWorkerArguments = List.of();
    private List<String> coordinatorReleaseArguments = List.of();
    private List<String> blobExtentCoordinatorArguments = List.of();
    private int ordinaryReceiptPort;
    private CoordinatorQualification coordinatorQualification;
    private boolean canonicalFrozenStageCoordinator;
    private List<String> stageWorkerReleaseArguments = List.of();
    private List<String> typedStorageWorkerArguments = List.of();
    private Map<String, Integer> blobExtentWorkerPorts = Map.of();
    private Map<String, LocalCompactionWorker> compactionWorkers = Map.of();
    private Path compactionManifest;
    private boolean originalSdkWrites;
    private String compactionProvider;
    private String artifactRoot;
    private GeneratedValuesVersionedFixture remoteGeneratedValues;
    private Path generatedOssTrustCa;
    private int generatedWitnessCacheEpoch;
    private boolean automaticIndexRefresh;
    private boolean enforceExternalOwnership;
    private boolean exactParquetCheckpoints;
    private long artifactTenantBytes;
    private String indexReadCredential;
    private String indexRetirementCredential;
    private Path ossQualificationCa;
    private Path externalRegistrationTrustStore;
    private Path externalReaderCa;
    private LocalReleaseEvidence.PreparedSigner externalRegistrationSigner;
    private Path ordinaryOssCompactionCa;
    private Path ordinaryWriteTrustStore;
    private Path ordinaryS3Ca;
    private boolean paimonMinio;
    private final Map<String, org.pangrova.connector.api.metadata.SourceCatalogDeclaration> paimonInputs =
            new java.util.HashMap<>();
    private Map<String, String> externalRegistrationEnvironment = Map.of();
    private Path originalOssBlobTrustCa;
    private final java.util.Set<String> lanceSnapshotTargets = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final Map<String, Map<Long, ProcessMetaAuthority.OriginalLance>> lanceSnapshots =
            new java.util.concurrent.ConcurrentHashMap<>();
    private record CoordinatorQualification(Class<?> launcher, String directoryProperty, Path directory,
            List<Class<?>> supportingFixtures) { }

    IndependentLocalProcesses() throws Exception {
        this(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT);
    }

    IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions) throws Exception {
        this(functions, false);
    }

    IndependentLocalProcesses(boolean speculation) throws Exception {
        this(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT, speculation);
    }

    private IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions,
                                      boolean speculation) throws Exception {
        this(functions, speculation, ShuffleMode.NATIVE);
    }

    private long ordinaryWorkerBudgetMiB = 512L;
    private boolean limitedVeloxSpill;

    static IndependentLocalProcesses limitedForSpill() throws Exception {
        var cluster = new IndependentLocalProcesses(false);
        cluster.ordinaryWorkerBudgetMiB = 192L;
        cluster.limitedVeloxSpill = true;
        return cluster;
    }

    List<Path> workerSpillRoots() {
        return List.of(workspace.resolve(workerId(1) + "-spill"), workspace.resolve(workerId(2) + "-spill"));
    }

    static IndependentLocalProcesses diskShuffle() throws Exception {
        return new IndependentLocalProcesses(
                org.pangrova.worker.function.NativeFunctionConfig.DEFAULT, false, ShuffleMode.LOCAL);
    }

    static IndependentLocalProcesses remoteShuffle() throws Exception {
        return new IndependentLocalProcesses(
                org.pangrova.worker.function.NativeFunctionConfig.DEFAULT, false, ShuffleMode.REMOTE);
    }

    static IndependentLocalProcesses indexedRemoteShuffle() throws Exception {
        return new IndependentLocalProcesses(
                org.pangrova.worker.function.NativeFunctionConfig.DEFAULT, false, ShuffleMode.REMOTE, null, true);
    }

    static IndependentLocalProcesses pairedRemoteShuffle() throws Exception {
        var processes = remoteShuffle();
        processes.pairedShuffleServices = true;
        return processes;
    }

    private IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions,
            boolean speculation, ShuffleMode shuffleMode) throws Exception {
        this(functions, speculation, shuffleMode, null, false);
    }

    static IndependentLocalProcesses cdc(String kafkaBootstrap) throws Exception {
        return new IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT,
                false, ShuffleMode.NATIVE, java.util.Objects.requireNonNull(kafkaBootstrap), false);
    }

    static IndependentLocalProcesses realtimeEvents(String kafkaBootstrap) throws Exception {
        return new IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig.DEFAULT,
                false, ShuffleMode.NATIVE, java.util.Objects.requireNonNull(kafkaBootstrap), true);
    }

    static IndependentLocalProcesses indexed(org.pangrova.worker.function.NativeFunctionConfig functions)
            throws Exception {
        return new IndependentLocalProcesses(functions, false, ShuffleMode.NATIVE, null, true);
    }

    private IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions,
            boolean speculation, ShuffleMode shuffleMode, String cdcKafkaBootstrap, boolean indexing) throws Exception {
        this(functions, speculation, shuffleMode, cdcKafkaBootstrap, indexing, null, null, "local");
    }

    private IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions,
            boolean speculation, ShuffleMode shuffleMode, String cdcKafkaBootstrap, boolean indexing,
            ProcessSecurityAuthority sharedSecurity, TestTlsAuthority sharedTls, String nodeName) throws Exception {
        this(functions, speculation, shuffleMode, cdcKafkaBootstrap, indexing, sharedSecurity, sharedTls, nodeName,
                UUID.randomUUID().toString());
    }

    private IndependentLocalProcesses(org.pangrova.worker.function.NativeFunctionConfig functions,
            boolean speculation, ShuffleMode shuffleMode, String cdcKafkaBootstrap, boolean indexing,
            ProcessSecurityAuthority sharedSecurity, TestTlsAuthority sharedTls, String nodeName,
            String internalSecret) throws Exception {
        this.internalSecret = internalSecret;
        ownsSecurity = sharedSecurity == null;
        this.nodeName = nodeName;
        securityClosed = !ownsSecurity;
        tlsClosed = !ownsSecurity;
        this.cdcKafkaBootstrap = cdcKafkaBootstrap;
        this.indexing = indexing;
        this.shuffleMode = shuffleMode;
        this.speculation = speculation;
        this.functions = java.util.Objects.requireNonNull(functions, "functions");
        if (!functions.autoRegister()) {
            throw new IllegalArgumentException("Independent Workers must register their actual Native functions");
        }
        if (Runtime.version().feature() != 17) {
            throw new IllegalStateException("Independent local process test requires JDK 17");
        }
        if (!"UTF-8".equalsIgnoreCase(System.getProperty("native.encoding"))) {
            throw new IllegalStateException("Independent local process test requires a UTF-8 "
                    + "native locale so non-ASCII CLI credentials survive ProcessBuilder");
        }
        javaExecutable = Path.of(System.getProperty("java.home"), "bin", "java");
        artifacts = LocalRuntimeArtifacts.fromRequiredProperties();
        advertisedAddress = routableHostAddress();
        workspace = Files.createTempDirectory("pangrova-local-process-",
                PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rwx------")));
        Path createdWarehouse;
        ProcessSecurityAuthority createdSecurity = null;
        ProcessStatusReportRelay createdReports = null;
        TestTlsAuthority createdTls = null;
        TestTlsAuthority.Identity createdClient;
        TestTlsAuthority.Identity createdCoordinator;
        int chosenPort;
        try {
            createdWarehouse = Files.createDirectory(workspace.resolve("warehouse"));
            if (ownsSecurity) {
                createdSecurity = new ProcessSecurityAuthority(SharedTestContainers.NETWORK);
            }
            createdReports = new ProcessStatusReportRelay();
            if (ownsSecurity) createdTls = new TestTlsAuthority(workspace);
            var certificateAuthority = ownsSecurity ? createdTls : sharedTls;
            createdClient = certificateAuthority.issue(nodeName + "-client", "localhost", false);
            String coordinatorDns = shuffleMode == ShuffleMode.REMOTE
                    ? ProcessRemoteShuffle.COORDINATOR_IDENTITY : "localhost";
            createdCoordinator = certificateAuthority.issueForMappedEndpoint(nodeName + "-coordinator",
                    coordinatorDns, InetAddress.getByName(COORDINATOR_HOST));
            workerIdentities.put(workerId(1),
                    certificateAuthority.issue(workerId(1), advertisedAddress, false));
            workerIdentities.put(workerId(2),
                    certificateAuthority.issue(workerId(2), advertisedAddress, false));
            chosenPort = availablePort();
        } catch (Exception | Error failure) {
            for (AutoCloseable owner : new AutoCloseable[] {
                    createdReports, createdSecurity, createdTls}) {
                if (owner == null) continue;
                try {
                    owner.close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw new IllegalStateException(
                    "Local process fixture construction failed; diagnostics retained at "
                            + workspace, failure);
        }
        warehouse = createdWarehouse;
        security = ownsSecurity ? createdSecurity : sharedSecurity;
        reports = createdReports;
        tls = ownsSecurity ? createdTls : sharedTls;
        clientIdentity = createdClient;
        coordinatorIdentity = createdCoordinator;
        coordinatorPort = chosenPort;
    }

    void enableInsertOnlyWriter(String catalog, String table) {
        security.enableInsertOnlyWriter(catalog, table);
    }

    void enableSecondTenant() {
        security.enableSecondTenant();
    }

    void useSingleQuerySlot() {
        security.useSingleQuerySlot();
    }

    void enableMaterializationDefinitions() {
        if (coordinator != null || !ownsSecurity) {
            throw new IllegalStateException("Select definition purposes before signing the process roster");
        }
        materializationDefinitions = true;
    }

    /** Keep the real maintenance election enabled across Coordinator restarts. */
    void enableScheduledMaterializations() {
        if (coordinator != null || scheduledMaterializations) {
            throw new IllegalStateException("Select scheduled materializations once before launch");
        }
        scheduledMaterializations = true;
    }

    private Role queryRole() {
        return cdcKafkaBootstrap != null || indexing || scheduledMaterializations ? Role.COMBINED : Role.QUERY;
    }

    void startCoordinatorAndFirstWorker() throws Exception {
        var shuffleIdentity = shuffleMode == ShuffleMode.REMOTE
                ? Optional.of(ProcessRemoteShuffle.identity(tls)) : Optional.<TestTlsAuthority.Identity>empty();
        if (ownsSecurity) {
            security.start(workspace, stageStorage, new ProcessMetaAuthority.Features(
                    queryRole() == Role.COMBINED, cdcKafkaBootstrap != null,
                    materializationDefinitions || scheduledMaterializations,
                    !functions.configForPlugin("ai-inference").isEmpty(),
                    shuffleIdentity.map(service -> new ProcessMetaAuthority.ShuffleIdentity(
                            service.certificateChain(), tls.root())),
                    nativeAllocation != null ? Optional.of(tls.root()) : Optional.empty()));
        }
        if (shuffleMode == ShuffleMode.REMOTE) {
            remoteShuffle = ProcessRemoteShuffle.start(workspace, shuffleIdentity.orElseThrow(), security.meta().shuffle(),
                    availablePort(),
                    pairedShuffleServices ? availablePort() : 0,
                    javaExecutable, artifacts);
        }
        reports.connect(URI.create("http://127.0.0.1:" + coordinatorPort));
        startQueryControlPlane();
    }

    IndependentLocalProcesses startPeer() throws Exception {
        var peer = new IndependentLocalProcesses(functions, false, ShuffleMode.NATIVE, null, false, security, tls, "peer");
        try {
            peer.startCoordinatorAndFirstWorker();
            return peer;
        } catch (Exception | Error failure) {
            failure.addSuppressed(new IllegalStateException("Peer diagnostics retained at " + peer.retainDiagnostics()));
            try {
                peer.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Only catalog publication needs a dedicated QUERY identity. It shares the cluster and starts no Worker. */
    private synchronized IndependentLocalProcesses catalogWriter() throws Exception {
        if (queryRole() == Role.QUERY) return this;
        if (catalogPublisher == null) {
            var writer = new IndependentLocalProcesses(functions, false, ShuffleMode.NATIVE,
                    null, false, security, tls, "catalog");
            catalogPublisher = writer;
            writer.stageStorage = stageStorage;
            writer.nativeProofReader = nativeProofReader;
            writer.nativeAllocation = nativeAllocation;
            writer.externalRegistrationEnvironment = externalRegistrationEnvironment;
            writer.externalRegistrationTrustStore = externalRegistrationTrustStore;
            writer.ordinaryWriteTrustStore = ordinaryWriteTrustStore;
            writer.ordinaryS3Ca = ordinaryS3Ca;
            writer.paimonMinio = paimonMinio;
            writer.reports.connect(URI.create("http://127.0.0.1:" + writer.coordinatorPort));
            try {
                writer.launchQueryCoordinator();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Catalog publisher diagnostics at "
                        + writer.retainDiagnostics()));
                throw failure;
            }
        }
        requireAlive(catalogPublisher.coordinator);
        return catalogPublisher;
    }

    private String workerId(int index) {
        return nodeName + "-worker-" + index;
    }

    String coordinatorId() {
        return nodeName + "-process-coordinator";
    }

    void allowModel(String model) {
        security.allowModel(model);
    }

    void allowCatalog(String catalog, String... additionalSchemas) {
        security.allowCatalog(catalog, additionalSchemas);
        if (additionalSchemas.length == 0) trackLanceTable(catalog, "default", "records");
        for (var schema : additionalSchemas) trackLanceTable(catalog, schema, "records");
    }

    /** Record exact Meta accepted snapshots for this Lance table whenever a public write advances it. */
    void trackLanceTable(String catalog, String schema, String table) {
        if (catalog == null || schema == null || table == null) return;
        lanceSnapshotTargets.add(catalog + "\u0000" + schema + "\u0000" + table);
    }

    void captureLanceSnapshots() {
        if (coordinator == null || coordinatorPort <= 0) return;
        for (var target : List.copyOf(lanceSnapshotTargets)) {
            var parts = target.split("\u0000", -1);
            if (parts.length != 3) continue;
            try {
                var snapshot = security.meta().lance(coordinatorId(), parts[0], parts[1], parts[2]);
                lanceSnapshots.computeIfAbsent(target, ignored -> new java.util.concurrent.ConcurrentHashMap<>())
                        .put(snapshot.reference().version(), snapshot);
            } catch (IOException | RuntimeException absentOrNotLance) {
                // Not yet created, or a format without an ordinary Lance declaration.
            }
        }
    }

    ProcessMetaAuthority.OriginalLance publishedLance(String catalog, String schema, String table, long version)
            throws IOException {
        captureLanceSnapshots();
        var target = catalog + "\u0000" + schema + "\u0000" + table;
        var versions = lanceSnapshots.get(target);
        if (versions != null) {
            var recorded = versions.get(version);
            if (recorded != null) return recorded;
        }
        var current = security.meta().lance(coordinatorId(), catalog, schema, table);
        if (current.reference().version() == version) {
            lanceSnapshots.computeIfAbsent(target, ignored -> new java.util.concurrent.ConcurrentHashMap<>())
                    .put(version, current);
            return current;
        }
        throw new IOException("No recorded original Meta snapshot for " + catalog + "." + schema + "." + table
                + " version " + version);
    }

    void enablePhysicalDatasetQualification() {
        if (coordinator != null) throw new IllegalStateException("Configure qualification before starting Coordinator");
        physicalDatasetQualification = true;
    }

    void enableOrdinaryWriteReceipts() throws IOException {
        if (coordinator != null) throw new IllegalStateException("Configure ordinary receipts before startup");
        ordinaryReceiptPort = availablePort();
    }

    private Path ordinaryRoster() {
        return workspace.resolve("ordinary-worker-roster.json");
    }

    void enrollOrdinaryWorkers() throws Exception {
        enrollOrdinaryWorkers(() -> {});
    }

    void enableBlobExtentFixtureWorkers() throws IOException {
        if (coordinator != null || ordinaryReceiptPort <= 0 || !blobExtentWorkerPorts.isEmpty()) {
            throw new IllegalStateException("Configure extent mTLS ports before starting any process");
        }
        int firstPort = availablePort();
        int secondPort = availablePort();
        if (firstPort == secondPort || firstPort == ordinaryReceiptPort || secondPort == ordinaryReceiptPort) {
            throw new IllegalStateException("Extent fixture requires three distinct original mTLS ports");
        }
        blobExtentWorkerPorts = Map.of(workerId(1), firstPort, workerId(2), secondPort);
    }

    /** Fixture admission only: sign the allocated scope and both Worker artifacts. */
    void enrollBlobExtentFixture(String cohort, Path scopeEvidence) throws Exception {
        if (ordinaryReceiptPort <= 0 || blobExtentWorkerPorts.size() != 2) {
            throw new IllegalStateException("Extent fixture needs original ordinary mTLS receipt owner");
        }
        String producer = workerId(1);
        String observer = workerId(2);
        var first = acceptedWorkers.get(producer).request();
        var second = acceptedWorkers.get(observer).request();
        var inventory = CapabilityInventoryCodec.decode(first.capabilityInventory());
        if (first.copyTaskTlsPort() != blobExtentWorkerPorts.get(producer)
                || second.copyTaskTlsPort() != blobExtentWorkerPorts.get(observer)
                || first.workerExecutionIdentity().equals(second.workerExecutionIdentity())
                || inventory.getImmutableArtifactCacheCapacityBytes() <= 0
                || !inventory.equals(CapabilityInventoryCodec.decode(second.capabilityInventory()))) {
            throw new IllegalStateException("Extent fixture needs two real independently registered Workers");
        }
        var root = Files.createDirectory(workspace.resolve("blob-extent-fixture"));
        var signed = LocalReleaseEvidence.BLOB_EXTENT.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), cohort,
                Map.of(TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK, scopeEvidence), inventory.toByteArray());
        stopWorkers();
        var workerArgs = new ArrayList<>(workerReleaseArguments);
        workerArgs.addAll(signed);
        workerArgs.addAll(List.of("--lance-blob-extent-coordinator-artifact",
                artifacts.roleArtifact("coordinator").toString()));
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(producer);
        startWorker(observer);
        for (var previous : List.of(first, second)) {
            var live = acceptedWorkers.get(previous.workerId()).request();
            if (live.copyTaskTlsPort() != blobExtentWorkerPorts.get(previous.workerId())
                    || !inventory.equals(CapabilityInventoryCodec.decode(live.capabilityInventory()))
                    || !previous.workerExecutionIdentity().admissionDomainId().equals(
                            live.workerExecutionIdentity().admissionDomainId())
                    || previous.workerExecutionIdentity().incarnationId().equals(
                            live.workerExecutionIdentity().incarnationId())) {
                throw new IllegalStateException("Extent fixture did not enroll exact replacement Worker");
            }
        }
        if (acceptedWorkers.get(producer).request().workerExecutionIdentity().equals(
                acceptedWorkers.get(observer).request().workerExecutionIdentity())) {
            throw new IllegalStateException("Extent observer must be independent from producer");
        }
        blobExtentCoordinatorArguments = List.copyOf(signed);
        var coordinatorArgs = new ArrayList<>(coordinatorReleaseArguments);
        coordinatorArgs.addAll(signed);
        coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
        enrollOrdinaryWorkers();
    }

    /** Only the enrolled OSS reader receives the separate signed read role; both retain the extent role. */
    void enrollExtentOssReadFixture(Path observedParent) throws Exception {
        if (!workerReleaseArguments.contains("--lance-blob-extent-release")
                || !coordinatorReleaseArguments.contains("--lance-blob-extent-release")
                || !extentOssReadWorkerArguments.isEmpty() || ordinaryReceiptPort <= 0
                || workers.size() != 2) {
            throw new IllegalStateException("Original extent OSS reader requires its current independent cohort");
        }
        String reader = workerId(2);
        var previous = Map.copyOf(acceptedWorkers);
        var inventory = CapabilityInventoryCodec.decode(previous.get(reader).request().capabilityInventory());
        var args = LocalReleaseEvidence.DATASET.signedArguments(
                Files.createDirectory(workspace.resolve("extent-oss-read-fixture")), artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "LANCE:OSS:RETAINED_BLOB_V1:" + reader,
                Map.of(TrustedReleaseRole.OSS_RETAINED_BLOB_READ, observedParent), inventory.toByteArray());
        var dedicated = new ArrayList<>(args);
        dedicated.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString()));
        extentOssReadWorkerArguments = List.copyOf(dedicated);
        stopWorkers();
        startWorker(workerId(1));
        startWorker(reader);
        for (String id : List.of(workerId(1), reader)) {
            var old = previous.get(id).request();
            var live = acceptedWorkers.get(id).request();
            if (!inventory.equals(CapabilityInventoryCodec.decode(live.capabilityInventory()))
                    || live.copyTaskTlsPort() != blobExtentWorkerPorts.get(id)
                    || !old.workerExecutionIdentity().admissionDomainId().equals(
                            live.workerExecutionIdentity().admissionDomainId())
                    || old.workerExecutionIdentity().incarnationId().equals(live.workerExecutionIdentity().incarnationId())) {
                throw new IllegalStateException("Extent OSS reader fixture did not replace its exact original Workers");
            }
        }
        var coordinatorArgs = new ArrayList<>(coordinatorReleaseArguments);
        coordinatorArgs.addAll(args);
        coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
        enrollOrdinaryWorkers();
    }

    /** Fixture-only Dataset grant, composed with (never replacing) the independently signed extent role. */
    org.pangrova.protocol.v2.WorkerExecutionIdentity enrollExtentDatasetFixture(Path pageReport, Path blobReport,
            Path flightReport) throws Exception {
        if (!workerReleaseArguments.contains("--lance-blob-extent-release")
                || !coordinatorReleaseArguments.contains("--lance-blob-extent-release")
                || workerReleaseArguments.contains("--dataset-release")) {
            throw new IllegalStateException("Extent and Dataset fixture roles must be enrolled independently once");
        }
        String id = workerId(1);
        var previous = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(previous.capabilityInventory()).toByteArray();
        var dir = Files.createDirectory(workspace.resolve("extent-dataset-fixture"));
        var args = LocalReleaseEvidence.DATASET.signedArguments(dir, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                role -> role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT
                        ? "LANCE:S3:RETAINED_BLOB_FLIGHT_V1:" + id : "LANCE",
                Map.of(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON, pageReport,
                        TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ, blobReport,
                        TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT, flightReport), inventory);
        var workerArgs = new ArrayList<>(workerReleaseArguments);
        workerArgs.addAll(args);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact",
                artifacts.roleArtifact("coordinator").toString()));
        stopWorkers();
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(id);
        startWorker(workerId(2));
        var coordinatorArgs = new ArrayList<>(coordinatorReleaseArguments);
        coordinatorArgs.addAll(args);
        coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
        enrollOrdinaryWorkers();
        var live = acceptedWorkers.get(id).request();
        if (!java.util.Arrays.equals(CapabilityInventoryCodec.decode(live.capabilityInventory()).toByteArray(),
                inventory) || live.workerExecutionIdentity().equals(previous.workerExecutionIdentity())
                || live.copyTaskTlsPort() != blobExtentWorkerPorts.get(id)) {
            throw new IllegalStateException("Extent Dataset fixture did not enroll the actual replacement Worker");
        }
        return live.workerExecutionIdentity().toProto();
    }

    void enrollRealtimeEventWorkers(URI qualifiedEndpoint) throws Exception {
        enrollOrdinaryWorkers(() -> configureRealtimeEventProbe(qualifiedEndpoint));
    }

    private void enrollOrdinaryWorkers(WhileCoordinatorStopped configure) throws Exception {
        var peers = new LinkedHashMap<String, org.pangrova.coordination.api.membership.WorkerRegistrationIdentity>();
        for (var worker : workers.entrySet()) {
            requireAlive(worker.getValue());
            String id = worker.getKey();
            var actual = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(
                    workspace.resolve("admission-" + id));
            var registered = acceptedWorkers.get(id).request().workerExecutionIdentity();
            if (!actual.ownershipDomainId().equals(registered.admissionDomainId())
                    || !actual.incarnationId().equals(registered.incarnationId())) {
                throw new IllegalStateException("Local Worker identity differs from registration: " + id);
            }
            try (var leaf = Files.newInputStream(workerIdentities.get(id).certificateChain())) {
                var certificate = java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(leaf);
                peers.put(org.pangrova.common.crypto.Sha256Digests.sha256Hex(certificate.getEncoded()),
                        new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(id,
                                actual.ownershipDomainId(), actual.incarnationId()));
            }
        }
        reports.setMembershipUnavailable(true);
        try {
            stopCoordinator();
            configure.run();
            JsonMapperFactory.shared().writeValue(ordinaryRoster().toFile(),
                    Map.of("version", 1, "port", ordinaryReceiptPort, "peers", peers));
            if (nativeObserver != null && nativeObserver.coordinator == null && originalSdkWrites) {
                JsonMapperFactory.shared().writeValue(nativeObserver.ordinaryRoster().toFile(),
                        Map.of("version", 1, "port", nativeObserver.ordinaryReceiptPort, "peers", peers));
            }
            launchQueryCoordinator();
        } finally {
            reports.setMembershipUnavailable(false);
        }
        long started = System.nanoTime();
        for (var worker : workers.entrySet()) awaitRegistration(worker.getKey(), started, worker.getValue());
    }

    /** Dedicated trusted fixture entry only; packaged role jars retain their verified classpath and precedence. */
    Path enableCoordinatorQualification(Class<?> launcher, String directoryProperty, String directoryName,
            Class<?>... supportingFixtures) throws IOException {
        if (coordinator != null || coordinatorQualification != null
                || !directoryProperty.startsWith("pangrova.test.") || !directoryName.matches("[a-z-]+")) {
            throw new IllegalStateException("Configure the test-only qualification before starting Coordinator");
        }
        Path directory = Files.createDirectory(workspace.resolve(directoryName));
        coordinatorQualification = new CoordinatorQualification(launcher, directoryProperty, directory,
                List.of(supportingFixtures));
        return directory;
    }

    void enableExactParquetCheckpoints() {
        if (!indexing || coordinator != null) {
            throw new IllegalStateException("Configure SSD pages before starting a cache-enabled Worker");
        }
        exactParquetCheckpoints = true;
    }

    Path dataPageDirectory(String worker) {
        if (!exactParquetCheckpoints || !workerIdentities.containsKey(worker)) {
            throw new IllegalArgumentException("No private SSD directory for this Worker");
        }
        return workspace.resolve(worker + "-data-pages");
    }

    void enableIcebergScalarRefresh() {
        configureIcebergScalarArtifacts();
        automaticIndexRefresh = true;
    }

    void configureIcebergScalarArtifacts() {
        configureScalarArtifacts("s3://fixture-bucket/warehouse/indexes");
    }

    void configureScalarArtifacts(String root) {
        if (!indexing || coordinator != null || artifactRoot != null || root == null || root.isBlank()) {
            throw new IllegalStateException("An indexed fleet requires an unset artifact destination");
        }
        artifactRoot = root;
    }

    /** Normal artifact configuration within the existing source warehouse, without a qualification launcher. */
    void limitTenantArtifactBytes(long bytes) {
        if (!indexing || coordinator != null || bytes <= 0) {
            throw new IllegalArgumentException("Set a positive artifact ceiling before starting the indexed Worker");
        }
        artifactTenantBytes = bytes;
    }

    void configureLocalMaterializedArtifactRoot() throws IOException {
        if (coordinator != null || artifactRoot != null) {
            throw new IllegalStateException("Configure exactly one artifact root before Coordinator startup");
        }
        artifactRoot = Files.createDirectory(warehouse.resolve("dataset-artifacts")).toString();
    }

    Path enableMaterializedDatasetQualification() throws IOException {
        configureLocalMaterializedArtifactRoot();
        return enableCoordinatorQualification(
                MaterializedDatasetQualificationMain.class,
                "pangrova.test.materialized-qualification", "materialized-qualification");
    }

    /** Test-only owner and trust are distinct from ordinary Worker bootstrap and task credentials. */
    Path enableOssMaterializedDatasetQualification(String ossArtifactRoot, Path ca) throws IOException {
        if (coordinator != null || artifactRoot != null || !ossArtifactRoot.startsWith("oss://")) {
            throw new IllegalStateException("Configure exactly one private materialized fixture before startup");
        }
        artifactRoot = ossArtifactRoot;
        ossQualificationCa = ca.toRealPath();
        return enableCoordinatorQualification(
                MaterializedDatasetQualificationMain.class,
                "pangrova.test.materialized-qualification", "materialized-qualification");
    }

    /** Only TLS trust for the ordinary typed OSS target fixture; no private qualification is activated. */
    void configureTypedOssTargetTrust(Path ca) throws IOException {
        if (coordinator != null || ossQualificationCa != null || originalOssBlobTrustCa != null) {
            throw new IllegalStateException("Configure the independent OSS fixture before startup");
        }
        originalOssBlobTrustCa = ca.toRealPath();
    }

    void configureTypedOssWriter(GeneratedValuesOssObjects target) throws IOException {
        configureTypedOssTargetTrust(target.ca());
        typedOssWriter = true;
    }

    /** Test-only native OSS trust, retaining the ordinary worker launcher rather than artifact qualification. */
    Path enableOriginalOssBlobQualification(Path ca) throws IOException {
        if (coordinator != null || ossQualificationCa != null || originalOssBlobTrustCa != null) {
            throw new IllegalStateException("Configure the original OSS fixture before startup");
        }
        originalOssBlobTrustCa = ca.toRealPath();
        return enableCoordinatorQualification(
                org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain.class,
                org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain.DIRECTORY_PROPERTY,
                "original-oss-blob", org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification.class,
                org.pangrova.server.coordinator.bootstrap.ManagedBlobConfirmationFixture.class);
    }

    void configureOrdinaryOssCompactionTls(Path ca, Path trustStore) throws IOException {
        configureOrdinaryTls(ca, trustStore, false);
    }

    void configureOrdinaryS3Tls(Path ca, Path trustStore) throws IOException {
        configureOrdinaryTls(ca, trustStore, true);
    }

    private void configureOrdinaryTls(Path ca, Path trustStore, boolean s3) throws IOException {
        if (coordinator != null || ossQualificationCa != null || originalOssBlobTrustCa != null
                || ordinaryWriteTrustStore != null || externalRegistrationTrustStore != null
                || stageStorage != null) {
            throw new IllegalStateException("Configure one isolated ordinary storage trust before startup");
        }
        if (s3) ordinaryS3Ca = ca.toRealPath();
        else ordinaryOssCompactionCa = ca.toRealPath();
        ordinaryWriteTrustStore = trustStore.toRealPath();
    }

    void restartWithOssScalarIndexPair(Path sourceManifest) throws Exception {
        restartWithIndexPair(sourceManifest, "LANCE15:OSS:STABLE_ID:BTREE:",
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE);
    }

    void restartWithScalarIndexPair(Path sourceManifest) throws Exception {
        restartWithIndexPair(sourceManifest, "LANCE15:S3:STABLE_ID:BTREE:",
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE);
    }

    /** The SDK chooses one segment UUID per original fragment. The second Worker observes independently. */
    void restartWithThreeSegmentScalarIndexPair(Path sourceManifest) throws Exception {
        restartWithIndexPair(sourceManifest, "LANCE15:S3:STABLE_ID:BTREE_SDK_EXACT_THREE:",
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE);
    }

    private static String searchProfile(int dimensions) {
        return dimensions > 0 ? "LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:" + dimensions + ":"
                : "LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15:";
    }

    void restartWithSearchIndexPair(Path sourceManifest, int dimensions) throws Exception {
        restartWithIndexPair(sourceManifest, searchProfile(dimensions),
                TrustedReleaseRole.OFFICIAL_INDEX_BUILD, TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE);
    }

    private void restartWithIndexPair(Path sourceManifest, String prefix, TrustedReleaseRole build,
            TrustedReleaseRole observer) throws Exception {
        var first = acceptedWorkers.get(workerId(1)).request();
        var second = acceptedWorkers.get(workerId(2)).request();
        var inventory = CapabilityInventoryCodec.decode(first.capabilityInventory());
        if (!inventory.equals(CapabilityInventoryCodec.decode(second.capabilityInventory()))) {
            throw new IllegalStateException("Expected the same registered Native build on both index Workers");
        }
        // Test trust only. Bind distinct roles to the original source independently reopened by the SDK.
        var args = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                role -> prefix + workerId(role == build ? 1 : 2),
                Map.of(build, sourceManifest, observer, sourceManifest), inventory.toByteArray());
        restartIndexWorkers(args);
    }

    /** Test-only independent selected-read proof for the actual externally observed version. */
    void restartWithScalarReader(Path report) throws Exception {
        restartWithScalarReader(report, "LANCE15:S3:STABLE_ID:BTREE:EQUALITY:");
    }

    org.pangrova.protocol.v2.WorkerExecutionIdentity restartWithThreeSegmentScalarReader(Path report)
            throws Exception {
        return restartIndependentScalarReader(report, "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_THREE:");
    }

    org.pangrova.protocol.v2.WorkerExecutionIdentity restartWithOssScalarReader(Path report) throws Exception {
        return restartIndependentScalarReader(report, "LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:");
    }

    private org.pangrova.protocol.v2.WorkerExecutionIdentity restartIndependentScalarReader(Path report,
            String release) throws Exception {
        var previous = acceptedWorkers.get(workerId(1)).request().workerExecutionIdentity();
        restartWithScalarReader(report, release);
        var actual = acceptedWorkers.get(workerId(1)).request().workerExecutionIdentity();
        if (!actual.admissionDomainId().equals(previous.admissionDomainId())
                || actual.incarnationId().equals(previous.incarnationId())
                || actual.equals(acceptedWorkers.get(workerId(2)).request().workerExecutionIdentity())) {
            throw new IllegalStateException("Selected reader must own its independently enrolled process");
        }
        return actual.toProto();
    }

    private void restartWithScalarReader(Path report, String release) throws Exception {
        String reader = workerId(1);
        var inventory = CapabilityInventoryCodec.decode(acceptedWorkers.get(reader).request().capabilityInventory());
        var args = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                release + reader,
                Map.of(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ, report), inventory.toByteArray());
        restartIndexWorkers(args);
    }

    void restartWithSearchReader(Path report, int dimensions) throws Exception {
        String reader = workerId(1);
        var inventory = CapabilityInventoryCodec.decode(acceptedWorkers.get(reader).request().capabilityInventory());
        String prefix = searchProfile(dimensions);
        var args = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), prefix + reader,
                Map.of(TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ, report), inventory.toByteArray());
        restartIndexWorkers(args);
    }

    /** One test-only reader lease for the actual two new Worker processes. Keeps, never substitutes for, SDK write authority. */
    void enrollFixedPaimonOssInputs(org.pangrova.protocol.catalog.PaimonRetainedPublication current,Path sdkReadReport) throws Exception {
        if (!originalSdkWrites || !workerReleaseArguments.contains("--paimon-write-release")
                || !coordinatorReleaseArguments.contains("--paimon-write-release") || workerReleaseArguments.contains("--dataset-release")
                || !current.root().scope().tableRoot().startsWith("oss://") || current.snapshot()<=0) {
            throw new IllegalStateException("Original OSS source and completed SDK writer setup are required");
        }
        var root=current.root();
        var binding=catalogBinding(originalPaimonInput(root.deployment().catalog()).declaration());
        var source=new org.pangrova.protocol.catalog.PaimonOssLogicalReadSource(binding,root.tenant(),root.scope().tableRoot(),root.scope().namespaceId());
        if (!source.matches(root.deployment())) throw new SecurityException("Catalog incarnation changed before fixed-key qualification");
        var previous=Map.copyOf(acceptedWorkers);
        String a=workerId(1),b=workerId(2);
        var inventory=CapabilityInventoryCodec.decode(previous.get(a).request().capabilityInventory());
        if(!inventory.equals(CapabilityInventoryCodec.decode(previous.get(b).request().capabilityInventory())))
            throw new SecurityException("Fixed-key Workers are on different Native inventories");
        var reader=LocalReleaseEvidence.DATASET;
        var release=reader.prepare(Files.createDirectory(workspace.resolve("fixed-oss-input-role"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))).toRealPath());
        var readArgs=reader.arguments(release);
        var workersArgs=new ArrayList<>(workerReleaseArguments);workersArgs.addAll(readArgs);
        workersArgs.addAll(List.of("--dataset-coordinator-artifact",artifacts.roleArtifact("coordinator").toString(),"--dataset-await-signed-release"));
        var coordArgs=new ArrayList<>(coordinatorReleaseArguments);coordArgs.addAll(readArgs);
        stopWorkers();
        // The old compaction manifest names retired Worker incarnations. This query-only qualification
        // uses only its independently retained SDK write grant and a fresh ordinary/read roster.
        compactionManifest=null;compactionProvider=null;compactionWorkers=Map.of();
        ordinaryReceiptPort=availablePort();workerReleaseArguments=List.copyOf(workersArgs);
        var signed=new java.util.HashMap<String,org.pangrova.protocol.execution.identity.WorkerExecutionIdentity>();
        AfterWorkerLaunch sign=ignored->{
            var cohorts=new java.util.HashSet<String>();
            for(var id:List.of(a,b)){
                var participant=stagedOssWorker(id,previous.get(id).request());
                signed.put(id,participant);
                cohorts.add(org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification.cohort(source,participant));
            }
            if(cohorts.size()!=2)throw new SecurityException("Two original OSS role identities required");
            reader.signedCohorts(release,artifacts,LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),role->cohorts,
                    Map.of(TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ,sdkReadReport),inventory.toByteArray());
        };
        startWorker(a,first->startWorker(b,sign));
        for(var id:List.of(a,b)){
            var registered=acceptedWorkers.get(id).request();
            if(!signed.get(id).equals(registered.workerExecutionIdentity())
                    || !inventory.equals(CapabilityInventoryCodec.decode(registered.capabilityInventory())))
                throw new SecurityException("Registered OSS worker differs from original signed process");
        }
        coordinatorReleaseArguments=List.copyOf(coordArgs);
        enrollOrdinaryWorkers();
    }

    void restartWithPaimonSnapshotHistory(org.pangrova.protocol.catalog.PaimonServingCatalog.Selected boundary,
            Path report) throws Exception {
        restartWithPaimonMetadata(boundary, org.pangrova.connector.api.enums.MetadataTableKind.SNAPSHOTS, report);
    }

    void restartWithPaimonMetadata(org.pangrova.protocol.catalog.PaimonServingCatalog.Selected boundary,
            org.pangrova.connector.api.enums.MetadataTableKind kind, Path report) throws Exception {
        var scope = org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification.source(boundary, kind);
        restartWithSignedPaimonRead(scope, report);
    }

    void restartWithPaimonLookupRead(org.pangrova.protocol.catalog.PaimonServingCatalog.Selected boundary,
            Path report) throws Exception {
        var scope = org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification.lookupMorSource(boundary);
        restartWithSignedPaimonRead(scope, report);
    }

    private void restartWithSignedPaimonRead(
            org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource scope, Path report) throws Exception {
        String id = workerId(1);
        var registered = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(registered.capabilityInventory());
        String cohort = org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification.cohort(
                scope, id, registered.workerExecutionIdentity().admissionDomainId());
        String sourceCommit = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var args = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts, sourceCommit, cohort,
                Map.of(TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY, report), inventory.toByteArray());
        restartIndexWorkers(args);
        var replacement = acceptedWorkers.get(id).request().workerExecutionIdentity();
        if (!registered.workerExecutionIdentity().admissionDomainId().equals(replacement.admissionDomainId())
                || registered.workerExecutionIdentity().incarnationId().equals(replacement.incarnationId())) {
            throw new IllegalStateException("Paimon history startup must register a new process in its original domain");
        }
    }

    private void restartIndexWorkers(List<String> args) throws Exception {
        stopWorkers();
        compactionWorkers = Map.of();
        compactionManifest = null;
        var workerArgs = new ArrayList<>(args);
        workerArgs.add("--dataset-coordinator-artifact");
        workerArgs.add(artifacts.roleArtifact("coordinator").toString());
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(workerId(1));
        startWorker(workerId(2));
        coordinatorReleaseArguments = args;
        enrollOrdinaryWorkers();
    }

    /** Authorize only original SDK writes for the observed catalog, without installing COMPACT roles or changing cohort size. */
    void enrollManagedDatasetSource(IndependentStageStorage storage, String catalog) throws Exception {
        if (stageStorage != storage || ordinaryReceiptPort <= 0 || originalSdkWrites
                || !datasetSourceCoordinatorArguments.isEmpty() || workers.isEmpty()) {
            throw new IllegalStateException("Expected one running, unenrolled managed source with owned storage");
        }
        var directory = Files.createDirectory(workspace.resolve("dataset-source-original-write"));
        var report = ManagedDatasetCatalogFixture.emptySource(this, storage, catalog, directory, nativeAllocation);
        var cohort = org.pangrova.protocol.catalog.OriginalSdkWriteQualification.cohort(
                catalogBinding(catalog), ProcessSecurityAuthority.TENANT);
        var inventory = CapabilityInventoryCodec.decode(acceptedWorkers.get(workerId(1)).request().capabilityInventory());
        var args = LocalReleaseEvidence.ICEBERG_WRITE.signedArguments(directory, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), cohort,
                Map.of(TrustedReleaseRole.ICEBERG_ORIGINAL_SDK_WRITE, report), inventory.toByteArray());
        var coordinatorArgs = new ArrayList<>(args);
        coordinatorArgs.addAll(List.of("--iceberg-write-drafts", Files.createDirectory(directory.resolve("coordinator-drafts")).toString()));
        var workerArgs = new ArrayList<>(args);
        workerArgs.addAll(List.of("--iceberg-write-coordinator-artifact", artifacts.roleArtifact("coordinator").toString()));
        if (nativeAllocation != null) {
            var paimon = IndependentPaimonQualification.qualify(storage, nativeAllocation, artifacts,
                    Files.createDirectory(workspace.resolve("paimon-original-write")), inventory.toByteArray());
            coordinatorArgs.addAll(paimon.coordinatorArguments());
            workerArgs.addAll(paimon.workerArguments());
        }
        datasetSourceCoordinatorArguments = List.copyOf(coordinatorArgs);
        datasetSourceWorkerArguments = List.copyOf(workerArgs);
        var ids = List.copyOf(workers.keySet());
        stopWorkers();
        originalSdkWrites = true;
        enrollingNativeWorkers = nativeAllocation != null;
        try {
            for (String id : ids) {
                startWorker(id);
                if (!inventory.equals(CapabilityInventoryCodec.decode(acceptedWorkers.get(id).request().capabilityInventory()))) {
                    throw new IllegalStateException("Original Dataset source Worker inventory changed: " + id);
                }
            }
        } finally {
            enrollingNativeWorkers = false;
        }
        enrollOrdinaryWorkers();
        if (nativeObserver != null) {
            nativeObserver.reports.connect(URI.create("http://127.0.0.1:" + nativeObserver.coordinatorPort));
            nativeObserver.launchQueryCoordinator();
            nativeObserver.awaitHealth("Native observer", nativeObserver.coordinator,
                    COORDINATOR_HOST, nativeObserver.coordinatorPort);
            IndependentNativeQualification.install(this, nativeAllocation, catalog, coordinatorId(),
                    nativeObserver.coordinatorId());
            installedNativeCatalog = catalog;
        }
    }

    void enrollIcebergWrites(String catalog, Path report) throws Exception {
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.ICEBERG, new SdkCatalog(catalog, report)));
    }

    /** Fixture-only independent source/typed-output roles on the exact original writer process. */
    void enrollIcebergWritesWithTypedGeneratedOss(String catalog, Path originalWriteReport, Path localArtifactRoot,
            Path candidateReport) throws Exception {
        if (!typedStorageWorkerArguments.isEmpty() || originalOssBlobTrustCa == null
                || !Files.isRegularFile(originalOssBlobTrustCa)) {
            throw new IllegalStateException("Expected one isolated OSS source/typed storage fixture");
        }
        String id = workerId(1);
        var inventory = CapabilityInventoryCodec.decode(acceptedWorkers.get(id).request().capabilityInventory())
                .toByteArray();
        Path proofRoot = Files.createDirectory(workspace.resolve("typed-generated-oss-source-release"));
        var generated = LocalReleaseEvidence.ICEBERG_OSS_GENERATED_SOURCE.signedArguments(
                Files.createDirectory(proofRoot.resolve("generated-source")), artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "ICEBERG:OSS:LOCAL:GENERATED_SOURCE_V1:" + id,
                Map.of(TrustedReleaseRole.ICEBERG_OSS_GENERATED_SOURCE, candidateReport), inventory);
        var typed = LocalReleaseEvidence.DATASET.signedArguments(
                Files.createDirectory(proofRoot.resolve("typed-sink")), artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:" + id,
                Map.of(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED, candidateReport), inventory);
        var coordinatorArgs = new ArrayList<>(generated);
        coordinatorArgs.addAll(List.of("--iceberg-oss-generated-source-local-root",
                localArtifactRoot.toRealPath().toString()));
        coordinatorArgs.addAll(typed);
        var workerArgs = new ArrayList<>(coordinatorArgs);
        workerArgs.addAll(List.of("--iceberg-oss-generated-source-coordinator-artifact",
                artifacts.roleArtifact("coordinator").toString(),
                "--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString()));
        typedStorageWorkerArguments = List.copyOf(workerArgs);
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.ICEBERG, new SdkCatalog(catalog, originalWriteReport)),
                false, null, coordinatorArgs);
    }

    void enrollPaimonCompaction(String catalog, Path report) throws Exception {
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.PAIMON, new SdkCatalog(catalog, report)));
    }

    private int partitionSdkFiles;
    private long partitionSdkHeap;
    void qualifyOriginalPartitionCompaction(int minimum,long bytes) {
        if(minimum<2 || minimum>16 || bytes<16L<<20 || bytes>4096L<<20)throw new IllegalArgumentException("Invalid native SDK budget");
        partitionSdkFiles=minimum;partitionSdkHeap=bytes;
    }
    private long sdkHeapMiB() {return Math.max(768,128+((partitionSdkHeap+((1L<<20)-1))>>20));}
    private boolean unsubmittedPaimon;
    void qualifyUnsubmittedPaimon() { unsubmittedPaimon=true; }

    void enrollPaimonSequence(String catalog, Path report, boolean sealedOnly) throws Exception {
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.PAIMON, new SdkCatalog(catalog, report)),
                false, null, List.of(), true, sealedOnly);
    }

    record SdkCatalog(String name, Path report) {}

    void enrollPaimonMow(String catalog, Path report) throws Exception {
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.PAIMON, new SdkCatalog(catalog, report)), true, null);
    }

    void enrollPaimonLookup(String catalog, Path report,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root root) throws Exception {
        enrollSdkCompaction(Map.of(SdkCompactionFixtureManifest.PAIMON, new SdkCatalog(catalog, report)), false,
                java.util.Objects.requireNonNull(root));
    }

    void enrollSdkCompaction(Map<SdkCompactionFixtureManifest, SdkCatalog> bindings) throws Exception {
        enrollSdkCompaction(bindings, false, null);
    }

    private void enrollSdkCompaction(Map<SdkCompactionFixtureManifest, SdkCatalog> bindings, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup) throws Exception {
        enrollSdkCompaction(bindings, fixedMow, lookup, List.of());
    }

    private void enrollSdkCompaction(Map<SdkCompactionFixtureManifest, SdkCatalog> bindings, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup, List<String> coordinatorExtra)
            throws Exception {
        enrollSdkCompaction(bindings, fixedMow, lookup, coordinatorExtra, false, false);
    }

    private void enrollSdkCompaction(Map<SdkCompactionFixtureManifest, SdkCatalog> bindings, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup, List<String> coordinatorExtra,
            boolean paimonSequence, boolean sealedOnly) throws Exception {
        var formats = bindings.keySet().stream().sorted().toList();
        String format = formats.size() == 1 ? formats.get(0).format() : "mixed";
        var inventory = CapabilityInventoryCodec.decode(acceptedWorkers.get(workerId(1)).request().capabilityInventory());
        String purpose = lookup == null ? format : format + "-lookup";
        var root = Files.createDirectory(workspace.resolve(purpose + "-issued"));
        var declarations = new LinkedHashMap<SdkCompactionFixtureManifest, CatalogExecutionBinding>();
        var coordinatorArgs = new ArrayList<String>();
        var workerArgs = new ArrayList<String>();
        for (var sdk : formats) {
            var catalog = bindings.get(sdk);
            var privateSource = sdk == SdkCompactionFixtureManifest.PAIMON ? security.paimonFirstRead()
                    .filter(seed -> seed.privateCreateRequest() != null && seed.catalog().name().equals(catalog.name()))
                    .map(IndependentLocalProcesses::privatePaimonSource) : Optional.<org.pangrova.protocol.catalog.PrivatePaimonWriterSource>empty();
            var binding = privateSource.isPresent() ? privateSource.orElseThrow().binding() : sdk == SdkCompactionFixtureManifest.PAIMON
                    ? catalogBinding(originalPaimonInput(catalog.name()).declaration()) : catalogBinding(catalog.name());
            declarations.put(sdk, binding);
            var cohort = org.pangrova.protocol.catalog.OriginalSdkWriteQualification.cohort(
                    binding, ProcessSecurityAuthority.TENANT);
            var evidence = switch (sdk) {
                case ICEBERG -> LocalReleaseEvidence.ICEBERG_WRITE;
                case PAIMON -> LocalReleaseEvidence.PAIMON_WRITE;
            };
            var role = switch (sdk) {
                case ICEBERG -> TrustedReleaseRole.ICEBERG_ORIGINAL_SDK_WRITE;
                case PAIMON -> TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE;
            };
            var location = Files.createDirectory(root.resolve(sdk.format()));
            List<String> args;
            if (privateSource.isPresent()) {
                var source = privateSource.orElseThrow();
                args = evidence.signedCohorts(evidence.prepare(location), artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                        ignored -> source.requiredCohorts(), Map.of(role, catalog.report()), inventory.toByteArray());
                var raw = location.resolve("original-private-oss.json");
                Files.write(raw, org.pangrova.common.json.JsonMapperFactory.writer().writeValueAsBytes(source));
                workerArgs.addAll(List.of("--paimon-write-private-source", raw.toString()));
            } else {
                args = evidence.signedArguments(location, artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), cohort,
                        Map.of(role, catalog.report()), inventory.toByteArray());
            }
            var prefix = "--" + sdk.format() + "-write-";
            coordinatorArgs.addAll(args);
            var drafts = Files.createDirectory(location.resolve("drafts"));
            coordinatorArgs.addAll(List.of(prefix + "drafts", drafts.toString()));
            workerArgs.addAll(args);
            workerArgs.addAll(List.of(prefix + "coordinator-artifact",
                    artifacts.roleArtifact("coordinator").toString()));
        }
        stopWorkers();
        workerReleaseArguments = List.copyOf(workerArgs);
        originalSdkWrites = true;
        int port = availablePort();
        var origin = URI.create("https://localhost:" + port);
        var configured = new LinkedHashMap<String, LocalCompactionWorker>();
        var peers = new ArrayList<SdkCompactionFixtureManifest.Peer>();
        for (int index : List.of(1, 2)) {
            var id = workerId(index);
            var token = independentCompactionToken(purpose + "-" + index);
            String paimonRole = fixedMow ? "paimon-fixed-mow" : lookup == null ? "paimon" : "paimon-lookup-mor";
            configured.put(id, LocalCompactionWorker.sdk(formats, root.resolve(id), tls.root(), token,
                    origin, paimonRole));
            compactionWorkers = Map.copyOf(configured);
            startWorker(id);
            var live = acceptedWorkers.get(id).request();
            if (!inventory.equals(CapabilityInventoryCodec.decode(live.capabilityInventory()))) {
                throw new IllegalStateException(format + " Worker inventory changed after enrollment");
            }
            peers.add(new SdkCompactionFixtureManifest.Peer(id, live.workerExecutionIdentity(), token));
        }
        var manifest = SdkCompactionFixtureManifest.write(root, port, coordinatorIdentity,
                tls.root(), ProcessSecurityAuthority.TENANT, declarations, peers, fixedMow, lookup, paimonSequence, sealedOnly, unsubmittedPaimon, partitionSdkFiles, partitionSdkHeap);
        enrollOrdinaryWorkers(() -> {
            coordinatorArgs.addAll(coordinatorExtra);
            coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
            compactionProvider = format + "-static";
            compactionManifest = manifest;
        });
    }

    record CompactionPorts(int producer, int observer) {}

    /** Bind real registered processes to independently signed roles in the production static deployment. */
    CompactionPorts restartWithIndexedLanceCompaction(String catalog, Map<TrustedReleaseRole, Path> roleReports)
            throws Exception {
        return restartWithLanceCompaction(catalog, roleReports, LanceIndexedCompactionFixtureManifest.Cohort.INDEXED_S3);
    }

    CompactionPorts restartWithLanceCompaction(String catalog, Map<TrustedReleaseRole, Path> roleReports,
            LanceIndexedCompactionFixtureManifest.Cohort cohort) throws Exception {
        if (stageStorage != null || !stageWorkerReleaseArguments.isEmpty()) {
            throw new IllegalStateException("Lance COMPACT fixture cannot replace the original FILE fixture port");
        }
        String producer = workerId(1);
        String observer = workerId(2);
        var oldProducer = acceptedWorkers.get(producer).request();
        var oldObserver = acceptedWorkers.get(observer).request();
        var inventory = CapabilityInventoryCodec.decode(oldProducer.capabilityInventory());
        if (!inventory.equals(CapabilityInventoryCodec.decode(oldObserver.capabilityInventory()))) {
            throw new IllegalStateException("Lance COMPACT requires the same Native build on both Workers");
        }
        var binding = catalogBinding(catalog);
        var root = Files.createDirectory(workspace.resolve("lance-compact"));
        LocalReleaseEvidence.writeLanceCompactionBundles(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), inventory.toByteArray(), roleReports, cohort);
        int controlPort = availablePort();
        URI origin = URI.create("https://localhost:" + controlPort);
        var producerToken = independentCompactionToken("lance-producer");
        var observerToken = independentCompactionToken("lance-observer");
        // Coordinator calls the existing private task listener. Only the reverse
        // stage channels use independent, per-Worker credentials.
        var coordinatorToken = Files.writeString(privateFile("lance-coordinator", ".token"), internalSecret);
        var coordinatorArtifact = artifacts.roleArtifact("coordinator");
        int producerPort = availablePort();
        int observerPort = availablePort();
        if (producerPort == observerPort || producerPort == controlPort || observerPort == controlPort) {
            throw new IllegalStateException("Independent Lance fixture listeners received overlapping ports");
        }
        stopWorkers();
        workerReleaseArguments = List.of();
        compactionWorkers = Map.of(producer, LocalCompactionWorker.prepare(root, coordinatorArtifact,
                        coordinatorIdentity.certificateChain(), tls.root(), producerToken, origin, producerPort, true,
                        cohort.indexedSpillBytes()),
                observer, LocalCompactionWorker.prepare(root, coordinatorArtifact,
                        coordinatorIdentity.certificateChain(), tls.root(), observerToken, origin, observerPort,
                        false, 0));
        startWorker(producer);
        startWorker(observer);
        var producerPeer = compactionPeer(oldProducer, producerPort, producerToken);
        var observerPeer = compactionPeer(oldObserver, observerPort, observerToken);
        var manifest = LanceIndexedCompactionFixtureManifest.write(root, controlPort, coordinatorIdentity,
                tls.root(), coordinatorToken, ProcessSecurityAuthority.TENANT, binding, producerPeer, observerPeer, cohort);
        restartStageCoordinatorKeepingWorkers(() -> {
            coordinatorQualification = null;
            coordinatorReleaseArguments = List.of();
            compactionProvider = "lance-static";
            compactionManifest = manifest;
        });
        return new CompactionPorts(producerPort, observerPort);
    }

    private Path independentCompactionToken(String role) throws IOException {
        return Files.writeString(privateFile(role, ".token"), UUID.randomUUID() + ":" + UUID.randomUUID());
    }

    private LanceIndexedCompactionFixtureManifest.Peer compactionPeer(
            WorkerRegistrationRequest original, int port, Path token) throws Exception {
        String id = original.workerId();
        var live = acceptedWorkers.get(id).request();
        if (!live.capabilityInventory().equals(original.capabilityInventory())
                || live.workerExecutionIdentity().equals(original.workerExecutionIdentity())
                || live.copyTaskTlsPort() != port) {
            throw new IllegalStateException("Lance fixture did not enroll the exact replacement Worker: " + id);
        }
        var inventorySha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                CapabilityInventoryCodec.decode(live.capabilityInventory()).toByteArray());
        return new LanceIndexedCompactionFixtureManifest.Peer(new LanceCompactionPeerIdentity(id,
                live.workerExecutionIdentity(), live.httpHost(), live.httpPort(), live.copyTaskTlsPort(), inventorySha),
                FrozenStageFixturePeer.originalCertificateDigest(workerIdentities.get(id).certificateChain()), token);
    }

    /** The two private reports and signed roles belong to the new, actually staged Worker process. */
    void restartWithOssStableMutation(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot input,
            Path readReport, Path writeReport, boolean deleteOnly) throws Exception {
        var previous = Map.copyOf(acceptedWorkers);
        var original = previous.get(workerId(1)).request();
        byte[] inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        var binding = catalogBinding(input.deployment().catalog());
        var permissions = java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
        var reader = LocalReleaseEvidence.DATASET;
        var writer = LocalReleaseEvidence.OSS_STABLE_MUTATION;
        var read = reader.prepare(Files.createDirectory(workspace.resolve("oss-target-read"), permissions).toRealPath());
        var write = writer.prepare(Files.createDirectory(workspace.resolve("oss-target-write"), permissions).toRealPath());
        var common = new ArrayList<>(reader.arguments(read));
        common.addAll(writer.arguments(write));
        var workerArgs = new ArrayList<>(common);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--dataset-await-signed-release"));
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        workerReleaseArguments = List.copyOf(workerArgs);
        AfterWorkerLaunch sign = ignored -> {
            var source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
            var readers = new java.util.HashSet<String>();
            var writers = new java.util.HashSet<String>();
            for (var id : workers.keySet()) {
                var staged = stagedOssWorker(id, previous.get(id).request());
                readers.add(org.pangrova.protocol.catalog.LanceOssSelectedReadQualification
                        .cohort(input, binding, staged));
                if (deleteOnly) {
                    writers.add(org.pangrova.protocol.catalog.LanceOssStableMutationQualification
                            .deleteCohort(input, binding, id, staged));
                } else {
                    writers.add(org.pangrova.protocol.catalog.LanceOssStableMutationQualification.cohort(input,
                            binding, org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE,
                            id, staged));
                    writers.add(org.pangrova.protocol.catalog.LanceOssStableMutationQualification.cohort(input,
                            binding, org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE,
                            id, staged));
                }
            }
            // Both participants wait on the same signed roster. Publish the reader signal last.
            org.assertj.core.api.Assertions.assertThat(readers).hasSize(deleteOnly ? 2 : 1);
            org.assertj.core.api.Assertions.assertThat(writers).hasSize(2);
            writer.signedCohorts(write, artifacts, source, role -> writers,
                    Map.of(TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION, writeReport), inventory);
            reader.signedCohorts(read, artifacts, source, role -> readers,
                    Map.of(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, readReport), inventory);
        };
        if (deleteOnly) {
            startWorker(workerId(1), first -> startWorker(workerId(2), sign));
        } else {
            startWorker(workerId(1), sign);
        }
        for (var id : workers.keySet()) {
            var registered = acceptedWorkers.get(id).request();
            var expected = stagedOssWorker(id, previous.get(id).request());
            if (!registered.workerExecutionIdentity().incarnationId().equals(expected.incarnationId())
                    || !Arrays.equals(inventory,
                            CapabilityInventoryCodec.decode(registered.capabilityInventory()).toByteArray())) {
                throw new IllegalStateException("OSS mutation registration differs from the signed process");
            }
        }
        coordinatorReleaseArguments = List.copyOf(common);
        enrollOrdinaryWorkers();
    }

    /** Test-only same-source read roles; official SDK observations are independent of the public Flight case. */
    void restartWithOssTensorFixture(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot source,
            Path selectedReport, Path tensorReport) throws Exception {
        if (LocalRuntimeArtifacts.hash(selectedReport).equals(LocalRuntimeArtifacts.hash(tensorReport))) {
            throw new IllegalArgumentException("Separate selected and typed observations are required");
        }
        String id = workerId(1);
        var previous = acceptedWorkers.get(id).request();
        byte[] inventory = CapabilityInventoryCodec.decode(previous.capabilityInventory()).toByteArray();
        var binding = catalogBinding(source.deployment().catalog());
        var issuer = LocalReleaseEvidence.DATASET;
        var root = Files.createDirectory(workspace.resolve("oss-tensor-read"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))).toRealPath();
        var signing = issuer.prepare(root);
        var args = issuer.arguments(signing);
        var workerArgs = new ArrayList<>(args);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--dataset-await-signed-release"));
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        workerReleaseArguments = List.copyOf(workerArgs);
        var observed = new java.util.concurrent.atomic.AtomicReference<
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity>();
        startWorker(id, ignored -> {
            var identity = stagedOssWorker(id, previous);
            observed.set(identity);
            issuer.signedArguments(signing, artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                    role -> switch (role) {
                        case LANCE_OSS_SELECTED_PARTITION_READ -> org.pangrova.protocol.catalog
                                .LanceOssSelectedReadQualification.cohort(source, binding, identity);
                        case DATASET_PUBLIC_LANCE_OSS_TENSOR_READ -> org.pangrova.protocol.catalog
                                .LanceOssTensorReadQualification.cohort(source, binding, identity);
                        default -> throw new IllegalArgumentException("Unexpected OSS tensor test role");
                    }, Map.of(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, selectedReport,
                            TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_TENSOR_READ, tensorReport), inventory);
        });
        var actual = acceptedWorkers.get(id).request();
        if (!actual.workerExecutionIdentity().equals(observed.get()) || !Arrays.equals(inventory,
                CapabilityInventoryCodec.decode(actual.capabilityInventory()).toByteArray())) {
            throw new IllegalStateException("Original OSS tensor Worker differs from its staged proof");
        }
        coordinatorReleaseArguments = args;
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
    }

    private org.pangrova.protocol.execution.identity.WorkerExecutionIdentity stagedOssWorker(
            String id, WorkerRegistrationRequest original) {
        var ledger = workspace.resolve("admission-" + id);
        var identity = org.awaitility.Awaitility.await("OSS target incarnation").atMost(Duration.ofSeconds(60))
                .until(() -> {
                    requireAlive(workers.get(id));
                    return org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
                }, value -> !value.incarnationId().equals(original.workerExecutionIdentity().incarnationId()));
        var staged = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                identity.ownershipDomainId(), identity.incarnationId());
        if (!staged.admissionDomainId().equals(original.workerExecutionIdentity().admissionDomainId())) {
            throw new IllegalStateException("OSS target Worker changed admission domains");
        }
        return staged;
    }

    /** Signs distinct test-only observations for the selected OSS cohort of the starting Worker. */
    org.pangrova.protocol.v2.WorkerExecutionIdentity restartWithStagedPublicOssBlobFixture(
            Path directory, Map<TrustedReleaseRole, Path> observations) throws Exception {
        var selectedRole = TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ;
        var roles = java.util.Set.of(TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
                TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT);
        if (!roles.equals(observations.keySet())) {
            throw new IllegalArgumentException("Expected three pre-admission OSS observations");
        }
        var digests = new java.util.HashSet<String>();
        for (Path report : observations.values()) {
            if (!digests.add(LocalRuntimeArtifacts.hash(report.toRealPath()))) {
                throw new IllegalArgumentException("OSS test roles require distinct observation digests");
            }
        }
        if (coordinatorQualification == null || !directory.equals(coordinatorQualification.directory())
                || coordinatorQualification.launcher()
                        != org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain.class
                || extentOssReadWorkerArguments.isEmpty() || workers.size() != 2) {
            throw new IllegalStateException("Public OSS admission requires the enrolled extent reader");
        }
        String id = workerId(2);
        enrollOrdinaryWorkers(() -> Files.writeString(directory.resolve("retained-reader"), id,
                java.nio.file.StandardOpenOption.CREATE_NEW));
        // Capture the original identity before the signed replacement starts.
        org.awaitility.Awaitility.await("original OSS reader identity").atMost(Duration.ofSeconds(60))
                .until(() -> coordinatorReceiptReady(directory.resolve("reader-ready")));
        var original = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        var ledger = workspace.resolve("admission-" + id);
        var releaseRoot = Files.createDirectory(workspace.resolve("public-oss-release"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))).toRealPath();
        var issuer = LocalReleaseEvidence.DATASET;
        var signing = issuer.prepare(releaseRoot);
        var args = issuer.arguments(signing);
        stopWorkers();
        extentOssReadWorkerArguments = List.of();
        ordinaryReceiptPort = availablePort();
        var workerArgs = new ArrayList<>(args);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--dataset-await-signed-release"));
        workerReleaseArguments = List.copyOf(workerArgs);
        var observed = new java.util.concurrent.atomic.AtomicReference<
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity>();
        startWorker(id, process -> {
            Path cohortFile = directory.resolve("selected-cohort.txt");
            org.awaitility.Awaitility.await("Coordinator selected OSS observation").atMost(Duration.ofSeconds(60))
                    .until(() -> {
                        requireAlive(process);
                        return coordinatorReceiptReady(cohortFile);
                    });
            var identity = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
            var staged = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    identity.ownershipDomainId(), identity.incarnationId());
            if (!staged.admissionDomainId().equals(original.workerExecutionIdentity().admissionDomainId())
                    || staged.incarnationId().equals(original.workerExecutionIdentity().incarnationId())) {
                throw new IllegalStateException("Staged OSS fixture did not start a new original Worker incarnation");
            }
            observed.set(staged);
            String selected = Files.readString(cohortFile);
            if (!digests.add(LocalRuntimeArtifacts.hash(cohortFile))) {
                throw new IllegalStateException("Selected OSS evidence must be its own observed artifact");
            }
            var observedReports = new java.util.EnumMap<TrustedReleaseRole, Path>(observations);
            observedReports.put(selectedRole, cohortFile);
            issuer.signedArguments(signing, artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                    role -> switch (role) {
                        case LANCE_OSS_SELECTED_PARTITION_READ -> selected;
                        case OSS_RETAINED_BLOB_READ -> "LANCE:OSS:RETAINED_BLOB_V1:" + id;
                        case DATASET_PUBLIC_LANCE_OSS_BLOB_READ -> "LANCE:OSS:RETAINED_BLOB_REST_V1:" + id;
                        case DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT -> "LANCE:OSS:RETAINED_BLOB_FLIGHT_V1:" + id;
                        default -> throw new IllegalArgumentException("Unexpected OSS test role: " + role);
                    }, observedReports, inventory);
        });
        var registered = acceptedWorkers.get(id).request();
        if (!registered.workerExecutionIdentity().equals(observed.get())
                || !Arrays.equals(inventory, CapabilityInventoryCodec.decode(registered.capabilityInventory())
                        .toByteArray())) {
            throw new IllegalStateException(
                            "Packaged Worker registration differs from its staged identity or inventory");
        }
        coordinatorReleaseArguments = args;
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
        return observed.get().toProto();
    }

    org.pangrova.security.api.identity.UserIdentity authenticatedFixtureActor() {
        try (var directory = new org.pangrova.security.auth.ldap.LdapAuthenticator()) {
            directory.init(Map.of("ldapUrl", security.hostLdapUrl(), "baseDn", "dc=pangrova,dc=org",
                    "userDnPattern", "uid={0},dc=pangrova,dc=org"));
            try (var request = new org.pangrova.security.api.authentication.AuthenticationRequest(
                    ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD.toCharArray(),
                    null, null, Map.of(), "127.0.0.1")) {
                var actor = directory.authenticate(request);
                if (!actor.success()) throw new IllegalStateException("Fixture authentication failed");
                return java.util.Objects.requireNonNull(actor.userIdentity());
            }
        }
    }

    void enableRetainedExternalMediaQualification() {
        if (coordinator != null) throw new IllegalStateException("Configure before Coordinator startup");
        retainedExternalMediaQualification = true;
    }

    ClientAuthentication insertedFixtureAuthentication() {
        return ClientAuthentication.basic(ProcessSecurityAuthority.INSERT_ONLY_USER, security.insertPassword());
    }

    void verifyInstalledDerivedStageMedia(String mode, String sourceManifest, String sourceRoot,
            String derivedManifest, String derivedRoot) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) throw new IllegalStateException("Installed Python wheel required");
        verifyInstalledClient(Path.of(python), "derived_stage_media.py",
                "Stage derived SQL/Flight and media mode=" + mode,
                mode, sourceManifest, sourceRoot, derivedManifest, derivedRoot);
    }

    void verifyInstalledMultiSourceMedia(String manifest, String root, String expectedRows) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) throw new IllegalStateException("Installed Python wheel required");
        verifyInstalledClient(Path.of(python), "multi_source_media.py",
                "Original multi-source media SQL/Flight manifest=" + manifest, manifest, root, expectedRows);
    }

    void verifyInstalledPagedMultiSourceMedia(String mode, String first, String second, String rows) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) throw new IllegalStateException("Installed Python wheel required");
        verifyInstalledClient(Path.of(python), "paged_multi_source_media.py",
                "Original paged multi-source media mode=" + mode, mode, first, second, rows);
    }

    void verifyInstalledModelVector(String manifest, String mediaRoot, String witness) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) throw new IllegalStateException("Installed Python wheel required");
        verifyInstalledClient(Path.of(python), "retained_model_vector.py",
                "Stage model VECTOR manifest=" + manifest + " rows=2", manifest, mediaRoot, witness);
    }

    void verifyInstalledManagedStageMedia(String mode, String name, String manifest, String mediaRoot) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) throw new IllegalStateException("Installed Python wheel required");
        verifyInstalledClient(Path.of(python), "managed_stage_media.py",
                "Managed Stage Dataset media=" + manifest + " root=" + mediaRoot + " mode=" + mode,
                mode, name, manifest, mediaRoot);
    }

    void configureStageStorage(IndependentStageStorage storage) throws Exception {
        if (coordinator != null || stageStorage != null) {
            throw new IllegalStateException("Configure Stage storage before starting Coordinator");
        }
        Objects.requireNonNull(storage, "storage").trustCoordinator(tls.root());
        if (typedOssWriter || ossQualificationCa != null) {
            storage.trustGeneratedFixture(typedOssWriter ? originalOssBlobTrustCa : ossQualificationCa);
        }
        reports.enableWorkerTls(org.pangrova.testing.testkit.security.TestHttpsEndpoint.serverContext(
                tls.root(), coordinatorIdentity));
        stageStorage = storage;
    }

    void enrollSingletonExportProbe(long snapshot) throws Exception {
        enrollOrdinaryWorkers(() -> {
            coordinator = null;
            var registration = acceptedWorkers.get(workerId(1)).request();
            var directory = enableCoordinatorQualification(MaterializedDatasetQualificationMain.class,
                    "pangrova.test.materialized-qualification", "singleton-terminal");
            var inventory = Files.write(directory.resolve("registered-worker.pb"),
                    CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray());
            MaterializedDatasetQualificationMain.write(directory.resolve("preflight.json"),
                    new MaterializedDatasetQualificationMain.Preflight(
                            LocalRuntimeArtifacts.hash(artifacts.roleArtifact("coordinator")), artifacts.manifestSha256(),
                            artifacts.nativeSha256(), registration.workerId(), LocalRuntimeArtifacts.hash(inventory),
                            Map.of("lake.db.docs", Long.toString(snapshot)),
                            MaterializedDatasetQualificationMain.Probe.SINGLETON_TERMINAL));
        });
    }

    void enrollVerifiedSingletonExport(String source, Path report) throws Exception {
        var registration = acceptedWorkers.get(workerId(1)).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        coordinatorReleaseArguments = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts, source,
                "ICEBERG", Map.of(TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT, report), inventory);
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
    }

    void configureNativeIndexRetirement(IndependentStageStorage storage)throws Exception{
        security.provisionIndexRetirement(workspace,coordinatorId(),"s3://"+storage.sourceBucket()+"/"+NativeIndexFixture.PREFIX);
        configureNativeIndex(storage);
    }

    void configureNativeIndex(IndependentStageStorage storage) throws Exception {
        configureNativeIndex(storage, false);
    }

    void configureNativeIndex(IndependentStageStorage storage, boolean refresh) throws Exception {
        automaticIndexRefresh = refresh;
        configureVersionedArtifacts(storage, NativeIndexFixture.PREFIX);
    }

    void enrollNativeIndex(NativeIndexFixture deployment) throws Exception {
        String id = workerId(1);
        var original = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory());
        var roles = deployment.sign(workspace, artifacts, id, inventory.toByteArray(),security.indexRetirement());
        stopWorkers();
        workerReleaseArguments = roles.workerArguments();
        indexReadCredential = deployment.readCredential();
        startWorker(id);
        var current = acceptedWorkers.get(id).request();
        if (!inventory.equals(CapabilityInventoryCodec.decode(current.capabilityInventory()))
                || original.workerExecutionIdentity().equals(current.workerExecutionIdentity())) {
            throw new IllegalStateException("Expected a new Worker on the original index inventory");
        }
        coordinatorReleaseArguments = roles.coordinatorArguments(current);
        indexRetirementCredential = deployment.retirementCredential().orElse(null);
        enrollOrdinaryWorkers();
        if(security.indexRetirement().isPresent())roles.installDelegate(security.meta(),security.indexRetirement().orElseThrow());
    }

    void configureMultipartExport(IndependentStageStorage storage) throws Exception {
        configureVersionedArtifacts(storage, "warehouse/dataset-artifacts");
    }

    private void configureVersionedArtifacts(IndependentStageStorage storage, String prefix) throws Exception {
        if (artifactRoot != null) throw new IllegalStateException("Already configured a destination");
        configureStageStorage(storage);
        enableOrdinaryWriteReceipts();
        artifactRoot = "s3://" + storage.sourceBucket() + "/" + prefix;
    }

    org.pangrova.client.http.FileTransportConfig fileTransportConfig() {
        var origins = stageWorkers().stream().map(worker -> URI.create(worker.endpoint()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        return new org.pangrova.client.http.FileTransportConfig(origins,
                Duration.ofSeconds(30), 65536, null, true);
    }

    private List<IndependentStagePilot.Worker> stageWorkers() {
        if (stageStorage == null || acceptedWorkers.size() < 2) {
            throw new IllegalStateException("Stage pilot requires its real storage and two registered Workers");
        }
        var registrations = new ArrayList<IndependentStagePilot.Worker>();
        for (var accepted : acceptedWorkers.values()) {
            var worker = accepted.request();
            if (worker.copyTaskTlsPort() <= 0) {
                throw new IllegalStateException("Worker did not advertise the actual private mTLS copy listener");
            }
            registrations.add(new IndependentStagePilot.Worker(worker.workerId(),
                    "http://" + worker.httpHost() + ":" + worker.httpPort(), pid(worker.workerId())));
        }
        return List.copyOf(registrations);
    }

    Path runStageStoragePilot(UUID stageId, UUID destinationId) throws Exception {
        var registrations = stageWorkers();
        return IndependentStagePilot.run(new IndependentStagePilot.Deployment(
                "http://127.0.0.1:" + coordinatorPort, coordinatorPid(), registrations,
                artifacts.manifestSha256(), tls.root(), clientIdentity.certificateChain(),
                clientIdentity.privateKey(), stageStorage.certificate(), stageId, destinationId), workspace);
    }

    void configureDurableLineage(URI collector) {
        if (coordinator != null) throw new IllegalStateException("Configure lineage before starting Coordinator");
        lineageCollector = java.util.Objects.requireNonNull(collector, "collector");
    }

    private void startQueryControlPlane() throws Exception {
        launchQueryCoordinator();
        startWorker(workerId(1));
        query("SELECT 42", ResultProtocol.GRPC_TLS);
    }

    // The Root enrollment key is the transport leaf. Never enroll a successor under the previous leaf.
    private void prepareCoordinatorIdentity() throws Exception {
        if (security.meta().requiresApplicationIdentity() && !launchedShuffleRoles.add(coordinatorId())) {
            var dns = shuffleMode == ShuffleMode.REMOTE ? ProcessRemoteShuffle.COORDINATOR_IDENTITY : "localhost";
            coordinatorIdentity = tls.issueForMappedEndpoint(nodeName + "-coordinator-" + UUID.randomUUID(),
                    dns, InetAddress.getByName(COORDINATOR_HOST));
        }
    }

    private void launchQueryCoordinator() throws Exception {
        launchQueryCoordinator(null);
    }

    private void launchQueryCoordinator(TestTlsAuthority.Identity retiredWriter) throws Exception {
        prepareCoordinatorIdentity();
        if (retiredWriter != null) {
            if (retiredWriter != publicationIdentity || coordinatorIdentity == retiredWriter
                    || Files.isSameFile(retiredWriter.certificateChain(), coordinatorIdentity.certificateChain())
                    || Files.isSameFile(retiredWriter.privateKey(), coordinatorIdentity.privateKey())) {
                throw new IllegalStateException("Expected an independently enrolled successor writer");
            }
            // Deploy the SDK and physical route only. Meta still rejects the new actor until renewal.
            publicationIdentity = coordinatorIdentity;
        }
        if (nativeProofWriter != null && originalSdkWrites && !datasetSourceCoordinatorArguments.isEmpty()
                && publicationIdentity == null) {
            publicationIdentity = coordinatorIdentity;
        }
        String classpath = artifacts.coordinatorClasspath();
        String main = "org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain";
        if (coordinatorQualification != null) {
            var fixture = coordinatorQualification.launcher();
            var fixtures = new ArrayList<Class<?>>();
            fixtures.add(fixture);
            fixtures.addAll(coordinatorQualification.supportingFixtures());
            classpath = ProcessFixtureClasspath.append(classpath, fixtures);
            main = canonicalFrozenStageCoordinator ? FrozenStageTerminalFixtureMain.class.getName() : fixture.getName();
        }
        coordinator = launch("coordinator", classpath, main,
                artifacts.coordinatorPlugins(), coordinatorSettings(queryRole()),
                "-Xms128m", "-Xmx512m",
                "-XX:MaxDirectMemorySize=128m",
                // CLI status polling and multi-file seeding exceed the public default of 100/min.
                // Rate-limit behavior is covered by dedicated HTTP integration tests.
                "-Dpangrova.http.max-requests-per-minute=100000",
                "-Dpangrova.speculation.single-task-duration-threshold-ms=15000");
        awaitCoordinatorControlPlane();
    }

    void switchToMaintenanceOnly() throws Exception {
        stopWorkers();
        stopCoordinator();
        startMaintenanceOnly();
    }

    private void configureRealtimeEventProbe(URI qualifiedEndpoint) throws Exception {
        var initial = acceptedWorkers.get(workerId(1)).request();
        byte[] inventory = CapabilityInventoryCodec.decode(initial.capabilityInventory()).toByteArray();
        var second = acceptedWorkers.get(workerId(2)).request();
        if (!java.util.Arrays.equals(inventory, CapabilityInventoryCodec.decode(second.capabilityInventory())
                .toByteArray())) {
            throw new IllegalStateException("Realtime event Workers have different inventories");
        }
        coordinator = null;
        Path directory = enableCoordinatorQualification(RealtimeEventQualificationMain.class,
                RealtimeEventQualificationMain.DIRECTORY_PROPERTY, "realtime-events");
        var registration = Files.write(directory.resolve("registered-worker.pb"), inventory);
        var probe = new RealtimeEventQualificationMain.Preflight(
                LocalRuntimeArtifacts.hash(artifacts.roleArtifact("coordinator")),
                LocalRuntimeArtifacts.hash(artifacts.roleArtifact("worker")), artifacts.nativeSha256(),
                artifacts.manifestSha256(), LocalRuntimeArtifacts.hash(registration), qualifiedEndpoint.toString());
        JsonMapperFactory.shared().writeValue(directory.resolve("preflight.json").toFile(), probe);
    }

    void useVerifiedRealtimeResults(String createId, String fingerprint, String shard, long version,
            long writerEpoch, String nativeRequest, String walSha256) throws Exception {
        Path root = coordinatorQualification.directory();
        var mapper = JsonMapperFactory.shared();
        var initialization = Files.write(root.resolve("initialization.json"), mapper.writeValueAsBytes(Map.of(
                "queryId", createId, "emptyVersion", 1, "acceptedVersion", 2)));
        var publication = Files.write(root.resolve("frozen-shard.json"), mapper.writeValueAsBytes(Map.of(
                "commit", fingerprint, "shard", shard, "version", version, "writerEpoch", writerEpoch,
                "nativeRequest", nativeRequest, "walSha256", walSha256)));
        coordinatorReleaseArguments = LocalReleaseEvidence.REALTIME.signedArguments(root, artifacts,
                System.getProperty("pangrova.e2e.dataset.test-source"), "S3",
                Map.of(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, initialization,
                        TrustedReleaseRole.REALTIME_EVENT_PUBLICATION, publication),
                Files.readAllBytes(root.resolve("registered-worker.pb")));
        coordinatorQualification = null;
    }

    void enrollRetainedEventWorkers(String execution, String wal, List<Map<String, String>> versions)
            throws Exception {
        Path root = workspace.resolve("realtime-events");
        var history = Files.write(root.resolve("retained-versions.json"), JsonMapperFactory.shared()
                .writeValueAsBytes(Map.of("execution", execution, "walSha256", wal, "versions", versions)));
        var args = LocalReleaseEvidence.REALTIME.signedArguments(root, artifacts,
                System.getProperty("pangrova.e2e.dataset.test-source"), "S3",
                Map.of(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, root.resolve("initialization.json"),
                        TrustedReleaseRole.REALTIME_EVENT_PUBLICATION, root.resolve("frozen-shard.json"),
                        TrustedReleaseRole.REALTIME_HISTORY_READ, history),
                Files.readAllBytes(root.resolve("registered-worker.pb")));
        stopWorkers();
        coordinatorReleaseArguments = args;
        var workerArgs = new ArrayList<>(args);
        workerArgs.add("--realtime-coordinator-artifact");
        workerArgs.add(artifacts.roleArtifact("coordinator").toString());
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(workerId(1));
        startWorker(workerId(2));
        enrollOrdinaryWorkers();
    }

    Path startMixedMaterializationProbe(Map<String, String> snapshots,
            MaterializedDatasetQualificationMain.Probe mode) throws Exception {
        var initial = acceptedWorkers.get(workerId(1)).request();
        byte[] inventory = CapabilityInventoryCodec.decode(initial.capabilityInventory()).toByteArray();
        stopWorkers();
        stopCoordinator();
        coordinator = null;
        coordinatorQualification = null;
        artifactRoot = "s3://fixture-bucket/warehouse/dataset-artifacts";
        Path directory = enableCoordinatorQualification(
                MaterializedDatasetQualificationMain.class,
                "pangrova.test.materialized-qualification", "mixed-materialized-"
                        + mode.name().toLowerCase(java.util.Locale.ROOT));
        Files.write(directory.resolve("registered-worker.pb"), inventory);
        MaterializedDatasetQualificationMain.write(directory.resolve("preflight.json"),
                new MaterializedDatasetQualificationMain.Preflight(
                        LocalRuntimeArtifacts.hash(artifacts.roleArtifact("coordinator")), artifacts.manifestSha256(),
                        artifacts.nativeSha256(), initial.workerId(), LocalRuntimeArtifacts.hash(
                                directory.resolve("registered-worker.pb")), snapshots, mode));
        startQueryControlPlane();
        startSecondWorker();
        for (var worker : acceptedWorkers.values()) {
            var actual = CapabilityInventoryCodec.decode(worker.request().capabilityInventory()).toByteArray();
            if (!java.util.Arrays.equals(inventory, actual)) throw new IllegalStateException("Worker inventory changed");
        }
        return directory;
    }

    /** Keep original exact signed generated Worker bindings; only the disposable Coordinator fixture changes. */
    Path startTypedMaterializationProbe(Map<String, String> snapshots, String materializedRoot) throws Exception {
        return startTypedMaterializationProbe(snapshots, materializedRoot, false);
    }

    /** Cold ordinary reader for the negative latest-key and exact historical OSS input observation. */
    Path startTypedOssInputMaterializationProbe(Map<String, String> snapshots, String materializedRoot)
            throws Exception {
        if (remoteGeneratedValues == null || artifactRoot == null || !artifactRoot.startsWith("oss://")) {
            throw new IllegalStateException("Typed remote fixture requires its original signed OSS generated values");
        }
        // Re-enroll the ordinary reader for a new Worker incarnation and a
        // fresh exact cache namespace; no private generated-witness role is installed.
        generatedWitnessCacheEpoch++;
        restartGeneratedValuesVersionedWorker(null);
        return startTypedMaterializationProbe(snapshots, materializedRoot, true);
    }

    private Path startTypedMaterializationProbe(Map<String, String> snapshots, String materializedRoot,
            boolean originalOssInput) throws Exception {
        if (artifactRoot == null || !materializedRoot.startsWith("s3://")
                || (!originalOssInput && !Path.of(artifactRoot).isAbsolute())) {
            throw new IllegalArgumentException("Typed fixture requires original generated artifacts and S3 output");
        }
        var initial = acceptedWorkers.get(workerId(1)).request();
        byte[] inventory = CapabilityInventoryCodec.decode(initial.capabilityInventory()).toByteArray();
        var selected = new java.util.concurrent.atomic.AtomicReference<Path>();
        restartStageCoordinatorKeepingWorkers(() -> {
            coordinator = null;
            coordinatorQualification = null;
            // Original generated input is already published with its own frozen local or OSS authority.
            // Switch only future tabular export output to its authorized S3 warehouse.
            artifactRoot = materializedRoot;
            Path directory = enableCoordinatorQualification(MaterializedDatasetQualificationMain.class,
                    "pangrova.test.materialized-qualification", "typed-materialized");
            Files.write(directory.resolve("registered-worker.pb"), inventory);
            MaterializedDatasetQualificationMain.write(directory.resolve("preflight.json"),
                    new MaterializedDatasetQualificationMain.Preflight(
                            LocalRuntimeArtifacts.hash(artifacts.roleArtifact("coordinator")), artifacts.manifestSha256(),
                            artifacts.nativeSha256(), initial.workerId(), LocalRuntimeArtifacts.hash(
                                    directory.resolve("registered-worker.pb")), snapshots,
                            originalOssInput ? MaterializedDatasetQualificationMain.Probe.TYPED_SINGLETON_OSS_INPUT
                                    : MaterializedDatasetQualificationMain.Probe.TYPED_SINGLETON));
            Files.createDirectory(directory.resolve("rows"));
            Files.createDirectory(directory.resolve("empty"));
            selected.set(directory);
        });
        return java.util.Objects.requireNonNull(selected.get());
    }

    /** Only after actual typed private output observation, preserve every existing independent release role. */
    void restartWithTypedMaterializedAcceptance(Path report) throws Exception {
        restartWithTypedMaterializedAcceptance(report, "ICEBERG", artifactRoot);
    }

    /** Synthetic test-only release enrolls a candidate pair, never an external production signature. */
    void restartWithIndependentTypedS3TargetFixture(Path report, String targetRoot) throws Exception {
        restartWithTypedMaterializedAcceptance(report, "ICEBERG:S3:S3:INDEPENDENT_TARGET_V2", targetRoot);
    }

    /** Test-only signed provider pair is independently loaded by both original processes. */
    void restartWithIndependentTypedOssTargetFixture(Path report, String targetRoot) throws Exception {
        String id = workerId(1);
        var before = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(before.capabilityInventory()).toByteArray();
        Path root = Files.createDirectory(workspace.resolve("typed-materialized-oss-release"));
        var added = LocalReleaseEvidence.DATASET.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "ICEBERG:S3:OSS:INDEPENDENT_TARGET_V2:" + id,
                Map.of(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED, report), inventory);
        if (!typedStorageWorkerArguments.isEmpty()) {
            throw new IllegalStateException("Typed storage fixture already installed");
        }
        var workerArgs = new ArrayList<>(added);
        workerArgs.add("--dataset-coordinator-artifact");
        workerArgs.add(artifacts.roleArtifact("coordinator").toString());
        typedStorageWorkerArguments = List.copyOf(workerArgs);
        restartWorker(id);
        var current = acceptedWorkers.get(id).request();
        if (!java.util.Arrays.equals(inventory,
                CapabilityInventoryCodec.decode(current.capabilityInventory()).toByteArray())
                || before.workerExecutionIdentity().equals(current.workerExecutionIdentity())) {
            throw new IllegalStateException("Expected new independently enrolled typed OSS Worker on exact inventory");
        }
        var roles = new ArrayList<>(coordinatorReleaseArguments);
        roles.addAll(added);
        restartStageCoordinatorKeepingWorkers(() -> {
            coordinatorQualification = null;
            artifactRoot = targetRoot;
            coordinatorReleaseArguments = List.copyOf(roles);
        });
    }

    /** Test-only signed role fixture; actual public execution must independently prove the typed HASH route. */
    void restartWithTypedShuffleFixture(Map<TrustedReleaseRole, Path> observedReports) throws Exception {
        var registration = acceptedWorkers.get(workerId(1)).request();
        byte[] inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        Path root = Files.createDirectory(workspace.resolve("typed-shuffle-release"));
        var added = LocalReleaseEvidence.DATASET.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                role -> role == TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED
                        ? "ICEBERG:LANCE:S3:S3:PHYSICAL_TYPED_SHUFFLE_V1" : "ICEBERG:LANCE",
                observedReports, inventory);
        var roles = new ArrayList<>(coordinatorReleaseArguments);
        roles.addAll(added);
        restartStageCoordinatorKeepingWorkers(() -> {
            coordinatorQualification = null;
            coordinatorReleaseArguments = List.copyOf(roles);
        });
    }

    private void restartWithTypedMaterializedAcceptance(Path report, String cohort, String targetRoot)
            throws Exception {
        var registration = acceptedWorkers.get(workerId(1)).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        Path root = Files.createDirectory(workspace.resolve("typed-materialized-release"));
        var added = LocalReleaseEvidence.DATASET.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), cohort,
                Map.of(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED, report), inventory);
        var roles = new ArrayList<>(coordinatorReleaseArguments);
        roles.addAll(added);
        restartStageCoordinatorKeepingWorkers(() -> {
            coordinatorQualification = null;
            artifactRoot = targetRoot;
            coordinatorReleaseArguments = List.copyOf(roles);
        });
    }

    void requireCoordinatorAlive() {
        requireAlive(coordinator);
    }

    void restartWithMaterializedAcceptance(String source, Map<TrustedReleaseRole, Path> roleReports) throws Exception {
        var registration = acceptedWorkers.get(workerId(2)).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        coordinatorReleaseArguments = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts, source,
                "ICEBERG:LANCE:PAIMON", roleReports, inventory);
        coordinatorQualification = null;
        restartQueryCoordinator();
        startSecondWorker();
    }

    /** Configure the original remote generated output destination before starting the existing processes. */
    void configureGeneratedValuesS3(IndependentStageStorage storage) throws Exception {
        configureVersionedArtifacts(storage, GeneratedValuesVersionedFixture.PREFIX);
        allowCatalog(GeneratedValuesVersionedFixture.CATALOG);
    }

    /** Keep the same ordinary process launcher; OSS is an actual SDK wire fixture, not a cloud IAM oracle. */
    void configureGeneratedValuesOss(IndependentStageStorage storage, GeneratedValuesOssObjects oss) throws Exception {
        configureStageStorage(storage);
        storage.trustGeneratedFixture(oss.ca());
        generatedOssTrustCa = oss.ca().toRealPath();
        configureScalarArtifacts(oss.root());
        enableOrdinaryWriteReceipts();
        allowCatalog(GeneratedValuesVersionedFixture.CATALOG);
    }

    void enrollGeneratedValuesOss(GeneratedValuesOssObjects oss) throws Exception {
        String id = workerId(1);
        var registration = acceptedWorkers.get(id).request();
        byte[] inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        remoteGeneratedValues = GeneratedValuesVersionedFixture.qualifyOss(oss, this, id,
                Files.createDirectory(workspace.resolve("generated-versioned-roles")), artifacts, inventory);
        restartGeneratedValuesVersionedWorker(null);
    }

    /** Independently sign actual versioned writer/ordinary reader probes, then enroll their exact live Worker. */
    void enrollGeneratedValuesS3(IndependentStageStorage storage) throws Exception {
        String id = workerId(1);
        var registration = acceptedWorkers.get(id).request();
        byte[] inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        remoteGeneratedValues = GeneratedValuesVersionedFixture.qualifyS3(storage, this, id,
                Files.createDirectory(workspace.resolve("generated-versioned-roles")), artifacts, inventory);
        restartGeneratedValuesVersionedWorker(null);
    }

    /** The same original process owner is re-enrolled, with a new cold artifact cache for the private proof. */
    private void restartGeneratedValuesVersionedWorker(Path observedReport) throws Exception {
        String id = workerId(1);
        var before = acceptedWorkers.get(id).request();
        byte[] inventory = CapabilityInventoryCodec.decode(before.capabilityInventory()).toByteArray();
        if (observedReport != null) {
            remoteGeneratedValues.qualifyPrivate(artifacts, inventory, observedReport);
            generatedWitnessCacheEpoch++;
        }
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        workerReleaseArguments = remoteGeneratedValues.workerArguments();
        startWorker(id);
        var replacement = acceptedWorkers.get(id).request();
        if (!Arrays.equals(CapabilityInventoryCodec.decode(replacement.capabilityInventory()).toByteArray(), inventory)
                || before.workerExecutionIdentity().equals(replacement.workerExecutionIdentity())) {
            throw new IllegalStateException("Unexpected remote generated Worker identity or inventory");
        }
        coordinatorReleaseArguments = remoteGeneratedValues.coordinatorArguments(replacement.workerExecutionIdentity());
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
    }

    /** Test-only private witness signer after independently checked actual model/source/object observations. */
    void restartWithGeneratedInputWitnessFixture(Path observedReport) throws Exception {
        if (remoteGeneratedValues != null) {
            restartGeneratedValuesVersionedWorker(observedReport);
            return;
        }
        String id = workerId(1);
        var registration = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        Path root = Files.createDirectory(workspace.resolve("native-generated-witness-role"));
        var settings = new org.pangrova.server.bootstrap.GeneratedInputWitnessDeployment.Settings(
                id, ProcessSecurityAuthority.TENANT, Path.of(artifactRoot).toRealPath().toString());
        Path configuration = root.resolve("settings.json");
        JsonMapperFactory.shared().writeValue(configuration.toFile(), settings);
        var common = new ArrayList<>(LocalReleaseEvidence.GENERATED_INPUT_WITNESS.signedArguments(
                root, artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                "GENERATED_INPUT_WITNESS:LOCAL_READ_V1:" + settings.sha256(),
                Map.of(TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ, observedReport), inventory));
        common.addAll(List.of("--generated-input-witness-settings", configuration.toString()));
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        var workerArgs = new ArrayList<>(common);
        workerArgs.addAll(List.of("--generated-input-witness-coordinator-artifact",
                artifacts.roleArtifact("coordinator").toString()));
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(id);
        coordinatorReleaseArguments = List.copyOf(common);
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
        var replacement = acceptedWorkers.get(id).request();
        var actual = CapabilityInventoryCodec.decode(replacement.capabilityInventory()).toByteArray();
        if (!Arrays.equals(actual, inventory) || replacement.workerExecutionIdentity()
                .equals(registration.workerExecutionIdentity())) {
            throw new IllegalStateException("Generated witness fixture did not enroll exact replacement Worker");
        }
    }

    /** Test-only signing after real fixture observations; this key never qualifies a production deployment. */
    void restartWithPublicLanceBlobFixture(Path pageReport, Path blobReport) throws Exception {
        var registration = acceptedWorkers.get(workerId(1)).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        coordinatorReleaseArguments = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "LANCE",
                Map.of(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON, pageReport,
                        TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ, blobReport), inventory);
        physicalDatasetQualification = false;
        coordinatorQualification = null;
        restartQueryCoordinator();
    }

    /** Enroll the actual Worker first, then restart the query Coordinator with its exact mTLS roster. */
    org.pangrova.protocol.v2.WorkerExecutionIdentity restartWithPublicLanceBlobFlightFixture(
            Path pageReport, Path blobReport, Path flightEnrollmentReport) throws Exception {
        String id = workerId(1);
        var registration = acceptedWorkers.get(id).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        var args = LocalReleaseEvidence.DATASET.signedArguments(workspace, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                role -> role == TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT
                        ? "LANCE:S3:RETAINED_BLOB_FLIGHT_V1:" + id : "LANCE",
                Map.of(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON, pageReport,
                        TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ, blobReport,
                        TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT, flightEnrollmentReport), inventory);
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        var workerArgs = new ArrayList<>(args);
        workerArgs.add("--dataset-coordinator-artifact");
        workerArgs.add(artifacts.roleArtifact("coordinator").toString());
        workerReleaseArguments = List.copyOf(workerArgs);
        startWorker(id);
        coordinatorReleaseArguments = args;
        coordinatorQualification = null;
        enrollOrdinaryWorkers();
        var replacement = acceptedWorkers.get(id).request();
        var observed = CapabilityInventoryCodec.decode(replacement.capabilityInventory()).toByteArray();
        if (!java.util.Arrays.equals(observed, inventory)
                || replacement.workerExecutionIdentity().equals(registration.workerExecutionIdentity())) {
            throw new IllegalStateException("Blob Flight fixture did not enroll the exact replacement Worker");
        }
        return replacement.workerExecutionIdentity().toProto();
    }

    void restartWithPhysicalVectorAcceptance(String source, String cohort, String manifest, String plan,
            List<Long> verified) throws Exception {
        var registration = acceptedWorkers.get(workerId(2)).request();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        coordinatorReleaseArguments = PhysicalVectorAcceptance.arguments(workspace, artifacts, source, cohort,
                manifest, plan, verified, inventory);
        physicalDatasetQualification = false;
        restartQueryCoordinator();
    }

    Path originalProposalDirectory() {
        if (coordinatorQualification == null
                || coordinatorQualification.launcher() != OriginalShuffleCoordinatorMain.class) {
            throw new IllegalStateException("Original proposal qualification was not selected");
        }
        return coordinatorQualification.directory();
    }

    void qualifyOriginalResultForIsolatedRestart(Path report) throws Exception {
        qualifyOriginalResultForIsolatedRestart(report, false);
    }

    void qualifyOriginalResultForIsolatedRestart(Path report, boolean adaptiveCompute) throws Exception {
        byte[] inventory = CapabilityInventoryCodec.decode(
                acceptedWorkers.get(workerId(1)).request().capabilityInventory()).toByteArray();
        byte[] second = CapabilityInventoryCodec.decode(
                acceptedWorkers.get(workerId(2)).request().capabilityInventory()).toByteArray();
        if (!Arrays.equals(inventory, second)) {
            throw new IllegalStateException("Original-result fixture needs the same independently observed inventory");
        }
        if (coordinatorQualification != null) throw new IllegalStateException("Conflicting isolated fixture");
        coordinatorQualification = new CoordinatorQualification(OriginalShuffleCoordinatorMain.class,
                OriginalShuffleCoordinatorMain.DIRECTORY, Files.createDirectory(workspace.resolve("original-proposal")),
                List.of());
        String commit = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var directory = Files.createDirectory(workspace.resolve("original-result-release"));
        var output = org.pangrova.server.bootstrap.enums.TrustedReleaseRole.REMOTE_ORIGINAL_RESULT_CONTINUATION;
        var compute = org.pangrova.server.bootstrap.enums.TrustedReleaseRole.REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION;
        Path captured = report.toRealPath();
        var resultArgs = LocalReleaseEvidence.ORIGINAL_RESULT.signedArguments(directory, artifacts, commit,
                "REMOTE:ORIGINAL_OUTPUT_V1:pangrova", Map.of(output, captured), inventory);
        if (!adaptiveCompute) {
            coordinatorReleaseArguments = resultArgs;
            return;
        }
        var adaptiveDirectory = Files.createDirectory(workspace.resolve("original-adaptive-release"));
        var adaptiveArgs = LocalReleaseEvidence.ORIGINAL_RESULT.signedArguments(adaptiveDirectory, artifacts, commit,
                "REMOTE:ORIGINAL_UNISSUED_COMPUTE_V1:pangrova", Map.of(compute, captured), inventory);
        var arguments = new ArrayList<>(resultArgs);
        arguments.addAll(List.of("--original-adaptive-trust-key", adaptiveArgs.get(1),
                "--original-adaptive-release", adaptiveArgs.get(3)));
        coordinatorReleaseArguments = List.copyOf(arguments);
    }

    Path originalResultFixtureReport(Map<String, Object> observed) throws IOException {
        return Files.write(workspace.resolve("original-result-test-only.json"),
                JsonMapperFactory.shared().writeValueAsBytes(observed));
    }

    void restartQueryCoordinator() throws Exception {
        if (materializationDefinitions && installedNativeCatalog != null) {
            restartMaterializationWriter();
            return;
        }
        stopWorkers();
        stopCoordinator();
        startQueryControlPlane();
    }

    /**
     * Restart only the Coordinator. Keep the independently enrolled observer and the exact
     * SDK Worker cohort alive. Replacing either would require another allocation or roster.
     */
    private void restartMaterializationWriter() throws Exception {
        requireNativePair();
        if (!ownsSecurity || !originalSdkWrites || !security.meta().requiresApplicationIdentity()
                || nativeAllocation == null || nativeProofWriter == null || workers.isEmpty()
                || datasetSourceCoordinatorArguments.isEmpty() || datasetSourceWorkerArguments.isEmpty()) {
            throw new IllegalStateException("Missing original publication deployment");
        }
        String catalog = installedNativeCatalog;
        installedNativeCatalog = null;
        var prior = publicationIdentity;
        var cohort = Map.copyOf(acceptedWorkers);
        if (!workers.keySet().equals(cohort.keySet())) {
            throw new IllegalStateException("Original SDK Worker cohort changed");
        }
        reports.setMembershipUnavailable(true);
        try {
            var original = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(
                    workspace.resolve("coordinator-admission"));
            stopCoordinator();
            int status = coordinator.process().exitValue();
            String retired = "event=coordinator_meta_membership_retired coordinatorId=" + coordinatorId()
                    + " incarnation=" + original.incarnationId() + " revision=";
            // A local shutdown record is diagnostic evidence only. The next step separately
            // requires both Root revocations and the server checks them again at commit.
            try (var records = Files.lines(coordinator.log())) {
                if ((status != 0 && status != 143) || records.noneMatch(line -> line.contains(retired))) {
                    throw new IllegalStateException("Missing the original writer membership retirement");
                }
            }
            security.meta().retireNativeWriter(coordinatorId(), prior.certificateChain());
            launchQueryCoordinator(prior);
        } finally {
            reports.setMembershipUnavailable(false);
        }
        long started = System.nanoTime();
        for (var entry : workers.entrySet()) {
            String id = entry.getKey();
            var before = cohort.get(id).request();
            var live = awaitRegistration(id, started, entry.getValue()).request();
            if (!before.workerExecutionIdentity().equals(live.workerExecutionIdentity())
                    || !CapabilityInventoryCodec.decode(before.capabilityInventory())
                            .equals(CapabilityInventoryCodec.decode(live.capabilityInventory()))) {
                throw new IllegalStateException("Unexpected SDK Worker replacement during writer succession");
            }
        }
        requireNativePair();
        IndependentNativeQualification.renew(this, nativeAllocation, catalog, coordinatorId(),
                nativeObserver.coordinatorId());
        installedNativeCatalog = catalog;
    }

    /** The original SDK write receipt is already published. Reopen only as ordinary retained readers. */
    void restartOrdinaryReadersAfterIcebergWrite() throws Exception {
        if (!originalSdkWrites || !"iceberg-static".equals(compactionProvider) || compactionManifest == null
                || coordinatorQualification != null || stageStorage != null) {
            throw new IllegalStateException("Expected the completed independent Iceberg SDK write fixture");
        }
        stopWorkers();
        stopCoordinator();
        // Never replay a signed writer deployment with a successor Worker incarnation.
        compactionWorkers = Map.of();
        compactionManifest = null;
        compactionProvider = null;
        originalSdkWrites = false;
        workerReleaseArguments = List.of();
        coordinatorReleaseArguments = List.of();
        startQueryControlPlane();
        startSecondWorker();
        enrollOrdinaryWorkers();
    }

    @FunctionalInterface
    interface WhileCoordinatorStopped {
        void run() throws Exception;
    }

    void restartQueryCoordinatorAfterCrash(WhileCoordinatorStopped whileStopped) throws Exception {
        requireAlive(coordinator);
        coordinator.process().destroyForcibly();
        if (!coordinator.process().waitFor(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException(
                    "Coordinator did not exit after forced termination: " + coordinator.process().pid());
        }
        whileStopped.run();
        launchQueryCoordinator();
    }

    /**
     * Stage qualification pins the real Worker incarnation. Replacing the Coordinator must not
     * silently switch it to a new process or let a stale registration stand in for a live one.
     */
    void restartStageCoordinatorKeepingWorkers(WhileCoordinatorStopped whileStopped) throws Exception {
        var original = Map.copyOf(acceptedWorkers);
        if (original.isEmpty() || !original.keySet().equals(workers.keySet())) {
            throw new IllegalStateException("Stage recovery requires the original registered Workers");
        }
        var surviving = Map.copyOf(workers);
        long started;
        reports.setMembershipUnavailable(true);
        try {
            restartQueryCoordinatorAfterCrash(whileStopped);
            awaitCoordinatorControlPlane();
            started = System.nanoTime();
        } finally {
            reports.setMembershipUnavailable(false);
        }
        for (var entry : surviving.entrySet()) {
            String id = entry.getKey();
            var process = entry.getValue();
            if (workers.get(id) != process) {
                throw new IllegalStateException("Stage recovery replaced its original Worker: " + id);
            }
            var previous = original.get(id);
            var observed = awaitRegistration(id, started, process);
            if (observed.registrationRevision() != previous.registrationRevision()
                    || !previous.request().equals(observed.request())) {
                throw new IllegalStateException("Stage recovery changed the enrolled Worker: " + id);
            }
            acceptedWorkers.put(id, observed);
        }
    }

    void configureExternalRegistrationTls(Path fixtureTrustStore, Map<String, String> environment)
            throws IOException {
        if (coordinator != null || externalRegistrationTrustStore != null || stageStorage != null) {
            throw new IllegalStateException("Configure the external fixture trust once before Coordinator startup");
        }
        if (environment.keySet().stream().anyMatch(key -> !key.startsWith("PANGROVA_TEST_V161_OSS_"))) {
            throw new IllegalArgumentException("Only external registration fixture variables are allowed");
        }
        externalRegistrationTrustStore = fixtureTrustStore.toRealPath();
        externalRegistrationEnvironment = Map.copyOf(environment);
    }

    void restartForExternalLanceRegistration(Path report, long observationBytes) throws Exception {
        var role = TrustedReleaseRole.LANCE_OSS_EXTERNAL_REGISTRATION;
        var original = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        if (coordinatorReleaseArguments.contains("--external-lance-release")) {
            throw new IllegalStateException("Fixture already has an external metadata release");
        }
        var root = Files.createDirectory(workspace.resolve("external-lance-registration-release")).toRealPath();
        var args = LocalReleaseEvidence.EXTERNAL_LANCE.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), "OSS", Map.of(role, report), inventory);
        var budget = Files.writeString(root.resolve("observation-budget"), Long.toString(observationBytes));
        enrollOrdinaryWorkers(() -> {
            var existing = new ArrayList<>(coordinatorReleaseArguments);
            existing.addAll(args);
            existing.addAll(List.of("--external-lance-observation-budget", budget.toString()));
            coordinatorReleaseArguments = List.copyOf(existing);
        });
    }

    void restartForExternalPaimonRegistration(Path report, long observationBytes) throws Exception {
        var role = org.pangrova.server.bootstrap.enums.ExternalMetadataReleaseCohort.PAIMON_OSS;
        var original = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        if (coordinatorReleaseArguments.contains("--external-metadata-release")) {
            throw new IllegalStateException("Fixture already has an external metadata release");
        }
        var root = Files.createDirectory(workspace.resolve("external-paimon-registration-release")).toRealPath();
        var args = LocalReleaseEvidence.EXTERNAL_METADATA.signedArguments(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), role.name(), Map.of(role.role(), report), inventory);
        var budget = Files.writeString(root.resolve("observation-budget"), Long.toString(observationBytes));
        restartStageCoordinatorKeepingWorkers(() -> {
            var existing = new ArrayList<>(coordinatorReleaseArguments);
            existing.addAll(args);
            existing.addAll(List.of("--external-metadata-observation-budget", budget.toString()));
            coordinatorReleaseArguments = List.copyOf(existing);
        });
    }

    void restartForExternalIcebergRegistration(byte[] canonicalInventory, Path measuredReport,
            ArtifactIdentity artifact, int observationBytes) throws Exception {
        var registration = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        String source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        if (coordinatorReleaseArguments.contains("--external-metadata-release")) {
            throw new IllegalStateException("Fixture already has an external metadata release");
        }
        var directory = Files.createDirectory(workspace.resolve("external-iceberg-registration-release"));
        externalRegistrationSigner = LocalReleaseEvidence.EXTERNAL_METADATA.prepare(directory.toRealPath());
        var args = LocalReleaseEvidence.signedExternalIcebergRegistration(
                externalRegistrationSigner, artifacts, source, inventory, canonicalInventory, measuredReport, artifact,
                observationBytes);
        restartStageCoordinatorKeepingWorkers(() -> {
            var existing = new ArrayList<>(coordinatorReleaseArguments);
            existing.addAll(args);
            coordinatorReleaseArguments = List.copyOf(existing);
        });
    }

    void restartForExternalPaimonRead(
            org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot.Inventory selected, Path ca)
            throws Exception {
        restartForExternalRead(TrustedReleaseRole.PAIMON_V161_OSS_READ, "PAIMON:EXTERNAL_V161_READ_V1:", ca,
                staged -> new org.pangrova.protocol.catalog.ExternalPaimonReadQualification.Report(
                        selected, staged.admissionDomainId(), staged.incarnationId()));
    }

    void restartForExternalLanceRead(
            org.pangrova.protocol.catalog.ExternalLanceReadQualification.Inventory selected, Path ca) throws Exception {
        restartForExternalRead(TrustedReleaseRole.LANCE_V241_OSS_READ, "LANCE:EXTERNAL_V241_READ_V1:", ca,
                staged -> new org.pangrova.protocol.catalog.ExternalLanceReadQualification.Report(
                        selected, staged.admissionDomainId(), staged.incarnationId()));
    }

    private void restartForExternalRead(TrustedReleaseRole readerRole, String cohortPrefix, Path ca,
            java.util.function.Function<org.pangrova.protocol.execution.identity.WorkerExecutionIdentity,
                    Object> reportBody) throws Exception {
        var original = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        String source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var root = Files.createDirectory(workspace.resolve("external-registration-read-release"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))).toRealPath();
        var issuer = LocalReleaseEvidence.DATASET;
        var reader = issuer.prepare(root);
        var args = issuer.arguments(reader);
        var workerArgs = new ArrayList<>(args);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--dataset-await-signed-release=" + readerRole.name()));
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        workerReleaseArguments = List.copyOf(workerArgs);
        externalReaderCa = ca.toRealPath();
        String id = workerId(1);
        var ledger = workspace.resolve("admission-" + id);
        startWorker(id, process -> {
            var published = org.awaitility.Awaitility.await("external reader incarnation")
                    .atMost(Duration.ofSeconds(60))
                    .until(() -> {
                        requireAlive(process);
                        return org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
                    }, value -> !value.incarnationId().equals(original.workerExecutionIdentity().incarnationId()));
            var staged = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    published.ownershipDomainId(), published.incarnationId());
            if (!staged.admissionDomainId().equals(original.workerExecutionIdentity().admissionDomainId())) {
                throw new IllegalStateException("External reader changed its Worker admission domain");
            }
            var body = reportBody.apply(staged);
            var report = Files.write(root.resolve("external-registration-read.json"),
                    org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsBytes(body));
            String cohort = cohortPrefix + LocalRuntimeArtifacts.hash(report);
            issuer.signedArguments(reader, artifacts, source, role -> cohort,
                    Map.of(readerRole, report), inventory);
        });
        var current = stageWorkerRegistration();
        if (current.copyTaskTlsPort() != 0) {
            throw new IllegalStateException("External READ must be qualified independently of the COPY listener");
        }
        if (!Arrays.equals(CapabilityInventoryCodec.decode(current.capabilityInventory()).toByteArray(), inventory)
                || !current.workerExecutionIdentity().incarnationId().equals(
                        org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger)
                                .incarnationId())) {
            throw new IllegalStateException("External read registration differs from the issued release");
        }
        var coordinatorArgs = new ArrayList<>(coordinatorReleaseArguments);
        coordinatorArgs.addAll(args);
        coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
        enrollOrdinaryWorkers();
    }

    void restartForExternalIcebergRead(ExternalIcebergRegistrationEvidence.Plan plan, Path ca) throws Exception {
        var original = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(original.capabilityInventory()).toByteArray();
        String source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var signer = Objects.requireNonNull(externalRegistrationSigner);
        var planning = new LocalReleaseEvidence.PreparedSigner(signer.keypair(), signer.key(),
                signer.key().resolveSibling("planning.json"));
        LocalReleaseEvidence.EXTERNAL_METADATA.signedArguments(planning, artifacts, source, role -> plan.cohort(),
                Map.of(TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING, plan.planningReport()), inventory);
        var root = Files.createDirectory(workspace.resolve("external-read-release"),
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))).toRealPath();
        var issuer = LocalReleaseEvidence.DATASET;
        var reader = issuer.prepare(root);
        var args = issuer.arguments(reader);
        var workerArgs = new ArrayList<>(args);
        workerArgs.addAll(List.of("--dataset-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--dataset-await-signed-release=ICEBERG_RETAINED_MIXED_READ"));
        stopWorkers();
        ordinaryReceiptPort = availablePort();
        workerReleaseArguments = List.copyOf(workerArgs);
        externalReaderCa = ca.toRealPath();
        String id = workerId(1);
        var ledger = workspace.resolve("admission-" + id);
        startWorker(id, process -> {
            var published = org.awaitility.Awaitility.await("external reader incarnation").atMost(Duration.ofSeconds(60))
                    .until(() -> {
                        requireAlive(process);
                        return org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
                    }, value -> !value.incarnationId().equals(original.workerExecutionIdentity().incarnationId()));
            var staged = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    published.ownershipDomainId(), published.incarnationId());
            if (!staged.admissionDomainId().equals(original.workerExecutionIdentity().admissionDomainId())) {
                throw new IllegalStateException("External reader changed its Worker admission domain");
            }
            var cohort = org.pangrova.protocol.catalog.IcebergMixedReadQualification.externalCohort(
                    plan.split(), ProcessSecurityAuthority.TENANT, staged);
            issuer.signedArguments(reader, artifacts, source, role -> cohort,
                    Map.of(TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ, plan.readerReport()), inventory);
        });
        var current = stageWorkerRegistration();
        if (current.copyTaskTlsPort() != 0) {
            throw new IllegalStateException("External READ must be qualified independently of the COPY listener");
        }
        if (!Arrays.equals(CapabilityInventoryCodec.decode(current.capabilityInventory()).toByteArray(), inventory)
                || !current.workerExecutionIdentity().incarnationId().equals(
                        org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger)
                                .incarnationId())) {
            throw new IllegalStateException("External read registration differs from the issued release");
        }
        var coordinatorArgs = new ArrayList<>(coordinatorReleaseArguments);
        coordinatorArgs.addAll(List.of("--external-iceberg-planning-release", planning.deployment().toString()));
        coordinatorArgs.addAll(args);
        coordinatorReleaseArguments = List.copyOf(coordinatorArgs);
        enrollOrdinaryWorkers();
    }

    void writeFrozenStageBundles(Path root, Path preparedEvidence, Path readEvidence, Path childEvidence,
            Path retainedEvidence, String backend, String nativeCohort) throws Exception {
        var registration = stageWorkerRegistration();
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory()).toByteArray();
        LocalReleaseEvidence.writeFrozenStageBundles(root, artifacts,
                LocalRuntimeArtifacts.fixtureReleaseSourceCommit(), inventory, preparedEvidence, readEvidence,
                childEvidence, retainedEvidence, backend, nativeCohort);
    }

    WorkerRegistrationRequest stageWorkerRegistration() {
        String id = workerId(1);
        requireAlive(Objects.requireNonNull(workers.get(id), "original Stage Worker process"));
        return Objects.requireNonNull(acceptedWorkers.get(id), "original Stage Worker registration").request();
    }

    /** Reuse the observed Native inventory, then bind admission to the newly registered qualified process. */
    WorkerRegistrationRequest installFrozenStageWorker(Path directory) throws Exception {
        if (stageStorage == null || !stageWorkerReleaseArguments.isEmpty()) {
            throw new IllegalStateException("Stage fixture requires one configured versioned storage and Worker");
        }
        var original = stageWorkerRegistration();
        Path qualification = directory.toRealPath();
        stageWorkerReleaseArguments = List.of(
                "--exact-stage-worker-trust-key", qualification.resolve("trust-key").toString(),
                "--exact-stage-worker-release", qualification.resolve("worker-release.json").toString(),
                "--exact-stage-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--exact-stage-worker-settings", qualification.resolve("worker-deployment.json").toString(),
                "--retained-file-worker-trust-key", qualification.resolve("trust-key").toString(),
                "--retained-file-worker-release", qualification.resolve("retained-release.json").toString(),
                "--retained-file-coordinator-artifact", artifacts.roleArtifact("coordinator").toString(),
                "--retained-file-worker-settings", qualification.resolve("worker-deployment.json").toString());
        restartWorker(original.workerId());
        var installed = stageWorkerRegistration();
        if (!original.capabilityInventory().equals(installed.capabilityInventory())
                || !original.workerExecutionIdentity().admissionDomainId().equals(
                        installed.workerExecutionIdentity().admissionDomainId())
                || original.workerExecutionIdentity().equals(installed.workerExecutionIdentity())
                || installed.copyTaskTlsPort() <= 0) {
            throw new IllegalStateException("Exact Stage Worker has no matching installed Native inventory and listener");
        }
        return installed;
    }

    /**
     * Start the packaged Worker with its exact FILE qualification. The test Coordinator
     * manifest is written only after observing the qualified process's new registration.
     */
    WorkerRegistrationRequest bindFrozenStageWorkers(Path directory,
            org.pangrova.file.api.FileCapabilityKeys keys, int maxConcurrent, long maxReadBytes) throws Exception {
        var root = directory.toRealPath();
        if (stageStorage == null || shuffleMode != ShuffleMode.NATIVE || maxReadBytes <= 0) {
            throw new IllegalStateException("Exact Stage fixture requires native shuffle and configured versioned storage");
        }
        var credential = privateFile("stage-peer", ".token");
        Files.writeString(credential, UUID.randomUUID().toString());
        int port = availablePort();
        var storage = stageStorage.workerProperties(workspace.resolve(workerId(1) + "-file-staging"));
        var mapper = JsonMapperFactory.shared();
        mapper.writeValue(root.resolve("worker-deployment.json").toFile(),
                Map.of("controlOrigin", "https://localhost:" + port,
                        "coordinatorCertificate", coordinatorIdentity.certificateChain().toString(),
                        "rootCa", tls.root().toString(), "peerCredentialFile", credential.toString(),
                        "keys", keys, "maxConcurrent", maxConcurrent));
        var worker = installFrozenStageWorker(root);
        mapper.writeValue(root.resolve("retained-deployment.json").toFile(),
                Map.of("workerId", worker.workerId(), "execution", worker.workerExecutionIdentity(),
                        "maxConcurrent", maxConcurrent));
        var leaf = FrozenStageFixturePeer.originalCertificateDigest(
                workerIdentities.get(worker.workerId()).certificateChain());
        mapper.writeValue(root.resolve("control-manifest.json").toFile(),
                new FrozenStageFixtureControlProvider.StageControlManifest(port, coordinatorIdentity.certificateChain().toString(),
                        coordinatorIdentity.privateKey().toString(), tls.root().toString(), leaf, credential.toString(),
                        worker.workerId(), worker.workerExecutionIdentity()));
        mapper.writeValue(root.resolve("deployment.json").toFile(), new FrozenStageCoordinatorFixtureMain.Deployment(
                worker.workerId(), worker.workerExecutionIdentity(), storage, keys, maxConcurrent, maxReadBytes));
        return worker;
    }

    /** Boots the production Coordinator main with the existing exact FILE control fixture. */
    void bootCanonicalFrozenStageCoordinator(Path directory) throws Exception {
        restartFrozenStageCoordinator(directory, true, () -> {});
    }

    /** Replays the original JDBC admission through the authenticated typed submission hook. */
    void restartWithFrozenStageQualification(Path directory) throws Exception {
        restartWithFrozenStageQualification(directory, () -> {});
    }

    void restartWithFrozenStageQualification(Path directory, WhileCoordinatorStopped whileStopped) throws Exception {
        restartFrozenStageCoordinator(directory, false, whileStopped);
    }

    private void restartFrozenStageCoordinator(Path directory, boolean canonicalMain, WhileCoordinatorStopped whileStopped)
            throws Exception {
        var root = directory.toRealPath();
        var deployment = JsonMapperFactory.shared().readValue(root.resolve("deployment.json").toFile(),
                FrozenStageCoordinatorFixtureMain.Deployment.class);
        var live = Objects.requireNonNull(acceptedWorkers.get(deployment.workerId()), "original Stage Worker");
        if (!live.request().workerExecutionIdentity().equals(deployment.execution())) {
            throw new IllegalStateException("Stage fixture does not name the original registered Worker");
        }
        restartStageCoordinatorKeepingWorkers(() -> {
            whileStopped.run();
            canonicalFrozenStageCoordinator = canonicalMain;
            var arguments = new ArrayList<>(List.of(
                    "--retained-file-coordinator-trust-key", root.resolve("trust-key").toString(),
                    "--retained-file-coordinator-release", root.resolve("retained-release.json").toString(),
                    "--retained-file-coordinator-settings", root.resolve("retained-deployment.json").toString()));
            if (canonicalMain) {
                arguments.addAll(List.of(
                        "--exact-stage-coordinator-trust-key", root.resolve("trust-key").toString(),
                        "--exact-stage-coordinator-release", root.resolve("coordinator-release.json").toString(),
                        "--exact-stage-coordinator-settings", root.resolve("deployment.json").toString()));
            }
            arguments.addAll(blobExtentCoordinatorArguments);
            coordinatorReleaseArguments = List.copyOf(arguments);
            coordinatorQualification = new CoordinatorQualification(FrozenStageCoordinatorFixtureMain.class,
                    FrozenStageCoordinatorFixtureMain.DIRECTORY_PROPERTY, root, List.of());
        });
    }

    void stopWorkers() {
        for (var worker : workers.values()) {
            terminateGracefully(worker, Duration.ofSeconds(60));
        }
        workers.clear();
        acceptedWorkers.clear();
    }

    void stopCoordinator() throws InterruptedException {
        requireAlive(coordinator);
        coordinator.process().destroy();
        if (!coordinator.process().waitFor(60, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Coordinator did not stop after SIGTERM: " + tail(coordinator.log()));
        }
    }

    void startMaintenanceOnly() throws Exception {
        prepareCoordinatorIdentity();
        coordinator = launch("maintenance", artifacts.coordinatorClasspath(),
                "org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain",
                artifacts.coordinatorPlugins(), coordinatorSettings(Role.MAINTENANCE), "-Xms128m", "-Xmx512m", "-XX:MaxDirectMemorySize=128m");
        Awaitility.await("standalone maintenance CDC leader").atMost(STARTUP_TIMEOUT).until(() -> {
            requireAlive(coordinator);
            String log = Files.readString(coordinator.log());
            return log.contains("event=cdc_local_journaled_runtime_started")
                    && log.contains("event=maintenance_leader_elected");
        });
    }

    void startSecondWorker() throws Exception {
        startWorker(workerId(2));
        var first = acceptedWorkers.get(workerId(1)).request();
        var second = acceptedWorkers.get(workerId(2)).request();
        if (first.httpPort() == second.httpPort()
                || first.resultServerPort() == second.resultServerPort()) {
            throw new IllegalStateException("Two live Workers registered overlapping endpoints");
        }
    }

    void enforceExternalOwnership() {
        if (coordinator != null) throw new IllegalStateException("Configure ownership before starting");
        enforceExternalOwnership = true;
    }

    void provisionOrdinaryIceberg(IndependentStageStorage storage, String catalog, Map<String, List<String>> tables)
            throws Exception {
        if (!ownsSecurity || coordinator != null || nativeProofReader != null || nativeObserver != null) {
            throw new IllegalStateException("Ordinary Iceberg grants require an independent first catalog");
        }
        // The allocation is per catalog. Every source still needs its own signed, first-UUID grants.
        boolean nativePublication = materializationDefinitions || shuffleMode == ShuffleMode.REMOTE;
        if (nativePublication && !NativeProofReaderFixture.externalDeployment()) {
            nativeAllocation = storage.nativeProofRoles();
            nativeObserver = new IndependentLocalProcesses(functions, false, ShuffleMode.NATIVE, null, false,
                    security, tls, "native-observer", internalSecret);
            nativeObserver.enableOrdinaryWriteReceipts();
            if (nativeObserver.ordinaryReceiptPort == ordinaryReceiptPort) {
                throw new IOException("Observer and writer must have distinct private listeners");
            }
            var roles = NativeProofReaderFixture.local(nativeAllocation, storage.directEndpoint(), nativeObserverEndpoint());
            nativeProofReader = roles.reader();
            nativeProofWriter = roles.writer();
            nativeObserver.nativeAllocation = nativeAllocation;
            nativeObserver.nativeObserverRole = roles.observer();
        } else {
            nativeProofReader = nativePublication ? NativeProofReaderFixture.forPublication() : NativeProofReaderFixture.configured();
            if (nativePublication) nativeProofWriter = nativeProofReader.publicationWriter();
        }
        security.provisionIceberg(IcebergFirstReadProvisioning.of(storage, catalog, tables, nativeAllocation));
    }

    void startManagedShuffleSource(IndependentStageStorage storage, Map<String, List<String>> tables) throws Exception {
        if (shuffleMode != ShuffleMode.REMOTE || !ownsSecurity || coordinator != null || nativeProofReader != null) {
            throw new IllegalStateException("Expected a fresh managed Remote Shuffle host");
        }
        enableOrdinaryWriteReceipts();
        configureStageStorage(storage);
        provisionOrdinaryIceberg(storage, "spec_catalog", tables);
        startCoordinatorAndFirstWorker();
        ManagedDatasetCatalogFixture.requireEmptyNamespace(this, "spec_catalog", "default");
        enrollManagedDatasetSource(storage, "spec_catalog");
    }

    void requireManagedShuffleSources() throws IOException {
        if (shuffleMode != ShuffleMode.REMOTE || !ownsSecurity || nativeProofReader == null) {
            throw new IllegalStateException("Expected the original managed Remote Shuffle host");
        }
        requireOriginalIcebergSources();
    }

    void requireMaterializationSources() throws IOException {
        if (!ownsSecurity || !materializationDefinitions || nativeProofReader == null || nativeProofWriter == null) {
            throw new IllegalStateException("Expected the original managed materialization host");
        }
        requireOriginalIcebergSources();
    }

    private void requireOriginalIcebergSources() throws IOException {
        var grants = security.icebergFirstRead().orElseThrow();
        if (nativeAllocation != null) {
            requireNativePair();
            if (!grants.catalog().name().equals(installedNativeCatalog)) {
                throw new IllegalStateException("Unconfirmed original Iceberg writer qualification");
            }
        }
        grants.requirePublished(security.meta(), coordinatorId(), nativeAllocation);
        if (nativeAllocation != null) requireNativePair();
    }

    org.pangrova.filesystem.api.object.ObjectLocation materializationArchive() {
        if (!materializationDefinitions || nativeProofReader == null) {
            throw new IllegalStateException("No materialization archive was provisioned");
        }
        return nativeProofReader.location();
    }

    AutoCloseable trustMaterializationArchive() {
        materializationArchive();
        return nativeAllocation == null ? () -> {} : stageStorage.trustSdkInIsolatedJvm();
    }

    URI nativeObserverEndpoint() {
        if (nativeObserver == null || nativeObserver.ordinaryReceiptPort <= 0) {
            throw new IllegalStateException("No independent native observer listener");
        }
        return URI.create("https://" + COORDINATOR_HOST + ":" + nativeObserver.ordinaryReceiptPort
                + org.pangrova.metastore.client.ManagedNativeSlotLocator.PATH);
    }

    private void requireNativePair() {
        if (nativeObserver == null || nativeObserver.coordinator == null || coordinator == null
                || publicationIdentity == null || publicationIdentity != coordinatorIdentity) {
            throw new IllegalStateException("Native qualification requires the original running Coordinator pair");
        }
        requireAlive(coordinator);
        requireAlive(nativeObserver.coordinator);
    }

    TestTlsAuthority.Identity nativeCoordinatorIdentity(String id) {
        requireNativePair();
        if (coordinatorId().equals(id)) return coordinatorIdentity;
        if (nativeObserver.coordinatorId().equals(id)) return nativeObserver.coordinatorIdentity;
        throw new IllegalArgumentException("Coordinator is outside this allocation");
    }

    Path nativeObserverConfig() {
        requireNativePair();
        return nativeObserver.coordinator.config().toAbsolutePath();
    }

    List<String> nativeObserverJvmOptions() {
        requireNativePair();
        return stageStorage.jvmOptions();
    }

    List<String> nativeSdkArguments() {
        requireNativePair();
        return datasetSourceCoordinatorArguments;
    }

    String nativeCoordinatorClasspath() {
        requireNativePair();
        return artifacts.coordinatorClasspath();
    }

    Path nativeCoordinatorArtifact() throws Exception {
        requireNativePair();
        return artifacts.roleArtifact("coordinator");
    }

    void createSourceCatalog() throws Exception {
        String location = warehouse.toString().replace("'", "''");
        String jdbc = hostJdbcUrl().replace("'", "''");
        command("CREATE CATALOG spec_catalog WITH ('connector' = 'iceberg', "
                + "'type' = 'jdbc', 'uri' = '" + jdbc + "', "
                + "'jdbc.user' = 'pangrova', 'jdbc.password' = 'pangrova_test', "
                + "'jdbc.schema-version' = 'V1', 'warehouse' = '" + location + "')",
                ResultProtocol.GRPC_TLS);
        awaitClusterReady();
    }

    @FunctionalInterface
    private interface AfterWorkerLaunch {
        void run(OwnedProcess process) throws Exception;
    }

    private void startWorker(String id) throws Exception {
        startWorker(id, process -> {});
    }

    private void startWorker(String id, AfterWorkerLaunch afterLaunch) throws Exception {
        if (security.meta().requiresApplicationIdentity() && !launchedShuffleRoles.add(id)) {
            workerIdentities.put(id, tls.issue(id + "-" + UUID.randomUUID(), advertisedAddress, false));
        }
        long after = System.nanoTime();
        Path spill = Files.createDirectories(workspace.resolve(id + "-spill"));
        Path shuffleSpill = Files.createDirectories(workspace.resolve(id + "-shuffle-spill"));
        String classpath = artifacts.workerClasspath();
        String mainClass = "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain";
        if (ossQualificationCa != null && (stageWorkerReleaseArguments.isEmpty() || !id.equals(workerId(1)))) {
            var fixture = org.pangrova.server.worker.bootstrap.OssMaterializedQualificationWorkerMain.class;
            classpath = ProcessFixtureClasspath.append(classpath, List.of(fixture));
            mainClass = fixture.getName();
        }
        OwnedProcess process = launch(id, classpath, mainClass,
                artifacts.workerPlugins(), new HostSettings(Role.WORKER, workerYaml(id, spill, shuffleSpill)), "-Xms128m",
                originalSdkWrites ? "-Xmx"+sdkHeapMiB()+"m" : "-Xmx384m",
                "-XX:MaxDirectMemorySize=128m", "-Dio.netty.maxDirectMemory=0");
        workers.put(id, process);
        afterLaunch.run(process);
        RegisteredWorker accepted = awaitRegistration(id, after, process);
        WorkerRegistrationRequest registration = accepted.request();
        if (!advertisedAddress.getHostAddress().equals(registration.httpHost())
                || registration.httpPort() <= 0 || registration.resultServerPort() <= 0
                || accepted.registrationRevision() <= 0) {
            throw new IllegalStateException("Worker registered an unroutable endpoint: " + id);
        }
        var inventory = CapabilityInventoryCodec.decode(registration.capabilityInventory());
        if (inventory.getCapabilitiesCount() == 0) {
            throw new IllegalStateException("Worker registered no native capabilities: " + id);
        }
        awaitHealth(id, process, registration.httpHost(), registration.httpPort());
        acceptedWorkers.put(id, accepted);

    }

    void stopAndRestartFirstWorker() throws Exception {
        stopAndRestartFirstWorker(() -> {});
    }

    @FunctionalInterface
    interface WhileFirstWorkerStopped {
        void run() throws Exception;
    }

    void stopAndRestartFirstWorker(WhileFirstWorkerStopped whileStopped) throws Exception {
        OwnedProcess old = workers.get(workerId(1));
        terminateGracefully(old, Duration.ofSeconds(60));
        replaceExitedWorker(workerId(1), () -> {
            query("SELECT 42", ResultProtocol.GRPC_TLS); // second Worker serves a public query alone
            whileStopped.run();
        });
    }

    void restartWorker(String id) throws Exception {
        terminateGracefully(Objects.requireNonNull(workers.get(id)), Duration.ofSeconds(60));
        replaceExitedWorker(id);
    }

    void replaceExitedWorker(String id) throws Exception {
        replaceExitedWorker(id, () -> {});
    }

    private void replaceExitedWorker(String id, WhileFirstWorkerStopped whileStopped) throws Exception {
        var old = Objects.requireNonNull(workers.get(id), "owned Worker process");
        if (old.process().isAlive()) throw new IllegalStateException("Worker is still live: " + id);
        var previous = Objects.requireNonNull(acceptedWorkers.remove(id), "previous Worker registration");
        workers.remove(id);
        whileStopped.run();
        startWorker(id);
        if (workers.get(id).process().pid() == old.process().pid()) {
            throw new IllegalStateException("Restart reused the old Worker process");
        }
        RegisteredWorker replacement = acceptedWorkers.get(id);
        if (replacement.receivedNanos() <= previous.receivedNanos()
                || replacement.registrationRevision() <= previous.registrationRevision()
                || replacement.request().workerExecutionIdentity().equals(previous.request().workerExecutionIdentity())) {
            throw new IllegalStateException("Restart did not publish a fresh, fenced registration");
        }
    }

    void crashWorker(String id) throws InterruptedException {
        var worker = Objects.requireNonNull(workers.get(id), "owned Worker process");
        requireAlive(worker);
        worker.process().destroyForcibly();
        if (!worker.process().waitFor(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Worker did not exit after forced termination: " + id);
        }
    }

    long pid(String workerId) { return workers.get(workerId).process().pid(); }
    boolean coordinatorReceiptReady(Path receipt) {
        requireAlive(coordinator);
        return Files.isRegularFile(receipt);
    }

    long coordinatorPid() { return coordinator.process().pid(); }

    boolean coordinatorLogged(String marker) throws IOException {
        return Files.readString(coordinator.log()).contains(marker);
    }

    /** The authenticated profile route requires both the active tenant and the exact submitting principal. */
    boolean hasAttributedQueryAudit(String queryId) {
        try (var client = coordinatorClientBuilder().build()) {
            var profile = client.queryDiagnostics().profile(queryId,
                    org.pangrova.client.http.enums.QueryProfileSource.DURABLE_HISTORY);
            return queryId.equals(profile.queryId());
        }
    }

    Path retainDiagnostics() {
        preserveDiagnostics = true;
        return workspace;
    }
    ProcessStatusReportRelay reports() { return reports; }
    Path warehouse() { return warehouse; }
    org.pangrova.connector.api.metadata.SourceCatalogDeclaration sourceDeclaration(String name)
            throws IOException, InterruptedException {
        var selection = security.meta().catalog(coordinatorId(), name);
        return exactDeclaration(name, selection).orElseThrow(() -> new IOException("Exact catalog lookup failed 404"));
    }

    private Optional<org.pangrova.connector.api.metadata.SourceCatalogDeclaration> exactDeclaration(
            String name, ProcessMetaAuthority.Catalog selection) throws IOException, InterruptedException {
        var uri = URI.create("http://127.0.0.1:" + coordinatorPort + "/v1/internal/catalog-deployments/"
                + java.net.URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20") + "?incarnation="
                + java.net.URLEncoder.encode(selection.incarnation(), StandardCharsets.UTF_8)
                + "&revision=" + selection.revision());
        var request = HttpRequest.newBuilder(uri).header("Authorization", "Bearer " + internalSecret)
                .timeout(Duration.ofSeconds(5)).GET().build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() == 404) return Optional.empty();
        if (response.statusCode() != 200) throw new IOException("Exact catalog lookup failed " + response.statusCode());
        var record = JsonMapperFactory.shared().readValue(response.body(),
                org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse.class);
        if (!name.equals(record.catalogName()) || !selection.provider().equals(record.connectorProvider())
                || !selection.incarnation().equals(record.catalogIncarnationId())
                || selection.revision() != record.catalogRevision()) {
            throw new IOException("Coordinator returned another catalog deployment");
        }
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                name, selection.incarnation(), selection.revision());
        return Optional.of(new org.pangrova.connector.api.metadata.SourceCatalogDeclaration(deployment,
                selection.provider(), record.properties(), record.allowedTenants(), record.storageContract()));
    }

    org.pangrova.table.api.maintenance.TableMaintenanceRun originalCompaction(java.util.UUID run)
            throws IOException {
        var encoded = security.meta().maintenance(coordinatorId(), run, false);
        return org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation.compact(encoded, run);
    }

    org.pangrova.table.api.maintenance.TableMaintenanceRun originalRecluster(java.util.UUID run)
            throws IOException {
        return org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation.recluster(
                security.meta().maintenance(coordinatorId(), run, false), run);
    }

    java.util.Optional<org.pangrova.server.coordinator.bootstrap.MetaExternalReadFixture> externalRegistration(
            String catalog, String schema, String table) throws IOException {
        return security.meta().originalRegistration(coordinatorId(), catalog, schema, table);
    }

    ProcessMetaAuthority.OriginalLanceHead originalLanceHead(String catalog, String schema, String table)
            throws IOException {
        return security.meta().originalLanceHead(coordinatorId(), catalog, schema, table);
    }

    ProcessMetaAuthority.OriginalLance lance(String catalog, String schema, String table) throws IOException {
        return security.meta().lance(coordinatorId(), catalog, schema, table);
    }

    void enablePaimonMinio() {
        if (coordinator != null) throw new IllegalStateException("Install fixture credentials before role startup");
        paimonMinio = true;
    }

    void provisionPaimonFirstRead(PaimonQualificationCatalog input, String firstTableSql) {
        provisionPaimonFirstReads(input, List.of(firstTableSql));
    }

    void provisionPaimonFirstReads(PaimonQualificationCatalog input, List<String> tableStatements) {
        enablePaimonMinio();
        security.provisionPaimon(PaimonFirstReadProvisioning.forStatements(input, List.copyOf(tableStatements)));
    }

    /** Contains no CREATE of its own: the bootstrap operator must already have committed this exact revision. */
    void provisionPrivatePaimon(PaimonQualificationCatalog input, String create, String insert, UUID enrolled,
            List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets) {
        provisionPrivatePaimon(input,create,insert,enrolled,datasets,null,null);
    }

    void provisionPrivatePaimon(PaimonQualificationCatalog input,String create,String insert,java.util.UUID enrolled,
            List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets,
            java.util.UUID successor,String nextSql) {
        if (coordinator != null || ordinaryOssCompactionCa == null) {
            throw new IllegalStateException("Install independent OSS trust and then provision the private source before startup");
        }
        security.provisionPaimon(PaimonFirstReadProvisioning.privateOss(input, create, insert, enrolled, Map.of(), datasets,successor,nextSql));
    }

    private static org.pangrova.protocol.catalog.PrivatePaimonWriterSource privatePaimonSource(PaimonFirstReadProvisioning seed) {
        var catalog = seed.catalog();
        if (seed.privateCreateRequest() == null || catalog.deploymentUse() !=
                org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            throw new IllegalStateException("Not an originally provisioned private producer");
        }
        return new org.pangrova.protocol.catalog.PrivatePaimonWriterSource(ProcessSecurityAuthority.TENANT,
                ProcessSecurityAuthority.USER, seed.privateCreateRequest().writer().toString(), seed.schema(), seed.table(),
                new org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse(catalog.name(), catalog.provider(),
                        catalog.incarnationId(), catalog.revision(), catalog.properties(), catalog.allowedTenants(), catalog.storageContract()),
                seed.privateCreateRequest().successor()==null?null:seed.privateCreateRequest().successor().query().toString());
    }

    void verifyProvisionedPaimon() throws IOException {
        var seed = security.paimonFirstRead().orElseThrow();
        var current = security.meta().catalog(coordinatorId(), seed.catalog().name());
        var expected = seed.input().expected(current);
        if (!seed.catalog().sourceDeclaration().equals(expected) || paimonInputs.putIfAbsent(seed.catalog().name(), expected) != null) {
            throw new IOException("Original operator-provisioned Paimon declaration changed");
        }
    }

    void declarePaimonFixture(PaimonQualificationCatalog catalog) throws Exception {
        if (paimonInputs.containsKey(catalog.name()) || !paimonMinio
                && catalog.properties().get("warehouse").startsWith("s3://")) {
            throw new IllegalStateException("Missing Paimon fixture setup or duplicate intent");
        }
        command(catalog.sql(), org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS);
        var accepted = security.meta().catalog(coordinatorId(), catalog.name());
        paimonInputs.put(catalog.name(), catalog.expected(accepted));
    }

    /** Before enrollment the ordinary Worker endpoint must not disclose this deployment. */
    ProcessPaimonCatalog privatePaimonHolder(org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset holder) {
        var source=security.paimonFirstRead().orElseThrow();
        var enrollment=source.privateCreateRequest();
        if(enrollment==null || !enrollment.datasets().contains(holder)) throw new SecurityException("Unknown private Dataset candidate");
        return new ProcessPaimonCatalog(security.meta(),this::coordinatorId,source.catalog().sourceDeclaration(),holder.owner());
    }

    ProcessPaimonCatalog originalPaimonInput(String name) throws IOException {
        var expected = java.util.Objects.requireNonNull(paimonInputs.get(name), "Missing original CREATE input");
        var current = security.meta().catalog(coordinatorId(), name);
        if (!current.provider().equals(expected.provider())
                || !current.incarnation().equals(expected.deployment().incarnation())
                || current.revision() != expected.deployment().revision()) {
            throw new IOException("The original Paimon catalog is no longer current");
        }
        return new ProcessPaimonCatalog(security.meta(), this::coordinatorId, expected);
    }

    ProcessPaimonCatalog paimon(String name) throws IOException, InterruptedException {
        var observed = sourceDeclaration(name);
        var expected = originalPaimonInput(name);
        if (!observed.equals(expected.declaration())) {
            throw new IOException("Signed qualification does not match the actual Paimon deployment");
        }
        return new ProcessPaimonCatalog(security.meta(), this::coordinatorId, observed);
    }

    CatalogExecutionBinding catalogBinding(String name) throws IOException, InterruptedException {
        return catalogBinding(sourceDeclaration(name));
    }

    private static CatalogExecutionBinding catalogBinding(
            org.pangrova.connector.api.metadata.SourceCatalogDeclaration declaration) {
        return CatalogExecutionBinding.newBuilder().setCatalogName(declaration.deployment().catalog())
                .setCatalogIncarnationId(declaration.deployment().incarnation())
                .setCatalogRevision(declaration.deployment().revision()).setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(org.pangrova.protocol.catalog.CatalogDeploymentFingerprint
                        .checksum(declaration)).build();
    }

    String hostJdbcUrl() { return security.hostJdbcUrl(); }
    int coordinatorPort() { return coordinatorPort; }
    String coordinatorLog() throws IOException { return Files.readString(coordinator.log()); }
    boolean remoteShuffleObjectsReleased() { return remoteShuffle.objectsReleased(); }

    HttpResponse<byte[]> replayReport(ProcessStatusReportRelay.Delivery actual) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + coordinatorPort
                        + "/v1/task/status-report"))
                .header("Authorization", "Bearer " + internalSecret)
                .header("Content-Type", org.pangrova.protocol.rest.task.TaskStatusWire.MEDIA_TYPE).timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofByteArray(actual.body())).build();
        return http.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }
    void awaitClusterReady() {
        awaitHealth("Coordinator with registered Worker and catalog", coordinator, COORDINATOR_HOST, coordinatorPort);
    }
    List<WorkerRegistrationRequest> acceptedWorkerRegistrations() {
        return acceptedWorkers.values().stream().map(RegisteredWorker::request).toList();
    }

    java.util.Optional<ProcessPublication> publication(String name) throws IOException {
        return security.meta().publication(coordinatorId(), name);
    }

    org.pangrova.metastore.client.MaterializationAuthorityClient.Physical materializationPhysical(
            String name,java.util.UUID expected)throws IOException{
        return security.meta().materializationPhysical(coordinatorId(),name,expected);
    }

    org.pangrova.metastore.client.MaterializationAuthorityClient.PinState materializationPinState(
            String name,String execution,java.util.UUID generation,
            java.util.Optional<org.pangrova.metastore.client.MaterializationAuthorityClient.PinState> prior)
            throws IOException{
        return security.meta().materializationPinState(coordinatorId(),name,execution,generation,prior);
    }

    org.pangrova.metastore.client.MaterializationAuthorityClient.Retained materializationRetained(
            String name,java.util.UUID expected)throws IOException{
        return security.meta().materializationRetained(coordinatorId(),name,expected);
    }

    byte[] readMaterializationObject(String uri,org.pangrova.common.file.ExactObjectRevision original,
            String digest)throws IOException{
        return security.meta().readMaterializationObject(uri,original,digest);
    }

    org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation eventHead(String name) throws IOException {
        return security.meta().eventHead(coordinatorId(), name);
    }

    java.util.Optional<ProcessStream> stream(String name) throws IOException {
        return security.meta().stream(coordinatorId(), name, "");
    }

    ProcessStream streamThrough(String name, String execution) throws IOException {
        return security.meta().stream(coordinatorId(), name, execution).orElseThrow();
    }

    IndependentStageAuthority stageAuthority() {
        return new IndependentStageAuthority(this, security.meta(), coordinatorId());
    }

    java.util.List<ProcessMetaAuthority.ModelGrant> modelGrants() throws IOException {
        return security.meta().modelGrants(coordinatorId());
    }

    void stagePrivilege(String grant) throws java.sql.SQLException {
        try (var connection = openJdbc(ProcessSecurityAuthority.ADMIN, security.adminPassword());
                var statement = connection.createStatement()) {
            statement.execute(grant);
        }
    }

    void revokeTenantMembership() throws java.sql.SQLException {
        try (var connection = openJdbc(ProcessSecurityAuthority.ADMIN, security.adminPassword());
                var statement = connection.createStatement()) {
            statement.execute("REVOKE TENANT \"" + ProcessSecurityAuthority.TENANT + "\" FROM \""
                    + ProcessSecurityAuthority.USER + "\"");
        }
    }

    ProcessMetaAuthority.Shuffle shuffle(String id) throws IOException {
        return security.meta().shuffle(coordinatorId(), id);
    }

    ProcessMetaAuthority.History history(String id) throws IOException {
        return security.meta().history(coordinatorId(), id, false);
    }

    ProcessMetaAuthority.OriginalWriteProgress originalWriteProgress(String id) throws IOException {
        return security.meta().originalWriteProgress(coordinatorId(), id);
    }

    ProcessMetaAuthority.History audit(String id) throws IOException {
        return security.meta().history(coordinatorId(), id, true);
    }

    List<org.pangrova.security.api.audit.AuditEvent> securityEvents(String id) throws IOException {
        return security.meta().events(coordinatorId(), id);
    }

    int activeTenantReservations() {
        return security.meta().active(coordinatorId());
    }

    QueryStatusResponse status(String queryId) {
        try (var client = coordinatorClientBuilder().build()) {
            return client.getQueryStatus(queryId);
        }
    }

    String submit(String sql) {
        try (var client = coordinatorClientBuilder().build()) {
            return client.submitQuery(sql, Map.of()).queryId();
        }
    }

    PangrovaRestClient.Builder coordinatorClientBuilder() {
        return PangrovaRestClient.builder()
                .coordinatorHost("127.0.0.1").coordinatorPort(coordinatorPort)
                .authentication(ClientAuthentication.basic(
                        ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD))
                .resultTransportSecurity(new org.pangrova.transport.client.security.ResultTransportSecurity(
                        true, tls.root(), clientIdentity.certificateChain(), clientIdentity.privateKey()));
    }

    QueryResult query(String sql, ResultProtocol expectedProtocol) throws Exception {
        var result = requireSuccessfulExecution(executeSql(sql, expectedProtocol), ResultDisposition.STREAM, expectedProtocol);
        captureLanceSnapshots();
        return result;
    }

    private static final java.util.regex.Pattern CREATE_CATALOG = java.util.regex.Pattern.compile(
            "^CREATE CATALOG ([a-z_][a-z0-9_]*) (?:WITH|USING) ");

    /** Fixture setup chooses its writer before submission. Direct executeSql always targets the tested host. */
    QueryResult command(String sql, ResultProtocol clientProtocol) throws Exception {
        var create = CREATE_CATALOG.matcher(sql);
        if (queryRole() == Role.COMBINED && create.find()) {
            var writer = catalogWriter();
            var result = writer.command(sql, clientProtocol);
            awaitPublishedCatalog(writer, create.group(1));
            return result;
        }
        var result = requireSuccessfulExecution(executeSql(sql, clientProtocol), ResultDisposition.NONE, clientProtocol);
        captureLanceSnapshots();
        return result;
    }

    void createCatalogViaJdbc(String name, String sql) throws Exception {
        var create = CREATE_CATALOG.matcher(sql);
        if (!create.find() || !name.equals(create.group(1))) {
            throw new IllegalArgumentException("Expected the named catalog declaration");
        }
        var writer = catalogWriter();
        try (var connection = writer.openJdbc(); var statement = connection.createStatement()) {
            statement.execute(sql);
        }
        if (writer != this) awaitPublishedCatalog(writer, name);
    }

    private void awaitPublishedCatalog(IndependentLocalProcesses writer, String name) throws IOException {
        var original = security.meta().catalog(writer.coordinatorId(), name);
        Awaitility.await("COMBINED observes the QUERY publication of " + name).atMost(STARTUP_TIMEOUT)
                .until(() -> {
                    requireAlive(coordinator);
                    return exactDeclaration(name, original).isPresent();
                });
    }

    QueryResult requireSuccessfulExecution(
            CliOutcome outcome, ResultDisposition expectedDisposition, ResultProtocol expectedProtocol) {
        if (outcome.exitCode() != 0 || outcome.receipt() == null
                || outcome.output() == null) {
            preserveDiagnostics = true;
            throw new IllegalStateException("Public CLI query failed: exit=" + outcome.exitCode()
                    + " log=" + outcome.errors() + " workspace=" + workspace);
        }
        JsonNode record = outcome.receipt();
        if (!"FINISHED".equals(record.path("state").asText())
                || !record.path("resultConsumed").asBoolean()
                || record.path("queryId").asText().isBlank()) {
            preserveDiagnostics = true;
            throw new IllegalStateException("CLI did not prove terminal result handling: " + record);
        }
        String queryId = record.path("queryId").asText();
        QueryStatusResponse publicStatus = status(queryId);
        boolean expectedResult = switch (expectedDisposition) {
            case NONE -> publicStatus.resultEndpoint() == null
                    && outcome.output().lines().anyMatch("OK (no result set)"::equals);
            case STREAM -> publicStatus.resultEndpoint() != null
                    && expectedProtocol.value().equals(publicStatus.resultEndpoint().protocol());
            case PENDING, UNAVAILABLE -> throw new IllegalArgumentException(
                    "A consumed query must expect a stream or a command acknowledgement");
        };
        if (!"FINISHED".equals(publicStatus.state())
                || publicStatus.resultDisposition() != expectedDisposition || !expectedResult) {
            preserveDiagnostics = true;
            throw new IllegalStateException("Public query state or typed result protocol disagrees"
                    + " with CLI receipt: " + queryId + " expected=" + expectedDisposition
                    + " status=" + publicStatus);
        }
        return new QueryResult(queryId, outcome.output());
    }

    void verifyInstalledMediaClient(String manifest, String digest, String... arguments) throws Exception {
        String evidence = "Lance Python manifest=" + manifest + " media=" + digest + " python=[0-9.]+";
        runArrowAcceptance("managed_blob.py", "--managed-blob", evidence, arguments);
    }

    void verifyInstalledEmptyTensorClient(String manifest, String catalog, String snapshot) throws Exception {
        runArrowAcceptance("fixed_tensor.py", "--fixed-tensor", "Fixed tensor manifest=" + manifest + " rows=0",
                manifest, catalog, snapshot, "0");
    }

    void verifyInstalledFixedTensorClient(String manifest, String catalog, String snapshot) throws Exception {
        runArrowAcceptance("fixed_tensor.py", "--fixed-tensor", "Fixed tensor manifest=" + manifest + " rows=3",
                manifest, catalog, snapshot);
    }

    String verifyInstalledFixedTensorSourceProof(String manifest, String source, String snapshot) throws Exception {
        var receipt = runArrowAcceptance("fixed_tensor.py", "--fixed-tensor",
                "Fixed tensor source proof manifest=" + manifest + " query=[0-9a-f-]{36} rows=3",
                manifest, source, snapshot, "3", "true");
        String id = receipt.substring(receipt.indexOf(" query=") + " query=".length(), receipt.indexOf(" rows="));
        if (!UUID.fromString(id).toString().equals(id)) {
            throw new IllegalStateException("Invalid original Tensor source query identity");
        }
        return id;
    }

    void verifyInstalledHistoryClient(Path python, String name, String definition, String execution, String event,
            String recordDigest, String manifest, String plan, String member) throws Exception {
        verifyInstalledClient(python, "retained_history.py", "History Python dataset=" + name
                + " manifest=" + manifest + " plan=" + plan + " member=" + member + " rows=1 replay=1",
                name, definition, execution, event, recordDigest, manifest, plan, member);
    }

    void verifyInstalledHistoryRange(Path python, String definition, String first, String last,
            String firstEvent, String firstDigest, String lastEvent, String lastDigest) throws Exception {
        verifyInstalledClient(python, "retained_history.py",
                "History Python range batches=2 stages=2 rows=2 manifests=[a-f0-9]{64},[a-f0-9]{64}",
                "orders_range", definition, first, last, firstEvent, firstDigest, lastEvent, lastDigest);
    }

    void verifyInstalledPhysicalClient(Path python, String manifest, String plan, int rows) throws Exception {
        verifyInstalledClient(python, "physical_dataset.py",
                "Dataset Python manifest=" + manifest + " plan=" + plan + " members=[0-9]+ rows=" + rows + " torch=.+");
    }

    void verifyInstalledMaterializedClient(Path python, String manifest, List<Long> rows) throws Exception {
        verifyInstalledClient(python, "physical_dataset.py", "Materialized Python manifest=" + manifest
                + " rows=" + rows.stream().map(String::valueOf).collect(java.util.stream.Collectors.joining(",")),
                "materialized");
    }

    private String verifyInstalledClient(Path python, String program, String evidence, String... arguments)
            throws Exception {
        var script = TestProjectPaths.findProjectRoot().resolve("pangrova-client/pangrova-client-python/acceptance")
                .resolve(program).toRealPath();
        return runInstalledClient(new ProcessBuilder(python.toAbsolutePath().toString(), "-I", script.toString()),
                program, evidence, arguments);
    }

    private String runInstalledClient(ProcessBuilder builder, String program, String evidence, String... arguments)
            throws Exception {
        Path log = privateFile("python-" + program, ".log");
        builder.redirectErrorStream(true).redirectOutput(log.toFile());
        builder.command().addAll(List.of(arguments));
        var env = builder.environment();
        env.keySet().removeIf(name -> name.startsWith("AWS_") || name.startsWith("OSS_")
                || name.startsWith("PANGROVA_"));
        env.put("PANGROVA_URL", "http://127.0.0.1:" + coordinatorPort);
        env.put("PANGROVA_USERNAME", ProcessSecurityAuthority.USER);
        env.put("PANGROVA_PASSWORD", ProcessSecurityAuthority.PASSWORD);
        env.put("PANGROVA_FLIGHT_CA", tls.root().toString());
        env.put("PANGROVA_FLIGHT_CERT", clientIdentity.certificateChain().toString());
        env.put("PANGROVA_FLIGHT_KEY", clientIdentity.privateKey().toString());
        var process = builder.start();
        try {
            if (!process.waitFor(3, TimeUnit.MINUTES) || process.exitValue() != 0) {
                throw new IllegalStateException("Installed client failed, see " + log);
            }
            var receipt = Files.readAllLines(log).stream()
                    .filter(line -> line.matches(evidence))
                    .findFirst().orElseThrow();
            org.slf4j.LoggerFactory.getLogger(IndependentLocalProcesses.class).info("{}", receipt);
            return receipt;
        } finally {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
    }

    java.sql.Connection openJdbc() throws java.sql.SQLException {
        return openJdbc(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
    }

    java.sql.Connection openInsertOnlyJdbc() throws java.sql.SQLException {
        return openJdbc(ProcessSecurityAuthority.INSERT_ONLY_USER, security.insertPassword());
    }

    java.sql.Connection openPeerWriterJdbc() throws java.sql.SQLException {
        return openJdbc(ProcessSecurityAuthority.PEER_WRITER, security.writerPassword());
    }

    ProcessQualityMeasurements peerQualityHistory() {
        return new ProcessQualityMeasurements(this, ProcessSecurityAuthority.SECOND_USER, security.peerPassword());
    }

    java.sql.Connection openSecondTenantJdbc() throws java.sql.SQLException {
        return openJdbc(ProcessSecurityAuthority.SECOND_USER, security.peerPassword());
    }

    private java.sql.Connection openJdbc(String user, String password) throws java.sql.SQLException {
        var settings = new java.util.Properties();
        settings.setProperty("user", user);
        settings.setProperty("password", password);
        settings.setProperty("resultTlsRootCa", tls.root().toString());
        settings.setProperty("resultTlsCertificateChain", clientIdentity.certificateChain().toString());
        settings.setProperty("resultTlsPrivateKey", clientIdentity.privateKey().toString());
        return java.sql.DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + coordinatorPort + "/spec_catalog", settings);
    }

    String coordinatorBuildVersion() throws Exception {
        try (var jar = new java.util.jar.JarFile(artifacts.roleArtifact("coordinator").toFile())) {
            return jar.getManifest().getMainAttributes().getValue("Implementation-Version");
        }
    }

    JsonNode cliServerInfo() throws Exception {
        return cliReceipt(List.of("--server-action", "info"), false);
    }

    JsonNode cliReceipt(List<String> options, boolean flight) throws Exception {
        return JsonMapperFactory.shared().readTree(Files.readString(cliReceiptOutput(options, flight)));
    }

    Path cliReceiptOutput(List<String> options, boolean flight) throws Exception {
        var command = cliCommand();
        command.addAll(options);
        if (flight) addResultTls(command);
        var log = privateFile("receipt", ".log");
        var output = privateFile("receipt", ".json");
        if (runCli(command, UUID.randomUUID().toString(), output, log, output) != 0) {
            throw new IllegalStateException("CLI receipt command failed: " + tail(log));
        }
        return output;
    }

    private void addResultTls(List<String> command) {
        command.addAll(List.of("--result-tls-root-ca", tls.root().toString(),
                    "--result-tls-certificate-chain", clientIdentity.certificateChain().toString(),
                    "--result-tls-private-key", clientIdentity.privateKey().toString()));
    }

    void verifyCapturedDrive(Path capture) throws Exception {
        var endpoints = stageWorkers().stream().map(IndependentStagePilot.Worker::endpoint).toList();
        runArrowAcceptance("rgbd_retrieval.py", "--rgbd-retrieval",
                "Drive manifest=[a-f0-9]{64} source=[a-f0-9]{64} frames=3 query=.+",
                String.join(",", endpoints), "--drive", capture.toString());
    }

    void verifyRgbdObservations() throws Exception {
        var workerEndpoints = stageWorkers().stream().map(IndependentStagePilot.Worker::endpoint).toList();
        String evidence = "RGB-D manifest=[a-f0-9]{64} digest=[a-f0-9]{64} frames=12 nearest=7 query=.+";
        var arguments = new ArrayList<>(List.of(String.join(",", workerEndpoints)));
        String robot = System.getProperty("pangrova.e2e.lerobot.python");
        if (robot != null) {
            arguments.add(Path.of(robot).toAbsolutePath().toString());
            evidence += " LeRobot .+ ipc=[a-f0-9]{64} frames=12 max=[0-3]";
        }
        String direct = runArrowAcceptance("rgbd_retrieval.py", "--rgbd-retrieval", evidence,
                arguments.toArray(String[]::new));
        String ray = System.getProperty("pangrova.e2e.ray.python");
        if (ray != null) {
            String expected = java.util.regex.Pattern.quote(direct.substring(0, direct.indexOf(" query=")));
            verifyInstalledClient(Path.of(ray), "ray_rgbd.py", "Ray " + expected + " query=.+ workerEndpoints=.+ version=.+",
                    String.join(",", workerEndpoints));
        }
    }

    void verifyCatalogReferences(long pinned, long current) throws Exception {
        runArrowAcceptance("catalog_references.py", "--catalog-references",
                "Catalog pinned=" + pinned + " current=" + current, Long.toString(pinned), Long.toString(current));
    }

    void cancelAcceptedSubmission(Path receipt, String queryId) throws Exception {
        runArrowAcceptance("query_cancellation.py", "--query-cancellation",
                "Cancelled CLI query=" + java.util.regex.Pattern.quote(queryId) + " drained=true",
                receipt.toString(), queryId);
    }

    private String runArrowAcceptance(String program, String option, String evidence, String... arguments)
            throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            return verifyInstalledClient(Path.of(python), program, evidence, arguments);
        }
        var installer = TestProjectPaths.findProjectRoot()
                .resolve("pangrova-client/pangrova-client-python/acceptance/run.sh").toRealPath();
        return runInstalledClient(new ProcessBuilder("bash", installer.toString(), option), program, evidence, arguments);
    }

    void verifyInstalledTaskProfile(Path python, String queryId, String expected) throws Exception {
        verifyInstalledClient(python, "task_profiles.py", "Python task profile=" + queryId + " count=[1-9][0-9]*",
                queryId, expected);
    }

    String verifyInstalledRankedQuery(Path python, String sql, int width, float score) throws Exception {
        String receipt = verifyInstalledClient(python, "ranked_search.py",
                "Python ranked query=.+ width=" + width + " id=2", sql, Integer.toString(width), Float.toString(score));
        return receipt.substring("Python ranked query=".length(), receipt.indexOf(" width="));
    }

    void verifyInstalledStagePublication(UUID id, String manifest, String key, String source,
            String content, int size) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) {
            throw new IllegalStateException("Set pangrova.e2e.dataset.python to the installed Stage SDK interpreter");
        }
        verifyInstalledClient(Path.of(python), "stage_selection.py", "Python Stage import=" + id
                + " manifest=" + manifest + " source=" + source + " content=" + content,
                "--publication", id.toString(), manifest, key, source, content, Integer.toString(size));
    }

    void verifyInstalledStageSelection(Path python, String stage) throws Exception {
        verifyInstalledClient(python, "stage_selection.py", "Python Stage exact=.+ directory=.+", stage);
    }

    void verifyInstalledSqlRows(Path python, String sql, List<?> bindings, List<List<Long>> expected) throws Exception {
        var json = JsonMapperFactory.shared();
        verifyInstalledClient(python, "parameterized_sql.py", "Python bound query=.+ rows=" + expected.size(),
                sql, json.writeValueAsString(bindings), json.writeValueAsString(expected));
    }

    String verifyInstalledSqlBinding(Path python, String sql, List<?> bindings, long expected) throws Exception {
        var receipt = verifyInstalledClient(python, "parameterized_sql.py", "Python bound query=.+ value=" + expected,
                sql, JsonMapperFactory.shared().writeValueAsString(bindings), Long.toString(expected));
        return receipt.substring("Python bound query=".length(), receipt.indexOf(" value="));
    }

    void verifyInstalledSqlSession(UUID session, UUID mutation, String sql) throws Exception {
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python == null || python.isBlank()) {
            throw new IllegalStateException("Set pangrova.e2e.dataset.python to the installed SQL SDK interpreter");
        }
        verifyInstalledClient(Path.of(python), "parameterized_sql.py",
                "Python session=" + session + " revision=1 query=[a-f0-9-]{36} rows=1",
                "--session", sql, session.toString(), mutation.toString());
    }

    void verifyInstalledServerInfo(Path python, String version) throws Exception {
        verifyInstalledClient(python, "server_info.py", "Server Python build=" + java.util.regex.Pattern.quote(version)
                + " api=2 minimum=2", version);
    }

    private List<String> cliCommand() {
        return new ArrayList<>(List.of(javaExecutable.toString(), "-Xmx256m",
                "-XX:MaxDirectMemorySize=128m",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-Dpangrova.test.runtime-manifest=" + artifacts.manifestPath(),
                "-Dpangrova.test.runtime-manifest-sha256=" + artifacts.manifestSha256(),
                "-Dpangrova.test.native-sha256=" + artifacts.nativeSha256(),
                "-jar", artifacts.cliJar().toString(),
                "--host", "127.0.0.1", "--port", Integer.toString(coordinatorPort),
                "--user", ProcessSecurityAuthority.USER,
                "--password-env", "PANGROVA_CLI_PASSWORD"));
    }

    private int runCli(List<String> command, String suffix, Path source, Path log, Path output) throws Exception {
        var builder = new ProcessBuilder(command).redirectErrorStream(output == null);
        builder.environment().put("PANGROVA_CLI_PASSWORD", ProcessSecurityAuthority.PASSWORD);
        if (output != null) builder.redirectError(log.toFile());
        Process client = builder.redirectOutput(output == null ? log.toFile() : output.toFile()).start();
        owned.add(new OwnedProcess("cli-" + suffix, client, source, log));
        logProcessSpawn("cli", client.pid());
        try {
            if (!client.waitFor(6, TimeUnit.MINUTES)) {
                stopClient(client, log);
                throw new IllegalStateException("CLI timed out: " + tail(log));
            }
        } catch (InterruptedException interrupted) {
            try {
                stopClient(client, log);
            } catch (Exception cleanup) {
                interrupted.addSuppressed(cleanup);
            }
            Thread.currentThread().interrupt();
            preserveDiagnostics = true;
            throw interrupted;
        }
        return client.exitValue();
    }

    CliOutcome executeSql(String sql, ResultProtocol expectedProtocol) throws Exception {
        return executeSql(sql, expectedProtocol, Duration.ofMinutes(5));
    }

    CliOutcome executeSql(String sql, ResultProtocol expectedProtocol, Duration queryTimeout) throws Exception {
        return executeSql(sql, expectedProtocol, queryTimeout, Map.of());
    }

    CliOutcome executeSql(String sql, ResultProtocol expectedProtocol, Duration queryTimeout,
            Map<String, String> properties) throws Exception {
        return executeSql(sql, expectedProtocol, queryTimeout, properties, null);
    }

    CliOutcome executeSql(String sql, ResultProtocol expectedProtocol, Duration queryTimeout,
            Map<String, String> properties, List<?> parameters) throws Exception {
        String suffix = UUID.randomUUID().toString();
        Path source = privateFile("query-" + suffix, ".sql");
        Path output = workspace.resolve("query-" + suffix + ".out");
        Path receipt = workspace.resolve("query-" + suffix + ".receipt");
        Path log = privateFile("query-" + suffix, ".log");
        Files.writeString(source, sql, StandardCharsets.UTF_8);
        var command = cliCommand();
        command.addAll(List.of("--query-timeout", queryTimeout.toSeconds() + "s"));
        if (parameters != null) {
            Path file = privateFile("parameters-" + suffix, ".json");
            Files.writeString(file, JsonMapperFactory.writer().writeValueAsString(parameters), StandardCharsets.UTF_8);
            command.addAll(List.of("--parameters-file", file.toString()));
        }
        properties.forEach((key, value) -> command.addAll(List.of("--session-property", key + "=" + value)));
        if (expectedProtocol == ResultProtocol.GRPC_TLS) {
            addResultTls(command);
        } else if (expectedProtocol != ResultProtocol.GRPC) {
            throw new IllegalArgumentException("Unsupported expected result protocol: " + expectedProtocol);
        }
        command.addAll(List.of("--file", source.toString(), "--output", output.toString(),
                "--execution-receipt", receipt.toString()));
        int exitCode = runCli(command, suffix, source, log, null);
        JsonNode record = Files.isRegularFile(receipt)
                ? JsonMapperFactory.shared().readTree(Files.readString(receipt)) : null;
        return new CliOutcome(exitCode, Files.isRegularFile(output) ? Files.readString(output) : null,
                Files.readString(log), record);
    }

    private RegisteredWorker awaitRegistration(
            String workerId, long afterNanos, OwnedProcess process) {
        var observed = Awaitility.await("Ready Meta Worker with available capacity " + workerId)
                .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(200))
                .atMost(STARTUP_TIMEOUT).until(() -> {
                    requireAlive(process);
                    return security.meta().ready(coordinatorId(), workerId);
                }, Objects::nonNull);
        long now = System.nanoTime();
        if (now < afterNanos) throw new IllegalStateException("Stale registration observation");
        var wire = observed.registration();
        var actor = wire.getIdentity();
        var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                actor.getAdmissionDomainId(), actor.getIncarnationId());
        var stage = wire.getStage();
        var preparation = !wire.hasStage() ? null : new org.pangrova.common.file.StagePreparationCapability(
                org.pangrova.common.enums.StagePublicationMode.valueOf(stage.getMode().name()),
                java.util.HexFormat.of().formatHex(stage.getBackendScopeSha256().toByteArray()),
                stage.getMaxSourceBytes(), java.util.Set.copyOf(stage.getAllowedMimeTypesList()));
        var registration = new WorkerRegistrationRequest(actor.getWorkerId(), wire.getHost(), wire.getHttpPort(),
                wire.getTransportPort(), wire.getResultPort(), wire.getProtocolVersion(),
                wire.hasRackId() ? wire.getRackId() : null, wire.getDataLocalityList(),
                wire.hasShuffle() ? wire.getShuffle().getMode().name() : null,
                java.util.Base64.getEncoder().encodeToString(wire.getCapabilityInventory().toByteArray()),
                wire.getCopyTlsPort(), identity, wire.getShuffle().hasProvider() ? wire.getShuffle().getProvider() : null,
                wire.getCdcIngestSupported(), preparation);
        return new RegisteredWorker(registration, observed.registrationRevision(), now);
    }

    private void awaitCoordinatorControlPlane() {
        Awaitility.await("Coordinator control plane before Worker/catalog bootstrap")
                .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(200))
                .atMost(STARTUP_TIMEOUT).until(() -> {
                    requireAlive(coordinator);
                    try {
                        var request = HttpRequest.newBuilder(URI.create(
                                "http://127.0.0.1:" + coordinatorPort + "/v1/health"))
                                .timeout(Duration.ofSeconds(2)).GET().build();
                        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
                        if (response.statusCode() != 200 && response.statusCode() != 503) return false;
                        JsonNode health = JsonMapperFactory.shared().readTree(response.body());
                        return "COORDINATOR".equals(health.path("nodeType").asText())
                                && health.path("checks").path("http").asBoolean()
                                && health.path("checks").path("transport").asBoolean();
                    } catch (IOException ignored) {
                        return false;
                    }
                });
    }

    private void awaitHealth(String role, OwnedProcess process, String host, int port) {
        var request = HttpRequest.newBuilder(URI.create("http://" + host + ":" + port + "/v1/health"))
                .timeout(Duration.ofSeconds(2)).GET().build();
        Awaitility.await(role + " health")
                .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(200))
                .atMost(STARTUP_TIMEOUT).untilAsserted(() -> {
                    requireAlive(process);
                    try {
                        int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                        if (status != 200) {
                            throw new AssertionError("GET " + request.uri() + " returned HTTP " + status);
                        }
                    } catch (IOException failure) {
                        throw new AssertionError("GET " + request.uri() + " failed with " + failure, failure);
                    }
                });
    }

    private static void requireAlive(OwnedProcess process) {
        if (!process.process().isAlive()) {
            throw new IllegalStateException(process.name() + " exited: " + tail(process.log()));
        }
    }

    static String roleConfiguration(String yaml, Optional<Path> plugins) throws IOException {
        if (plugins.isEmpty()) return yaml;
        return yaml + (yaml.endsWith("\n") ? "" : "\n") + ConnectorOptions.PLUGIN_DIRECTORY.key() + ": "
                + JsonMapperFactory.shared().writeValueAsString(plugins.orElseThrow().toString()) + "\n";
    }

    private record HostSettings(Role role, String yaml) {}

    private OwnedProcess launch(String name, String classpath, String mainClass, Optional<Path> plugins,
                                HostSettings host, String... jvmArgs) throws IOException {
        Path config = privateFile(name, ".yml");
        Path log = privateFile(name, ".log");
        boolean worker = host.role() == Role.WORKER;
        List<String> command = new ArrayList<>();
        command.add(javaExecutable.toString());
        command.addAll(Arrays.asList(jvmArgs));
        if (enforceExternalOwnership && "coordinator".equals(name)) {
            command.add("-Dpangrova.table-control.external-readonly=true");
        }
        if ("coordinator".equals(name) && retainedExternalMediaQualification) {
            command.add("-Dpangrova.dataset.external-stage-media-qualification=true");
        }
        if ("coordinator".equals(name) && physicalDatasetQualification) {
            command.add("-Dpangrova.dataset.physical-qualification.enabled=true");
        }
        if ("coordinator".equals(name) && coordinatorQualification != null) {
            command.add("-D" + coordinatorQualification.directoryProperty() + "=" + coordinatorQualification.directory());
        }
        if (!worker && stageStorage == null) command.addAll(security.meta().trust());
        if (stageStorage != null) {
            command.addAll(stageStorage.jvmOptions());
            if ("coordinator".equals(name) && (canonicalFrozenStageCoordinator
                    || FrozenStageCoordinatorFixtureMain.class.getName().equals(mainClass))) {
                command.add("-Dpangrova.stage-import.exact-client-enabled=true");
            } else if ("coordinator".equals(name)) {
                command.add("-Dpangrova.stage-import.managed-backend-sha256=" + stageStorage.backendSha256());
            }
        }
        Path processTrust = ordinaryWriteTrustStore;
        if (processTrust == null && "coordinator".equals(name)) processTrust = externalRegistrationTrustStore;
        if (processTrust != null) {
            command.addAll(List.of("-Djavax.net.ssl.trustStore=" + processTrust,
                    "-Djavax.net.ssl.trustStorePassword=test-fixture", "-Djavax.net.ssl.trustStoreType=JKS"));
        }
        Path loggingConfig = TestProjectPaths.findProjectRoot()
                .resolve("etc/logback.xml").toRealPath();
        Path logDirectory = Files.createDirectories(workspace.resolve("logs"));
        command.add("-Dlogback.configurationFile=" + loggingConfig);
        command.add("-DPANGROVA_LOG_DIR=" + logDirectory);
        command.add("-DPANGROVA_ROLE=" + name);
        boolean durableLineage = "coordinator".equals(name) && lineageCollector != null;
        if (durableLineage) command.add("-Dpangrova.lineage.backend=HTTP");
        command.add("-Dpangrova.test.runtime-manifest=" + artifacts.manifestPath());
        command.add("-Dpangrova.test.runtime-manifest-sha256=" + artifacts.manifestSha256());
        command.add("-Dpangrova.test.native-sha256=" + artifacts.nativeSha256());
        command.addAll(List.of("--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED",
                "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", classpath, mainClass, "--config", config.toString()));
        if ("coordinator".equals(name) && (nativeProofWriter == null || publicationIdentity == coordinatorIdentity)) {
            command.addAll(datasetSourceCoordinatorArguments);
        }
        if (name.startsWith(nodeName + "-worker-") && !datasetSourceWorkerArguments.isEmpty()
                && (nativeAllocation == null || enrollingNativeWorkers)) {
            command.addAll(datasetSourceWorkerArguments);
            command.addAll(List.of("--iceberg-write-drafts", Files.createDirectories(
                    workspace.resolve("dataset-source-original-write").resolve(name + "-drafts")).toString()));
            if (nativeAllocation != null) {
                command.addAll(List.of("--paimon-write-drafts", Files.createDirectories(
                        workspace.resolve("paimon-original-write").resolve(name + "-drafts")).toString()));
            }
        }
        if ("coordinator".equals(name)) command.addAll(coordinatorReleaseArguments);
        if (name.startsWith(nodeName + "-worker-")) command.addAll(workerReleaseArguments);
        if (name.equals(workerId(2))) command.addAll(extentOssReadWorkerArguments);
        if (name.equals(workerId(1))) {
            command.addAll(stageWorkerReleaseArguments);
            command.addAll(typedStorageWorkerArguments);
        }
        var compaction = compactionWorkers.get(name);
        if (compaction != null) command.addAll(compaction.arguments());
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        if ("coordinator".equals(name) || externalReaderCa != null && name.equals(workerId(1))) {
            builder.environment().putAll(externalRegistrationEnvironment);
        }
        builder.environment().remove(NativeIndexFixture.RETIREMENT);
        if ("coordinator".equals(name) && indexRetirementCredential != null) {
            builder.environment().put(NativeIndexFixture.RETIREMENT, indexRetirementCredential);
        }
        if (stageStorage != null) {
            stageStorage.configureEnvironment(builder.environment());
            if (name.startsWith(nodeName + "-worker-")) {
                if (indexReadCredential != null && name.equals(workerId(1))) {
                    builder.environment().put(NativeIndexFixture.READER, indexReadCredential);
                }
                builder.environment().put("PANGROVA_NATIVE_S3_CA_BUNDLE", stageStorage.certificate().toString());
            }
        }
        if (nativeAllocation != null) {
            // Replace the Stage fixture's bootstrap credentials before starting any child process.
            if (ownsSecurity && originalSdkWrites && (worker ? enrollingNativeWorkers : publicationIdentity == coordinatorIdentity)) {
                nativeAllocation.configureDataWriter(builder.environment());
            } else {
                nativeAllocation.configureDataReader(builder.environment());
            }
        }
        if (paimonMinio && ("coordinator".equals(name) || name.startsWith(nodeName + "-worker-"))) {
            builder.environment().put(PaimonQualificationCatalog.S3_ACCESS, "minioadmin");
            builder.environment().put(PaimonQualificationCatalog.S3_SECRET, "minioadmin");
        }
        if (ordinaryS3Ca != null && ("coordinator".equals(name) || name.startsWith(nodeName + "-worker-"))) {
            if (stageStorage != null) throw new IllegalStateException("Conflicting S3 certificate owners");
            builder.environment().put("PANGROVA_TEST_ORDINARY_S3_ACCESS", "fixture");
            builder.environment().put("PANGROVA_TEST_ORDINARY_S3_SECRET", "fixture");
            builder.environment().put("PANGROVA_NATIVE_S3_CA_BUNDLE", ordinaryS3Ca.toString());
        }
        if (ordinaryOssCompactionCa != null
                && ("coordinator".equals(name) || name.startsWith(nodeName + "-worker-"))) {
            builder.environment().put("PANGROVA_TEST_ORDINARY_OSS_ACCESS", "fixture");
            builder.environment().put("PANGROVA_TEST_ORDINARY_OSS_SECRET", "fixture");
        }
        Path nativeOssTrust = originalOssBlobTrustCa != null ? originalOssBlobTrustCa : ossQualificationCa;
        if (nativeOssTrust == null) nativeOssTrust = generatedOssTrustCa;
        if (nativeOssTrust == null) nativeOssTrust = ordinaryOssCompactionCa;
        if (nativeOssTrust == null && name.equals(workerId(1))) nativeOssTrust = externalReaderCa;
        if (nativeOssTrust != null && name.startsWith(nodeName + "-worker-")) {
            builder.environment().put("PANGROVA_NATIVE_OSS_CA_BUNDLE", nativeOssTrust.toString());
        }
        if (remoteGeneratedValues != null && name.startsWith(nodeName + "-worker-")) {
            builder.environment().putAll(remoteGeneratedValues.readerEnvironment());
        }
        if (durableLineage) {
            builder.environment().put("OPENLINEAGE_URL", lineageCollector.toASCIIString());
            builder.environment().remove("OPENLINEAGE_API_KEY");
        }
        Path ledger = workspace.resolve(worker ? "admission-" + name : "coordinator-admission");
        var application = worker ? workerIdentities.get(name) : coordinatorIdentity;
        var reader = nativeProofReader != null && (worker || host.role() == Role.QUERY
                || host.role() == Role.COMBINED && materializationDefinitions)
                ? nativeProofReader.deployment() : "";
        // Neither Workers nor the optional catalog-only publisher owns the native publication.
        var observer = nativeObserverRole != null && !ownsSecurity && host.role() == Role.QUERY && "coordinator".equals(name)
                ? nativeObserverRole.deployment() : "";
        var writer = nativeProofWriter != null && ownsSecurity && originalSdkWrites && publicationIdentity == coordinatorIdentity
                && !datasetSourceCoordinatorArguments.isEmpty() && host.role() == queryRole() && "coordinator".equals(name)
                ? nativeProofWriter.deployment() : "";
        Process process = security.meta().start(host.role(), worker ? name : coordinatorId(), ledger, application, settings -> {
            Files.writeString(config, roleConfiguration(host.yaml() + settings + reader + writer + observer, plugins), StandardCharsets.UTF_8);
            return builder.start();
        });
        OwnedProcess owner = new OwnedProcess(name, process, config, log);
        owned.add(owner);
        logProcessSpawn(name, process.pid());
        if (process.pid() == ProcessHandle.current().pid()) {
            throw new IllegalStateException("Production process was not isolated: " + name);
        }
        return owner;
    }

    private HostSettings coordinatorSettings(Role role) {
        boolean realtime = coordinatorReleaseArguments.contains("--realtime-release")
                || coordinatorQualification != null && coordinatorQualification.launcher()
                        == RealtimeEventQualificationMain.class;
        boolean originalInputTasks = ordinaryReceiptPort != 0 || (coordinatorQualification != null
                && coordinatorQualification.launcher()
                        == org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain.class);
        return new HostSettings(role, """
                coordinator:
                  id: "%s"
                  host: "%s"
                  port: %d
                  role: %s
                %s  admission:
                    state-directory: "%s"
                  internal-auth-secret: "%s"
                  query-peer-key: "%s"
                  speculation:
                    enabled: %s
                  ha:
                    enabled: false
                  transport:
                    advertised-host: "%s"
                    allocator-limit-bytes: 16777216
                    tls:
                      enabled: true
                      certificate-chain-path: "%s"
                      private-key-path: "%s"
                      root-ca-path: "%s"
                  shuffle:
                    mode: %s
                    tls:
                      server-identity: "%s"
                security:
                  enabled: true
                  auth:
                    type: LDAP
                    properties:
                      ldap-url: "%s"
                      base-dn: dc=pangrova,dc=org
                      user-dn-pattern: uid={0},dc=pangrova,dc=org
                tenant:
                  enabled: true
                indexing:
                  enabled: %s
                  base-path: "%s"
                """.formatted(coordinatorId(), COORDINATOR_HOST, coordinatorPort, role,
                limitedVeloxSpill ? "  task:\n    spill:\n      max-bytes: 536870912\n"
                        : originalInputTasks ? "  task:\n    spill:\n      max-bytes: 268435456\n" : "",
                workspace.resolve("coordinator-admission"), internalSecret, security.queryPeerKey(),
                speculation, COORDINATOR_HOST,
                coordinatorIdentity.certificateChain(), coordinatorIdentity.privateKey(),
                tls.root(), shuffleMode, remoteShuffle == null ? advertisedAddress.getHostAddress() : "localhost",
                security.hostLdapUrl(), indexing,
                artifactRoot == null ? workspace.resolve("indexes") : artifactRoot)
                + (functions.configForPlugin("ai-inference").isEmpty() ? "" : "embedding.enabled: true\n")
                + (indexRetirementCredential == null ? ""
                        : "indexing.gc.interval-minutes: 1\nindexing.gc.grace-period-minutes: 0\n")
                + (automaticIndexRefresh ? "indexing.consistency.auto-rebuild-enabled: true\n"
                        + "indexing.consistency.check-interval-minutes: 1\n" : "")
                + (indexing && !functions.configForPlugin("ai-inference").isEmpty()
                        ? "indexing.commit-listener.enabled: true\n" : "")
                + (realtime || artifactRoot != null && artifactRoot.startsWith("s3://")
                        ? "coordinator.training-dataset.source-read.max-bytes-per-task: 67108864\n" : "")
                + (realtime ? "coordinator.cdc.event-stage.read.max-bytes-per-task: 67108864\n"
                        + "coordinator.cdc.event-stage.write.max-bytes-per-task: 65536\n" : "")
                + (ordinaryReceiptPort != 0 && Files.isRegularFile(ordinaryRoster())
                        ? "coordinator.task.file-custody.peer-roster: " + ordinaryRoster() + "\n" : "")
                + (remoteShuffle == null ? "" : "coordinator.shuffle.endpoints: " + remoteShuffle.endpoint() + "\n")
                + (compactionManifest == null ? "" : "coordinator.compaction.deployment-provider: "
                        + compactionProvider + "\n"
                        + "coordinator.compaction.deployment.properties.manifest-file: " + compactionManifest + "\n")
                + (coordinatorQualification != null
                        && coordinatorQualification.launcher() == FrozenStageCoordinatorFixtureMain.class
                        ? "coordinator.compaction.deployment-provider: " + FrozenStageFixtureControlProvider.NAME + "\n"
                            + "coordinator.compaction.deployment.properties." + FrozenStageFixtureControlProvider.MANIFEST
                            + ": " + coordinatorQualification.directory().resolve("control-manifest.json") + "\n"
                        : ""));
    }

    private void logProcessSpawn(String role, long pid) {
        LOG.info("event=local_process_spawn role={} pid={} manifest={} manifestSha256={} "
                        + "nativeSha256={} advertisedAddress={}", role, pid, artifacts.manifestPath(),
                artifacts.manifestSha256(), artifacts.nativeSha256(), advertisedAddress.getHostAddress());
    }

    private String workerYaml(String id, Path spill, Path shuffleSpill) throws IOException {
        var identity = workerIdentities.get(id);
        return """
                worker:
                  admission:
                    state-directory: "%s"
                  id: "%s"
                  host: 0.0.0.0
                  advertised-host: "%s"
                  port: %d
                  coordinator-url: "%s"
                  internal-auth-secret: "%s"
                  transport:
                    port: 0
                    tls:
                      enabled: true
                      certificate-chain-path: "%s"
                      private-key-path: "%s"
                      root-ca-path: "%s"
                      identity: "%s"
                  memory:
                    budget-bytes: %d
                    system-reserved-bytes: 67108864
                    node-bytes: %d
                  threads:
                    query: 2
                    io: 2
                    scheduler: 1
                  spill:
                    directory: "%s"
                  shuffle:
                    mode: %s
                    service:
                      retention-bytes: 16777216
                      transit-bytes: 16777216
                      spill-bytes: 268435456
                      spill-files: 64
                      spill-directory: "%s"
                  native:
                    cache:
                      enabled: %s
                      memory-bytes: 67108864
                      artifact-path: "%s"
                      artifact-bytes: 268435456
                      artifact-tenant-bytes: %d
                      artifact-index-memory-bytes: 67108864
                  cdc:
                    enabled: %s
                """.formatted(workspace.resolve("admission-" + id), id, advertisedAddress.getHostAddress(),
                id.equals(workerId(1)) && (!stageWorkerReleaseArguments.isEmpty() || !typedStorageWorkerArguments.isEmpty())
                        ? availablePort() : 0,
                reports.workerUrl(), internalSecret, identity.certificateChain(), identity.privateKey(), tls.root(),
                advertisedAddress.getHostAddress(),
                artifactRoot == null
                        ? (originalSdkWrites ? sdkHeapMiB() : cdcKafkaBootstrap != null ? 768L : ordinaryWorkerBudgetMiB) << 20
                        : 1280L << 20,
                artifactRoot == null ? 1024L << 20 : 1280L << 20,
                spill, shuffleMode, shuffleSpill, indexing,
                workspace.resolve(id + "-artifact-cache" + (generatedWitnessCacheEpoch == 0 ? ""
                        : "-" + generatedWitnessCacheEpoch)), artifactTenantBytes, cdcKafkaBootstrap != null)
                + (exactParquetCheckpoints ? """
                        worker.native.cache.ssd-path: %s
                        worker.native.cache.ssd-bytes: 67108864
                        worker.native.cache.ssd-shards: 1
                        worker.native.cache.checkpoint-interval-bytes: 4194304
                        """.formatted(JsonMapperFactory.shared().writeValueAsString(
                                dataPageDirectory(id).toString())) : "")
                + aiWorkerYaml() + stageStorageYaml(id)
                + (stageStorage == null && blobExtentWorkerPorts.containsKey(id)
                        ? "worker.copy.task-tls-port: " + blobExtentWorkerPorts.get(id) + "\n" : "")
                + (compactionWorkers.containsKey(id) ? compactionWorkers.get(id).yaml() : "")
                + (ordinaryReceiptPort == 0 ? "" : "worker.task.file-custody.coordinator-tls-port: "
                        + ordinaryReceiptPort + "\n")
                + (cdcKafkaBootstrap == null ? "" : "worker.cdc.kafka.bootstrap-servers: "
                        + JsonMapperFactory.shared().writeValueAsString(cdcKafkaBootstrap) + "\n");
    }

    private String stageStorageYaml(String workerId) throws IOException {
        if (stageStorage == null) return "";
        int port = blobExtentWorkerPorts.containsKey(workerId) ? blobExtentWorkerPorts.get(workerId) : availablePort();
        var yaml = new StringBuilder("worker.copy.task-tls-port: " + port + "\n");
        var files = new org.pangrova.config.file.FileStorageConfig(
                stageStorage.workerProperties(workspace.resolve(workerId + "-file-staging")));
        for (var setting : files.properties().entrySet()) {
            yaml.append("worker.").append(setting.getKey()).append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(setting.getValue())).append('\n');
        }
        return yaml.toString();
    }

    private String aiWorkerYaml() throws IOException {
        var yaml = new StringBuilder();
        for (var setting : functions.configForPlugin("ai-inference").entrySet()) {
            if (!setting.getKey().matches("[a-z0-9.-]+")
                    || org.pangrova.config.file.FileStorageConfig.isStorageProperty(setting.getKey())) {
                throw new IllegalArgumentException("AI deployment configuration cannot own FILE storage");
            }
            yaml.append("worker.ai.").append(setting.getKey()).append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(setting.getValue())).append('\n');
        }
        return yaml.toString();
    }

    private Path privateFile(String prefix, String suffix) throws IOException {
        return Files.createTempFile(workspace, prefix + "-", suffix,
                PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rw-------")));
    }

    private static int availablePort() throws IOException {
        try (var socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
            return socket.getLocalPort();
        }
    }

    private static Inet4Address routableHostAddress() throws IOException {
        return org.pangrova.testing.testkit.network.TestNetworkAddresses.routableIpv4();
    }

    private static String tail(Path path) {
        try (var channel = Files.newByteChannel(path)) {
            long size = channel.size();
            channel.position(Math.max(0, size - 20_000));
            var bytes = java.nio.ByteBuffer.allocate((int) Math.min(size, 20_000));
            while (bytes.hasRemaining() && channel.read(bytes) != -1) {
                // Drain the bounded log tail until the buffer is full or EOF.
            }
            bytes.flip();
            return StandardCharsets.UTF_8.decode(bytes).toString();
        } catch (IOException failure) {
            return failure.toString();
        }
    }

    private static void terminateGracefully(OwnedProcess owner, Duration timeout) {
        boolean[] interrupted = {Thread.interrupted()};
        try {
            if (!owner.process().isAlive()) {
                throw new IllegalStateException(owner.name() + " exited before SIGTERM: "
                        + tail(owner.log()));
            }
            owner.process().destroy();
            if (!awaitExit(owner.process(), timeout, interrupted)) {
                throw new IllegalStateException(owner.name() + " did not drain after SIGTERM: "
                        + tail(owner.log()));
            }
            String log = tail(owner.log());
            if (!log.contains("event=worker_shutdown_completed")
                    || !log.contains("event=meta_membership_unregistered workerId="
                            + owner.name())) {
                throw new IllegalStateException(owner.name()
                        + " exited without drain and deregistration receipts: " + log);
            }
        } finally {
            if (interrupted[0]) Thread.currentThread().interrupt();
        }
    }

    private static void stopClient(Process client, Path log) {
        boolean[] interrupted = {Thread.interrupted()};
        try {
            if (!client.isAlive()) return;
            client.destroy();
            if (awaitExit(client, Duration.ofSeconds(3), interrupted)) return;
            client.destroyForcibly();
            LOG.warn("event=local_cli_force_kill pid={} log={}", client.pid(), log);
            if (!awaitExit(client, Duration.ofSeconds(10), interrupted)) {
                throw new IllegalStateException("CLI child remains alive after bounded force-kill: "
                        + tail(log));
            }
        } finally {
            if (interrupted[0]) Thread.currentThread().interrupt();
        }
    }

    private static boolean awaitExit(Process process, Duration timeout, boolean[] interrupted) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (process.isAlive()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return false;
            try {
                process.waitFor(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException ignored) {
                interrupted[0] = true;
            }
        }
        return true;
    }

    private Exception stopAllOwned(boolean[] interrupted) {
        Exception failure = null;
        // Enrollment and failover can start the current Coordinator after its Workers.
        // Keep its membership endpoint alive until every other owner has drained.
        var shutdown = new ArrayList<>(owned);
        if (shutdown.remove(coordinator)) shutdown.add(0, coordinator);
        for (int index = shutdown.size() - 1; index >= 0; index--) {
            OwnedProcess owner = shutdown.get(index);
            try {
                if (owner.process().isAlive()) {
                    owner.process().destroy();
                    if (!awaitExit(owner.process(), Duration.ofSeconds(30), interrupted)) {
                        owner.process().destroyForcibly();
                        LOG.warn("event=local_process_force_kill role={} pid={} log={}",
                                owner.name(), owner.process().pid(), owner.log());
                        if (!awaitExit(owner.process(), Duration.ofSeconds(10), interrupted)) {
                            throw new IllegalStateException(owner.name()
                                    + " is still live after bounded force-kill");
                        }
                        throw new IllegalStateException(owner.name() + " required SIGKILL");
                    }
                }
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        return failure;
    }

    @Override public void close() throws Exception {
        if (closed) return;
        boolean[] interrupted = {Thread.interrupted()};
        try {
            closeOwnersAndAuthorities(interrupted);
        } finally {
            if (interrupted[0]) Thread.currentThread().interrupt();
        }
    }

    private void closeOwnersAndAuthorities(boolean[] interrupted) throws Exception {
        Exception failure = stopAllOwned(interrupted);
        if (nativeObserver != null) {
            try {
                if (preserveDiagnostics) nativeObserver.retainDiagnostics();
                nativeObserver.close();
                nativeObserver = null;
            } catch (Exception cleanup) {
                preserveDiagnostics = true;
                if (failure != null) cleanup.addSuppressed(failure);
                throw cleanup;
            }
        }
        if (catalogPublisher != null) {
            try {
                if (preserveDiagnostics) catalogPublisher.retainDiagnostics();
                catalogPublisher.close();
                catalogPublisher = null;
            } catch (Exception cleanup) {
                preserveDiagnostics = true;
                if (failure != null) cleanup.addSuppressed(failure);
                throw cleanup;
            }
        }
        if (owned.stream().anyMatch(owner -> owner.process().isAlive())) {
            preserveDiagnostics = true;
            throw new IllegalStateException(
                    "Owned child JVM is still live; authority and relay retained for retry; "
                            + "diagnostics=" + workspace,
                    failure);
        }
        if (!reportsClosed) {
            try {
                reports.close();
                reportsClosed = true;
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
                interrupted[0] |= Thread.interrupted();
            }
        }
        if (reportsClosed && remoteShuffle != null) {
            try {
                remoteShuffle.close();
                remoteShuffle = null;
            } catch (Exception cleanup) {
                if (failure == null) failure = cleanup;
                else failure.addSuppressed(cleanup);
                interrupted[0] |= Thread.interrupted();
            }
        }
        if (reportsClosed && remoteShuffle == null && !securityClosed) {
            try {
                security.close();
                securityClosed = true;
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (reportsClosed && securityClosed && !tlsClosed) {
            try {
                tls.close();
                tlsClosed = true;
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure == null && !preserveDiagnostics) {
            try {
                deleteWorkspace(workspace);
            } catch (IOException cleanup) {
                failure = cleanup;
            }
        }
        if (failure != null) preserveDiagnostics = true;
        else closed = true;
        if (failure != null) {
            failure.addSuppressed(new IllegalStateException(
                    "Local process diagnostics retained at " + workspace));
            throw failure;
        }
    }

    private static void deleteWorkspace(Path root) throws IOException {
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }

    static List<List<String>> outputRows(String output) {
        List<List<String>> rows = new ArrayList<>();
        boolean headerSeen = false;
        for (String line : output.split("\\R")) {
            if (!line.startsWith("|")) continue;
            if (!headerSeen) {
                headerSeen = true;
                continue;
            }
            String[] cells = line.split("\\|", -1);
            List<String> values = java.util.Arrays.stream(cells, 1, cells.length - 1)
                    .map(String::trim).toList();
            rows.add(values);
        }
        return rows;
    }

    record QueryResult(String queryId, String output) { }

    record CliOutcome(int exitCode, String output, String errors, JsonNode receipt) { }

    private record OwnedProcess(String name, Process process, Path config, Path log) { }

    private record RegisteredWorker(
            WorkerRegistrationRequest request, long registrationRevision, long receivedNanos) { }

    org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header datasetPhysicalHeader(
            String dataset, long version, String source, String manifest) throws IOException {
        return security.meta().datasetPhysicalHeader(coordinatorId(), dataset, version, source, manifest);
    }

    void requireHeldLanceOriginal(String dataset, long version, String source,
            ProcessMetaAuthority.OriginalLance expected) throws IOException {
        var actual = security.meta().heldLance(coordinatorId(), dataset, version, source);
        // Includes all original immutable data/manifest versions, sizes, scope and checksums, not just the row count.
        org.assertj.core.api.Assertions.assertThat(actual).usingRecursiveComparison().isEqualTo(expected);
    }

    ProcessMetaAuthority.DatasetEvidence datasetEvidence(String dataset, long version,
            String source, String readId) throws IOException {
        return security.meta().dataset(coordinatorId(), dataset, version, source, readId);
    }
}
