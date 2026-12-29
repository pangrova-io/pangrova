package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceAuthority;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.FrozenStageReadSourceExchange;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.secret.file.FileSecretProvider;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportAuthority;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportBaseReader;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual installed storage SPI, cluster secret generation and current Coordinator repository graph; no public entry. */
class PrivateExactStageRuntimeTest {
    @TempDir Path directory;

    @Test
    void privateHostOwnsActualInstalledOssScopeAndNeverRegistersPublicOrChildPorts() throws Exception {
        var db = MigratedPostgres.create();
        var catalog = new CatalogRegistry(CoordinatorBootstrap.loadTableStores(getClass().getClassLoader(), db),
                new PostgresCatalogDeploymentRepository(db));
        var access = new DynamicRbacAccessControl(new JdbcGrantStore(db), new JdbcRoleStore(db),
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)), new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var defaults = CoordinatorBootstrapConfig.withDefaults("private-fixture", 0);
        var config = new CoordinatorBootstrapConfig(defaults.core(), defaults.featureFlags(), defaults.query(),
                defaults.transport(), defaults.workerHealth(), null,
                new CoordinatorBootstrapConfig.SecurityConfig(Optional.empty(), "fixture-internal-secret", Map.of()),
                null);
        var keys = keyReferences();
        var file = new FileStorageConfig(Map.of("file.storage-backend", "oss",
                "file.storage.oss.bucket", "stage-fixture", "file.storage.oss.region", "cn-hangzhou",
                "file.storage.oss.endpoint", "https://storage.example.test", "file.storage.oss.prefix", "managed",
                "file.storage.oss.sse", "AES256", "file.storage.oss.path-style-access", "true"));
        var tenants = new JdbcTenantStore(db);
        var files = new QueryFileServices(new JdbcFileSpaceRegistry(db), new JdbcStorageProfileRegistry(db),
                new JdbcFileSpaceAuthority(db, tenants));
        var fence = new JdbcExecutionTransactionFence();
        var stores = new StageImportRuntime.Stores(new JdbcStageImportBaseReader(db),
                new JdbcStageImportJobStore(db, fence), (authority, destination, keyring) ->
                        new JdbcStageImportStore(db, fence,
                                JdbcStageImportAuthority.privateExact(authority, keyring.orElseThrow()),
                                destination.orElseThrow()));
        try (var owner = new HighAvailabilityCoordinationService(
                    new org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease(db),
                    new JdbcExecutionAnchorStore(db));
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(),
                        "fixture-internal-secret");
                var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 50, 24, 1000));
                var runtime = StageImportRuntime.createPrivateExact(new StageImportRuntime.Dependencies(
                        Optional.of(stores), catalog,
                        access, config, new WorkerManager(new InMemoryWorkerRegistry()), new AuditEventEmitter(e -> {}),
                        owner, files),
                        file, keys, new FileSecretProvider(directory))) {
            runtime.start(null, journal, null, remote);
            assertThat(runtime.publicResource()).isNull();
            assertThat(runtime.writeAdmission()).isNull();
            assertThat(runtime.privateResource()).isNotNull();
            assertThat(runtime.privateExactResource()).isNotNull();
            assertThatThrownBy(() -> runtime.start(null, journal, null, remote)).isInstanceOf(IllegalStateException.class);
            runtime.poll();
        } finally {
            catalog.shutdown();
        }
    }

    @Test
    void exactNativeTargetCohortPreservesTheExistingCanonicalDigest() {
        var target = new StageImportRows.Target("lake", "default", "media", "attachment");
        var destination = new StageImportJobStore.Destination("table", target, "format-table", "catalog-epoch", 7, 0);
        String scope = "c".repeat(64);
        String expected = "eede388306db6bbd070df73a1c210b10db2e1a92f39e272ad9e087375d440cf3";
        assertThat(TrustedExactStageRelease.nativeChildTargetScope(scope, destination)).isEqualTo(expected);
        var original = new org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent(
                "child", "table", "lake", "default", "media", "attachment", "format-table", "catalog-epoch",
                7, 10, "a".repeat(64), "b".repeat(64), 2);
        assertThat(TrustedFrozenStageNativeChildRelease.targetScope(scope, original)).isEqualTo(expected);
    }

    @Test
    void signedPreparationMatchesInstalledOssRootAndOriginalWorkerInventory() throws Exception {
        var file = new FileStorageConfig(Map.of("file.storage-backend", "oss",
                "file.storage.oss.bucket", "stage-fixture", "file.storage.oss.region", "cn-hangzhou",
                "file.storage.oss.endpoint", "https://storage.example.test", "file.storage.oss.prefix", "managed",
                "file.storage.oss.sse", "AES256", "file.storage.oss.path-style-access", "true"));
        var scope = StageImportRuntime.exactDestination(file, Optional.empty()).revisionScopeSha256();
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "file-fixture", "linux-x86_64", "7", "1");
        Path coordinator = Files.writeString(directory.resolve("coordinator"), "fixture coordinator");
        Path worker = Files.writeString(directory.resolve("worker"), "fixture worker");
        Path nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native");
        var actual = TestWorkerInfoBuilder.canonicalInventory();
        Path inventory = Files.write(directory.resolve("inventory"), actual.toByteArray());
        Path report = Files.writeString(directory.resolve("report"), "fixture exact FILE preparation");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION,
                release, artifacts, "exact-file-fixture", digest(report), java.util.Set.of(scope));
        var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = java.security.Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(acceptance.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(
                        release, coordinator, worker, nativeArtifact, inventory, report));
        var exact = new TrustedExactStageRelease(verified, file, keyReferences());
        assertThat(exact.displacedRetirement()).isEmpty();
        assertThatThrownBy(verified::displacedStageRetirementBackendSha256)
                .isInstanceOf(IllegalArgumentException.class);
        Path retirementReport = Files.writeString(directory.resolve("retirement-report"), "fixture retirement");
        var retirementAcceptance = new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_STAGE_DISPLACED_RETIREMENT, release, artifacts, "exact-file-retirement", digest(retirementReport),
                java.util.Set.of("FILE:DISPLACED_RETIREMENT_V1:" + scope));
        signature.initSign(keys.getPrivate());
        signature.update(retirementAcceptance.canonicalPayload());
        var retirement = TrustedReleaseEvidence.verify(keys.getPublic(), retirementAcceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact, inventory,
                        retirementReport));
        assertThat(new TrustedExactStageRelease(verified, file, keyReferences(), Optional.empty(), Optional.empty(),
                Optional.of(retirement)).displacedRetirement()).contains(retirement);
        assertThatThrownBy(() -> new TrustedExactStageRelease(verified, file, keyReferences(), Optional.empty(),
                Optional.empty(), Optional.of(verified))).isInstanceOf(IllegalArgumentException.class);
        var role = exact.qualification();
        assertThat(role.matchesInventory(actual)).isTrue();
        assertThat(StageImportRuntime.exactDestination(exact.file(), Optional.of(role)).revisionScopeSha256())
                .isEqualTo(scope);
        assertThat(CoordinatorQueryReleasePolicies.unavailable().exactStage()).isEmpty();
        assertThatThrownBy(verified::frozenStageReadBackendSha256)
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independent frozen FILE read");
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_FROZEN_STAGE_READ,
                release, artifacts, "invalid-read-fixture", digest(report), java.util.Set.of(scope)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("exact storage cohort");
        Path readReport = Files.writeString(directory.resolve("read-report"), "fixture successful frozen FILE read");
        var frozenAcceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_FROZEN_STAGE_READ,
                release, artifacts, "independent-read-fixture", digest(readReport),
                java.util.Set.of("FILE:FROZEN_READ_V1:" + scope));
        signature.initSign(keys.getPrivate());
        signature.update(frozenAcceptance.canonicalPayload());
        byte[] frozenSignature = signature.sign();
        var observed = new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                inventory, readReport);
        var frozen = TrustedReleaseEvidence.verify(keys.getPublic(), frozenAcceptance, frozenSignature, observed);
        assertThat(frozen.frozenStageReadBackendSha256()).isEqualTo(scope);
        assertThat(exact.requireSameFrozenRead(frozen)).isEqualTo(scope);
        assertThat(exact.frozenRead()).isEmpty();
        var enrolled = new org.pangrova.coordinator.file.importing.FrozenStageReadIssuer.AcceptedWorker(
                "worker", new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString()));
        var readRole = new TrustedExactStageRelease.FrozenRead(frozen, enrolled, 1, 255);
        var deployment = new TrustedExactStageRelease(verified, file, exact.keys(), Optional.of(readRole));
        assertThat(deployment.frozenRead()).contains(readRole);
        assertIndependentFrozenNativeWrite(deployment, keys, observed, scope, actual);
        assertThatThrownBy(() -> new TrustedExactStageRelease.FrozenRead(verified, enrolled, 1, 255))
                .isInstanceOf(IllegalArgumentException.class);

        var sharedReport = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_FROZEN_STAGE_READ,
                release, artifacts, "shared-report-fixture", digest(report),
                java.util.Set.of("FILE:FROZEN_READ_V1:" + scope));
        signature.initSign(keys.getPrivate());
        signature.update(sharedReport.canonicalPayload());
        var notIndependent = TrustedReleaseEvidence.verify(keys.getPublic(), sharedReport, signature.sign(),
                new TrustedReleaseEvidence.Observation(
                        release, coordinator, worker, nativeArtifact, inventory, report));
        assertThatThrownBy(() -> exact.requireSameFrozenRead(notIndependent))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independent");

        assertThatThrownBy(frozen::exactStageBackendSha256).isInstanceOf(IllegalArgumentException.class);
        var proof = new org.pangrova.protocol.stage.FrozenStageReadQualification(
                frozen.frozenStageReadBackendSha256(), frozen.acceptance().acceptanceSha256(),
                frozen.observedArtifacts().inventorySha256());
        proof.requireMatches(scope, actual);
        assertThatThrownBy(() -> proof.requireMatches("a".repeat(64), actual))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("accepted installation");
        assertThatThrownBy(() -> TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, frozenSignature, observed))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static StageImportJobStore.Submission submission(String backend, String physicalTable) {
        var destination = new StageImportJobStore.Destination("table",
                new StageImportRows.Target("lake", "public", "images", "object"), physicalTable,
                "catalog-incarnation", 7, 21);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, destination, backend,
                org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED,
                org.pangrova.common.file.StageSourceSelection.discoverCurrent(java.util.List.of("image.bin")));
    }

    private void assertIndependentFrozenNativeWrite(TrustedExactStageRelease deployment,
            java.security.KeyPair keys, TrustedReleaseEvidence.Observation original,
            String backend, org.pangrova.protocol.v2.CapabilityInventory actual) throws Exception {
        var write = new org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent(
                "child", "table", "lake", "public", "images", "object", "physical", "catalog-incarnation",
                7, 21, "a".repeat(64), "b".repeat(64), 2);
        var scope = TrustedFrozenStageNativeChildRelease.targetScope(backend, write);
        var report = Files.writeString(directory.resolve("native-child-report"), "independent Native write fixture");
        var read = deployment.frozenRead().orElseThrow().verified();
        var accepted = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD,
                read.acceptance().release(), read.observedArtifacts(), "native-frozen-file-fixture", digest(report),
                java.util.Set.of("FILE:FROZEN_NATIVE_CHILD_V1:" + scope));
        var signature = java.security.Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(accepted.canonicalPayload());
        byte[] signed = signature.sign();
        var observed = new TrustedReleaseEvidence.Observation(original.release(), original.coordinatorArtifact(),
                original.workerArtifact(), original.nativeLibrary(), original.registeredWorkerInventory(), report);
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), accepted, signed, observed);
        var worker = TestWorkerInfoBuilder.active("frozen-write", "worker.test", 8080, 8081);
        var installed = new TrustedExactStageRelease.FrozenNativeChild(
                verified, worker.workerId(), worker.workerExecutionIdentity());
        var withChild = new TrustedExactStageRelease(deployment.verified(), deployment.file(), deployment.keys(),
                deployment.frozenRead(), Optional.of(installed));
        assertThat(deployment.frozenNativeChild()).isEmpty();
        assertThat(withChild.frozenNativeChild()).contains(installed);
        assertThatThrownBy(() -> new TrustedExactStageRelease(deployment.verified(), deployment.file(),
                deployment.keys(), Optional.empty(), Optional.of(installed)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedFrozenStageNativeChildRelease(deployment))
                .isInstanceOf(IllegalArgumentException.class);
        var qualified = new TrustedFrozenStageNativeChildRelease(withChild);
        qualified.requireTarget(backend, write, actual);
        qualified.requireDestination(submission(backend, "physical"));
        assertThatThrownBy(() -> qualified.requireDestination(submission(backend, "replacement")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertThatThrownBy(() -> qualified.requireDestination(submission("f".repeat(64), "physical")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertThat(qualified.requireWorker(List.of(worker))).isSameAs(worker);
        var restarted = TestWorkerInfoBuilder.active(worker.workerId(), worker.host(), 8080, 8081,
                new WorkerExecutionIdentity(worker.workerExecutionIdentity().admissionDomainId(),
                        UUID.randomUUID().toString()));
        assertThatThrownBy(() -> qualified.requireWorker(List.of(restarted))).isInstanceOf(IllegalStateException.class);
        var draining = TestWorkerInfoBuilder.withState(worker.workerId(), worker.host(), 8080, 8081,
                org.pangrova.scheduler.api.enums.HealthState.SUSPECT);
        assertThatThrownBy(() -> qualified.requireWorker(List.of(draining))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> qualified.requireWorker(List.of())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new TrustedExactStageRelease.FrozenNativeChild(
                read, worker.workerId(), worker.workerExecutionIdentity()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> qualified.requireTarget("f".repeat(64), write, actual))
                .isInstanceOf(IllegalStateException.class);
        var other = new org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent(
                "child", "table", "lake", "public", "images", "object", "other-physical", "catalog-incarnation",
                7, 21, "a".repeat(64), "b".repeat(64), 2);
        assertThatThrownBy(() -> qualified.requireTarget(backend, other, actual))
                .isInstanceOf(IllegalStateException.class);
        String otherBuild = "different-native-engine";
        var catalogue = actual.getFunctionCatalog().toBuilder()
                .setImplementationBuildId("pangrova-native-" + otherBuild).clearManifestSha256();
        catalogue.setManifestSha256(org.pangrova.protocol.function.catalog.FunctionContractHashes.digest(
                catalogue.build()));
        var otherInventory = actual.toBuilder().setNativeEngineVersion(otherBuild).setFunctionCatalog(catalogue)
                .clearFunctions().addAllFunctions(actual.getFunctionsList().stream()
                        .map(function -> function.toBuilder()
                                .setImplementationBuildId(catalogue.getImplementationBuildId()).build())
                        .toList()).build();
        org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.validate(otherInventory);
        assertThatThrownBy(() -> qualified.requireTarget(backend, write, otherInventory))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("target or Worker");
    }

    @Test
    void originalFrozenReadControlCannotCrossWorkerIncarnations() throws Exception {
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var now = Instant.now();
        var owner = new ExecutionAnchor("execution", "coordinator", "current", 4, now, now.plusSeconds(60));
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId("original-read")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(now.plusSeconds(10).toEpochMilli()).build();
        var id = UUID.randomUUID();
        String manifest = "a".repeat(64);
        String rows = "b".repeat(64);
        String backend = "c".repeat(64);
        int total = FrozenStageReadSourceExchange.PAGE_SIZE + 1;
        var checksum = FrozenStageReadAssignment.checksum(draft, id, manifest, rows, backend, total, 255);
        var read = new FrozenStageReadAssignment(draft.toBuilder().setCanonicalRequestChecksum(checksum).build(),
                owner, id, manifest, rows, backend, total, 255);
        var command = FrozenStageReadCommand.from(UUID.randomUUID(), read);
        var runs = new FrozenStageReadRuns(1);
        var composition = new CoordinatorStageServices(Map.of(FrozenStageReadRuns.class, () -> runs));
        var endpoint = composition.frozenStageReadEndpoint();
        assertThat(endpoint.maxRequestBytes()).isEqualTo(FrozenStageReadCommand.MAX_BYTES);
        var peer = new IssuedCompactionStages.Peer("worker", worker);
        var original = new FrozenStageReadSourceEndpoint.Original("worker", read);
        var live = new java.util.concurrent.atomic.AtomicBoolean(true);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        Runnable hold = () -> {
            checks.incrementAndGet();
            if (!live.get()) throw new IllegalStateException("Original durable FILE read is not live");
        };
        assertThatThrownBy(() -> endpoint.calls().execute(peer, command))
                .isInstanceOf(IllegalStateException.class);
        var claimed = new java.util.concurrent.atomic.AtomicBoolean();
        var roster = java.util.stream.IntStream.range(0, total).mapToObj(position -> {
            var publication = UUID.randomUUID();
            String sha = Sha256Digests.sha256Hex(
                    ("object-" + position).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var object = new org.pangrova.filesystem.api.blob.BlobObjectId("a".repeat(64), sha, 15);
            var locator = new org.pangrova.filesystem.api.blob.ExactManagedFileReference(publication, UUID.randomUUID(),
                    object, "application/octet-stream", rows);
            var exact = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                    backend, "original/" + position, "version-" + position, 15);
            var revision = new org.pangrova.filesystem.api.blob.ManagedFileRevision(publication, object,
                    locator.mimeType(), exact);
            return new org.pangrova.file.api.importing.FrozenStageFile(id, manifest,
                    org.pangrova.file.api.importing.StageImportRows.childExecutionId(id), rows, sha, locator, revision);
        }).toList();
        java.util.function.Supplier<java.util.List<org.pangrova.file.api.importing.FrozenStageFile>> claim = () -> {
            if (!claimed.compareAndSet(false, true)) throw new IllegalStateException("Already claimed");
            return roster;
        };
        Runnable checkClaim = () -> {
            if (!claimed.get() || !live.get()) throw new IllegalStateException("No live claim");
        };
        var joinedBytes = new java.util.concurrent.atomic.AtomicLong(-1);
        java.util.function.LongConsumer receipt = bytes -> {
            if (bytes != 255 || !claimed.get()) throw new IllegalStateException("Expected joined original read");
            joinedBytes.set(bytes);
        };
        var observation = new FrozenStageReadCommand.Observation(command.issuanceEventId(),
                command.admissionSha256(), 255);
        assertThat(composition.frozenStageReadEndpoints()).hasSize(7);
        assertThat(composition.withFrozenStageRead(java.util.List.of())).hasSize(7);
        assertThat(new CoordinatorStageServices(Map.of()).withFrozenStageRead(java.util.List.of())).isEmpty();
        try (var scope = runs.hold(command, original, hold, claim, checkClaim, receipt)) {
            assertThat(endpoint.calls().execute(peer, command).read(FrozenStageReadSourceExchange.Opened.class)
                    .reopen(command)).isEqualTo(read);
            assertThatThrownBy(() -> runs.hold(command, original, hold, claim, checkClaim, receipt))
                    .isInstanceOf(IllegalStateException.class);
            var wrongId = new IssuedCompactionStages.Peer("wrong-worker", worker);
            var reincarnated = new IssuedCompactionStages.Peer("worker",
                    new WorkerExecutionIdentity(worker.admissionDomainId(), UUID.randomUUID().toString()));
            assertThatThrownBy(() -> endpoint.calls().execute(wrongId, command))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> endpoint.calls().execute(reincarnated, command))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> endpoint.calls().execute(peer,
                    new FrozenStageReadCommand(command.issuanceEventId(), "d".repeat(64))))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(checks.get()).isEqualTo(2);
            assertThatThrownBy(() -> runs.checkClaim(peer, command)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> runs.claim(wrongId, command)).isInstanceOf(IllegalArgumentException.class);
            var first = new FrozenStageReadSourceExchange.PageRequest(command, 0);
            assertThatThrownBy(() -> runs.page(peer, first)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> runs.recordJoined(peer, observation)).isInstanceOf(IllegalStateException.class);
            runs.claim(peer, command).require(command);
            var initialPage = runs.page(peer, first);
            int pageSize = FrozenStageReadSourceExchange.PAGE_SIZE;
            initialPage.require(command.issuanceEventId(), command.admissionSha256(), 0, total, pageSize,
                    id, manifest, rows);
            assertThat(initialPage.files()).isEqualTo(roster.subList(0, pageSize));
            var tail = runs.page(peer, new FrozenStageReadSourceExchange.PageRequest(command, pageSize));
            tail.require(command.issuanceEventId(), command.admissionSha256(), pageSize, total, pageSize,
                    id, manifest, rows);
            assertThat(tail.files()).containsExactly(roster.get(pageSize));
            var wire = org.pangrova.protocol.catalog.CompactionStageFrames.encode(initialPage,
                    FrozenStageReadSourceExchange.MAX_PAGE_BYTES);
            assertThat(wire.read(org.pangrova.file.api.importing.FrozenStageFilePage.class)).isEqualTo(initialPage);
            assertThatThrownBy(() -> runs.page(reincarnated, first)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> runs.page(peer, new FrozenStageReadSourceExchange.PageRequest(command, 1)))
                    .isInstanceOf(IllegalArgumentException.class);
            runs.checkClaim(peer, command).require(command);
            assertThatThrownBy(() -> runs.claim(peer, command)).isInstanceOf(IllegalStateException.class);

            assertThatThrownBy(() -> runs.recordJoined(reincarnated, observation))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(joinedBytes.get()).isEqualTo(-1);
            assertThat(runs.recordJoined(peer, observation)).isEqualTo(observation);
            assertThat(joinedBytes.get()).isEqualTo(255);
            live.set(false);
            assertThatThrownBy(() -> endpoint.calls().execute(peer, command))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("not live");
        }
        assertThatThrownBy(() -> endpoint.calls().execute(peer, command)).isInstanceOf(IllegalStateException.class);
        live.set(true);
        claimed.set(false);
        var stopped = new java.util.concurrent.atomic.AtomicBoolean();
        try (var scope = runs.hold(command, original, hold, claim, checkClaim, receipt, () -> stopped.set(true))) {
            assertThat(endpoint.calls().execute(peer, command).read(FrozenStageReadSourceExchange.Opened.class)
                    .reopen(command)).isEqualTo(read);
            var stop = new FrozenStageReadSourceExchange.StoppedBeforeStorage(command);
            assertThatThrownBy(() -> runs.recordStopped(peer, stop)).isInstanceOf(IllegalStateException.class);
            assertFrozenReadChannel(composition, peer, command, roster, false);
            assertThat(stopped.get()).isTrue();
        }
        var drained = new java.util.concurrent.atomic.AtomicBoolean();
        claimed.set(false);
        try (var scope = runs.hold(command, original, hold, claim, checkClaim, receipt, () -> {},
                () -> drained.set(true))) {
            assertFrozenReadChannel(composition, peer, command, roster, true);
            assertThat(drained.get()).isTrue();
        }
        drained.set(false);
        var late = new FrozenStageReadSourceExchange.StoppedAfterStorageJoined(command);
        assertThatThrownBy(() -> runs.recordDrained(peer, late)).isInstanceOf(IllegalStateException.class);
        assertThat(drained.get()).isFalse();
    }

    private void assertFrozenReadChannel(CoordinatorStageServices composition, IssuedCompactionStages.Peer peer,
            FrozenStageReadCommand command, java.util.List<org.pangrova.file.api.importing.FrozenStageFile> roster,
            boolean afterStorageJoined) throws Exception {
        try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(
                Files.createTempDirectory(directory, "read-channel-"))) {
            var identity = ca.issue("coordinator", "localhost", false);
            var context = org.pangrova.testing.testkit.security.TestHttpsEndpoint.serverContext(ca.root(), identity);
            var settings = new CompactionStageControlTransport.Settings(new java.net.InetSocketAddress("localhost", 0),
                    context, 4, 2, 4, java.time.Duration.ofSeconds(2));
            var credential = UUID.randomUUID().toString();
            try (var transport = CompactionStageControlTransport.start(settings,
                    (session, token) -> ("Bearer " + credential).equals(token) ? Optional.of(peer) : Optional.empty(),
                    composition.frozenStageReadEndpoints())) {
                var uri = java.net.URI.create("https://localhost:" + transport.address().getPort());
                var tls = org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ca.root());
                try (var channel = new org.pangrova.worker.transport.CompactionStageChannel(uri, credential, 1, tls)) {
                    var source = new org.pangrova.worker.copy.WorkerFrozenStageReadSource(channel,
                            certificate -> certificate.getSubjectX500Principal().getName().equals("CN=coordinator"));
                    assertThatThrownBy(() -> source.requireOriginal(null, command))
                            .isInstanceOf(java.io.IOException.class);
                    java.security.cert.X509Certificate certificate;
                    try (var in = Files.newInputStream(identity.certificateChain())) {
                        certificate = (java.security.cert.X509Certificate)
                                java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(in);
                    }
                    var issued = source.requireOriginal(certificate, command);
                    try (var claim = issued.claim()) {
                        assertThat(claim.currentAssignment()).isEqualTo(issued.assignment());
                        assertThat(claim.currentRoster()).isEqualTo(roster);
                        var last = roster.get(roster.size() - 1);
                        assertThat(claim.currentFile(last)).isEqualTo(last);
                        assertThatThrownBy(issued::claim).isInstanceOf(IllegalStateException.class);
                    }
                    if (afterStorageJoined) issued.recordStoppedAfterStorageJoined();
                    else issued.recordStoppedBeforeStorage();
                }
            }
        }
    }

    private static String digest(Path artifact) throws java.io.IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(artifact));
    }

    private FileCapabilityKeys keyReferences() throws Exception {
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        try {
            Files.writeString(directory.resolve("first"), Base64.getEncoder().encodeToString(key));
        } finally {
            Arrays.fill(key, (byte) 0);
        }
        UUID generation = UUID.randomUUID();
        return new FileCapabilityKeys(generation, Map.of(generation, SecretReference.parse("file://first")));
    }
}
