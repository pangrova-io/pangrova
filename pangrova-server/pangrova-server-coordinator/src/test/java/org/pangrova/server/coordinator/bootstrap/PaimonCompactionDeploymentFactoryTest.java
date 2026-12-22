package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.transport.http.tls.PemTlsTrust;
import org.pangrova.worker.catalog.PaimonStageControlClient;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.URI;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** Deployment assembly, not SDK execution or a declaration of full physical acceptance. */
class PaimonCompactionDeploymentFactoryTest {
    @TempDir
    Path directory;

    private static final CompactionPlan.Budget BUDGET =
            new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
    private static final StaticCompactionTransport.Run RUN =
            new StaticCompactionTransport.Run(2, 30000, BUDGET, 60000, 2, 2, 200, 100);

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void roleClasspathLoadsConcreteConfiguredProviderAndStartsItsActualTlsOwner(boolean mixed) throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("coordinator", "localhost", false);
            int port;
            try (var reserved = new ServerSocket(0, 1, InetAddress.getByName("localhost"))) {
                port = reserved.getLocalPort();
            }
            var listener = new StaticCompactionTransport.Listener("localhost", port,
                    identity.certificateChain().toString(), identity.privateKey().toString(), ca.root().toString(),
                    4, 2, 4, 5000);
            var peerCredential = UUID.randomUUID().toString();
            var worker = worker(Files.writeString(directory.resolve("deployment-peer"), peerCredential));
            var original = originalWire(worker);
            var peer = new PaimonCompactionDeploymentFactory.SourcePeer(worker.workerId(),
                    worker.admissionDomainId(), worker.incarnationId());
            var mow = new PaimonCompactionDeploymentFactory.MowCatalog(original.catalog(), List.of(peer));
            var manifest = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN,
                    List.of(original.catalog()), List.of(worker), List.of(), List.of(), List.of(), List.of(),
                    List.of(mow));
            var file = directory.resolve("qualified-deployment.json");
            var other = new StaticCompactionAdmission.CatalogScope(
                    "ice", UUID.randomUUID().toString(), 1, "c".repeat(64), "tenant");
            var ice = new IcebergCompactionDeploymentFactory.Manifest(1, listener, RUN,
                    new IcebergCompactionDeploymentFactory.Metadata(directory.toString(), 1024, 2048, 1024, 1),
                    List.of(other), List.of(worker), List.of());
            Object deploymentManifest = mixed ? new MixedCompactionDeploymentFactory.Manifest(1, ice, manifest)
                    : manifest;
            JsonMapperFactory.writer().writeValue(file.toFile(), deploymentManifest);
            var configured = PangrovaConfiguration.fromYaml(Map.of(
                    CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER.key(), mixed ? "mixed-static" : "paimon-static",
                    "coordinator.compaction.deployment.properties.manifest-file", file.toString()));
            var config = CoordinatorBootstrapConfig.withDefaults("coordinator", 0);
            var deployment = CoordinatorCompactionDeployments.prepare(configured, config).orElseThrow();
            assertThat(deployment.maxActiveRuns()).isEqualTo(2);
            assertThat(deployment.preparedRecovery()).isEmpty();
            var provisioned = new PaimonMowPlacement(deployment.paimonMow());
            var declaration = new SourceCatalogDeclaration(
                    new SourceCatalogDeployment(original.catalog().name(), original.catalog().incarnation(), 1),
                    "paimon", Map.of("metastore", "pangrova"), Set.of("tenant"));
            assertThat(provisioned.catalogPolicy().qualifies(declaration, "tenant")).isTrue();
            assertThat(provisioned.catalogPolicy().qualifies(declaration, "other")).isFalse();
            var placement = provisioned.grants(deployment.grants());
            var work = PaimonMowPlacementTest.work(original.catalog().binding(ConnectorFormat.PAIMON), true);
            var selected = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                    worker.workerId(), "localhost", 8080, 8181, worker.key().identity());
            var security = SecurityContext.newBuilder().setTenantId(original.catalog().tenant()).build();
            assertThat(placement.forPlacement(security, work).apply(selected)).isPresent()
                    .isEqualTo(deployment.grants().grant(selected, security, work));
            assertThat(placement.grant(selected, security, work)).isPresent();
            var changed = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                    worker.workerId(), "localhost", 8080, 8181);
            assertThat(placement.grant(changed, security, work)).isEmpty();
            // The local fixture contains immutable protocol evidence, not SDK-authored files.
            // Exercise the real stage control client and authority boundary without claiming a rewrite.
            try (var operations = original.operations();
                    var iceberg = new IcebergWorkerStageOperations(new IssuedCompactionStages(original.authority()),
                            (scope, tenant) -> { throw new AssertionError("Unexpected Iceberg source"); },
                            group -> { throw new AssertionError("Unexpected Iceberg group"); })) {
                var services = mixed ? new CoordinatorStageServices(Map.of(
                        PaimonWorkerStageOperations.class, () -> operations,
                        IcebergWorkerStageOperations.class, () -> iceberg)) : services(operations);
                if (mixed) {
                    assertThat(deployment.ordinaryIceberg()).singleElement().satisfies(scope ->
                            assertThat(scope.catalog()).isEqualTo(other.binding(ConnectorFormat.ICEBERG)));
                    assertThatThrownBy(() -> deployment.stageControl().start(services(operations)))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("IcebergWorkerStageOperations");
                } else {
                    assertThat(deployment.ordinaryIceberg()).isEmpty();
                }
                var conflicting = new CoordinatorBootstrapConfig(config.core(), config.featureFlags(), config.query(),
                        config.transport(), config.workerHealth(), null,
                        CoordinatorBootstrapConfig.SecurityConfig.internalRequestsOnly(peerCredential), null);
                var invalid = CoordinatorCompactionDeployments.prepare(configured, conflicting).orElseThrow();
                assertThatThrownBy(() -> invalid.stageControl().start(services))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independently provisioned");
                verifyControlRoundTrip(deployment, services, original, port, peerCredential, ca.root());
            }
        }
    }

    @Test
    void sharedListenerCannotCombineDifferentPeersOrOverlappingCatalogOwners() throws Exception {
        StaticCompactionTransport.Listener listener;
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("coordinator", "localhost", false);
            listener = new StaticCompactionTransport.Listener("localhost", 8443,
                    identity.certificateChain().toString(), identity.privateKey().toString(), ca.root().toString(),
                    4, 2, 4, 5000);
        }
        var worker = worker(directory.resolve("worker"));
        var same = catalog();
        var ice = new IcebergCompactionDeploymentFactory.Manifest(1, listener, RUN,
                new IcebergCompactionDeploymentFactory.Metadata(directory.toString(), 1024, 2048, 1024, 1),
                List.of(same), List.of(worker), List.of());
        var different = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN,
                List.of(catalog()), List.of(worker(directory.resolve("other"))), List.of(),
                List.of(), List.of(), List.of(), List.of());
        assertThatThrownBy(() -> new MixedCompactionDeploymentFactory.Manifest(1, ice, different))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Worker fleet");
        var overlap = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN,
                List.of(same), List.of(worker), List.of(),
                List.of(), List.of(), List.of(), List.of());
        assertThatThrownBy(() -> new MixedCompactionDeploymentFactory.Manifest(1, ice, overlap))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("single format owner");
    }

    @Test
    void successorUsesOnlyExplicitExactRecoveryCatalogsFromTheConfiguredManifest() throws Exception {
        var file = Files.createFile(directory.resolve("deployment.json"));
        var listener = new StaticCompactionTransport.Listener("localhost", 8443,
                file.toString(), file.toString(), file.toString(), 4, 2, 4, 5000);
        var first = catalog();
        var second = catalog();
        var manifest = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN,
                List.of(first, second), List.of(worker(file)), List.of(first),
                List.of(), List.of(), List.of(), List.of());
        var mapper = JsonMapperFactory.create();
        var document = mapper.<com.fasterxml.jackson.databind.node.ObjectNode>valueToTree(manifest);
        mapper.writeValue(file.toFile(), document);
        var config = PangrovaConfiguration.fromYaml(Map.of(
                CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER.key(), "paimon-static",
                "coordinator.compaction.deployment.properties.manifest-file", file.toString()));
        var bootstrap = CoordinatorBootstrapConfig.withDefaults("coordinator", 0);
        var granted = CoordinatorCompactionDeployments.prepare(config, bootstrap).orElseThrow()
                .preparedRecovery().orElseThrow();
        assertThat(granted.qualifies(first.binding(ConnectorFormat.PAIMON), first.tenant())).isTrue();
        assertThat(granted.qualifies(second.binding(ConnectorFormat.PAIMON), second.tenant())).isFalse();
        assertThat(granted.qualifies(first.binding(ConnectorFormat.PAIMON), "other")).isFalse();
        var nextRevision = first.binding(ConnectorFormat.PAIMON).toBuilder().setCatalogRevision(first.revision() + 1).build();
        assertThat(granted.qualifies(nextRevision, first.tenant())).isFalse();

        // A previously qualified sealed CAS does not confer metadata-writing authority.
        assertThat(granted.qualifiesMetadataPreparation(first.binding(ConnectorFormat.PAIMON), first.tenant()))
                .isFalse();
        document.set("metadataPreparationRecoveryCatalogs", mapper.valueToTree(List.of(first)));
        mapper.writeValue(file.toFile(), document);
        var metadataRecovery = CoordinatorCompactionDeployments.prepare(config, bootstrap).orElseThrow()
                .preparedRecovery().orElseThrow();
        assertThat(metadataRecovery.qualifies(first.binding(ConnectorFormat.PAIMON), first.tenant())).isTrue();
        assertThat(metadataRecovery.qualifiesMetadataPreparation(
                first.binding(ConnectorFormat.PAIMON), first.tenant())).isTrue();

        document.remove("metadataPreparationRecoveryCatalogs");
        document.remove("preparedRecoveryCatalogs");
        mapper.writeValue(file.toFile(), document);
        assertThat(CoordinatorCompactionDeployments.prepare(config, bootstrap).orElseThrow()
                .preparedRecovery()).isEmpty();
    }

    @Test
    void mowRequiresAnExplicitCatalogAndUniqueProvisionedTenantPeers() throws Exception {
        var file = Files.createFile(directory.resolve("mow-deployment.json"));
        var listener = new StaticCompactionTransport.Listener("localhost", 8443,
                file.toString(), file.toString(), file.toString(), 4, 2, 4, 5000);
        var catalog = catalog();
        var worker = worker(file);
        var peer = new PaimonCompactionDeploymentFactory.SourcePeer(
                worker.workerId(), worker.admissionDomainId(), worker.incarnationId());
        var mismatched = new PaimonCompactionDeploymentFactory.SourcePeer(
                worker.workerId(), worker.admissionDomainId(), UUID.randomUUID().toString());
        var other = new StaticCompactionAdmission.PeerResources("other", UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), directory.resolve("other").toString(), Set.of("other"),
                1, 8192, 16384, 16384, 16384);
        var foreign = new PaimonCompactionDeploymentFactory.SourcePeer(
                other.workerId(), other.admissionDomainId(), other.incarnationId());
        var base = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN, List.of(catalog),
                List.of(worker, other), List.of(catalog), List.of(catalog), List.of(), List.of(), List.of());
        var mapper = JsonMapperFactory.create();
        var document = mapper.<com.fasterxml.jackson.databind.node.ObjectNode>valueToTree(base);
        document.remove("mowCatalogs");
        var factory = new PaimonCompactionDeploymentFactory();
        var properties = Map.of("manifest-file", file.toString());
        mapper.writeValue(file.toFile(), document);
        assertThat(factory.prepare(properties, ignored -> {}).paimonMow()).isEmpty();
        var allowed = new PaimonCompactionDeploymentFactory.MowCatalog(catalog, List.of(peer));
        var wrongCatalog = new PaimonCompactionDeploymentFactory.MowCatalog(catalog(), List.of(peer));
        for (var scopes : List.of(List.of(allowed, allowed), List.of(wrongCatalog),
                List.of(new PaimonCompactionDeploymentFactory.MowCatalog(catalog, List.of(peer, peer))),
                List.of(new PaimonCompactionDeploymentFactory.MowCatalog(catalog, List.of(foreign))),
                List.of(new PaimonCompactionDeploymentFactory.MowCatalog(catalog, List.of(mismatched))))) {
            document.set("mowCatalogs", mapper.valueToTree(scopes));
            mapper.writeValue(file.toFile(), document);
            assertThatThrownBy(() -> factory.prepare(properties, ignored -> {}))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new PaimonCompactionDeploymentFactory.MowCatalog(catalog, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupDeploymentRequiresItsOwnExactSourceAndRecoveryScope() throws Exception {
        var file = Files.createFile(directory.resolve("lookup-deployment.json"));
        var listener = new StaticCompactionTransport.Listener("localhost", 8443,
                file.toString(), file.toString(), file.toString(), 4, 2, 4, 5000);
        var catalog = catalog();
        var worker = worker(file);
        var peer = new PaimonCompactionDeploymentFactory.SourcePeer(
                worker.workerId(), worker.admissionDomainId(), worker.incarnationId());
        var lookup = new PaimonCompactionDeploymentFactory.LookupSource(catalog, UUID.randomUUID().toString(),
                "db", "events", "oss://bucket/table/events", "a".repeat(64), 1, "b".repeat(64), List.of(peer));
        var factory = new PaimonCompactionDeploymentFactory();
        var properties = Map.of("manifest-file", file.toString());
        var allowed = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN, List.of(catalog),
                List.of(worker), List.of(catalog), List.of(catalog), List.of(), List.of(lookup),
                List.of());
        JsonMapperFactory.writer().writeValue(file.toFile(), allowed);
        var installed = factory.prepare(properties, ignored -> {});
        assertThat(installed.paimonLookupMor()).singleElement().satisfies(role -> {
            assertThat(role.root().scope().tableRoot()).isEqualTo(lookup.tableRoot());
            assertThat(role.workers()).containsExactly(
                    new PaimonLookupMorCompactionQualification.Peer(worker.workerId(), worker.key().identity()));
        });
        assertThat(installed.paimonDynamicHash()).isEmpty();
        var lacksRecovery = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN, List.of(catalog),
                List.of(worker), List.of(catalog), List.of(), List.of(), List.of(lookup),
                List.of());
        JsonMapperFactory.writer().writeValue(file.toFile(), lacksRecovery);
        assertThatThrownBy(() -> factory.prepare(properties, ignored -> {}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("qualified original recovery");
        var defaultClosed = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN, List.of(catalog),
                List.of(worker), List.of(catalog), List.of(catalog),
                List.of(), List.of(), List.of());
        JsonMapperFactory.writer().writeValue(file.toFile(), defaultClosed);
        assertThat(factory.prepare(properties, ignored -> {}).paimonLookupMor()).isEmpty();
    }

    @Test
    void preparedRecoveryCannotExtendOrDuplicateTheQualifiedScope() {
        var first = catalog();
        var second = catalog();
        var policy = new StaticCompactionAdmission(ConnectorFormat.PAIMON, RUN.limits(), List.of(first, second),
                List.of(worker(directory.resolve("provisioned"))));
        assertThat(policy.qualifiedSubset(List.of())).isEmpty();
        assertThatThrownBy(() -> policy.qualifiedSubset(List.of(catalog())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.qualifiedSubset(List.of(first, first)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CoordinatorStageServices services(PaimonWorkerStageOperations operations) {
        return new CoordinatorStageServices(Map.of(PaimonWorkerStageOperations.class, () -> operations));
    }

    private static void verifyControlRoundTrip(CoordinatorCompactionDeployment deployment,
            CoordinatorStageServices services, OriginalWire original, int port,
            String peerCredential, Path trustRoot) throws Exception {
        List<Thread> workers;
        try (var transport = deployment.stageControl().start(services);
                var client = new PaimonStageControlClient(URI.create("https://localhost:" + port),
                        peerCredential, 1, PemTlsTrust.context(trustRoot))) {
            assertThat(transport).isInstanceOf(CompactionStageControlTransport.class);
            assertThat(((CompactionStageControlTransport) transport).address().getPort()).isEqualTo(port);
            var before = Thread.getAllStackTraces().keySet();
            var thread = Thread.currentThread();
            var host = thread.getContextClassLoader();
            var access = client.access(original.declaration());
            // A distinct caller models entry from the independently installed format's SDK.
            // Use the actual registered HTTPS role/channel, not a mocked exchange.
            var sdk = new ClassLoader(host) {};
            try {
                thread.setContextClassLoader(sdk);
                var stage = access.openIssuedStage(original.request());
                assertThat(thread.getContextClassLoader()).isSameAs(sdk);
                assertThat(stage.recorded()).isEqualTo(original.recorded());
                stage.requireActive();
                assertThat(thread.getContextClassLoader()).isSameAs(sdk);
            } finally {
                thread.setContextClassLoader(host);
            }
            assertThat(original.checkpoints()).hasValue(2);
            workers = Thread.getAllStackTraces().keySet().stream()
                    .filter(worker -> !before.contains(worker))
                    .filter(worker -> worker.getName().startsWith("compaction-stage-control-http-client-"))
                    .toList();
            assertThat(workers).isNotEmpty().allSatisfy(worker ->
                    assertThat(worker.getContextClassLoader()).isSameAs(host));
        }
        assertThat(workers).allSatisfy(worker -> assertThat(worker.isAlive()).isFalse());
    }

    @Test
    void catalogProjectionRetainsExactLiveAdmissionAndIndependentHistoricalWorkIdentity() {
        var original = originalWire(worker(directory.resolve("provisioned")));
        var projected = PaimonCompactionStageRequest.admitted(original.request());
        projected.requireOriginal(original.recorded(), original.declaration().deployment());
        assertThat(projected.key()).isEqualTo(original.recorded().admission().key());
        assertThat(projected.principal()).isEqualTo(original.recorded().admission().principal());
        assertThat(projected.deadlineEpochMs()).isEqualTo(original.request().getDeadlineEpochMs());
        assertThat(projected.matchesCanonicalBytes(original.request().toByteArray())).isTrue();
        var exact = CompactionStageCodec.decodeTask(original.request());
        assertThat(projected.attempt()).isEqualTo(exact.attempt());
        assertThat(projected.pageOrdinal()).isEqualTo(exact.pageOrdinal());
        var retained = PaimonCompactionStageRequest.retainedAttempt(original.request().toByteArray());
        assertThat(retained.attempt()).isEqualTo(projected.attempt());
        assertThat(retained.pageOrdinal()).isEqualTo(projected.pageOrdinal());
    }

    @Test
    void hostOnlyCatalogProjectionReopensTheSameRecordedTaskWithoutExportingItsType() {
        var original = originalWire(worker(directory.resolve("provisioned")));
        var stage = (PaimonCompactionAuthority.StageReservations) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {PaimonCompactionAuthority.StageReservations.class},
                (proxy, method, arguments) -> {
                    throw new AssertionError("Unexpected stage access: " + method);
                });
        var calls = new AtomicInteger();
        var host = (PaimonHostCompactionAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {PaimonHostCompactionAuthority.class}, (proxy, method, arguments) -> {
                    return switch (method.getName()) {
                        case "openIssuedStage" -> InvocationHandler.invokeDefault(proxy, method, arguments);
                        case "reopenRecorded" -> {
                            var admitted = original.recorded().admission();
                            assertThat(arguments).containsExactly(
                                    admitted.key(), admitted.principal(), admitted.run());
                            calls.incrementAndGet();
                            yield original.recorded();
                        }
                        case "openStage" -> {
                            assertThat(arguments[0]).isSameAs(original.recorded());
                            var projection = (PaimonCompactionStageRequest) arguments[1];
                            projection.requireOriginal(original.recorded(), original.declaration().deployment());
                            assertThat(projection.matchesCanonicalBytes(original.request().toByteArray())).isTrue();
                            calls.incrementAndGet();
                            yield stage;
                        }
                        default -> throw new AssertionError("Unexpected host operation: " + method);
                    };
                });
        PaimonCompactionAuthority.WorkerAccess workerPort = host::openIssuedStage;
        assertThat(workerPort.openIssuedStage(original.request())).isSameAs(stage);
        assertThat(calls).hasValue(2);
    }

    @Test
    void stageGrantUsesTheExactConfiguredCatalogWorkerIncarnationAndFiniteBudget() {
        var catalog = catalog();
        var worker = worker(directory.resolve("provisioned"));
        var policy = new StaticCompactionAdmission(ConnectorFormat.PAIMON, RUN.limits(), List.of(catalog), List.of(worker));
        var work = work(catalog);
        var grant = policy.grant(worker.key(), HealthState.ACTIVE, 8192, "tenant", work).orElseThrow();
        assertThat(grant.getCpuSlots()).isEqualTo(1);
        assertThat(grant.getJvmHeapBytes()).isEqualTo(8192);
        assertThat(grant.getSpillBytes()).isEqualTo(16384);
        assertThat(grant.getObjectStoreReadBytes()).isEqualTo(16384);
        assertThat(grant.getObjectStoreWriteBytes()).isEqualTo(16384);
        assertThat(policy.grant(worker.key(), HealthState.ACTIVE, 4096, "tenant", work)).isEmpty();
    }

    @Test
    void originalGroupBudgetIncludesIndependentOutputReadbackBeforeWorkerPlacement() {
        var catalog = catalog();
        var provisioned = worker(directory.resolve("provisioned"));
        long read = BUDGET.maxInputBytesPerGroup();
        var peer = new StaticCompactionAdmission.PeerResources(provisioned.workerId(),
                provisioned.admissionDomainId(), provisioned.incarnationId(), provisioned.credentialFile(),
                provisioned.tenants(), 1, provisioned.heapBytes(), provisioned.spoolBytes(),
                read, provisioned.writeBytes());
        var policy = new StaticCompactionAdmission(ConnectorFormat.PAIMON, RUN.limits(),
                List.of(catalog), List.of(peer));
        // It covers the configured input but not the actual group plus the
        // separately observed output. Keep the original grant unchanged.
        assertThat(policy.grant(peer.key(), HealthState.ACTIVE, 8_192, "tenant", work(catalog))).isEmpty();
    }

    @Test
    void deploymentCannotPrepareWhenPhysicalEnvelopeIsSmallerThanItsAdmittedBudget() {
        var worker = worker(directory.resolve("provisioned"));
        var smaller = new StaticCompactionAdmission.PeerResources(worker.workerId(),
                worker.admissionDomainId(), worker.incarnationId(), worker.credentialFile(), worker.tenants(),
                1, 1024, 16384, 16384, 16384);
        assertThatThrownBy(() -> new StaticCompactionAdmission(ConnectorFormat.PAIMON,
                RUN.limits(), List.of(catalog()), List.of(smaller)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not cover");
    }

    /** Bounded synthetic protocol fixture for normal TLS roundtrip; no SDK or storage IO. */
    private record OriginalWire(StaticCompactionAdmission.CatalogScope catalog,
            SourceCatalogDeclaration declaration, PaimonCompactionAuthority.Recorded recorded,
            TaskRequest request, AtomicInteger checkpoints) {
        CompactionWorkerTaskAuthority authority() {
            var attempt = request.getAttempt();
            var work = CompactionStageCodec.decodeTask(request);
            var event = new TaskStateEvent(new JournalEventContext(work.attempt().attemptId(),
                    recorded.admittedAt().toEpochMilli(), "leader"), attempt.getQueryOrJobId(),
                    attempt.getTaskId(), "worker", "SCHEDULED", 0, 0,
                    new TaskIssuance("localhost", 8080, "coordinator-incarnation", 1,
                            CanonicalTaskAdmissionSeals.create(request).toByteArray()));
            return (CompactionWorkerTaskAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {CompactionWorkerTaskAuthority.class}, (proxy, method, arguments) -> {
                        return switch (method.getName()) {
                            case "original" -> Optional.of(new CompactionWorkerTaskAuthority.Original(
                                    1, Optional.of(event), true, false));
                            case "originalRequest" -> Optional.of(
                                    new CompactionWorkerTaskAuthority.CanonicalRequest(request.toByteArray()));
                            default -> throw new AssertionError("Unexpected stage lookup: " + method);
                        };
                    });
        }

        PaimonWorkerStageOperations operations() {
            var stage = (PaimonCompactionAuthority.StageReservations) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[]{PaimonCompactionAuthority.StageReservations.class},
                    (proxy, method, arguments) -> switch (method.getName()) {
                        case "recorded" -> recorded;
                        case "requireActive" -> {
                            checkpoints.incrementAndGet();
                            yield null;
                        }
                        default -> throw new AssertionError("Unexpected stage operation: " + method);
                    });
            return new PaimonWorkerStageOperations(authority(), deployment -> {
                assertThat(deployment).isEqualTo(declaration.deployment());
                return issued -> {
                    assertThat(issued).isEqualTo(request);
                    return stage;
                };
            });
        }
    }

    private static OriginalWire originalWire(StaticCompactionAdmission.PeerResources worker) {
        var deployment = new SourceCatalogDeployment("catalog", UUID.randomUUID().toString(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon",
                Map.of("metastore", "pangrova"), Set.of("tenant"));
        var catalog = new StaticCompactionAdmission.CatalogScope("catalog", deployment.incarnation(), 1,
                HexFormat.of().formatHex(CatalogDeploymentFingerprint.checksum(declaration).getDigest().toByteArray()),
                "tenant");
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "s3://bucket/root/table");
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main",
                "schema", "table", scope, 0, "b".repeat(64));
        byte[] wire = {1, 2, 3};
        String requestDigest = HexFormat.of().formatHex(PaimonCatalogProposal.newRequestDigest().digest(wire));
        var proposal = new PaimonCatalogProposal(root.tableUuid(), "main", scope,
                UUID.randomUUID(), 0, "c".repeat(64), requestDigest, wire, "d".repeat(64));
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), 1,
                proposal.fingerprint(), requestDigest, proposal.membershipDigest(), 1);
        var accepted = new PaimonAcceptedRequest(publication, proposal, PaimonAcceptedRequestKind.APPEND);
        var seed = new PaimonInitialSchema(root.schemaFingerprint(),
                scope.tableRoot() + "/schema/schema-0", "{}", Sha256Digests.sha256Hex("{}"));
        var source = PaimonCompactionAuthority.version(publication);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var admitted = new PaimonCompactionAuthority.Admission(new SourceTableKey("tenant",
                new SchemaTableName("schema", "table")), "actor", run, accepted, seed, declaration);
        var recorded = new PaimonCompactionAuthority.Recorded(admitted, Instant.now());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", root.tableUuid().toString(),
                scope.tableRoot(), root.schemaFingerprint()), source, "e".repeat(64), BUDGET);
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(0)),
                "e".repeat(64), "inventory", 1, 10, 4096);
        var work = new CompactionStageCodec.Work(catalog.binding(ConnectorFormat.PAIMON), "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(run.runId().toString())
                        .setTaskId(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                        .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                                .setOwnerIncarnation("coordinator-incarnation").setFencingToken(1))
                        .setWorkerExecutionIdentity(worker.key().identity().toProto()))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(8192).setSpillBytes(16384).setObjectStoreReadBytes(16384)
                        .setObjectStoreWriteBytes(16384))
                .setDeadlineEpochMs(Instant.now().plusSeconds(30).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
        return new OriginalWire(catalog, declaration, recorded, request, new AtomicInteger());
    }

    private static StaticCompactionAdmission.CatalogScope catalog() {
        return new StaticCompactionAdmission.CatalogScope(
                "catalog", UUID.randomUUID().toString(), 1, "a".repeat(64), "tenant");
    }

    private static StaticCompactionAdmission.PeerResources worker(Path credential) {
        return new StaticCompactionAdmission.PeerResources("worker", UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), credential.toString(), Set.of("tenant"),
                1, 8192, 16384, 16384, 16384);
    }

    private static CompactionStageCodec.Work work(StaticCompactionAdmission.CatalogScope catalog) {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", "physical", "warehouse", "schema"),
                source, "b".repeat(64), BUDGET);
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(0)),
                "e".repeat(64), "inventory", 1, 10, 4096);
        return new CompactionStageCodec.Work(catalog.binding(ConnectorFormat.PAIMON), "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
