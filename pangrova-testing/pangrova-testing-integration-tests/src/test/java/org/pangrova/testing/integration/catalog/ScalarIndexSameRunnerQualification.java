package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.ScalarIndexNativeAcceptanceProbe;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Fragment;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.task.TaskManager;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Two independent actual Native processes, original exact S3 and original atomic index publication. */
final class ScalarIndexSameRunnerQualification {
    private static final long MIB = 1024 * 1024;
    private static final String WORKER = "original-scalar-observer";

    private ScalarIndexSameRunnerQualification() {}

    static void verify(DataSource db, S3VersionedMultipartFixture wire,
            OrdinaryPublicationNativeQualification.Deployment deployment, ActualNativeTaskFixture nativeWorker,
            TaskManager producerTasks,
            LanceOrdinaryFileOwnerIntegrationTest.Original original, List<ExactReceipt> priorData,
            List<Integer> rows, StaticCredentialsProvider credentials, Path directory, int segments, boolean residual)
            throws Exception {
        // These are ordinary legitimate grants on the isolated original source, not a replacement permission model.
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            statement.execute("""
                    INSERT INTO security_grants(role_name,privilege,object_type,catalog_name,schema_name,table_name)
                    VALUES('writer','SELECT','TABLE','lake','db','docs'),
                          ('writer','ALTER','TABLE','lake','db','docs')
                    """);
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        String execution = UUID.randomUUID().toString();
        var owner = anchors.tryAcquire(execution, "coordinator", "instance", Duration.ofMinutes(8)).orElseThrow();
        var catalog = sourceAuthority(db, original, owner);
        var base = OrdinaryPublicationAcceptanceProbe.scalarIndexProposal(catalog, original.output(), execution,
                0, new LanceScalarIndexProposal.Budget(8 * MIB, 8 * MIB, 16, 4 * MIB));
        LanceScalarIndexProposal proposal;
        if (segments == 3 || residual) {
            var fragments = originalSdkFragments(base, catalog, original, priorData, credentials,
                    directory.resolve("index-base-sdk-scope")).stream()
                    .sorted(java.util.Comparator.comparingLong(Fragment::id)).toList();
            proposal = residual ? base.withSdkFragments(fragments.subList(0, 2),
                            java.util.Optional.of(fragments.get(2)))
                    : base.withSdkFragments(fragments);
        } else {
            proposal = base.withSegmentCount(segments);
        }
        assertThat(proposal.sourceData()).containsExactlyInAnyOrderElementsOf(priorData);
        assertThat(proposal.source().table().rows()).isEqualTo(rows.size());
        var registry = new JdbcWorkerRegistry(db);
        var producer = original.worker();
        var registrySource = registry.getWorker(producer.id()).orElseThrow();
        String secret = UUID.randomUUID().toString();
        var observerDirectory = Files.createDirectory(directory.resolve("scalar-observer"));
        var child = launchObserver(observerDirectory, deployment, secret, segments, residual);
        try {
            ScalarIndexNativeWorkerFixture.await(observerDirectory.resolve("identity.properties"),
                    Duration.ofMinutes(2), child);
            var actual = ScalarIndexNativeWorkerFixture.readProperties(
                    observerDirectory.resolve("identity.properties"));
            var observer = new LanceScalarIndexEvidence.Worker(actual.getProperty("worker"),
                    actual.getProperty("domain"), actual.getProperty("incarnation"));
            assertThat(observer.id()).isEqualTo(WORKER);
            var producerIdentity = new LanceScalarIndexEvidence.Worker(producer.id(),
                    producer.identity().getAdmissionDomainId(), producer.identity().getIncarnationId());
            assertThat(observer.incarnationId()).isNotEqualTo(producerIdentity.incarnationId());
            assertThat(observer.admissionDomainId()).isNotEqualTo(producerIdentity.admissionDomainId());
            var observerEndpoint = URI.create(actual.getProperty("endpoint"));
            var exchange = new OrdinaryFileCustodyExchange(id -> null, new NativeWriteCommitTracker(),
                    selected -> {
                        if (!catalog.deployment().equals(selected)) {
                            throw new IllegalArgumentException("Original scalar catalog differs");
                        }
                        return catalog;
                    });
            try (var producerCa = new TestTlsAuthority(directory); var observerCa = new TestTlsAuthority(directory);
                    var producerControl = new OrdinaryFileCustodyTestTransport(producerCa, registry,
                            registration(producerIdentity), exchange);
                    var observerControl = new OrdinaryFileCustodyTestTransport(observerCa, registry,
                            registration(observer), exchange);
                    var producerWorker = new ScalarIndexNativeWorkerFixture()) {
                // Both actual local endpoints are installed on the same existing isolated registry.
                var producerEndpoint = producerWorker.endpoint();
                String producerInventory = CapabilityInventoryCodec.encode(
                        NativeCapabilityLoader.loadInventory().inventory());
                String observerInventory = actual.getProperty("inventory");
                assertThat(CapabilityInventoryCodec.decode(observerInventory).getProtocol())
                        .isEqualTo(CapabilityInventoryCodec.decode(producerInventory).getProtocol());
                assertThat(registry.refreshRegistration(snapshot(registrySource, producerIdentity, producerEndpoint,
                        producerInventory, nativeWorker.resultPort()))).isTrue();
                assertThat(registry.refreshRegistration(snapshot(registrySource, observer, observerEndpoint,
                        observerInventory, Integer.parseInt(actual.getProperty("resultPort"))))).isTrue();
                observerControl.writePeerConfig(observerDirectory.resolve("proof.tmp"));
                Files.move(observerDirectory.resolve("proof.tmp"), observerDirectory.resolve("proof.properties"),
                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                ScalarIndexNativeWorkerFixture.await(observerDirectory.resolve("running"), Duration.ofMinutes(2),
                        child);
                producerWorker.start(producer.id(), producerTasks, deployment.catalogs(),
                        producerControl.reporter(), secret, true, segments, residual);
                var accepted = publish(catalog, proposal, owner, anchors, original, credentials, secret,
                        producerEndpoint, producerIdentity, observerEndpoint, observer, wire);
                assertThat(accepted.reference().version()).isEqualTo(proposal.source().reference().version() + 1);
                assertThat(accepted.table().rows()).isEqualTo(rows.size());
                var reopened = catalog.reopenIssuedIndex(base).orElseThrow();
                assertThat(reopened.firstDispatch()).isFalse();
                var recorded = reopened.request().proposal();
                if (segments == 3 || residual) assertThat(recorded.sdkFragments()).hasSize(segments);
                else assertThat(recorded.segmentCount()).isEqualTo(segments);
                assertThat(recorded.sdkResidual()).isEqualTo(proposal.sdkResidual());
                assertThat(reopened.request().proposal().fingerprint()).isEqualTo(proposal.fingerprint());
                assertThat(reopened.joined()).isPresent();
                var members = new ArrayList<ExactReceipt>();
                catalog.visitAcceptedExactMembers(accepted.reference(), members::add);
                assertThat(members).containsAll(priorData);
                assertThat(members).anyMatch(member -> member.uri().contains("/_indices/"));
                var candidate = reopened.joined().orElseThrow().candidate();
                var directories = candidate.sdkRoster()
                        .map(roster -> roster.segments().stream().map(segment -> "_indices/" + segment.sdkId()).toList())
                        .orElseGet(proposal::segmentDirectories);
                assertThat(directories).hasSize(segments);
                for (String segment : directories) {
                    assertThat(members).anyMatch(member ->
                            member.uri().startsWith(accepted.reference().datasetUri() + "/" + segment + "/"));
                }
                if (segments != 3) {
                    var readOwner = anchors.tryAcquire(UUID.randomUUID().toString(), "coordinator", "instance",
                            Duration.ofMinutes(5)).orElseThrow();
                    var retainedCatalog = sourceAuthority(db, original, readOwner);
                    ScalarIndexSelectedReadQualification.verify(nativeWorker, producerTasks, registry, retainedCatalog,
                            original.descriptor(), accepted, proposal.fieldId(),
                            new ScalarIndexSelectedReadQualification.ReadOwner(anchors, readOwner), secret,
                            rows, segments, residual);
                }
                try (var provider = new S3ObjectStoreAccessorProvider(credentials)) {
                    OrdinaryAcceptedReadQualification.verifyI64(catalog, accepted.reference(), members,
                            original.location(), provider.accessor(original.location().profile()),
                            directory.resolve("index-accepted"), rows);
                    OrdinaryAcceptedReadQualification.verifyI64(catalog, proposal.source().reference(), priorData,
                            original.location(), provider.accessor(original.location().profile()),
                            directory.resolve("index-historical"), rows);
                }
            }
        } finally {
            if (child.isAlive()) {
                Files.createFile(observerDirectory.resolve("stop"));
                if (!child.waitFor(30, TimeUnit.SECONDS)) {
                    child.destroyForcibly();
                    child.waitFor(30, TimeUnit.SECONDS);
                    throw new IllegalStateException("Independent Native observer did not join");
                }
            }
            assertThat(child.exitValue()).isZero();
        }
    }

    private static List<Fragment> originalSdkFragments(LanceScalarIndexProposal proposal,
            JdbcManagedSourceCatalog catalog, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            List<ExactReceipt> data, StaticCredentialsProvider credentials, Path path) throws Exception {
        try (var provider = new S3ObjectStoreAccessorProvider(credentials, Set.of(),
                Set.of(original.location().profile().endpoint()));
                var allocator = new org.apache.arrow.memory.RootAllocator(16 * MIB)) {
            var reference = proposal.source().reference();
            var root = OrdinaryAcceptedReadQualification.reopen(catalog, reference, data, original.location(),
                    provider.accessor(original.location().profile()), path);
            try (var sdk = com.lancedb.lance.Dataset.open(allocator, root.toString(),
                    new com.lancedb.lance.ReadOptions.Builder().setVersion(Math.toIntExact(reference.version()))
                            .build())) {
                var fragments = sdk.getFragments();
                assertThat(fragments).hasSize(3).allMatch(fragment -> fragment.metadata().getNumDeletions() == 0);
                return fragments.stream().map(fragment -> new Fragment(Integer.toUnsignedLong(fragment.getId()),
                        fragment.metadata().getPhysicalRows())).toList();
            }
        }
    }

    private static SourceSnapshot publish(JdbcManagedSourceCatalog catalog, LanceScalarIndexProposal proposal,
            ExecutionAnchor owner, JdbcExecutionAnchorStore anchors,
            LanceOrdinaryFileOwnerIntegrationTest.Original original,
            StaticCredentialsProvider credentials, String secret, URI producerEndpoint,
            LanceScalarIndexEvidence.Worker producer, URI observerEndpoint, LanceScalarIndexEvidence.Worker observer,
            S3VersionedMultipartFixture wire) throws Exception {
        var table = new QualifiedTableName("lake", "db", "docs");
        byte[] authorizationScope = DeferredAuthorizationScopeCodec.encode(
                DeferredAuthorizationScope.raw(table, Set.of("id"), table));
        var binding = CatalogExecutionBindingFactory.from(original.descriptor());
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice").build();
        var identity = ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()).build();
        int first = wire.requests().size();
        try (var provider = new S3ObjectStoreAccessorProvider(credentials, Set.of(), Set.of(wire.endpoint()))) {
            var accepted = ScalarIndexNativeAcceptanceProbe.publish(catalog, proposal, binding, security, identity,
                    owner.expiresAt().minusSeconds(1).toEpochMilli(), () -> {
                        if (!anchors.current(owner.executionId()).orElseThrow().equals(owner)) {
                            throw new IllegalStateException("Original scalar execution changed owner");
                        }
                    }, secret, producerEndpoint, producer, observerEndpoint, observer, authorizationScope,
                    provider.accessor(original.location().profile()), original.location(), 20 * MIB);
            var requests = wire.requests();
            assertThat(requests.subList(first, requests.size()).stream()
                    .filter(request -> request.method().equals("PUT")).count()).isGreaterThanOrEqualTo(3);
            return accepted;
        }
    }

    private static WorkerSnapshot snapshot(WorkerSnapshot installed, LanceScalarIndexEvidence.Worker identity,
            URI endpoint, String inventory, int resultPort) {
        long now = System.currentTimeMillis();
        return new WorkerSnapshot(identity.id(), endpoint.getHost(), endpoint.getPort(), installed.transportPort(),
                installed.protocolVersion(), installed.rackId(), installed.dataLocality(), installed.memoryPressure(),
                installed.cpuUtilization(), 0, installed.availableMemoryBytes(), now, now, resultPort,
                installed.cacheSummary(), inventory, identity.admissionDomainId(),
                identity.incarnationId());
    }

    private static WorkerRegistrationIdentity registration(LanceScalarIndexEvidence.Worker worker) {
        return new WorkerRegistrationIdentity(worker.id(), worker.admissionDomainId(), worker.incarnationId());
    }

    private static Process launchObserver(Path directory, OrdinaryPublicationNativeQualification.Deployment deployment,
            String secret, int segments, boolean residual) throws Exception {
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xms128m", "-Xmx768m", "-XX:MaxDirectMemorySize=256m", "-Dio.netty.maxDirectMemory=0",
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"), ScalarIndexNativeWorkerFixture.class.getName(),
                directory.toString(), WORKER, deployment.origin(), deployment.token(), secret, "scalar",
                Integer.toString(segments), Boolean.toString(residual))
                .redirectErrorStream(true).redirectOutput(directory.resolve("observer.log").toFile()).start();
    }

    private static JdbcManagedSourceCatalog sourceAuthority(DataSource db,
            LanceOrdinaryFileOwnerIntegrationTest.Original original, ExecutionAnchor owner) {
        return new JdbcManagedSourceCatalog(db, original.catalog().deployment(), id -> {
            if (!owner.executionId().equals(id)) throw new IllegalArgumentException("Different original execution");
            return owner;
        }, new JdbcExecutionTransactionFence(),
                new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
    }
}
