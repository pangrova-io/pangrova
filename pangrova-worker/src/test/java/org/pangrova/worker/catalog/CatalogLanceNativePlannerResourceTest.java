package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.RootMemoryPool;

import java.util.HexFormat;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogLanceNativePlannerResourceTest {
    private static final long MIB = 1024L * 1024;
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String ENDPOINT = "https://s3.example.invalid";
    private static final String SCHEMA = "b".repeat(64);
    private static final String MEMBER = "c".repeat(64);
    private static final String MANIFEST = "d".repeat(64);

    @Test
    void recordedContributorUsesFixedNetworkByteLayout() {
        var original = new LanceCompactionAuthority.StageSource.BTreeContributor(
                UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"), 0x01020304, "ab".repeat(32));
        var wire = original.nativeEvidence();
        assertThat(wire).containsExactly(HexFormat.of().parseHex(
                "00112233445566778899aabbccddeeff01020304" + "ab".repeat(32)));
    }

    @Test
    void originalSdkPlannerBorrowsAndReleasesActualExistingWorkerPoolsBeforeNativeEntry() {
        var fixture = sourceFixture();
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                64, 64, 8 * MIB, Float.floatToRawIntBits(0.1F));
        var node = new RootMemoryPool("root", 64 * MIB).createNodePool("worker", 48 * MIB);
        var arbiter = new MemoryArbitrator(64 * MIB, 0);
        var planner = CatalogLanceNativePlanner.open(fixture.request(), fixture.source(), profile,
                fixture.storage(), node, arbiter);
        try (planner) {
            assertThat(node.getUsedBytes()).isEqualTo(profile.nativeBytes());
            assertThat(arbiter.getUsedMemory()).isEqualTo(profile.nativeBytes());
        }
        planner.close();
        assertThat(node.getUsedBytes()).isZero();
        assertThat(arbiter.getUsedMemory()).isZero();
    }

    @Test
    void normalPlanRetirementKeepsActualMemoryAndSharedDependenciesUntilWholeOperationJoins() throws Exception {
        var fixture = sourceFixture();
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                64, 64, 8 * MIB, Float.floatToRawIntBits(0.1F));
        var node = new RootMemoryPool("root", 64 * MIB).createNodePool("worker", 48 * MIB);
        var arbiter = new MemoryArbitrator(64 * MIB, 0);
        var planner = CatalogLanceNativePlanner.open(fixture.request(), fixture.source(), profile,
                fixture.storage(), node, arbiter);
        var entered = new CountDownLatch(1);
        var join = new CountDownLatch(1);
        List<String> closed = new ArrayList<>();
        var lifetime = new CatalogLancePlanningResources.Lifetime(planner::cancel, () -> {
            planner.close();
            closed.add("native");
        }, () -> closed.add("service"), () -> closed.add("declaration"));
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            var operation = executor.submit(() -> lifetime.run(() -> {
                entered.countDown();
                try {
                    if (!join.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Fixture plan did not join");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return "ordinary plan";
            }));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(lifetime::close).isInstanceOf(IllegalStateException.class);
            assertThat(closed).isEmpty();
            assertThat(node.getUsedBytes()).isEqualTo(profile.nativeBytes());
            assertThat(arbiter.getUsedMemory()).isEqualTo(profile.nativeBytes());
            join.countDown();
            assertThatThrownBy(() -> operation.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IllegalStateException.class);
            lifetime.close();
            lifetime.close();
            assertThat(closed).containsExactly("native", "service", "declaration");
            assertThat(node.getUsedBytes()).isZero();
            assertThat(arbiter.getUsedMemory()).isZero();
        } finally {
            join.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            lifetime.close();
        }
    }

    @Test
    void ordinaryRetirementRetriesUnjoinedNativeBeforeClosingSharedDependencies() {
        var attempts = new AtomicInteger();
        List<String> released = new ArrayList<>();
        var lifetime = new CatalogLancePlanningResources.Lifetime(() -> {}, () -> {
            if (attempts.incrementAndGet() == 1) throw new IllegalStateException("Native still joining");
            released.add("native");
        }, () -> released.add("service"), () -> released.add("declaration"));
        assertThatThrownBy(lifetime::close).isInstanceOf(IllegalStateException.class);
        assertThat(released).isEmpty();
        lifetime.close();
        lifetime.close();
        assertThat(released).containsExactly("native", "service", "declaration");
        assertThat(attempts).hasValue(2);
    }

    @Test
    void reopenedCoordinatorPlanningNeedsTheSameExactSourceAndTaskSeal() {
        var original = sourceFixture();
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                64, 64, 8 * MIB, Float.floatToRawIntBits(0.1F));
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var seal = TaskAdmissionSealRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder()
                .setQueryOrJobId(original.request().run().runId().toString())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("original"))
                .setWorkerExecutionIdentity(worker.toProto())).setDeadlineEpochMs(200).build();
        var issued = new CatalogLanceRecordedPlanningOwner.Issued(
                original.request(), original.source(), profile, seal, () -> {});
        var reopened = sourceFixture().source();
        assertThat(CatalogLanceRecordedPlanningOwner.requireSamePlanningSource(issued,
                new CatalogLanceRecordedPlanningOwner.Issued(original.request(), reopened, profile, seal, () -> {})))
                .isSameAs(reopened);
        var changed = sourceFixture("new-version").source();
        assertThatThrownBy(() -> CatalogLanceRecordedPlanningOwner.requireSamePlanningSource(issued,
                new CatalogLanceRecordedPlanningOwner.Issued(original.request(), changed, profile, seal, () -> {})))
                .hasMessageContaining("different original Lance planning source");
        var differentSeal = seal.toBuilder().setDeadlineEpochMs(201).build();
        assertThatThrownBy(() -> CatalogLanceRecordedPlanningOwner.requireSamePlanningSource(issued,
                new CatalogLanceRecordedPlanningOwner.Issued(
                        original.request(), reopened, profile, differentSeal, () -> {})))
                .hasMessageContaining("different original Lance planning source");
    }

    private record Fixture(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource source,
            ObjectStoreExecutionBinding storage) {}

    /** Positive metadata-only receipt fixture; never opens or claims a cloud provider or Native SDK. */
    private static Fixture sourceFixture() {
        return sourceFixture("version");
    }

    private static Fixture sourceFixture(String dataVersion) {
        String scope = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                ENDPOINT, "us-east-1", Map.of(), Map.of("path-style-access", "true")).revisionScopeSha256();
        var deployment = new SourceCatalogDeployment("source", "instance", 1);
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var storage = ObjectStoreExecutionBinding.newBuilder().setCatalog(binding).setTenantId("tenant")
                .setWarehouseUri("s3://bucket/warehouse").setS3(S3ExecutionSettings.newBuilder()
                        .setEndpoint(ENDPOINT).setRegion("us-east-1").setPathStyleAccess(true).setTlsEnabled(true)
                        .setAccessKey("synthetic-fixture").setSecretKey("synthetic-fixture")).build();
        var version = LanceCompactionAuthority.version("table-id", 4, 5);
        var request = new CompactionPlanningRequest(new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(),
                "owner", 1, version.token()), new SourceTableKey("tenant", new SchemaTableName("schema", "table")),
                new TableIdentity("LANCE", "table-id", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 8 * MIB, 32 * MIB, 8, 8 * MIB), binding,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(),
                System.currentTimeMillis() + 30_000);
        var source = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, ROOT, 4,
                "_pangrova/prepared/" + MEMBER + ".manifest", HexFormat.of().parseHex(MANIFEST),
                HexFormat.of().parseHex(SCHEMA), 256, "V2", MEMBER, 1, scope);
        var route = new CatalogObjectMembership.Scope(scope, ROOT);
        var manifest = receipt(scope, source.manifestRelativePath(), 256, MANIFEST);
        var data = List.of(new CatalogObjectMembership.ExactReceipt(ROOT + "/data/a.lance",
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/data/a.lance",
                        dataVersion, 569), "e".repeat(64)));
        var seal = CatalogObjectMembership.verifyExact(route, data.stream()
                .map(v -> new CatalogObjectMembership.Required(v.uri(), v.revision().sizeBytes())).iterator(),
                data.iterator());
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(source), manifest,
                data.size(), seal.digest(route));
        return new Fixture(request, LanceCompactionAuthority.StageSource.complete(source, request, closure, data),
                storage);
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String scope, String relative,
            long bytes, String digest) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + relative,
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/" + relative,
                        "version", bytes), digest);
    }
}
