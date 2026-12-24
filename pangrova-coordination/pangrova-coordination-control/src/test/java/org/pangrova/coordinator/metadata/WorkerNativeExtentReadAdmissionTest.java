package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.scheduler.api.enums.HealthState;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Coordinator control implementation and original owner fixture; no provider/Native execution claim. */
class WorkerNativeExtentReadAdmissionTest {
    @Test
    void actualWorkerOverridePreservesLegacyAndIntersectsOnlyTheCurrentSignedExtentWorker() {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/db"), "", Set.of("tenant"), "incarnation", 3);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "media"));
        var source = source(2, "a".repeat(64));
        var legacy = source(1, "b".repeat(64));
        var scope = new OriginalInputDefinitionScope("query", key.tenant(),
                new QualifiedTableName("lake", "db", "media"));
        var owner = SnapshotPinOwner.forTrainingDataset("c".repeat(64));
        var identity = new TableIdentity("LANCE", source.tableId(), source.datasetUri(), "0".repeat(64));
        var held = typed(key, source);
        var calls = new ArrayList<String>();
        var catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class}, (self, method, args) -> {
                    calls.add(method.getName());
                    return switch (method.getName()) {
                        case "retainedBlobProfile" -> {
                            assertThat(args[0]).isEqualTo(scope);
                            assertThat(args[2]).isEqualTo(owner);
                            yield args[1].equals(SourceRetentionIdentity.from(legacy))
                                    ? AcceptedSourceClosure.Profile.LEGACY : AcceptedSourceClosure.Profile.EXTENT_PACK;
                        }
                        case "retainedExtentTrainingDeclaration" -> {
                            assertThat(args[0]).isEqualTo(scope);
                            assertThat(args[2]).isEqualTo(identity);
                            if (args[1].equals(1L)) yield Optional.empty();
                            assertThat(args[1]).isEqualTo(2L);
                            yield Optional.of(held);
                        }
                        case "pinOriginalExtent" -> {
                            assertThat(args).containsExactly(scope, SourceRetentionIdentity.from(source));
                            // Deliberately inconsistent internal metadata before there is any Worker RPC.
                            yield typed(key, source(3, "9".repeat(64)));
                        }
                        case "unpinRetainedSnapshot" -> {
                            assertThat(args).containsExactly(key, SourceRetentionIdentity.from(source),
                                    SnapshotPinOwner.forBlobRead(scope.executionId()));
                            yield null;
                        }
                        default -> throw new AssertionError("Metadata admission must not pin or read: " + method.getName());
                    };
                });
        var closed = new AtomicBoolean();
        var exits = new AtomicInteger();
        var session = session(scope, closed, exits);
        var inventory = exactInventory();
        String fingerprint = Sha256Digests.sha256Hex(inventory.toByteArray());
        var producer = worker("producer", 8080, inventory);
        var target = worker("target", 8081, inventory);
        var registered = new AtomicReference<>(List.of(producer, target));
        var role = new LanceBlobExtentQualification("d".repeat(64), fingerprint,
                LanceBlobExtentQualification.cohort(source));
        var installed = new AtomicReference<Optional<LanceBlobExtentQualification>>(Optional.of(role));
        var dependencies = new WorkerNativeDatasetControl.Dependencies(registered::get,
                () -> { throw new AssertionError("No journal"); }, () -> { throw new AssertionError("No task owner"); },
                () -> { throw new AssertionError("No control allocation"); }, Optional::empty, Optional::empty,
                installed::get, worker -> true);
        try (var client = new NativeDatasetControlClient("unused-test-credential")) {
            var control = new WorkerNativeDatasetControl(descriptor, dependencies, client, catalog);
            assertThat(control.retainedBlobProfile(session, key, legacy, identity, owner))
                    .isEqualTo(AcceptedSourceClosure.Profile.LEGACY);
            assertThat(control.retainedBlobProfile(session, key, source, identity, owner))
                    .isEqualTo(AcceptedSourceClosure.Profile.EXTENT_PACK);
            assertThat(control.originalRetainedBlobProfile(session, key, legacy, identity))
                    .isEqualTo(AcceptedSourceClosure.Profile.LEGACY);
            assertThat(control.originalRetainedBlobProfile(session, key, source, identity))
                    .isEqualTo(AcceptedSourceClosure.Profile.EXTENT_PACK);
            var desired = new RetainedReadWorker(target.workerId(), target.workerExecutionIdentity().admissionDomainId(),
                    target.workerExecutionIdentity().incarnationId(), fingerprint);
            assertThat(control.retainedExtentDeclarationWorker(session, key, source, identity, Optional.of(desired)))
                    .contains(desired);
            control.requireCurrentRetainedExtentBlobResult(source, desired, ByteString.fromHex(role.acceptanceSha256()));
            int beforePin = calls.size();
            assertThatThrownBy(() -> control.planRetainedExtentBlobResult(session, key, source,
                    new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("payload", 0, 0, 1),
                    identity, desired, ByteString.copyFrom(new byte[32]), owner))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted publication");
            assertThat(calls.subList(beforePin, calls.size()))
                    .containsExactly("retainedBlobProfile", "pinOriginalExtent");
            int beforeDirect = calls.size();
            assertThatThrownBy(() -> control.readOriginalExtentBlobWindow(session, key, source,
                    new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("payload", 0, 0, 1),
                    identity)).isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted publication");
            assertThat(calls.subList(beforeDirect, calls.size()))
                    .containsExactly("retainedExtentTrainingDeclaration", "pinOriginalExtent");
            assertThatThrownBy(() -> control.requireCurrentRetainedExtentBlobResult(
                    source, desired, ByteString.fromHex("e".repeat(64)))).isInstanceOf(RuntimeException.class);
            registered.set(List.of(producer));
            assertThatThrownBy(() -> control.retainedExtentDeclarationWorker(
                    session, key, source, identity, Optional.of(desired))).isInstanceOf(RuntimeException.class);
            registered.set(List.of(producer, target));
            installed.set(Optional.empty());
            assertThatThrownBy(() -> control.retainedExtentDeclarationWorker(
                    session, key, source, identity, Optional.of(desired))).isInstanceOf(RuntimeException.class);
            closed.set(true);
            assertThatThrownBy(() -> control.retainedBlobProfile(session, key, legacy, identity, owner))
                    .isInstanceOf(SecurityException.class);
            assertThat(calls).containsOnly("retainedBlobProfile", "retainedExtentTrainingDeclaration",
                    "pinOriginalExtent");
            var query = session.getQueryAuthority().orElseThrow();
            dependencies.cleanupRetainedReads(query, source.deployment());
            dependencies.cleanupRetainedReads(query, source.deployment());
            assertThat(calls.stream().filter("unpinRetainedSnapshot"::equals).count()).isOne();
            assertThat(exits).hasValue(11);
        }
    }

    private static ConnectorSession session(OriginalInputDefinitionScope scope, AtomicBoolean closed, AtomicInteger exits) {
        var owner = (ConnectorMetadataScope) Proxy.newProxyInstance(ConnectorMetadataScope.class.getClassLoader(),
                new Class<?>[] {ConnectorMetadataScope.class}, (self, method, args) -> switch (method.getName()) {
                    case "queryId" -> scope.executionId();
                    case "isClosed" -> closed.get();
                    case "originalInputDefinition" -> Optional.of(scope);
                    case "requireDrained" -> {
                        if (!closed.get()) throw new IllegalStateException("Original Query is still live");
                        yield null;
                    }
                    case "enterOperation" -> (ConnectorQueryOperation) exits::incrementAndGet;
                    default -> throw new AssertionError(method.getName());
                });
        return new ConnectorSession() {
            public String getUser() { return "reader"; }
            public Optional<String> getCatalog() { return Optional.of("lake"); }
            public Optional<String> getSchema() { return Optional.of("db"); }
            public java.util.Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
    }

    private static AcceptedSourceSnapshot source(long version, String id) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, "s3://bucket/db/table", version, "_pangrova/prepared/" + id + ".manifest",
                new byte[32], new byte[32], 10, "V2", id, 3, "f".repeat(64));
    }

    private static SourceExactClosureAuthority.ExtentReadSnapshot typed(SourceTableKey key, AcceptedSourceSnapshot source) {
        byte[] zeros = new byte[32];
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(source.version()).setRows(3)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(source)))
                .setPublicationIntentSha256(ByteString.fromHex(source.membershipId())).setDataObjects(1)
                .setDataBytes(100).setBlobFieldId(0).setRowRootSha256(ByteString.copyFrom(zeros))
                .setMemberRootSha256(ByteString.copyFrom(zeros)).setPackIndexSha256(ByteString.copyFrom(zeros))
                .setPackIndexBytes(12).setPackBytes(100).setPackSha256(ByteString.copyFrom(zeros)).build();
        String pack = "_pangrova/blob-extents/" + source.membershipId() + "/" + "0".repeat(64) + ".bin";
        var manifest = receipt(source, source.manifestRelativePath(), 10);
        var closure = AcceptedSourceClosure.extentPack(source, manifest, root, receipt(source, pack, 100));
        var table = new SourceTableState(key, source.tableId(), source.datasetUri(), 1, 3, source.version(),
                3, zeros, new byte[]{1});
        return new SourceExactClosureAuthority.ExtentReadSnapshot(new SourceSnapshot(table, source), closure,
                ByteString.copyFrom(zeros));
    }

    private static ExactReceipt receipt(AcceptedSourceSnapshot source, String path, long size) {
        return new ExactReceipt(source.datasetUri() + "/" + path,
                new ExactObjectRevision(StorageType.S3, source.exactRevisionScopeSha256(),
                        "db/table/" + path, "v1", size), "0".repeat(64));
    }

    private static CapabilityInventory exactInventory() {
        var original = TestWorkerInfoBuilder.canonicalInventory();
        var candidate = original.toBuilder();
        var overlay = org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef();
        if (original.getCapabilitiesList().stream().noneMatch(descriptor ->
                org.pangrova.protocol.capability.CapabilityIdentities.matches(descriptor.getRef(), overlay))) {
            candidate.addCapabilities(org.pangrova.protocol.v2.CapabilityDescriptor.newBuilder()
                    .setRef(overlay.toBuilder().setImplementationBuildId("native-test"))
                    .setKind(org.pangrova.protocol.v2.CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                    .setPlacement(org.pangrova.protocol.v2.ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                    .addExecutionModes(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_BATCH)
                    .setRequiredPrivilege("SELECT")
                    .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                            .setMaxInputBytes(1024 * 1024).setMaxOutputBytes(1024 * 1024))
                    .addSupportedArtifactFormats(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                            .generatedValuesArtifactFormat().toBuilder().setWriterBuildId("native-test")));
        }
        return candidate.setImmutableArtifactCacheCapacityBytes(1024 * 1024).build();
    }

    private static WorkerInfo worker(String id, int port, CapabilityInventory inventory) {
        return new WorkerInfo(id, "worker.example.test", port, port + 100, 0,
                HealthState.ACTIVE, MemoryPressure.NONE, 0.0, 0, 1024L * 1024 * 1024, Instant.now(), 1.0,
                null, 2, null, List.of(), null, inventory, port + 200,
                TestWorkerInfoBuilder.executionIdentity(id),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment("NATIVE", null));
    }
}
