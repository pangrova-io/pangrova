package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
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
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceBlobExtentManifestResult;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.scheduler.api.enums.HealthState;

import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Coordinator and loopback wire transport. Native response and provider bytes are test fixtures only. */
class WorkerNativeExtentScalarReadTest {
    @Test
    void actualTypedScalarPagePlanProofAndPhysicalDrainUseOneOriginalQueryOwner() throws Exception {
        exercise(false, false, false);
    }

    @Test
    void lostTypedScalarStandaloneReplyRetainsOriginalPinWithoutProviderFallback() throws Exception {
        exercise(true, false, false);
    }

    @Test
    void lostDirectBlobReplyAfterSuccessfulMetadataScanRetainsSameOriginalPin() throws Exception {
        exercise(false, true, false);
    }

    @Test
    void joinedManifestWithoutActualByteReceiptRetainsFullReservation() throws Exception {
        exercise(false, false, true);
    }

    private static void exercise(boolean loseReply, boolean loseBlobReply, boolean omitMetadataBytes) throws Exception {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/db"), "", Set.of("tenant"), "incarnation", 3);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "media"));
        var source = source(2, "a".repeat(64));
        var scope = new OriginalInputDefinitionScope("query", key.tenant(),
                new QualifiedTableName("lake", "db", "media"));
        var identity = new TableIdentity("LANCE", source.tableId(), source.datasetUri(), "0".repeat(64));
        var data = receipt(source, "data/carrier.lance", 100);
        var proof = LanceBlobMemberProof.newBuilder().setRelativePath("data/carrier.lance").setRole(3)
                .setCreatedVersion(2).setCreatedIntentSha256(ByteString.fromHex(source.membershipId()))
                .setSparseProof(ByteString.copyFrom(new byte[2])).build();
        var held = typed(key, source, proof, data);
        var calls = new ArrayList<String>();
        var closed = new AtomicBoolean();
        var drained = new AtomicBoolean();
        var active = new AtomicInteger();
        var session = session(scope, closed, drained, active);
        var catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class}, (self, method, args) -> {
                    calls.add(method.getName());
                    return switch (method.getName()) {
                        case "retainedExtentTrainingDeclaration" -> {
                            assertThat(args).containsExactly(scope, 2L, identity);
                            yield Optional.of(held);
                        }
                        case "pinOriginalExtent" -> {
                            assertThat(args).containsExactly(scope, SourceRetentionIdentity.from(source));
                            yield held;
                        }
                        case "selectOriginalExtent" -> {
                            assertThat(args).containsExactly(scope, SourceRetentionIdentity.from(source), List.of(proof));
                            yield new SourceExactClosureAuthority.ExtentSelectedMembers(held, List.of(proof), List.of(data));
                        }
                        case "unpinRetainedSnapshot" -> {
                            assertThat(closed.get() && drained.get() && active.get() == 0).isTrue();
                            assertThat(args).containsExactly(key, SourceRetentionIdentity.from(source),
                                    SnapshotPinOwner.forBlobRead(scope.executionId()));
                            yield null;
                        }
                        default -> throw new AssertionError("Unexpected original scalar authority operation " + method.getName());
                    };
                });
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var inventory = exactInventory();
        String fingerprint = Sha256Digests.sha256Hex(inventory.toByteArray());
        var producer = worker("producer", server.getAddress().getPort(), inventory);
        var target = worker("target", server.getAddress().getPort(), inventory);
        var registered = new AtomicReference<>(List.of(producer, target));
        var role = new LanceBlobExtentQualification("d".repeat(64), fingerprint,
                LanceBlobExtentQualification.cohort(source));
        var installed = new AtomicReference<Optional<LanceBlobExtentQualification>>(Optional.of(role));
        var anchor = new ExecutionAnchor(scope.executionId(), "coordinator", "coordinator-incarnation", 1,
                Instant.now(), Instant.now().plusSeconds(120));
        var fencer = new WriteCommitFencer() {
            public ExecutionAnchor currentAnchor(String id) {
                assertThat(id).isEqualTo(scope.executionId());
                return anchor;
            }
            public boolean isCurrent(String id, long token) {
                return id.equals(scope.executionId()) && token == anchor.fencingToken();
            }
        };
        var dependencies = new WorkerNativeDatasetControl.Dependencies(registered::get,
                () -> { throw new AssertionError("No write journal"); }, () -> fencer, () -> 1,
                Optional::empty, Optional::empty, installed::get, worker -> true);
        var commands = java.util.Collections.synchronizedList(new ArrayList<RuntimeCommandType>());
        var serverFailure = new AtomicReference<Throwable>();
        var manifestDeadlines = java.util.Collections.synchronizedList(new ArrayList<Long>());
        var wireCatalog = CatalogExecutionBindingFactory.from(descriptor);
        var accepted = SourceSnapshotCodec.encodeExtent(source, wireCatalog);
        var partition = ScanPartitionDetail.newBuilder().setPartitionId(0).setPhysicalRows(3).setVisibleRows(3)
                .setAcceptedSnapshot(accepted).setManifestSha256(accepted.getManifestSha256())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256()).build();
        server.createContext("/v1/native-dataset/control", exchange -> {
            try {
                var command = RuntimeCommand.parseFrom(exchange.getRequestBody().readAllBytes());
                commands.add(command.getCommandType());
                assertThat(exchange.getRequestMethod()).isEqualTo("POST");
                assertThat(exchange.getRequestHeaders().getFirst("X-Internal-Auth"))
                        .isEqualTo("fixture-internal-credential");
                assertThat(active.get()).isGreaterThan(0);
                if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF) {
                    var request = command.getPayload().unpack(LanceBlobExtentProofRequest.class);
                    assertThat(request.getExtentRoleSha256()).isEqualTo(ByteString.fromHex(role.acceptanceSha256()));
                    assertThat(request.getCurrent().getSnapshot()).isEqualTo(accepted);
                    assertThat(request.getExecutionId()).isEqualTo(scope.executionId());
                    assertThat(request.getExecutionOwner().getFencingToken()).isEqualTo(anchor.fencingToken());
                    var result = LanceBlobExtentProofResult.newBuilder().setSdkJoined(true)
                            .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest());
                    if (request.hasManifestPlan()) {
                        manifestDeadlines.add(request.getDeadlineEpochMs());
                        assertThat(request.getCurrent().hasPack()).isFalse();
                        if (loseReply || (loseBlobReply && request.getManifestPlan().hasStableRowId())) {
                            // Actual HTTP response framing is invalid, not a fabricated successful SDK reply.
                            exchange.sendResponseHeaders(200, 1);
                            exchange.getResponseBody().write(0xff);
                            return;
                        }
                        var scan = DatasetScanPartitionsResult.newBuilder().setVersion(2).setTotalPartitions(1)
                                .setAcceptedSnapshot(accepted).setManifestSha256(accepted.getManifestSha256())
                                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256())
                                .setRetainedManifest(request.getManifestPlan().getManifest()).addPartitions(partition);
                        if (!omitMetadataBytes) scan.setRetainedMetadataReadBytes(source.manifestSize());
                        result.setManifestPlan(LanceBlobExtentManifestResult.newBuilder().setScan(scan)
                                .setSemanticSchemaSha256(held.semanticSchemaSha256()).setBlobFieldName("payload"));
                    } else {
                        assertThat(request.getCurrent().hasPack()).isTrue();
                        assertThat(request.getRelativePath()).isEqualTo(proof.getRelativePath());
                        result.setMember(proof);
                    }
                    reply(exchange, result.build());
                } else {
                    assertThat(command.getCommandType())
                            .isEqualTo(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ);
                    var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
                    assertThat(request.getPhysicalProjectionList()).containsExactly("id");
                    assertThat(SourceSnapshotCodec.encodeExtent(NativeLanceExtentPartitionCodec.requireManifest(request.getManifestPartition()), wireCatalog))
                            .isEqualTo(accepted);
                    reply(exchange, DatasetPlanPartitionReadResult.newBuilder().setSdkJoined(true)
                            .setManifestPartition(request.getManifestPartition()).addPhysicalProjection("id")
                            .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath(proof.getRelativePath())
                                    .setExpectedSizeBytes(100)).build());
                }
            } catch (Throwable failure) {
                serverFailure.compareAndSet(null, failure);
                exchange.sendResponseHeaders(500, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (var client = new NativeDatasetControlClient("fixture-internal-credential")) {
            var control = new WorkerNativeDatasetControl(descriptor, dependencies, client, catalog);
            var wrongTenant = new SourceTableKey("other-tenant", key.table());
            assertThatThrownBy(() -> control.scanOriginalExtentPartitions(
                    session, wrongTenant, source, OptionalLong.empty(), 1, SplitPlanningBudget.standard()))
                    .isInstanceOf(SecurityException.class);
            assertThat(calls).isEmpty();
            assertThat(commands).isEmpty();
            var expired = new SplitPlanningBudget(System.nanoTime() - 1, 100);
            long expiredBytes = expired.encodedMetadata().remainingBytes();
            assertThatThrownBy(() -> control.scanOriginalExtentPartitions(
                    session, key, source, OptionalLong.empty(), 1, expired)).isInstanceOf(RuntimeException.class);
            assertThat(expired.encodedMetadata().remainingBytes()).isEqualTo(expiredBytes);
            assertThat(calls).isEmpty();
            assertThat(commands).isEmpty();
            long planningDeadline = System.currentTimeMillis() + 5_000;
            var metadataBudget = new SplitPlanningBudget(
                    System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5), 100);
            long initialBytes = metadataBudget.encodedMetadata().remainingBytes();
            if (loseReply) {
                assertThatThrownBy(() -> control.scanOriginalExtentPartitions(
                        session, key, source, OptionalLong.empty(), 1, metadataBudget))
                        .isInstanceOf(RuntimeException.class);
                assertThat(metadataBudget.encodedMetadata().remainingBytes()).isEqualTo(initialBytes - 8 * 1024 * 1024);
            } else {
                var page = control.scanOriginalExtentPartitions(session, key, source, OptionalLong.empty(),
                        1, metadataBudget);
                long consumed = omitMetadataBytes ? 8 * 1024 * 1024 : source.manifestSize();
                assertThat(metadataBudget.encodedMetadata().remainingBytes()).isEqualTo(initialBytes - consumed);
                assertThat(page.partitions()).hasSize(1);
                assertThat(page.partitions().get(0).id()).isZero();
                if (loseBlobReply) {
                    assertThatThrownBy(() -> control.readOriginalExtentBlobWindow(session, key, source,
                            new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow(
                                    "payload", 0, 0, 1), identity)).isInstanceOf(RuntimeException.class);
                } else {
                    // Exact original LanceDataSplit.toDataSplit identity and zero physical byte range.
                    var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                            "lance", "lake.db.media", "2", source.tableId() + ":2:0", source.datasetUri(), 0, 0,
                            Map.of(), FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                                    .setScanPartition(partition.toBuilder().clearVisibleRows()).build()))
                            .toBuilder().setCatalog(wireCatalog).build();
                    String splitId = split.getSplitId();
                    var selected = control.planReadSplit(session, split, projection(), ReadPlanningLimits.standard());
                    assertThat(selected.getSplitId()).isEqualTo(splitId);
                    var exact = NativeLanceExtentPartitionCodec.requireSelected(selected.getFileDetail().getScanPartition());
                    assertThat(exact.objects()).containsExactly(data);
                    var desired = new RetainedReadWorker(target.workerId(), target.workerExecutionIdentity().admissionDomainId(),
                            target.workerExecutionIdentity().incarnationId(), fingerprint);
                    assertThat(control.supportsOriginalExtentPartitionWorker(selected, desired)).isTrue();
                    installed.set(Optional.empty());
                    assertThat(control.supportsOriginalExtentPartitionWorker(selected, desired)).isFalse();
                    assertThat(commands).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF,
                            RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ,
                            RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF);
                }
            }
            assertThat(serverFailure.get()).isNull();
            // Planning page must carry a shorter monotonic planning-derived bound, not the full query lease.
            assertThat(manifestDeadlines.get(0)).isLessThanOrEqualTo(planningDeadline + 50);
            if (loseBlobReply) {
                // Direct Blob observation keeps the original execution-owner deadline.
                assertThat(manifestDeadlines.get(1)).isGreaterThan(manifestDeadlines.get(0));
            }
            assertThat(calls).doesNotContain("unpinRetainedSnapshot");
            var owner = session.getQueryAuthority().orElseThrow();
            assertThatThrownBy(() -> dependencies.cleanupRetainedReads(owner, source.deployment()))
                    .isInstanceOf(IllegalStateException.class);
            closed.set(true);
            assertThatThrownBy(() -> dependencies.cleanupRetainedReads(owner, source.deployment()))
                    .isInstanceOf(IllegalStateException.class);
            drained.set(true);
            dependencies.cleanupRetainedReads(owner, source.deployment());
            dependencies.cleanupRetainedReads(owner, source.deployment());
            if (loseReply) {
                assertThat(commands).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF);
                assertThat(calls).containsExactly("retainedExtentTrainingDeclaration", "pinOriginalExtent");
            } else if (loseBlobReply) {
                assertThat(commands).containsExactly(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF,
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF);
                assertThat(calls).containsExactly("retainedExtentTrainingDeclaration", "pinOriginalExtent",
                        "retainedExtentTrainingDeclaration", "pinOriginalExtent");
            } else {
                assertThat(calls).containsExactly("retainedExtentTrainingDeclaration", "pinOriginalExtent",
                        "retainedExtentTrainingDeclaration", "pinOriginalExtent", "selectOriginalExtent",
                        "unpinRetainedSnapshot");
            }
        } finally {
            server.stop(0);
        }
    }

    private static void reply(com.sun.net.httpserver.HttpExchange exchange, com.google.protobuf.Message result)
            throws java.io.IOException {
        var raw = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result)).build().toByteArray();
        exchange.sendResponseHeaders(200, raw.length);
        exchange.getResponseBody().write(raw);
    }

    private static NativeDatasetReadPlanCodec.PhysicalProjection projection() {
        var i64 = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("id")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(i64));
        var read = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                .setBaseSchema(schema).setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "db", "media")))).build();
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(read).addNames("id"))).build();
        return NativeDatasetReadPlanCodec.physicalProjection(plan);
    }

    private static ConnectorSession session(OriginalInputDefinitionScope scope, AtomicBoolean closed,
            AtomicBoolean drained, AtomicInteger active) {
        var owner = (ConnectorMetadataScope) Proxy.newProxyInstance(ConnectorMetadataScope.class.getClassLoader(),
                new Class<?>[] {ConnectorMetadataScope.class}, (self, method, args) -> switch (method.getName()) {
                    case "queryId" -> scope.executionId();
                    case "isClosed" -> closed.get();
                    case "originalInputDefinition" -> Optional.of(scope);
                    case "requireDrained" -> {
                        if (!drained.get() || active.get() != 0) throw new IllegalStateException("Tasks are active");
                        yield null;
                    }
                    case "enterOperation" -> {
                        if (closed.get()) throw new IllegalStateException("Closed");
                        active.incrementAndGet();
                        yield (ConnectorQueryOperation) active::decrementAndGet;
                    }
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

    private static SourceExactClosureAuthority.ExtentReadSnapshot typed(SourceTableKey key,
            AcceptedSourceSnapshot source, LanceBlobMemberProof proof, ExactReceipt data) {
        byte[] zeros = new byte[32];
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(source.version()).setRows(3)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(source)))
                .setPublicationIntentSha256(ByteString.fromHex(source.membershipId())).setDataObjects(1)
                .setDataBytes(100).setBlobFieldId(0).setRowRootSha256(ByteString.copyFrom(zeros))
                .setMemberRootSha256(ByteString.copyFrom(oneMemberRoot(source, proof, data))).setPackIndexSha256(ByteString.copyFrom(zeros))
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
        return new WorkerInfo(id, "127.0.0.1", port, port + 100, 0,
                HealthState.ACTIVE, MemoryPressure.NONE, 0.0, 0, 1024L * 1024 * 1024, Instant.now(), 1.0,
                null, 2, null, List.of(), null, inventory, port + 200,
                TestWorkerInfoBuilder.executionIdentity(id),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment("NATIVE", null));
    }

    // Independent one-leaf sparse tree; no production verifier is used to manufacture expected membership.
    private static byte[] oneMemberRoot(AcceptedSourceSnapshot source, LanceBlobMemberProof proof, ExactReceipt exact) {
        var stable = LanceBlobExtentProfile.sourceScope(source);
        byte[] name = proof.getRelativePath().getBytes(StandardCharsets.UTF_8);
        byte[] key = hash(domain("member-key"), stable, ByteBuffer.allocate(4).putInt(name.length).array(), name);
        var wire = LanceReadObjectReceipt.newBuilder().setRelativePath(proof.getRelativePath())
                .setRevision(ObjectRevisionCodec.encode(exact.revision())).setContentSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(ByteString.fromHex(exact.sha256()))).build();
        byte[] node = hash(domain("member-leaf"), key, new byte[]{3}, number(2),
                proof.getCreatedIntentSha256().toByteArray(), number(100), hash(wire.toByteArray()));
        byte[] empty = hash(domain("member-empty"));
        for (int depth = 255; depth >= 0; depth--) {
            boolean right = (key[depth / 8] & (128 >>> (depth % 8))) != 0;
            node = right ? branch(depth, empty, node) : branch(depth, node, empty);
            empty = branch(depth, empty, empty);
        }
        return hash(domain("member-root"), stable, number(source.version()),
                ByteString.fromHex(source.membershipId()).toByteArray(), number(1), number(100), node);
    }

    private static byte[] branch(int depth, byte[] left, byte[] right) {
        return hash(domain("member-node"), ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
    }

    private static byte[] number(long value) { return ByteBuffer.allocate(8).putLong(value).array(); }

    private static byte[] domain(String value) {
        return ("pangrova.lance.managed-blob." + value + ".candidate.v1\0").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hash(byte[]... values) {
        MessageDigest digest = Sha256Digests.sha256();
        for (byte[] value : values) digest.update(value);
        return digest.digest();
    }
}
