package org.pangrova.coordinator.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RetainedBlobReadContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedSourceTaskReadSetTest {
    @Test
    void directRetainedBlobWithoutSplitsKeepsTheOriginalVersionInTheIssuanceJournal() {
        var request = retainedBlob();
        var retained = CoordinatorTaskTracker.managedSourceReads(request);
        var source = RetainedBlobReadContract.requireSelection(
                RetainedBlobReadContract.directLeaf(request).orElseThrow());
        assertThat(request.getSplitsCount()).isZero();
        assertThat(retained.attemptSha256()).isEqualTo(Sha256Digests.sha256Hex(request.getAttempt().toByteArray()));
        assertThat(retained.memberships()).containsExactly(
                org.pangrova.query.api.journal.ManagedSourceReadSet.Membership.from(source));
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder()
                .setSecurity(request.getSecurity().toBuilder().setTenantId("other")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder()
                .setResourceGrant(request.getResourceGrant().toBuilder().setObjectStoreReadBytes(32)).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest retainedBlob() {
        String scope = "b".repeat(64);
        String membership = "a".repeat(64);
        String root = "s3://bucket/warehouse";
        String manifestPath = "_pangrova/prepared/" + membership + ".manifest";
        String descriptorPath = "data/descriptor.lance";
        var content = ProtocolChecksums.sha256(new byte[]{12});
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1).setConfigurationFingerprint(content)
                .build();
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 1),
                "tenant", "table", 1, root, 1, manifestPath, content.getDigest().toByteArray(),
                content.getDigest().toByteArray(), 128, "V2", membership, 1, scope);
        var originalScope = new CatalogObjectMembership.Scope(scope, root);
        var data = new CatalogObjectMembership.Receipt(scope, root + "/" + descriptorPath, "descriptor-v1", 8,
                java.util.HexFormat.of().formatHex(content.getDigest().toByteArray()));
        String selectedDigest = CatalogObjectMembership.retained(originalScope,
                java.util.List.of(data).iterator()).digest(originalScope);
        var digest = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(java.util.HexFormat.of().parseHex(selectedDigest))).build();
        var selection = org.pangrova.protocol.v2.LanceBlobSelection.newBuilder()
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(source, binding))
                .setManifest(receipt(scope, manifestPath, "manifest-v1", 128, content))
                .addDescriptorObjects(receipt(scope, descriptorPath, "descriptor-v1", 8, content))
                .setCompleteDataObjects(1).setSemanticSchemaSha256(content)
                .setSelectedMembershipSha256(digest).setCompleteMembershipSha256(digest)
                .setFieldName("payload").setMetadataBudgetBytes(4096).setDecodedByteBudget(8192)
                .setObjectReadBudgetBytes(65536).build();
        var read = org.pangrova.protocol.v2.RetainedBlobReadDetail.newBuilder().setPlanNodeId("blob")
                .setSelection(selection).setDatasetManifestSha256(content.getDigest())
                .setOutputSchema(RetainedBlobReadContract.outputSchema())
                .setOriginalPlan(org.pangrova.protocol.v2.LanceBlobPlanResult.newBuilder()
                        .setIsNull(true).setSdkJoined(true).setFieldName("payload")
                        .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))).build();
        var plan = RetainedBlobReadContract.plan(read).toByteString();
        return TaskRequest.newBuilder()
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                        .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                        .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId("coordinator").setOwnerIncarnation("process").setFencingToken(1))
                        .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId("90bbde45-e0d8-4f69-a88b-5658f136cecc")
                                .setIncarnationId("a11dd062-4054-42a7-9779-ed12508bf42d")))
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1).setNativeMemoryBytes(16 * 1024 * 1024)
                        .setShuffleBufferBytes(128 * 1024).setObjectStoreReadBytes(65536))
                .setProtocol(CanonicalProtocolIdentity.current())
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ)
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setDeadlineEpochMs(1000).setSubstraitPlan(plan)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan.toByteArray())).build();
    }

    private static org.pangrova.protocol.v2.LanceReadObjectReceipt receipt(
            String scope, String path, String version, long bytes, Checksum content) {
        return org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder().setRelativePath(path)
                .setContentSha256(content).setRevision(org.pangrova.protocol.v2.ExactObjectRevisionRef.newBuilder()
                        .setProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_S3)
                        .setScopeSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(scope)))
                        .setObjectKey("warehouse/" + path).setVersionId(version).setSizeBytes(bytes)).build();
    }

    @Test
    void exactNetworkSplitEvidenceDeduplicatesMembershipAndRejectsDifferentTenantOrManifest() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        String member = "a".repeat(64);
        var reference = SourceSnapshotCodec.encode(new AcceptedSourceSnapshot(
                new SourceCatalogDeployment("catalog", "incarnation", 1), "tenant", "table", 1,
                "/tmp/dataset", 1, "_pangrova/prepared/" + member + ".manifest",
                new byte[32], new byte[32], 1024, "V2", member, 1), catalog);
        var split = DataSplit.newBuilder().setCatalog(catalog).setSplitId("first").setFileDetail(
                FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference))).build();
        var request = TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task"))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant"))
                .addSplits(split).addSplits(split.toBuilder().setSplitId("second")).build();
        var actual = CoordinatorTaskTracker.managedSourceReads(request);
        assertThat(actual.memberships()).hasSize(1);
        assertThat(actual.memberships().get(0).fingerprint()).isEqualTo(member);
        assertThat(actual.attemptSha256()).isEqualTo(Sha256Digests.sha256Hex(request.getAttempt().toByteArray()));
        assertThat(CoordinatorTaskTracker.managedSourceReads(request.toBuilder().clearSplits().build())).isNull();
        var write = TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder().setOutputBinding(
                WriteOutputBinding.newBuilder().setLance(
                        LanceWriteBinding.newBuilder().setCatalog(catalog).setBaseSnapshot(reference))));
        var writeOnly = request.toBuilder().clearSplits().setExecutionOptions(write).build();
        assertThat(CoordinatorTaskTracker.managedSourceReads(writeOnly).memberships()).containsExactly(
                actual.memberships().get(0));
        assertThat(CoordinatorTaskTracker.managedSourceReads(request.toBuilder().setExecutionOptions(write).build())
                .memberships()).containsExactly(actual.memberships().get(0));
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder()
                .setSecurity(SecurityContext.newBuilder().setTenantId("other")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var altered = reference.toBuilder().setManifestSha256(reference.getManifestSha256().toBuilder()
                .setDigest(ByteString.copyFrom(new byte[]{1, 2}))).build();
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder().addSplits(
                split.toBuilder().setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setAcceptedSnapshot(altered)))).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void typedOriginalAppendKeepsAcceptedBaseAndRejectsOtherWriteContracts() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var sha = ProtocolChecksums.sha256(new byte[]{2});
        String member = "a".repeat(64);
        for (var provider : java.util.List.of("s3", "oss")) {
            var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 1),
                    "tenant", "table", 1, provider + "://bucket/warehouse", 2,
                    "_pangrova/prepared/" + member + ".manifest", sha.getDigest().toByteArray(),
                    sha.getDigest().toByteArray(), 1024, "V2", member, 1, "b".repeat(64));
            var typed = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(source.datasetUri())
                    .setExpectedReadVersion(2).setSchemaFenceSha256(sha)
                    .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                    .setBaseSnapshot(SourceSnapshotCodec.encodeExtent(source, catalog))
                    .setOriginalInputAllocation(
                            org.pangrova.protocol.v2.OriginalArrowInputAllocation.getDefaultInstance())
                    .setOriginalInputTask(org.pangrova.protocol.v2.OriginalArrowInputTaskIssuance.getDefaultInstance())
                    .build();
            var request = TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task"))
                    .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer")).build();
            assertThat(CoordinatorTaskTracker.managedSourceReads(writeTask(request, typed)).memberships())
                    .containsExactly(org.pangrova.query.api.journal.ManagedSourceReadSet.Membership.from(source));
            for (var invalid : java.util.List.of(typed.toBuilder().clearOriginalInputAllocation().build(),
                    typed.toBuilder().clearOriginalInputTask().build(),
                    typed.toBuilder().setExpectedReadVersion(3).build(),
                    typed.toBuilder().setDatasetUri(provider + "://bucket/other").build(),
                    typed.toBuilder().setSchemaFenceSha256(ProtocolChecksums.sha256(new byte[]{3})).build(),
                    typed.toBuilder().setOperation(
                            org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE).build(),
                    typed.toBuilder().setOrdinaryFile(
                            org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance.getDefaultInstance()).build())) {
                assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(writeTask(request, invalid)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(writeTask(request.toBuilder()
                    .setSecurity(request.getSecurity().toBuilder().setTenantId("other")).build(), typed)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void typedRetainedFileJournalsBothOriginalSourceAndDestinationUntilPhysicalDrain() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var sha = ProtocolChecksums.sha256(new byte[]{2});
        var destination = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 1),
                "tenant", "table", 1, "s3://bucket/warehouse", 1,
                "_pangrova/prepared/" + "a".repeat(64) + ".manifest", sha.getDigest().toByteArray(),
                sha.getDigest().toByteArray(), 1024, "V2", "a".repeat(64), 1, "b".repeat(64));
        var typed = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(destination.datasetUri())
                .setExpectedReadVersion(1).setSchemaFenceSha256(sha)
                .setWriteId("write").setGeneration("generation").setAllocationStagingPrefix("_pangrova/staging/write")
                .setOutputHandle(org.pangrova.protocol.v2.SerializedConnectorOutputHandle.newBuilder()
                        .setPayload(ByteString.copyFromUtf8("original"))
                        .setPayloadChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("original"))))
                .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setBaseSnapshot(SourceSnapshotCodec.encodeExtent(destination, catalog)).build();
        var file = org.pangrova.coordinator.metadata.OriginalRetainedFileTaskFixture.attach(typed, "execution");
        var attempt = TaskAttemptId.newBuilder().setTaskId("task").setQueryOrJobId("execution")
                .setControlEpoch(1).setPlanEpoch(1).setFencingToken(1)
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("owner").setOwnerIncarnation("incarnation").setFencingToken(1)).build();
        var task = writeTask(TaskRequest.newBuilder().setAttempt(attempt)
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setSpillBytes(8192 + 24).setObjectStoreReadBytes(24).setObjectStoreWriteBytes(8192))
                .build(), file);
        String root = file.getDatasetUri() + "/"
                + org.pangrova.protocol.catalog.NativeWriteBinder.attemptPrefix(file.getAllocationStagingPrefix(), attempt)
                + "/original-arrow";
        var storage = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder().setRootUri(root)
                .setCatalog(catalog).setRequireS3Version(true)
                .setExactRevisionScopeSha256(ByteString.fromHex("b".repeat(64))).build();
        var bound = org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.bind(
                task, file.getOriginalInputAllocation(), storage);
        var entered = bound.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var retained = org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                file.getOriginalInputAllocation().getRetainedFile().getSourceSnapshot(), catalog);
        assertThat(CoordinatorTaskTracker.managedSourceReads(writeTask(task, entered)).memberships())
                .containsExactlyInAnyOrder(
                        org.pangrova.query.api.journal.ManagedSourceReadSet.Membership.from(destination),
                        org.pangrova.query.api.journal.ManagedSourceReadSet.Membership.from(retained));
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(writeTask(task,
                entered.toBuilder().setOriginalInputAllocation(entered.getOriginalInputAllocation().toBuilder()
                        .setRetainedFile(entered.getOriginalInputAllocation().getRetainedFile().toBuilder()
                                .setExecutionId("wrong"))).build()))).isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest writeTask(TaskRequest request, LanceWriteBinding write) {
        return request.toBuilder().setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(
                WriteTaskOptions.newBuilder().setOutputBinding(WriteOutputBinding.newBuilder().setLance(write))))
                .build();
    }

}
