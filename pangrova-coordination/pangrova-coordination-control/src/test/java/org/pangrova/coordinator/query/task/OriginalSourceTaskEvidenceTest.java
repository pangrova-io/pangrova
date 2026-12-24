package org.pangrova.coordinator.query.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.task.TaskPhysicalWriteInventory;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskReportEvidence;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual original generated wire/authority validators; selected durable facts
 * are controlled fixtures, not production provider or Raft qualification. */
class OriginalSourceTaskEvidenceTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("catalog", "db", "records");
    private static final String EXECUTION = "actual-query";
    private static final String WRITE_ID = "original-native-write-id";

    @Test
    void sourceElectionJoinsExactOriginalNativeReceiptAndBothProviderProjections() {
        for (boolean oss : List.of(false, true)) {
            var f = fixture(oss);
            var issued = OriginalSourceTaskEvidence.issued(f.task(), f.issuance(), f.original());
            var completed = OriginalSourceTaskEvidence.completed(issued, f.terminal(), f.report(), f.fragment());
            var entry = journal(f);
            var election = OriginalSourceTaskEvidence.elect(entry, TABLE,
                    List.of(new OriginalSourceTaskEvidence.Partition(1, 0)), List.of(completed));
            assertThat(election.fingerprint()).isEqualTo(entry.commitFingerprint());
            assertThat(election.authorizationReceiptSha256())
                    .isEqualTo(Sha256Digests.sha256Hex(entry.authorizationReceipt().authorizationScope()));
            assertThat(election.rows()).isEqualTo(1);
            assertThat(election.electedCohortSha256()).isNotEqualTo(election.electedFragmentsSha256());
            assertThat(f.original().getWriteId()).isNotEqualTo(EXECUTION);
            assertThatThrownBy(() -> OriginalSourceTaskEvidence.elect(entry, TABLE,
                    List.of(new OriginalSourceTaskEvidence.Partition(1, 1)), List.of(completed)))
                    .isInstanceOf(IllegalArgumentException.class);
            byte[] wrong = f.fragment().clone();
            wrong[wrong.length - 1] ^= 1;
            assertThatThrownBy(() -> OriginalSourceTaskEvidence.completed(issued, f.terminal(), f.report(), wrong))
                    .isInstanceOf(IllegalArgumentException.class);
            var stale = new TaskStateEvent(f.terminal().context(), f.terminal().queryId(), f.terminal().taskId(),
                    f.terminal().workerId(), "FINISHED", 1, 1, null,
                    new TaskStateEvent.ReportAuthority("other-owner", 3));
            assertThatThrownBy(() -> OriginalSourceTaskEvidence.completed(issued, stale, f.report(), f.fragment()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsGenuineSelectedOriginalWorkerWithDifferentSubjectOrTarget() {
        for (var changed : List.of(fixture(false, "tenant", "other-writer", TABLE.toString(), "INSERT"),
                fixture(false, "other-tenant", "writer", TABLE.toString(), "INSERT"),
                fixture(false, "tenant", "writer", "catalog.db.other", "INSERT"),
                fixture(false, "tenant", "writer", TABLE.toString(), "UPDATE"))) {
            var issued = OriginalSourceTaskEvidence.issued(changed.task(), changed.issuance(), changed.original());
            var completed = OriginalSourceTaskEvidence.completed(issued, changed.terminal(),
                    changed.report(), changed.fragment());
            assertThatThrownBy(() -> OriginalSourceTaskEvidence.elect(journal(changed), TABLE,
                    List.of(new OriginalSourceTaskEvidence.Partition(1, 0)), List.of(completed)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("authenticated write target");
        }
    }

    @Test
    void refusesWrongPrivilegeAndNonCanonicalDeferredReceipt() {
        var declaration = new WriteDeclarationSnapshot(TABLE, "ab".repeat(32), "cd".repeat(32), false);
        var scope = new DeferredAuthorizationScope(List.of(new DeferredAuthorizationScope.TablePermission(
                TABLE, Set.of(), Privilege.UPDATE, AuthorizedReadMode.NONE,
                DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of())));
        assertThatThrownBy(() -> OriginalSourceTaskEvidence.eagerInsertReceipt(
                DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope), TABLE))
                .isInstanceOf(IllegalArgumentException.class);
        var f = fixture(false);
        var receipt = journal(f).authorizationReceipt();
        assertThatThrownBy(() -> OriginalSourceTaskEvidence.eagerInsertReceipt(receipt,
                new QualifiedTableName("catalog", "db", "other"))).isInstanceOf(IllegalArgumentException.class);
    }

    private static WriteCommitEntry journal(Fixture f) {
        var declaration = new WriteDeclarationSnapshot(TABLE, "ab".repeat(32), "cd".repeat(32), false);
        var scope = new DeferredAuthorizationScope(List.of(new DeferredAuthorizationScope.TablePermission(
                TABLE, Set.of(), Privilege.INSERT, AuthorizedReadMode.NONE,
                DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of())));
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
        byte[] binding = WriteOutputBinding.newBuilder().setLance(f.original()).build().toByteArray();
        var intent = new WriteCommitFingerprint.Intent(EXECUTION, "tenant", "catalog", "db.records", "INSERT",
                1, binding, "writer", auth, null);
        String fingerprint = WriteCommitFingerprint.compute(intent, List.of(f.fragment()));
        return new WriteCommitEntry(EXECUTION, "catalog", "db.records", WriteCommitState.PENDING, 1,
                List.of(f.fragment()), "INSERT", fingerprint, "tenant", "writer", auth, 1, binding,
                fingerprint, "coord", "process", 3, null, null, null);
    }

    private static Fixture fixture(boolean oss) {
        return fixture(oss, "tenant", "writer", TABLE.toString(), "INSERT");
    }

    private static Fixture fixture(boolean oss, String tenant, String principal, String target, String writeMode) {
        String uri = (oss ? "oss" : "s3") + "://bucket/table.lance";
        var schema = ProtocolChecksums.sha256(new byte[]{1});
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("deployment").setCatalogRevision(1).setConfigurationFingerprint(schema)
                .build();
        var logical = ByteString.copyFromUtf8("bounded-original-arrow-schema-fixture");
        var allocation = OriginalArrowInputAllocation.newBuilder().setWriteId(WRITE_ID).setGeneration("generation")
                .setDatasetSchemaFenceSha256(schema).addWriteColumnNames("blob").setLogicalSchemaIpc(logical)
                .setLogicalSchemaSha256(ProtocolChecksums.sha256(logical)).setMaximumRows(2)
                .setMaximumObjectBytes(4096).setMaximumTotalBytes(8192).setMaximumObjects(2).build();
        var payload = ByteString.copyFromUtf8("exact original output fixture");
        var snapshot = AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog).setDatasetUri(uri).setVersion(1)
                .setTenantId("tenant").setPhysicalSchemaSha256(schema).setClosureProfileValue(2)
                .setExactRevisionScopeSha256(schema.getDigest());
        var original = LanceWriteBinding.newBuilder().setDatasetUri(uri)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(1).setSchemaFenceSha256(schema).setWriteId(WRITE_ID)
                .setGeneration("generation").setCatalog(catalog).setAllocationStagingPrefix("_pangrova/staging")
                .setTransactionStagingPrefix("_pangrova/staging").addWriteColumnNames("blob")
                .setBaseSnapshot(snapshot).setOriginalInputAllocation(allocation)
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)).addWriteColumnNames("blob")).build();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(EXECUTION).setTaskId("task").setStageId(1)
                .setPlanEpoch(1).setFencingToken(3).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coord")
                        .setOwnerIncarnation("process").setFencingToken(3))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        var plan = ByteString.copyFrom(new byte[]{1});
        var initial = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setSubstraitPlan(plan).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setDeadlineEpochMs(4_102_444_800_000L).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(principal))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1048576).setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setTargetTable(target).setWriteMode(writeMode)
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(original)))).build();
        String root = uri + "/" + NativeWriteBinder.attemptPrefix(original.getAllocationStagingPrefix(), attempt)
                + "/original-arrow";
        var provider = oss ? ExactObjectRevisionRef.Provider.PROVIDER_OSS : ExactObjectRevisionRef.Provider.PROVIDER_S3;
        var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(!oss).setExactRevisionScopeSha256(schema.getDigest());
        if (oss) storage.setExactRevisionProvider(provider);
        var task = OriginalArrowInputTaskPlan.bind(initial, allocation, storage.build());
        var issued = OriginalArrowInputTaskPlan.require(task);
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var scheduled = new TaskStateEvent(JournalEventContext.create(1, "coord"), EXECUTION, "task",
                "worker", "SCHEDULED", 1, 0, new TaskIssuance("worker", 1, "process", 3,
                        seal.toByteArray(), TaskPhysicalWriteInventory.projectNative(task)));
        String objectUri = issued.getObjectUris(0);
        var object = ArtifactObject.newBuilder().setObjectId("obj").setOpaqueUri(objectUri)
                .setChecksum(schema).setRowCount(1).setSizeBytes(2048)
                .setObjectRole("TABULAR_DATA").setSourceObjectId("task")
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(provider)
                        .setScopeSha256(schema.getDigest()).setObjectKey(URI.create(objectUri).getPath().substring(1))
                        .setVersionId("immutable-version").setSizeBytes(2048));
        if (!oss) object.setS3VersionId("immutable-version");
        byte[] fragment = LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1).setTaskAttempt(attempt)
                .setAllocationSha256(ProtocolChecksums.sha256(issued.toByteArray())).setIssuedTask(issued)
                .addObjects(object).setRowsWritten(1).setInputBytes(2048).build().toByteArray();
        var report = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setCoverage(CoverageReport.newBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE))
                .setNativeTaskStats(NativeTaskStats.getDefaultInstance())
                .setOutputManifestChecksum(ProtocolChecksums.sha256(fragment)).build();
        var status = TaskStatusReport.fromEvidence(attempt, "WRITE", "worker", "FINISHED", null,
                null, null, 1, 1, TaskReportEvidence.encode(report));
        var terminal = new TaskStateEvent(JournalEventContext.create(2, "coord"), EXECUTION, "task",
                "worker", "FINISHED", 1, 1, null, new TaskStateEvent.ReportAuthority("process", 3));
        return new Fixture(original, task, scheduled, terminal, status, fragment);
    }

    private record Fixture(LanceWriteBinding original, TaskRequest task, TaskStateEvent issuance,
            TaskStateEvent terminal, TaskStatusReport report, byte[] fragment) {}
}
