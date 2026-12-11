package org.pangrova.testing.integration.catalog;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.jni.NativeCommandBuilder;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;
import org.pangrova.worker.write.NativeWriteExecutor;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Real Velox rows and original Worker metadata; never synthesizes Lance data, a transaction or its UUID. */
final class OrdinaryPublicationNativeProducer {
    static final java.util.List<Integer> INITIAL_ROWS = java.util.List.of(17, 31, 89, 131);
    static final java.util.List<Integer> APPENDED_ROWS = java.util.List.of(211, 17, 401, 601);
    private static final NamedStruct SCHEMA = NamedStruct.newBuilder().addNames("id")
            .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                    .addTypes(Type.newBuilder().setI32(Type.I32.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();

    private OrdinaryPublicationNativeProducer() {}

    static Plan inputPlan() {
        return inputPlan(INITIAL_ROWS);
    }

    static Plan inputPlan(java.util.List<Integer> rows) {
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build());
        var root = plan.addRelationsBuilder().getRootBuilder().addNames("id");
        var values = root.getInputBuilder().getReadBuilder().setBaseSchema(SCHEMA).getVirtualTableBuilder();
        for (int id : rows) values.addExpressionsBuilder().addFieldsBuilder().getLiteralBuilder().setI32(id);
        return plan.build();
    }

    static byte[] physicalFence(CatalogDescriptor descriptor) {
        var request = DatasetSchemaFingerprintRequest.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor)).setSchema(SCHEMA)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000L)
                .addColumnTypes(LogicalType.newBuilder().setCanonicalSql("INTEGER")
                        .setSubstraitType(SCHEMA.getStruct().getTypes(0))).build();
        var runtime = NativeCommandBuilder.buildCommand(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
        var response = NativeCommandBuilder.requireSuccess(NativeRuntime.nativeCommand(0, runtime), "schema fingerprint");
        try {
            var digest = response.getPayload().unpack(DatasetSchemaFingerprintResult.class).getPhysicalSchemaSha256();
            assertThat(digest.getDigest().size()).isEqualTo(32);
            return digest.getDigest().toByteArray();
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Native schema observation has the wrong type", failure);
        }
    }

    static LanceWriteFragment run(ActualNativeTaskFixture nativeWorker, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, NativeWriteExecutor write, TaskRequest task, java.util.List<Integer> rows) throws Exception {
        var attempt = task.getAttempt();
        var localIdentity = nativeWorker.admissionIncarnation().identity();
        assertThat(attempt.getWorkerExecutionIdentity().getAdmissionDomainId()).isEqualTo(localIdentity.ownershipDomainId());
        assertThat(attempt.getWorkerExecutionIdentity().getIncarnationId()).isEqualTo(localIdentity.incarnationId());
        assertThat(task.getSubstraitPlan()).isEqualTo(inputPlan(rows).toByteString());
        assertThat(task.getWorkerLocalStorageBindingsCount()).isZero();
        var executor = nativeWorker.executor();
        executor.setCatalogRuntime(catalogs);
        executor.setOrdinaryFileReporter(reporter);
        write.bindTask(attempt.getTaskId(), task);
        try {
            long handle = executor.createAdmittedTask(new ValidatedTaskSubmission(SubmitTaskRequest.from(task)));
            try {
                executor.startTask(handle);
                await("actual ordinary worker completion").atMost(Duration.ofSeconds(90))
                        .until(() -> executor.isFinished(handle));
                var report = TaskReport.parseFrom(executor.getTaskStatus(handle));
                assertThat(report.getState()).as("%s", report.getError()).isEqualTo(TaskState.TASK_STATE_FINISHED);
                assertThat(report.getAttempt()).isEqualTo(attempt);
                var bytes = write.drainCommitMetadataForTask(attempt.getTaskId());
                var fragment = LanceWriteFragment.parseFrom(bytes);
                assertThat(fragment.getTaskAttempt()).isEqualTo(attempt);
                assertThat(fragment.getRowsWritten()).isEqualTo(rows.size());
                if (rows.isEmpty()) assertThat(fragment.getInputBytes()).isZero();
                else assertThat(fragment.getInputBytes()).isPositive();
                assertThat(fragment.getTransaction().hasExactRevision()).isTrue();
                assertThat(fragment.getSchemaFenceSha256()).isEqualTo(task.getExecutionOptions().getWrite()
                        .getOutputBinding().getLance().getSchemaFenceSha256().getDigest());
                return fragment;
            } finally {
                assertThat(executor.releaseTask(handle)).isPresent();
            }
        } finally {
            // Only this actual task's leases/metadata are retired. The Worker deployment owns the
            // registered writer and Catalog runtime until both publications and PREPARE have joined.
            write.releaseTask(attempt.getTaskId());
        }
    }
}
