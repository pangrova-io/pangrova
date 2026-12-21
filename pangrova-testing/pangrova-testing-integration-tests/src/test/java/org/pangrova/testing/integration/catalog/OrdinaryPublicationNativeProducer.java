package org.pangrova.testing.integration.catalog;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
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

    private static final NamedStruct I64_SCHEMA = SCHEMA.toBuilder()
            .setStruct(SCHEMA.getStruct().toBuilder().setTypes(0, Type.newBuilder()
                    .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build()))
            .build();

    private static final NamedStruct TEXT_SCHEMA = SCHEMA.toBuilder().addNames("payload")
            .setStruct(SCHEMA.getStruct().toBuilder().addTypes(Type.newBuilder().setString(Type.String.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();

    record TextRow(int id, String payload) {}

    /** Uneven positive UTF8 data, null and empty values, including a small set of long rows. */
    static java.util.List<TextRow> textRows(int firstId, int count) {
        return java.util.stream.IntStream.range(0, count).mapToObj(index -> {
            int id = Math.addExact(firstId, index);
            String payload = switch (index % 19) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "短文本🌏";
                case 18 -> mixedText(id, 16_000 + index * 7);
                default -> mixedText(id, 120 + (index * 37) % 900);
            };
            return new TextRow(id, payload);
        }).toList();
    }

    private static String mixedText(int seed, int count) {
        var random = new java.util.Random(seed);
        var result = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            int point = switch (random.nextInt(12)) {
                case 0 -> 0x4e00 + random.nextInt(0x500);
                case 1 -> 0x1f600 + random.nextInt(48);
                default -> 33 + random.nextInt(94);
            };
            result.appendCodePoint(point);
        }
        return result.toString();
    }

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

    /** The first official scalar cohort stores BIGINT values, never a cast of an Int32 file. */
    static Plan i64InputPlan(java.util.List<Integer> rows) {
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build());
        var root = plan.addRelationsBuilder().getRootBuilder().addNames("id");
        var values = root.getInputBuilder().getReadBuilder().setBaseSchema(I64_SCHEMA).getVirtualTableBuilder();
        for (int id : rows) values.addExpressionsBuilder().addFieldsBuilder().getLiteralBuilder().setI64(id);
        return plan.build();
    }

    static Plan textPlan(java.util.List<TextRow> rows) {
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build());
        var root = plan.addRelationsBuilder().getRootBuilder().addAllNames(TEXT_SCHEMA.getNamesList());
        var values = root.getInputBuilder().getReadBuilder().setBaseSchema(TEXT_SCHEMA).getVirtualTableBuilder();
        for (var row : rows) {
            var fields = values.addExpressionsBuilder();
            fields.addFieldsBuilder().getLiteralBuilder().setI32(row.id());
            var value = fields.addFieldsBuilder().getLiteralBuilder();
            if (row.payload() == null) value.setNull(TEXT_SCHEMA.getStruct().getTypes(1));
            else value.setString(row.payload());
        }
        return plan.build();
    }

    static byte[] physicalFence(CatalogDescriptor descriptor) {
        return physicalFence(descriptor, SCHEMA, java.util.List.of("INTEGER"));
    }

    static byte[] physicalFence(CatalogDescriptor descriptor, LanceOrdinaryFileOwnerIntegrationTest.FixtureActor actor) {
        return physicalFence(descriptor, SCHEMA, java.util.List.of("INTEGER"), actor.tenant(), actor.principal());
    }

    static byte[] i64PhysicalFence(CatalogDescriptor descriptor,
            LanceOrdinaryFileOwnerIntegrationTest.FixtureActor actor) {
        return physicalFence(descriptor, I64_SCHEMA, java.util.List.of("BIGINT"), actor.tenant(), actor.principal());
    }

    static byte[] i64PhysicalFence(CatalogDescriptor descriptor) {
        return physicalFence(descriptor, I64_SCHEMA, java.util.List.of("BIGINT"));
    }

    static byte[] textPhysicalFence(CatalogDescriptor descriptor) {
        return physicalFence(descriptor, TEXT_SCHEMA, java.util.List.of("INTEGER", "VARCHAR"));
    }

    private static byte[] physicalFence(CatalogDescriptor descriptor, NamedStruct schema,
            java.util.List<String> types) {
        return physicalFence(descriptor, schema, types, "tenant", "alice");
    }

    private static byte[] physicalFence(CatalogDescriptor descriptor, NamedStruct schema,
            java.util.List<String> types, String tenant, String principal) {
        var request = DatasetSchemaFingerprintRequest.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor)).setSchema(schema)
                .setSecurity(SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(principal))
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000L);
        for (int i = 0; i < types.size(); i++) {
            request.addColumnTypes(LogicalType.newBuilder().setCanonicalSql(types.get(i))
                    .setSubstraitType(schema.getStruct().getTypes(i)));
        }
        return observeSchema(descriptor, request.build());
    }

    static byte[] observeSchema(CatalogDescriptor descriptor, DatasetSchemaFingerprintRequest request) {
        try (var deployment = new OrdinaryPublicationNativeQualification.Deployment(descriptor);
                var lease = deployment.catalogs().leaseSchema(request.getCatalog(), request.getSecurity())) {
            var runtime = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                    .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT)
                    .setPayload(com.google.protobuf.Any.pack(request)).addWorkerLocalStorageBindings(lease.storageBinding())
                    .build();
            var response = NativeCommandBuilder.requireSuccess(
                    NativeRuntime.nativeCommand(0, runtime.toByteArray()), "schema fingerprint");
            var digest = response.getPayload().unpack(DatasetSchemaFingerprintResult.class).getPhysicalSchemaSha256();
            assertThat(digest.getDigest().size()).isEqualTo(32);
            return digest.getDigest().toByteArray();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Cannot observe the original deployed Native schema", failure);
        }
    }

    static LanceWriteFragment run(ActualNativeTaskFixture nativeWorker, WorkerCatalogRuntime catalogs,
            RemoteTaskStatusReporter reporter, NativeWriteExecutor write, TaskRequest task, Plan plan, int rows)
            throws Exception {
        var attempt = task.getAttempt();
        var localIdentity = nativeWorker.admissionIncarnation().identity();
        assertThat(attempt.getWorkerExecutionIdentity().getAdmissionDomainId()).isEqualTo(localIdentity.ownershipDomainId());
        assertThat(attempt.getWorkerExecutionIdentity().getIncarnationId()).isEqualTo(localIdentity.incarnationId());
        assertThat(task.getSubstraitPlan()).isEqualTo(plan.toByteString());
        assertThat(task.getWorkerLocalStorageBindingsCount()).isZero();
        var executor = nativeWorker.executor();
        executor.setCatalogRuntime(catalogs);
        executor.setOrdinaryFileTransport(reporter.ordinaryFileTransport());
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
                assertThat(fragment.getRowsWritten()).isEqualTo(rows);
                if (rows == 0) assertThat(fragment.getInputBytes()).isZero();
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
