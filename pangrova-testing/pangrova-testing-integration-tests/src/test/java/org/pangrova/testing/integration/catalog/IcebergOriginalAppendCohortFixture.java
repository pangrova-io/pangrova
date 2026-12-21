package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.TableMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.testing.integration.e2e.write.IssuedSdkWorkerTestDriver;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.WORKER;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.assertRowsUnordered;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.finish;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.inventory;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.issue;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.originalRoleWrite;
import static org.pangrova.testing.integration.catalog.IcebergIssuedWorkerIntegrationTest.registerOriginalWorker;

/** Original independent official APPEND: exact zero-row and mixed elected receipt cohorts. */
final class IcebergOriginalAppendCohortFixture {
    private IcebergOriginalAppendCohortFixture() {}

    /** The isolated original role receives every actual issued zero or nonzero Worker receipt. */
    static void verify(DataSource db,
            org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor,
            org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime runtime,
            org.pangrova.connector.api.metadata.SourceCatalogDeclaration declaration, UUID controlTable,
            TableMetadata initial, Map<String, CatalogObjectMembership.Receipt> seed,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, java.util.function.LongSupplier puts)
            throws Exception {
        var context = new Qualification(db, descriptor, runtime, stores, spool, puts);
        var first = IcebergWriteObjectAuthorityIntegrationTest.planInitialAppend(
                db, declaration, controlTable, initial, stores);
        originalAppendCohort(context, first, initial, seed,
                List.of(List.of(), List.of()), List.of());
        var firstData = IcebergWriteObjectAuthorityIntegrationTest.planInitialAppend(
                db, declaration, controlTable, initial, stores);
        var prior = originalRoleWrite(db, firstData, initial, seed, stores, spool, 7L, 7L);
        assertThat(prior.metadata().currentSnapshot().sequenceNumber()).isOne();
        var mixedPlan = IcebergWriteObjectAuthorityIntegrationTest.planAppend(
                db, prior.fixture(), prior.metadata(), stores);
        var mixed = originalAppendCohort(context, mixedPlan, prior.metadata(), prior.members(), List.of(List.of(), List.of(9L)), List.of(7L, 9L));
        assertThat(mixed.metadata().currentSnapshot().sequenceNumber()).isEqualTo(2);
        var finalEmpty = IcebergWriteObjectAuthorityIntegrationTest.planAppend(
                db, mixed.fixture(), mixed.metadata(), stores);
        originalAppendCohort(context, finalEmpty, mixed.metadata(), mixed.members(), List.of(List.of(), List.of()), List.of(7L, 9L));
        assertRowsUnordered(mixed.fixture(), stores, spool, mixed.members(), null, 7L, 9L);
    }

    private record AppendCohort(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            TableMetadata metadata, Map<String, CatalogObjectMembership.Receipt> members) {}

    private record Qualification(DataSource db, org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor,
            org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime runtime,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, java.util.function.LongSupplier puts) {}

    private static AppendCohort originalAppendCohort(Qualification context,
            IcebergWriteObjectAuthorityIntegrationTest.Planned draft, TableMetadata previous,
            Map<String, CatalogObjectMembership.Receipt> previousMembers, List<List<Long>> inputs, List<Long> expected)
            throws Exception {
        var db = context.db();
        var descriptor = context.descriptor();
        var runtime = context.runtime();
        var stores = context.stores();
        var spool = context.spool();
        var puts = context.puts();
        long before = puts.getAsLong();
        var binding = WriteOutputBinding.parseFrom(draft.binding());
        var serialized = binding.getConnector().getOutputHandle();
        var codec = new IcebergOutputHandleCodec();
        var handle = ((IcebergOutputTableHandle) codec.deserialize(serialized.getCodecVersion(),
                serialized.getPayload().toByteArray())).asOriginalPublication();
        byte[] payload = codec.serialize(handle);
        binding = binding.toBuilder().setConnector(binding.getConnector().toBuilder().setOutputHandle(
                serialized.toBuilder().setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                        .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(payload)))).build();
        var planned = new IcebergWriteObjectAuthorityIntegrationTest.Planned(draft.owner(), draft.metadata(),
                draft.location(), draft.tableId(), draft.declaration(), draft.writeMode(), binding.toByteArray(),
                draft.auth(), draft.authority());
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads(db);
        var format = new org.pangrova.connector.iceberg.IcebergSdkOriginalWriteFormat();
        var resolved = new HashMap<>(draft.declaration().properties());
        String prefix = "native.storage." + draft.location().profile().type().name()
                .toLowerCase(java.util.Locale.ROOT) + ".";
        resolved.put(prefix + "access-key", "fixture");
        resolved.put(prefix + "secret-key", "fixture");
        var winners = new java.util.ArrayList<byte[]>();
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            for (int partition = 0; partition < inputs.size(); partition++) {
                var original = issue(taskJournal, planned, binding, handle, partition);
                var session = org.pangrova.worker.connector.session.TaskConnectorSession.from(
                        original.request().getSecurity(), original.request().getAttempt(), "lake", Map.of());
                var registry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(db);
                var worker = registerOriginalWorker(registry);
                var exchange = new org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange(
                        id -> original.allocation().taskId().equals(id)
                                ? org.pangrova.protocol.rest.task.SubmitTaskRequest.from(original.request()) : null,
                        id -> WORKER, task -> format.reopenWorker(task, draft.declaration()), authority);
                var unrelated = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                        id -> null, new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker(),
                        ignored -> {
                            throw new AssertionError("Iceberg APPEND cannot borrow another original write owner");
                        });
                try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(
                            Files.createTempDirectory(spool, "original-append-tls-"));
                        var control = new OrdinaryFileCustodyTestTransport(ca, registry, worker, unrelated,
                                java.util.Optional.empty(), java.util.Optional.of(exchange))) {
                    var resources = format.workerResources(original.request(), draft.declaration(), resolved, session,
                            control.reporter().icebergOriginalReadAccess().orElseThrow(), spool, 16L * 1024 * 1024);
                    var input = inputs.get(partition);
                    byte[] winner = IssuedSdkWorkerTestDriver.produce(original.request(), handle,
                            () -> resources.pageSinkProvider().createPageSink(null, session, resources.handle()),
                            input.toArray(Long[]::new));
                    assertThat(org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt.isEnvelope(winner))
                            .isEqualTo(input.isEmpty());
                    runtime.verifySelectedWriteReceipt(descriptor, "tenant", handle, original.request(),
                            new org.pangrova.protocol.rest.data.WriteResultDescriptor(winner, List.of()));
                    if (!winners.isEmpty()) {
                        var stale = new org.pangrova.protocol.rest.data.WriteResultDescriptor(winners.get(0), List.of());
                        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                                runtime.verifySelectedWriteReceipt(descriptor, "tenant", handle, original.request(), stale))
                                .isInstanceOf(IllegalArgumentException.class);
                    }
                    finish(taskJournal, planned, original, "FINISHED");
                    winners.add(winner);
                }
            }
        }
        var fixture = planned.record(db, winners);
        var counts = runtime.commit(fixture.owner(), descriptor, handle, fixture.intent());
        long rows = inputs.stream().mapToLong(List::size).sum();
        assertThat(counts.rowsWritten()).isEqualTo(rows);
        assertThat(counts.affectedRows()).isEqualTo(rows);
        var journal = new JdbcWriteCommitJournal(db);
        assertThat(journal.getEntry(fixture.intent().queryId()).orElseThrow().state())
                .isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED);
        if (rows == 0) {
            assertThat(puts.getAsLong()).isEqualTo(before);
            assertThat(journal.getReceipt(fixture.intent().queryId()).orElseThrow().publication()).isNull();
            var selected = authority.parent(draft.declaration().deployment(),
                    new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                            new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs")),
                    java.util.OptionalLong.empty());
            assertThat(selected.parent().identity().metadataUri()).isEqualTo(previous.metadataFileLocation());
            return new AppendCohort(fixture, previous, previousMembers);
        }
        var members = new HashMap<>(previousMembers);
        members.putAll(inventory(fixture));
        var metadata = assertRowsUnordered(fixture, stores, spool, members, null, expected.toArray(Long[]::new));
        return new AppendCohort(fixture, metadata, Map.copyOf(members));
    }

}
