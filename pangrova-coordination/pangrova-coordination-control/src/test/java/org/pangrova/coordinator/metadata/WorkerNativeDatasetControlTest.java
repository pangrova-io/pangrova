package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.exception.NativeDatasetControlRpcException;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WritePreparationOutcome;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerNativeDatasetControlTest {
    private static final String EXECUTION = "query-1";
    private static final String TABLE = "db.events";
    private static final byte[] BINDING = {1};
    private static final byte[] FRAGMENT = {7};
    private static final WriteAuthorizationReceipt RECEIPT =
            org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures.receipt();

    @Test
    void intentValidationRequiresExactOriginalExecutionIdentityAndFragments() {
        var fragments = List.<byte[]>of(FRAGMENT);
        var entry = entry("alice", 1L, fragments);
        var context = new DistributedWriteCommitContext(EXECUTION, "tenant-a", 0L, BINDING.clone(),
                entry.commitFingerprint(), "alice", RECEIPT, null, null, null, null);

        assertThatCode(() -> WorkerNativeDatasetControl.validateIntent(entry, fragments, context))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateIntent(entry, fragments,
                new DistributedWriteCommitContext("query-2", "tenant-a", 0L, BINDING.clone(),
                        entry.commitFingerprint(), "alice", RECEIPT, null, null, null, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateIntent(entry, List.of(new byte[]{8}), context))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateIntent(entry, fragments,
                new DistributedWriteCommitContext(EXECUTION, "tenant-a", 0L, BINDING.clone(),
                        entry.commitFingerprint(), "another-principal", RECEIPT, null, null, null, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void preparationRejectsStaleOrSubstitutedOwnerBeforeParsingOutput() {
        var now = Instant.now();
        var deadline = now.plusSeconds(10).toEpochMilli();
        var entry = entry("alice", 1L, List.of(FRAGMENT));
        var security = SecurityContext.newBuilder().setTenantId("tenant-a").setPrincipal("alice").build();
        var valid = new ExecutionAnchor(EXECUTION, "owner", "incarnation", 1L, now, now.plusSeconds(30));

        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, entry,
                new ExecutionAnchor(EXECUTION, "different-owner", "incarnation", 1L, now, now.plusSeconds(30)),
                deadline, 1L, null)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, entry,
                new ExecutionAnchor("query-2", "owner", "incarnation", 1L, now, now.plusSeconds(30)),
                deadline, 1L, null)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, entry,
                valid, valid.expiresAt().toEpochMilli() + 1000L, 1L, null))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, entry, valid, deadline, 0L, null))
                .isInstanceOf(IllegalArgumentException.class);
        var unowned = entryWithOwner("alice", 1L, List.of(FRAGMENT), null, null, 0L);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, unowned, valid, deadline, 1L, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("durable provenance");
        var higherToken = entryWithOwner("alice", 2L, List.of(FRAGMENT), "owner", "incarnation", 2L);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.prepareRequest(security, higherToken, valid, deadline, 1L, null))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void outputMustRetainDurableTableModeAndBaseIdentity() {
        var entry = entry("alice", 1L, List.of(FRAGMENT));
        var valid = new Output(new SchemaTableName("db", "events"), "INSERT", 0L);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateOutput(entry, valid, "catalog"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original allocation");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateOutput(entry,
                new Output(new SchemaTableName("db", "replacement"), "INSERT", 0L), "catalog"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateOutput(entry,
                new Output(new SchemaTableName("db", "events"), "OVERWRITE", 0L), "catalog"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateOutput(entry,
                new Output(new SchemaTableName("db", "events"), "INSERT", 1L), "catalog"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.validateOutput(entry, valid, "another-catalog"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
    }

    private static WriteCommitEntry entry(String principal, long token, List<byte[]> fragments) {
        return entryWithOwner(principal, token, fragments, "owner", "incarnation", token);
    }

    private static WriteCommitEntry entryWithOwner(String principal, long token, List<byte[]> fragments,
            String ownerId, String incarnation, long fencingToken) {
        String fingerprint = org.pangrova.connector.api.commit.WriteCommitFingerprint.compute(
                new org.pangrova.connector.api.commit.WriteCommitFingerprint.Intent(EXECUTION, "tenant-a",
                        "catalog", TABLE, "INSERT", 0L, BINDING, principal, RECEIPT, null),
                fragments);
        return new WriteCommitEntry(EXECUTION, "catalog", TABLE, WriteCommitState.PENDING, 1L, fragments,
                "INSERT", fingerprint, "tenant-a", principal, RECEIPT, 0L, BINDING, fingerprint,
                ownerId, incarnation, fencingToken, null, null, null);
    }

    private record Output(SchemaTableName table, String mode, long base) implements ConnectorOutputTableHandle {
        @Override public Optional<SchemaTableName> targetTable() { return Optional.of(table); }
        @Override public String writeMode() { return mode; }
        @Override public OptionalLong writeBaseSnapshotId() { return OptionalLong.of(base); }
    }

    @Test
    void unknownPreparationNeverContainsEvidence() {
        var unknown = PrepareDistributedWriteResult.newBuilder().setCommitFingerprint("fp")
                .setOutcome(WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_UNKNOWN).build();
        assertThat(WorkerNativeDatasetControl.decodePreparation(response(unknown), "fp",
                org.pangrova.protocol.v2.CatalogExecutionBinding.getDefaultInstance())).isNull();
        assertThatThrownBy(() -> WorkerNativeDatasetControl.decodePreparation(response(unknown.toBuilder()
                .setPublication(org.pangrova.protocol.v2.PreparedSourcePublication.getDefaultInstance()).build()), "fp",
                org.pangrova.protocol.v2.CatalogExecutionBinding.getDefaultInstance()))
                .isInstanceOf(NativeDatasetControlRpcException.class).hasCauseInstanceOf(IllegalArgumentException.class);
    }

    private static RuntimeCommandResponse response(PrepareDistributedWriteResult result) {
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result)).build();
    }
}
