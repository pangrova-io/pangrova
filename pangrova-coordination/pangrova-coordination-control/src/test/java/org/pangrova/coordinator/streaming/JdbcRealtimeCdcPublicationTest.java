package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcRealtimeCdcPublicationTest extends ContainerTestBase {
    @Test
    void currentOwnerResumesExactlyOneOriginalPendingEventIntentAfterTakeover() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource db) {
        String execution = "realtime-event-publication";
        var anchors = new JdbcExecutionAnchorStore(db);
        var previous = anchors.tryAcquire(execution, "owner-a", "inc-a", Duration.ofMinutes(5)).orElseThrow();
        var journal = new JdbcWriteCommitJournal(db);
        var stream = enroll(db, "event-stream");
        var intent = intent(previous, stream, RealtimeCdcOutputHandle.MODE);
        assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
        assertThat(journal.realtimeEventPublicationContext(intent, previous.fencingToken()).tryBeginPublication())
                .isTrue();
        assertThat(journal.realtimeEventPublicationContext(intent, previous.fencingToken()).tryBeginPublication())
                .isTrue();
        assertThat(journal.tryBeginPublication(intent, previous.fencingToken())).isFalse();
        assertThat(journal.abortBeforePublication(intent, previous.fencingToken())).isFalse();
        assertThat(anchors.yield(previous)).isTrue();
        var current = anchors.tryAcquire(execution, "owner-b", "inc-b", Duration.ofMinutes(5)).orElseThrow();
        assertThat(current.fencingToken()).isGreaterThan(previous.fencingToken());
        assertThat(journal.realtimeEventPublicationContext(intent, current.fencingToken()).tryBeginPublication())
                .isTrue();
        assertThatThrownBy(() -> journal.realtimeEventPublicationContext(intent, previous.fencingToken())
                .tryBeginPublication()).isInstanceOf(IllegalStateException.class).hasMessageContaining("Lost execution");
        assertThat(journal.getEntry(execution).orElseThrow().commitFingerprint())
                .isEqualTo(intent.commitFingerprint());
        assertThatThrownBy(() -> journal.recordTerminalOutcome(
                intent, current.fencingToken(), WriteCommitState.COMMITTED))
                .rootCause().hasMessageContaining("complete immutable original terminal cohort");
        assertThat(journal.isCommitted(execution)).isFalse();
        assertThat(journal.realtimeEventPublicationContext(intent, current.fencingToken())
                .tryBeginPublication()).isTrue();

        var ordinary = anchors.tryAcquire("ordinary-publication", "owner-a", "inc-a", Duration.ofMinutes(5))
                .orElseThrow();
        var ordinaryWrite = intent(ordinary, enroll(db, "ordinary-stream"), "INSERT");
        assertThat(journal.recordIntent(ordinaryWrite)).isEqualTo(WriteCommitState.PENDING);
        assertThat(journal.tryBeginPublication(ordinaryWrite, ordinary.fencingToken())).isTrue();
        assertThat(journal.tryBeginPublication(ordinaryWrite, ordinary.fencingToken())).isFalse();
    }

    private static StreamState enroll(DataSource db, String name) {
        var state = new StreamState(name, "tenant", name + "-checkpoint", StreamLifecycleState.RUNNING,
                "catalog.schema.events", "fixture", Map.of(), "debezium-json", Map.of(), "writer",
                "owner-a", 1, 0, null, 0, 0, 0, null, Instant.EPOCH, Instant.EPOCH);
        assertThat(new JdbcStreamStateStore(db).createState(state)).isTrue();
        var inventory = new CdcSourceInventory("fixture", "real-source-incarnation",
                List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 20)));
        assertThat(new JdbcStreamOffsetStore(db).freezeObservedPositions(state, inventory, Map.of(
                new TopicPartitionOffset("orders", 0), new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST,
                        0, 20, 0)))).containsEntry(new TopicPartitionOffset("orders", 0), 0L);
        return state;
    }

    private static WriteCommitEntry intent(ExecutionAnchor owner, StreamState stream, String mode) {
        var declaration = new WriteDeclarationSnapshot(new QualifiedTableName("catalog", "schema", "events"),
                "0".repeat(64), "1".repeat(64), false);
        var permission = new DeferredAuthorizationScope.TablePermission(declaration.table(), Set.of(),
                Privilege.INSERT, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(permission), Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(),
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 20)), Optional.empty(), Optional.empty(),
                Optional.of(new CdcSourceIncarnation("fixture", "real-source-incarnation")));
        byte[] binding = {2};
        List<byte[]> fragments = List.of(new byte[]{3});
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(owner.executionId(),
                "tenant", "catalog", "schema.events", mode, 7, binding, "writer", receipt, null, source), fragments);
        return new WriteCommitEntry(owner.executionId(), "catalog", "schema.events", WriteCommitState.PENDING,
                1000, fragments, mode, fingerprint, "tenant", "writer", receipt, 7, binding, fingerprint,
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), null, null, source);
    }
}
