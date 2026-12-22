package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcWriteCommitCoordinatorTest {

    private static final CdcSourceCommitIdentity SOURCE = new CdcSourceCommitIdentity(
            "stream-1", "epoch-1",
            List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20)), Optional.empty(), Optional.empty(), Optional.empty());

    @Test
    void publishesThenMarksCommittedThenAcknowledgesTheSource() {
        var journal = new InMemoryWriteCommitJournal();
        List<String> events = new ArrayList<>();
        var coordinator = new CdcWriteCommitCoordinator(journal,
                intent -> events.add("publish"),
                (source, fingerprint) -> {
                    assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
                    events.add("ack");
                });

        coordinator.commit(intent());

        assertThat(events).containsExactly("publish", "ack");
        assertThat(journal.isCommitted("q-cdc")).isTrue();
    }

    @Test
    void anAmbiguousPublicationNeverAcknowledgesTheSource() {
        var journal = new InMemoryWriteCommitJournal();
        int[] acks = {0};
        var coordinator = new CdcWriteCommitCoordinator(journal,
                intent -> {
                    throw new IllegalStateException("catalog publication ambiguous");
                },
                (source, fingerprint) -> acks[0]++);

        assertThatThrownBy(() -> coordinator.commit(intent()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ambiguous");
        assertThat(journal.isCommitted("q-cdc")).isFalse();
        assertThat(acks[0]).isZero();
    }

    @Test
    void aCommittedReplayDoesNotPublishAgain() {
        var journal = new InMemoryWriteCommitJournal();
        int[] publishes = {0};
        int[] acks = {0};
        var coordinator = new CdcWriteCommitCoordinator(journal,
                intent -> publishes[0]++, (source, fingerprint) -> acks[0]++);

        coordinator.commit(intent());
        coordinator.commit(intent());
        journal.purge(intent().queryId());
        assertThat(journal.getEntry(intent().queryId())).isEmpty();
        coordinator.commit(intent());

        assertThat(publishes[0]).isEqualTo(1);
        assertThat(acks[0]).isEqualTo(3);
    }

    @Test
    void conflictingReplayCannotAcknowledgeADifferentSourceInterval() {
        var journal = new InMemoryWriteCommitJournal();
        int[] acks = {0};
        var coordinator = new CdcWriteCommitCoordinator(journal, ignored -> {}, (source, fingerprint) -> acks[0]++);
        coordinator.commit(intent());
        var next = new CdcSourceCommitIdentity("stream-1", "epoch-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 20, 30)), Optional.empty(), Optional.empty(), Optional.empty());
        assertThatThrownBy(() -> coordinator.commit(intent(next)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Conflicting write commit intent");
        assertThat(acks[0]).isOne();
    }

    @Test
    void generatedDeclarationKeepsItsIndependentDeferredWork() {
        var journal = new InMemoryWriteCommitJournal();
        var generated = intent(SOURCE, true);
        new CdcWriteCommitCoordinator(journal, ignored -> { }, (source, fingerprint) ->
                assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isFalse()).commit(generated);
        journal.purge(generated.queryId());
        assertThat(journal.getEntry(generated.queryId())).isPresent();
    }

    @Test
    void committedCheckpointRecoveryCompletesExistingNoWorkStepBeforeAcknowledgement() {
        var journal = new InMemoryWriteCommitJournal();
        var ordinary = intent();
        journal.recordIntent(ordinary);
        assertThat(journal.recordTerminalOutcome(ordinary, 0, WriteCommitState.COMMITTED)).isTrue();
        assertThat(journal.isDeferredWorkAcknowledged(ordinary.commitFingerprint())).isFalse();
        var checkpoint = new CdcWriteCheckpoint(ordinary.queryId(), ordinary.commitFingerprint(),
                WriteCommitState.COMMITTED, ordinary.cdcSource());
        CdcWriteCommitCoordinator.reconcileNoDeferredWork(journal, checkpoint);
        assertThat(journal.isDeferredWorkAcknowledged(ordinary.commitFingerprint())).isTrue();
        journal.purge(ordinary.queryId());
        CdcWriteCommitCoordinator.reconcileNoDeferredWork(journal, checkpoint);
        assertThat(journal.getEntry(ordinary.queryId())).isEmpty();
    }

    private static WriteCommitEntry intent() {
        return intent(SOURCE);
    }

    private static WriteCommitEntry intent(CdcSourceCommitIdentity source) {
        return intent(source, false);
    }

    private static WriteCommitEntry intent(CdcSourceCommitIdentity source, boolean generated) {
        var declaration = new WriteDeclarationSnapshot(new QualifiedTableName("catalog", "schema", "target"),
                "0".repeat(64), "0".repeat(64), generated);
        var permission = new DeferredAuthorizationScope.TablePermission(declaration.table(), Set.of(),
                Privilege.INSERT, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        List<DeferredAuthorizationScope.TablePermission> permissions = new ArrayList<>(List.of(permission));
        List<DeferredAuthorizationScope.ModelSnapshot> models = new ArrayList<>();
        if (generated) {
            permissions.add(new DeferredAuthorizationScope.TablePermission(declaration.table(), Set.of("source_payload"),
                    Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                    new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(),
                            java.util.Map.of("source_payload", Optional.empty()))));
            models.add(new DeferredAuthorizationScope.ModelSnapshot("fixture-model", "fixture-incarnation", 1,
                    "fixture-version", "1".repeat(64)));
        }
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                permissions, Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, models))));
        String fingerprint = WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent("q-cdc", "tenant-a", "catalog",
                        "schema.target", "INSERT", 42L, new byte[]{2}, "alice",
                        receipt, null, source),
                List.of(new byte[]{3}));
        return new WriteCommitEntry("q-cdc", "catalog", "schema.target",
                WriteCommitState.PENDING, 1_000L, List.of(new byte[]{3}), "INSERT",
                fingerprint, "tenant-a", "alice", receipt, 42L, new byte[]{2},
                fingerprint, null, null, 0L, null, null, source);
    }
}
