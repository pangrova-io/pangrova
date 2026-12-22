package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.event;

import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;

/** Genuine SDK generation and one PostgreSQL publication/configuration transaction, including recovery. */
final class ModeChangeCompletionFixture {
    private ModeChangeCompletionFixture() {}

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture previous,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            DefinitionRevision definition, Generation old, PhysicalTableRef destination, long epoch,
            DynamicRbacAccessControl access) throws Exception {
        var header = repository.findObject(old.object()).orElseThrow();
        var sameMode = new AttemptCommandIntent.ModeChange(header.refreshMode(), header.incrementalStrategy(),
                header.incrementalStrategy());
        var noWork = repository.observeUnchanged(header, CommandId.random(), definition.definer(), sameMode);
        assertThat(noWork.generation()).isEqualTo(old.id());
        assertThat(new JdbcMaterializationRepository(previous.db()).observeUnchanged(
                header, noWork.commandId(), definition.definer(), sameMode)).isEqualTo(noWork);
        var createIfAbsent = new AttemptCommandIntent.Definition(MaterializationDefinitionOperation.CREATE,
                header.kind(), definition.binding().canonicalSql(), definition.definer(), definition.definerGroups(),
                definition.securityMode(), header.refreshMode(), header.incrementalStrategy(), Optional.empty(),
                definition.sessionProperties(), true);
        var noCreate = repository.observeUnchanged(header, CommandId.random(), definition.definer(), createIfAbsent);
        assertThat(noCreate.generation()).isEqualTo(old.id());
        assertThat(repository.findActiveAttempt(old.object())).isEmpty();

        var lifetime = new TestConnectorQuery("mode-completion-" + UUID.randomUUID(),
                definition.definer().name(), header.id().tenant().value(), previous.actor().sessionProperties());
        previous.metadata().beginQuery(lifetime.metadataSession());
        try {
            var actor = new QuerySession(lifetime.authority().queryId(), previous.actor().sessionProperties(),
                    previous.actor().userIdentity(), previous.actor().tenantId(), Optional.empty(),
                    previous.actor().traceContext(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority())
                    .withInternalMaterializationExecution();
            var fixture = new AffectedKeyInsertReadFenceIntegrationTest.Fixture(previous.db(), previous.sdk(),
                    previous.registry(), previous.metadata(), actor);
            var request = new AttemptCommandIntent.ModeChange(RefreshMode.FULL, Optional.empty(), Optional.empty());
            var command = CommandId.random();
            var committed = PausedReplacementFixture.commit(fixture, repository, provider, header, definition,
                    destination, epoch, access, command, Optional.empty(), Optional.of(request));
            var attempt = repository.findAttempt(committed.reserved().attempt().id()).orElseThrow();
            var candidate = repository.findGeneration(committed.reserved().generation().id()).orElseThrow();
            var publication = new PublishCommand(old.object(), candidate, attempt, committed.evidence(), attempt.fence());
            var failing = new JdbcMaterializationRepository(JdbcMutationFault.afterMutation(fixture.db(),
                    "UPDATE materialization.commands SET result_reference=", new SQLException("after mode receipt"), null));
            assertThatThrownBy(() -> failing.publish(publication,
                    event(MaterializationEventType.GENERATION_PUBLISHED, old.object())))
                    .isInstanceOf(MaterializationException.class);
            assertThat(repository.findObject(old.object())).contains(header);
            assertThat(repository.findGeneration(old.id()).orElseThrow().state()).isEqualTo(GenerationState.PUBLISHED);
            assertThat(repository.findAttempt(attempt.id()).orElseThrow().state()).isEqualTo(AttemptState.COMMITTED);
            assertThat(repository.findGeneration(candidate.id()).orElseThrow().state()).isEqualTo(GenerationState.COMMITTED);
            assertThat(repository.findAttemptCommand(old.object().tenant(), command).orElseThrow().publication()).isEmpty();

            // Recover through the genuine coordinator reconciliation and SDK evidence path.
            PausedReplacementFixture.reconcile(fixture, repository, committed.reserved(), epoch, true);
            var head = repository.findObject(old.object()).orElseThrow();
            assertThat(head.revision()).isEqualTo(header.revision() + 1);
            assertThat(head.publishedGeneration()).contains(candidate.id());
            assertThat(head.refreshMode()).isEqualTo(RefreshMode.FULL);
            assertThat(head.incrementalStrategy()).isEmpty();
            assertThat(repository.findAttemptCommand(old.object().tenant(), command).orElseThrow().publication())
                    .get().satisfies(receipt -> {
                        assertThat(receipt.generation()).isEqualTo(candidate.id());
                        assertThat(receipt.modeConfigurationApplied()).isTrue();
                    });
            assertThat(repository.findMaterializationCommand(old.object().tenant(), noWork.commandId())).contains(noWork);
            assertThat(repository.findMaterializationCommand(old.object().tenant(), noCreate.commandId())).contains(noCreate);
            var historicalGeneration = repository.findGeneration(old.id()).orElseThrow();
            assertThat(historicalGeneration.state()).isEqualTo(GenerationState.RETIRED);
            var historicalAttempt = repository.findAttempt(old.producingAttempt()).orElseThrow();
            var historical = repository.publish(new PublishCommand(old.object(), historicalGeneration,
                            historicalAttempt, historicalAttempt.evidence().orElseThrow(), historicalAttempt.fence()),
                    event(MaterializationEventType.GENERATION_PUBLISHED, old.object()));
            assertThat(historical.newlyPublished()).isFalse();
            assertThat(historical.generation().id()).isEqualTo(old.id());
            assertThat(historical.object().publishedGeneration()).contains(candidate.id());
        } finally {
            lifetime.seal();
            previous.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }
}
