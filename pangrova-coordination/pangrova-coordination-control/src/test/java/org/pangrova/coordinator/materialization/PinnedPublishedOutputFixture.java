package org.pangrova.coordinator.materialization;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.BaseEvidence;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.usecase.ReaderPinLeases;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.coordinator.task.TestConnectorQuery;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary logical reader keeps its originally published output across generation retirement. */
final class PinnedPublishedOutputFixture {
    private PinnedPublishedOutputFixture() {}

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, Generation generation, BaseEvidence original) throws Exception {
        var logical = generation.object().name().parts();
        var tenant = generation.object().tenant().value();
        var user = fixture.actor().userIdentity().principal();
        String id = "published-reader-" + UUID.randomUUID();
        var props = Map.of("catalog", logical.get(0), "schema", logical.get(1));
        var lifetime = new TestConnectorQuery(id, user, tenant, props);
        var anchor = new JdbcExecutionAnchorStore(fixture.db()).tryAcquire(id, "fixture-owner",
                UUID.randomUUID().toString(), Duration.ofMinutes(10)).orElseThrow();
        var session = new QuerySession(id, props, new UserIdentity(user, Set.of(), Map.of(), Instant.EPOCH),
                tenant, Optional.empty(), fixture.actor().traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority());
        var leases = ReaderPinLeases.forActiveQueries(repository, Instant::now);
        var catalog = new JdbcMaterializationCatalog(fixture.db());
        var commits = new JdbcNativeMaterializationCommits(fixture.db());
        var publication = catalog.findPublished(generation.object()).orElseThrow();
        fixture.metadata().beginQuery(lifetime.metadataSession());
        try {
            var connector = SessionContextConverter.toConnectorSession(session, logical.get(0), logical.get(1));
            var pinner = new MaterializationReadPin(Optional.of(leases), connector, Optional.of(commits),
                    fixture.registry());
            var resolver = new DurableDynamicTableResolver(
                    new PlanningMaterializations(catalog, tenant, OptionalLong.empty()),
                    logical.get(0), logical.get(1), pinner);
            var target = resolver.resolve(logical).orElseThrow();
            assertThat(repository.findReaderPins(generation.id())).hasSize(1);
            retire(repository, generation);
            assertThat(commits.pinnedPublication(publication,
                    org.pangrova.materialization.api.domain.ReaderId.query(new QueryId(id)), user)).contains(original);
            var held = commits.pinnedGenerationOutput(publication,
                    org.pangrova.materialization.api.domain.ReaderId.query(new QueryId(id)), user).orElseThrow();
            assertThat(held.attemptId()).isEqualTo(generation.producingAttempt().value());
            assertThat(held.version()).isEqualTo(original.publishedSnapshot());
            assertThat(held.fingerprint()).isEqualTo(generation.evidence().orElseThrow().commitFingerprint());
            assertThat(held.manifestSha256()).isEqualTo(generation.evidence().orElseThrow().manifestHash());
            assertThat(commits.generationOutput(generation)).contains(held);
            var reads = new PlanningReadBindingResolver(fixture.registry(), connector,
                    fixture.registry().tableStatistics(), pinner::pinnedPublication);
            var physical = target.physical();
            var selected = reads.resolve(physical.catalog(), physical.schema(), physical.table()).orElseThrow();
            assertThat(selected.snapshotId()).hasValue(original.publishedSnapshot());
            assertThat(selected.declaration().metadata().columns()).doesNotContain("later_note");
            assertThat(repository.findReaderPins(generation.id())).hasSize(1);
        } finally {
            lifetime.seal();
            fixture.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
            new QueryReaderPinLifecycle(leases).release(id);
            new JdbcExecutionAnchorStore(fixture.db()).yield(anchor);
        }
        assertThat(repository.findReaderPins(generation.id())).isEmpty();
    }

    private static void retire(JdbcMaterializationRepository repository, Generation generation) {
        var header = repository.findObject(generation.object()).orElseThrow();
        var dropping = header.transitionTo(ObjectState.DROPPING, header.revision(), Instant.now());
        var event = AffectedKeyInsertReadFenceIntegrationTest.event(MaterializationEventType.OBJECT_DROPPED,
                generation.object());
        repository.updateObject(dropping, header.revision(), CommandId.random(), event);
        var dropped = dropping.dropped(dropping.revision(), Instant.now());
        repository.dropObject(dropped, Optional.of(generation.id()), dropping.revision(), CommandId.random(),
                AffectedKeyInsertReadFenceIntegrationTest.event(MaterializationEventType.OBJECT_DROPPED,
                        generation.object()));
        assertThat(repository.findGeneration(generation.id()).orElseThrow().state()).isEqualTo(GenerationState.RETIRED);
    }
}
