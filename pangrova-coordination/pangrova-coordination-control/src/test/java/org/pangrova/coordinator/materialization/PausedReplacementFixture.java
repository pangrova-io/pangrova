package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.port.DefinitionChange;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.strategy.FullRefreshStrategyFactory;
import org.pangrova.materialization.usecase.MaterializationReconciler;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.event;

/** A real SDK commit on a replacement Definition, followed by exact PostgreSQL publication or recovery. */
final class PausedReplacementFixture {

    private PausedReplacementFixture() {}

    static void verify(MaterializationRuntimeQualification mode,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture previous, JdbcMaterializationRepository repository,
            IcebergMaterializationSourceProvider provider, DefinitionRevision original, Generation old,
            PhysicalTableRef destination, long epoch, DynamicRbacAccessControl access) throws Exception {
        MaterializationStatusFixture.initial(previous, old, access);
        if (mode == MaterializationRuntimeQualification.PAUSED_REPLACEMENT_DIRECT) {
            AtomicPauseFixture.verify(previous, old);
        }
        var header = repository.findObject(old.object()).orElseThrow();
        var pause = AtomicPauseFixture.command(header, SchedulePauseAction.SUSPEND);
        repository.controlSchedule(pause);
        var suspended = repository.findObject(old.object()).orElseThrow();

        var lifetime = new TestConnectorQuery("paused-replacement-" + UUID.randomUUID(),
                original.definer().name(), header.id().tenant().value(), previous.actor().sessionProperties());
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
            var definition = replacement(original, fixture, access);
            var pending = suspended.withReplacement(definition.revision(), RefreshMode.FULL, Optional.empty(),
                    definition.definer(), suspended.revision(), Instant.now());
            var command = CommandId.random();
            var newLag = new TargetLag(Duration.ofMinutes(10));
            var replacement = new DefinitionChange.Replace(
                    AffectedKeyInsertReadFenceIntegrationTest.definitionIntent(pending, definition, Optional.of(newLag),
                            MaterializationDefinitionOperation.CREATE_OR_REPLACE));
            if (mode == MaterializationRuntimeQualification.PAUSED_REPLACEMENT_DIRECT) {
                var beforeSchedule = repository.findSchedule(header.id()).orElseThrow();
                var failing = new JdbcMaterializationRepository(JdbcMutationFault.afterMutation(fixture.db(),
                        "INSERT INTO materialization.events", new java.sql.SQLException("after replacement event"), null));
                assertThatThrownBy(() -> failing.replaceDefinition(definition, pending, suspended.revision(),
                        command, replacement, event(MaterializationEventType.OBJECT_ALTERED, header.id())))
                        .isInstanceOf(MaterializationException.class);
                assertThat(repository.findObject(header.id())).contains(suspended);
                assertThat(repository.findDefinition(header.id(), definition.revision())).isEmpty();
                assertThat(repository.findAttemptCommand(header.id().tenant(), command)).isEmpty();
                assertThat(repository.findSchedule(header.id())).contains(beforeSchedule);
            }
            repository.replaceDefinition(definition, pending, suspended.revision(), command, replacement,
                    event(MaterializationEventType.OBJECT_ALTERED, header.id()));
            assertThat(repository.findSchedule(header.id()).orElseThrow().targetLag()).contains(newLag);
            verifyHead(repository, fixture, old, ObjectState.SUSPENDED, ScheduleState.SUSPENDED);
            MaterializationStatusFixture.pending(fixture, old, access, Optional.empty(), false);
            var committed = commit(fixture, repository, provider, pending, definition, destination, epoch, access, command, Optional.empty());
            MaterializationStatusFixture.pending(fixture, old, access, Optional.of(committed.reserved().attempt().id()), true);
            finish(mode, fixture, repository, old, committed, command, epoch, access);
        } finally {
            lifetime.seal();
            previous.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }

    private static DefinitionRevision replacement(DefinitionRevision original,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, DynamicRbacAccessControl access) {
        String sql = "SELECT group_key AS g, COUNT(*) AS n, SUM(amount) AS total "
                + "FROM lake.raw.events WHERE amount > 0 GROUP BY group_key";
        var compiled = fixture.compile(sql, fixture.actor(), access);
        return new DefinitionRevision(original.object(), original.revision() + 1, sql,
                new DefinitionFingerprint(sql, Sha256Digests.sha256Hex(
                        compiled.plan().serializeValidated(compiled.compiler()))),
                original.outputSchema(), original.sources(), original.dependencies(),
                original.policySnapshot(), original.securityMode(), original.definer(),
                original.definerGroups(), original.sessionProperties(), Instant.now());
    }

    record Committed(AffectedKeyInsertReadFenceIntegrationTest.Reserved reserved, CommitEvidence evidence) {}

    static Committed commit(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            MaterializationObject pending, DefinitionRevision definition, PhysicalTableRef destination,
            long epoch, DynamicRbacAccessControl access, CommandId command, Optional<ScheduleClaim> claim) throws Exception {
        return commit(fixture, repository, provider, pending, definition, destination, epoch, access, command, claim,
                Optional.empty());
    }

    static Committed commit(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            MaterializationObject pending, DefinitionRevision definition, PhysicalTableRef destination,
            long epoch, DynamicRbacAccessControl access, CommandId command, Optional<ScheduleClaim> claim,
            Optional<AttemptCommandIntent> requestedIntent) throws Exception {
        String tenant = pending.id().tenant().value();
        var id = AttemptId.random();
        var snapshot = provider.describeExactSelected(SOURCE, tenant, fixture.selected("raw", "events"),
                definition.policySnapshot().fingerprints().get(SOURCE));
        var target = provider.pin(SOURCE, tenant, snapshot, id.value().toString());
        try {
            var reserved = AffectedKeyInsertReadFenceIntegrationTest.reserve(repository, fixture, pending,
                    definition, new AffectedKeyInsertReadFenceIntegrationTest.ReservationInput(
                            id, snapshot, org.pangrova.materialization.api.enums.RefreshKind.FULL,
                            Optional.empty(), destination),
                    new AffectedKeyInsertReadFenceIntegrationTest.ReservationFence(
                            epoch, UUID.randomUUID().toString(), claim, command, requestedIntent),
                    List.of(target));
            assertThat(reserved.attempt().baseObjectRevision()).isEqualTo(pending.revision());
            var plan = new FullRefreshStrategyFactory().create().plan(new RefreshContext(definition, Optional.empty(),
                    reserved.attempt().sourceVector(), destination, Map.of(), Optional.empty(), PartitionAlignment.NONE));
            var deployment = RetainedCatalogDeployment.open(fixture.registry(), destination.catalog(), tenant);
            var reads = Map.of("lake.raw.events", AffectedKeyInsertReadFenceIntegrationTest.Fixture.retained(
                    provider.resolveExactSnapshot(target), deployment));
            var allocated = AffectedKeyInsertReadFenceIntegrationTest.allocate(fixture, reserved, plan, provider,
                    target, Optional.empty(), reads, access);
            new JdbcMaterializationPlanAdmissions(fixture.db()).admit(allocated.admission());
            var table = fixture.sdk().loadTable(TableIdentifier.of(destination.schema(), destination.table()));
            var file = AffectedKeyInsertReadFenceIntegrationTest.aggregateFile(table, "x", 1, 4);
            byte[] fragment = ("[" + ContentFileParser.toJson(file, table.spec()) + "]").getBytes(StandardCharsets.UTF_8);
            var intent = AffectedKeyInsertReadFenceIntegrationTest.intent(reserved, allocated, List.of(fragment));
            var journal = new JdbcWriteCommitJournal(fixture.db());
            assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
            assertThat(journal.tryBeginPublication(intent, reserved.anchor().fencingToken())).isTrue();
            var session = fixture.connectorSession(destination.schema());
            var publisher = (DistributedWritePublicationMetadata)
                    fixture.registry().metadataForQuery(destination.catalog(), session);
            var publication = publisher.finishDistributedWriteWithPublication(session, allocated.output().handle(),
                    intent.fragments(), intent.commitContext());
            journal.recordPublication(intent.queryId(), intent.commitFingerprint(), publication.finalization());
            assertThat(journal.recordTerminalOutcome(intent, reserved.anchor().fencingToken(), WriteCommitState.COMMITTED))
                    .isTrue();
            journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
            journal.purge(intent.queryId());
            var persisted = new JdbcNativeMaterializationCommits(fixture.db()).capture(intent.queryId()).orElseThrow();
            assertThat(persisted.belongsTo(reserved.attempt())).isTrue();
            var evidence = persisted.evidence("iceberg");
            assertThat(evidence.commitFingerprint()).isEqualTo(intent.commitFingerprint());
            assertThat(evidence.manifestHash())
                    .isEqualTo(HexFormat.of().formatHex(publication.finalization().manifestSha256()));
            repository.recordCommitEvidence(id, evidence, Instant.now());
            assertThat(repository.findAttempt(id).orElseThrow().state()).isEqualTo(AttemptState.COMMITTED);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(publication.finalization().publishedVersion());
            try (var files = table.newScan().planFiles()) {
                assertThat(files).singleElement().satisfies(task -> {
                    assertThat(task.file().location()).isEqualTo(file.location());
                });
            }
            try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(file.location())).project(table.schema())
                    .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema)).build()) {
                assertThat(rows).singleElement().satisfies(row -> {
                    assertThat(row.getField("g").toString()).isEqualTo("x");
                    assertThat(row.getField("n")).isEqualTo(1L);
                    assertThat(row.getField("total")).isEqualTo(4L);
                });
            }
            return new Committed(reserved, evidence);
        } finally {
            provider.unpin(target);
        }
    }

    private static void finish(MaterializationRuntimeQualification mode,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, JdbcMaterializationRepository repo,
            Generation old, Committed committed, CommandId command, long epoch,
            DynamicRbacAccessControl access) {
        var reserved = committed.reserved();
        var attempt = repo.findAttempt(reserved.attempt().id()).orElseThrow();
        var generation = repo.findGeneration(reserved.generation().id()).orElseThrow();
        var publish = new PublishCommand(old.object(), generation, attempt, committed.evidence(), attempt.fence());
        verifyHead(repo, fixture, old, ObjectState.SUSPENDED, ScheduleState.SUSPENDED);

        if (mode == MaterializationRuntimeQualification.PAUSED_REPLACEMENT_STALE) {
            // A separate coordinator completes explicit RESUME after the original attempt was reserved.
            CompletableFuture.runAsync(() -> resume(new JdbcMaterializationRepository(fixture.db()), old)).join();
            MaterializationStatusFixture.pending(fixture, old, access, Optional.of(attempt.id()), false);
            assertThatThrownBy(() -> repo.publish(publish, event(MaterializationEventType.GENERATION_PUBLISHED, old.object())))
                    .isInstanceOfSatisfying(MaterializationException.class, failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CONCURRENT_PUBLICATION));
            reconcile(fixture, repo, reserved, epoch, false);
            MaterializationStatusFixture.pending(fixture, old, access, Optional.empty(), false);
            verifyHead(repo, fixture, old, ObjectState.ACTIVE, ScheduleState.ACTIVE);
            assertThat(repo.findAttempt(attempt.id()).orElseThrow().state()).isEqualTo(AttemptState.SUPERSEDED);
            assertThat(repo.findGeneration(generation.id()).orElseThrow().state()).isEqualTo(GenerationState.COMMITTED);
            return;
        }
        if (mode == MaterializationRuntimeQualification.PAUSED_REPLACEMENT_RECOVERY) {
            reconcile(fixture, repo, reserved, epoch, true);
        } else {
            MaterializationStatusFixture.publicationSnapshot(fixture, old, generation, attempt.id(),
                    () -> assertThat(repo.publish(publish,
                            event(MaterializationEventType.GENERATION_PUBLISHED, old.object())).newlyPublished()).isTrue());
            assertThat(repo.publish(publish, event(MaterializationEventType.GENERATION_PUBLISHED, old.object())).newlyPublished())
                    .isFalse();
        }
        MaterializationStatusFixture.pending(fixture, generation, access, Optional.empty(), false);
        verifyHead(repo, fixture, generation, ObjectState.SUSPENDED, ScheduleState.SUSPENDED);
        assertThat(repo.findGeneration(old.id()).orElseThrow().state()).isEqualTo(GenerationState.RETIRED);
        assertThat(repo.findAttempt(attempt.id()).orElseThrow().state()).isEqualTo(AttemptState.PUBLISHED);
        assertThat(repo.findAttemptCommand(old.object().tenant(), command).orElseThrow().publication())
                .get().satisfies(result -> {
                    assertThat(result.attempt()).isEqualTo(attempt.id());
                    assertThat(result.generation()).isEqualTo(generation.id());
                });
        resume(repo, generation);
        verifyHead(repo, fixture, generation, ObjectState.ACTIVE, ScheduleState.ACTIVE);
    }

    static void reconcile(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repo, AffectedKeyInsertReadFenceIntegrationTest.Reserved reserved,
            long epoch, boolean adopt) {
        var anchors = new JdbcExecutionAnchorStore(fixture.db());
        assertThat(anchors.yield(reserved.anchor())).isTrue();
        try (var coordination = new HighAvailabilityCoordinationService(new JdbcDistributedLease(fixture.db()), anchors)) {
            String name = "paused-recovery-" + UUID.randomUUID();
            assertThat(coordination.acquireQueryOwnership(name, "fixture-owner")).isTrue();
            var fence = new CoordinatorExecutionFence(coordination, name, () -> epoch);
            var commits = new JdbcNativeMaterializationCommits(fixture.db());
            var verifier = new NativeCommitPublicationVerifier(commits);
            var recovery = new NativeCommitRecovery(commits,
                    new CoordinatorPhysicalGenerationStore(fixture.registry(), new OtelExecutionTraceContextFactory()),
                    fixture.registry());
            var reconciler = new MaterializationReconciler(repo, recovery, verifier, fence, fence,
                    Instant::now, Duration.ofSeconds(10));
            var report = reconciler.runOnce(Duration.ZERO);
            assertThat(report.failed()).isZero();
            assertThat(report.adopted()).isEqualTo(adopt ? 1 : 0);
            assertThat(report.superseded()).isEqualTo(adopt ? 0 : 1);
            assertThat(reconciler.runOnce(Duration.ZERO).examined()).isZero();
            coordination.releaseQueryOwnership(name, "fixture-owner");
        }
    }

    private static void resume(JdbcMaterializationRepository repo, Generation current) {
        var header = repo.findObject(current.object()).orElseThrow();
        repo.controlSchedule(AtomicPauseFixture.command(header, SchedulePauseAction.RESUME));
    }

    private static void verifyHead(JdbcMaterializationRepository repo,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation generation,
            ObjectState state, ScheduleState schedule) {
        var projection = new JdbcMaterializationCatalog(fixture.db()).findPublished(generation.object()).orElseThrow();
        assertThat(projection.generation()).isEqualTo(generation.id());
        assertThat(projection.definitionRevision()).isEqualTo(generation.definitionRevision());
        assertThat(projection.state()).isEqualTo(state);
        assertThat(repo.findSchedule(generation.object()).orElseThrow().state()).isEqualTo(schedule);
    }
}
