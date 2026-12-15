package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.flywaydb.core.Flyway;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.query.execution.MaterializationSchedulerOracle;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.port.DefinitionPlanner;
import org.pangrova.materialization.api.port.ExecutionEngine;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.api.refresh.RefreshStrategy;
import org.pangrova.materialization.api.refresh.StrategyCompatibility;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.materialization.strategy.FullRefreshStrategyFactory;
import org.pangrova.materialization.strategy.RefreshSql;
import org.pangrova.materialization.usecase.CreateMaterialization;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore.PendingMember;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;

import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;

/** Actual kernel attempt lifecycle, original PG/SDK allocation and failed protected pre-dispatch. */
final class KernelRetainedFullAllocationFixture {
    private KernelRetainedFullAllocationFixture() {}

    record Runtime(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            IcebergMaterializationSourceProvider provider, JdbcMaterializationRepository repository,
            JdbcMaterializationPlanAdmissions admissions, DynamicRbacAccessControl access, Table source,
            Schema candidateSchema, long epoch, MaterializationRuntimeQualification mode,
            JdbcExecutionAnchorStore anchors, ExecutionAnchor anchor,
            JdbcMaterializationRetainedReadHolds holds, AtomicReference<SourceSnapshotRef> expected) {}

    static void exercise(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            IcebergMaterializationSourceProvider provider, JdbcMaterializationRepository repository,
            JdbcMaterializationPlanAdmissions admissions, DynamicRbacAccessControl access, Table source,
            Schema candidateSchema, long epoch, MaterializationRuntimeQualification mode) throws Exception {
        var process = ProcessIncarnationStore.open(Files.createTempDirectory("kernel-retained-proof-"));
        var tracker = new CoordinatorTaskTracker();
        var anchors = new JdbcExecutionAnchorStore(fixture.db());
        var anchor = anchors.tryAcquire(fixture.actor().queryId(), "kernel-fixture", process.identity().incarnationId(),
                Duration.ofMinutes(10)).orElseThrow();
        var states = new JdbcQueryStateJournal(fixture.db(),
                new StateJournalConfig("JDBC", null, 10, 16, 24, 1024), process.identity());
        try {
            assertThat(states.reserveCoordinatorStatement(anchor)).isTrue();
            states.appendFencedAdmissionSync(event(anchor, "QUEUED", null), anchor);
            tracker.openQueryIssuance(anchor.executionId());
            var runtime = new Runtime(fixture, provider, repository, admissions, access, source, candidateSchema,
                    epoch, mode, anchors, anchor, new JdbcMaterializationRetainedReadHolds(fixture.db()),
                    new AtomicReference<>());
            var result = runKernel(runtime);
            if (runtime.mode() != MaterializationRuntimeQualification.KERNEL_RETAINED_PLAN_FAILURE) {
                requireQuarantinedNotDrained(runtime, result.attempt());
            }
            if (runtime.mode() == MaterializationRuntimeQualification.KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE) {
                upgradeHistoricalQuarantine(runtime, result.attempt());
            }
            tracker.sealQueryIssuance(anchor.executionId());
            states.appendOwnedTerminalSync(event(anchor, "FAILED", new QueryTerminalOutcome(ResultDisposition.NONE,
                    new QueryFailure("VALIDATION", "EXECUTION", result.failure().getMessage()), null)), anchor);
            tracker.requireQueryExecutionDrained(anchor.executionId());
            assertThat(states.durableRetirement().orElseThrow().test(anchor)).isTrue();
            assertPositiveDrain(runtime, result.attempt());
            verifyRelease(runtime, result.attempt());
        } finally {
            states.close();
            process.closeAfterDrain(() -> { });
        }
    }

    private record Result(AttemptId attempt, Throwable failure) {}

    private static Result runKernel(Runtime runtime) throws Exception {
        var fixture = runtime.fixture();
        String tenant = fixture.actor().tenantId();
        String actor = fixture.actor().userIdentity().principal();
        var principal = new Principal(actor);
        String logicalName = "kernel_retained_" + UUID.randomUUID().toString().replace("-", "");
        var object = new MaterializationId(new TenantId(tenant), QualifiedName.parse("lake.raw." + logicalName));
        grantCreate(fixture, actor, logicalName);
        var catalog = new JdbcMaterializationCatalog(fixture.db());
        var actualPlanner = new CoordinatorMaterializationPlanner(fixture.compiler(fixture.actor()), fixture.actor(),
                fixture.registry(), catalog, new TenantId(tenant), runtime.access());
        var planner = exactPlanner(actualPlanner, runtime);
        var pinner = new CoordinatorSourceSnapshotPinner(fixture.registry(), Optional.of(
                new CoordinatorSourceSnapshotPinner.OriginalRetentionAuthority(
                        new CoordinatorRetainedReadHolds(fixture.registry(), runtime.holds()),
                        query -> runtime.anchors().current(query).orElseThrow())));
        var extensions = extensions(runtime);
        var anchor = runtime.anchor();
        var engine = engine(runtime, extensions);
        var service = new MaterializationService(new KernelPorts(runtime.repository(), catalog, planner, engine, pinner,
                new CoordinatorMaterializationAuthorizer(fixture.actor(), runtime.access()),
                (id, duration) -> new ExecutionFence(anchor.executionId(), runtime.epoch(), anchor.expiresAt()),
                (fence, now) -> {
                    assertThat(fence.isExpiredAt(now)).isFalse();
                    assertThat(runtime.anchors().current(fence.executionAnchor()).orElseThrow().fencingToken())
                            .isEqualTo(anchor.fencingToken());
                    assertThat(new JdbcDistributedLease(fixture.db()).currentHolder("coordinator_leader")
                            .orElseThrow().epoch()).isEqualTo(fence.controlEpoch());
                }, verification -> { throw new AssertionError("failed fixture cannot publish"); },
                extensions, new UuidIdGenerator(), new CoordinatorClock()));
        var failure = catchThrowable(() -> service.create(new CreateMaterialization(object,
                MaterializationKind.DYNAMIC_TABLE, "SELECT group_key AS g, COUNT(*) AS n, SUM(amount) AS total FROM lake.raw.events GROUP BY group_key",
                principal, principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), Optional.empty(),
                Map.of(), CommandId.random(), false)));
        assertThat(failure).isInstanceOf(RuntimeException.class);
        assertThat(failure).hasStackTraceContaining(runtime.mode() == MaterializationRuntimeQualification.KERNEL_RETAINED_PLAN_FAILURE
                ? "admitted schema" : "nonexistent_amount");
        var id = originalAttempt(runtime);
        var attempt = runtime.repository().findAttempt(id).orElseThrow();
        assertThat(attempt.sourceVector().snapshotOf(SOURCE)).contains(runtime.expected().get());
        assertThat(runtime.source().currentSnapshot().snapshotId())
                .isNotEqualTo(runtime.holds().find(id).orElseThrow().reservation().selection(RetainedReadRole.TARGET).selectedSnapshot());
        assertThat(runtime.holds().find(id).orElseThrow().states())
                .containsExactlyEntriesOf(Map.of(RetainedReadRole.TARGET, RetainedReadHoldState.HELD));
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.attempt_plan_admissions WHERE attempt_id=?")).isZero();
        assertThatThrownBy(() -> new CoordinatorSourceSnapshotPinner(fixture.registry()).selectRetention(attempt))
                .hasMessageContaining("qualified original retained FULL");
        return new Result(id, failure);
    }

    private static DefinitionPlanner exactPlanner(CoordinatorMaterializationPlanner actual, Runtime runtime) {
        return new DefinitionPlanner() {
            @Override public String canonicalDefinitionSql(String sql) { return actual.canonicalDefinitionSql(sql); }

            @Override public PlannedDefinition plan(PlanningRequest request) {
                var planned = actual.plan(request);
                var read = runtime.fixture().selected("raw", "events");
                var original = runtime.provider().describeExactSelected(SOURCE, runtime.fixture().actor().tenantId(),
                        read, planned.policySnapshot().fingerprints().get(SOURCE));
                assertThat(planned.sourceVector().snapshotOf(SOURCE).orElseThrow().snapshotToken())
                        .isEqualTo(Long.toString(read.snapshotId().orElseThrow()));
                runtime.expected().set(original);
                // Move the actual head after real planning, before the kernel reserves the role.
                try {
                    runtime.source().newAppend().appendFile(AffectedKeyInsertReadFenceIntegrationTest.rawFile(
                            runtime.source(), 2, "later", 9)).commit();
                } catch (java.io.IOException failure) {
                    throw new IllegalStateException("cannot append fixture row", failure);
                }
                return new PlannedDefinition(planned.binding(), planned.outputSchema(),
                        new SourceVector(Map.of(SOURCE, original), planned.sourceVector().canonicalVersion()),
                        planned.dependencies(), planned.policySnapshot(), planned.supportedRefreshKinds(),
                        planned.partitionAlignment());
            }
        };
    }

    private static MaterializationExtensionRegistry extensions(Runtime runtime) {
        var actual = new FullRefreshStrategyFactory().create();
        if (runtime.mode() != MaterializationRuntimeQualification.KERNEL_RETAINED_PLAN_FAILURE) {
            return MaterializationExtensionRegistry.discover(KernelRetainedFullAllocationFixture.class.getClassLoader());
        }
        RefreshStrategy revalidating = new RefreshStrategy() {
            @Override public StrategyId id() { return actual.id(); }
            @Override public RefreshKind kind() { return actual.kind(); }
            @Override public StrategyCompatibility validate(RefreshContext context) { return actual.validate(context); }
            @Override public void verify(RefreshPlan plan, ChangeProof proof) { actual.verify(plan, proof); }

            @Override public RefreshPlan plan(RefreshContext context) {
                var original = runtime.holds().find(originalAttempt(runtime)).orElseThrow();
                assertThat(original.states().values()).containsOnly(RetainedReadHoldState.HELD);
                runtime.provider().resolveExactSnapshot(original.reservation().selection(RetainedReadRole.TARGET)
                        .expectedPin(original.reservation().scope()));
                // A genuine independent SDK schema change fails the strategy's precise source recheck.
                runtime.source().refresh();
                runtime.source().updateSchema().addColumn("changed_before_execution", Types.StringType.get()).commit();
                runtime.provider().observeExactSnapshot(SOURCE, runtime.fixture().actor().tenantId(), runtime.expected().get());
                return actual.plan(context);
            }
        };
        return new MaterializationExtensionRegistry(List.of(), List.of(revalidating), List.of(), List.of());
    }

    private static ExecutionEngine engine(Runtime runtime, MaterializationExtensionRegistry extensions) {
        if (runtime.mode() == MaterializationRuntimeQualification.KERNEL_RETAINED_PLAN_FAILURE) {
            return request -> { throw new AssertionError("rejected plan must not reach execution"); };
        }
        return request -> {
            assertThat(request.retainedRead()).contains(runtime.holds().find(request.attempt().id())
                    .orElseThrow().reservation());
            var original = request.retainedRead().orElseThrow();
            assertThat(request.heldSources()).containsExactly(original.selection(RetainedReadRole.TARGET).expectedPin(original.scope()));
            return failProtectedExecution(runtime, extensions, request);
        };
    }

    private static org.pangrova.materialization.api.port.ExecutionResult failProtectedExecution(Runtime runtime,
            MaterializationExtensionRegistry extensions, ExecutionRequest request) {
        var fixture = runtime.fixture();
        var candidate = request.attempt().candidateTable();
        // The real CTAS candidate can already exist before protected INSERT compilation fails.
        fixture.sdk().createTable(TableIdentifier.of(candidate.schema(), candidate.table()), runtime.candidateSchema(),
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        fixture.adopt(candidate.schema(), candidate.table());
        var authority = new MaterializationRetainedAdmission.RuntimeAuthority(runtime.admissions(), runtime.holds(),
                new JdbcNativeMaterializationCommits(fixture.db()), runtime.repository()::findGeneration,
                query -> runtime.anchors().current(query).orElseThrow(), (query, token) -> runtime.anchors().current(query)
                        .filter(current -> current.fencingToken() == token).isPresent(), extensions,
                fixture::compiler, runtime.access());
        var admission = MaterializationRetainedAdmission.selectFull(request, fixture.actor(), fixture.registry(), authority)
                .orElseThrow();
        var session = fixture.actor().withSourceSnapshots(admission.selectors());
        var compiler = fixture.compiler(session);
        var invalid = compiler.parseToAst("INSERT INTO " + RefreshSql.qualified(candidate)
                + " SELECT nonexistent_amount FROM lake.raw.events");
        MaterializationSchedulerOracle.prepare(fixture.registry(), session, compiler,
                AffectedKeyInsertReadFenceIntegrationTest.security(compiler, runtime.access()), invalid,
                AffectedKeyInsertReadFenceIntegrationTest.authorityResolver(fixture), admission);
        throw new AssertionError("invalid protected INSERT unexpectedly admitted");
    }

    private static void grantCreate(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, String actor,
            String table) {
        var roles = new JdbcRoleStore(fixture.db());
        String role = "kernel-retained-create-" + UUID.randomUUID().toString().substring(0, 8);
        roles.createRole(org.pangrova.security.api.policy.Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of(actor, role));
        new JdbcGrantStore(fixture.db()).addGrant(PrivilegeGrant.of(role, Privilege.CREATE_TABLE,
                "TABLE", "lake", "raw", table, null));
    }

    private static AttemptId originalAttempt(Runtime runtime) {
        try (var connection = runtime.fixture().db().getConnection(); var statement = connection.prepareStatement(
                "SELECT attempt_id FROM materialization.attempts WHERE execution_anchor=?")) {
            statement.setString(1, runtime.anchor().executionId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var id = new AttemptId(rows.getObject(1, UUID.class));
                assertThat(rows.next()).isFalse();
                return id;
            }
        } catch (java.sql.SQLException failure) {
            throw new IllegalStateException("cannot observe actual original kernel attempt", failure);
        }
    }

    private static void assertPositiveDrain(Runtime runtime, AttemptId id) throws Exception {
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.retained_execution_drain_receipts"
                + " WHERE attempt_id=? AND scope_kind='ALLOCATION_ONLY' AND task_count=0")).isOne();
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.retained_execution_enrollments WHERE attempt_id=?")).isZero();
        assertThat(runtime.anchors().isQueryRetired(runtime.anchor().executionId())).isTrue();
    }

    private static void requireQuarantinedNotDrained(Runtime runtime, AttemptId id) {
        var releases = new JdbcMaterializationRetainedReadReleases(runtime.fixture().db());
        assertThat(releases.pendingAfter(Optional.empty(), 1)).isEmpty();
        assertThatThrownBy(() -> releases.begin(id, RetainedReadRole.TARGET))
                .hasMessageContaining("begin retained read release").rootCause()
                .hasMessageContaining(runtime.mode() == MaterializationRuntimeQualification.KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE
                        ? "settled original attempt" : "exact positive retirement");
        var original = runtime.holds().find(id).orElseThrow().reservation();
        runtime.provider().resolveExactSnapshot(original.selection(RetainedReadRole.TARGET).expectedPin(original.scope()));
    }

    private static void verifyRelease(Runtime runtime, AttemptId id) throws Exception {
        var attempt = runtime.repository().findAttempt(id).orElseThrow();
        var generation = runtime.repository().findGenerationByAttempt(id).orElseThrow();
        var candidate = TableIdentifier.of(attempt.candidateTable().schema(), attempt.candidateTable().table());
        if (runtime.mode() != MaterializationRuntimeQualification.KERNEL_RETAINED_PLAN_FAILURE) {
            verifyQuarantinedSourceRelease(runtime, attempt, generation, candidate);
            return;
        }
        var releases = new CoordinatorRetainedReadRelease(runtime.fixture().registry(),
                new JdbcMaterializationRetainedReadReleases(runtime.fixture().db()));
        var report = releases.sweep(1);
        assertThat(attempt.state()).isEqualTo(AttemptState.FAILED);
        assertThat(generation.state()).isEqualTo(GenerationState.COLLECTED);
        assertThat(runtime.fixture().sdk().tableExists(candidate)).isFalse();
        assertThat(report.confirmed()).isOne();
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?")).isOne();
    }

    private static void verifyQuarantinedSourceRelease(Runtime runtime, RefreshAttempt attempt,
            Generation generation, TableIdentifier candidate) throws Exception {
        var id = attempt.id();
        assertThat(attempt.state()).isEqualTo(AttemptState.QUARANTINED);
        assertThat(generation.state()).isEqualTo(GenerationState.QUARANTINED);
        var physical = candidateIdentity(runtime, candidate);
        var hold = runtime.holds().find(id).orElseThrow();
        var original = hold.reservation();
        var pin = original.selection(RetainedReadRole.TARGET).expectedPin(original.scope());
        long snapshot = original.selection(RetainedReadRole.TARGET).selectedSnapshot();
        runtime.provider().resolveExactSnapshot(pin);
        runtime.source().refresh();
        long sourceHead = runtime.source().currentSnapshot().snapshotId();
        String tag = "pangrova_materialization_" + Sha256Digests.sha256Hex(pin.pinOwner()).substring(0, 32)
                + '_' + snapshot;
        Set<String> originalRefs = Set.copyOf(runtime.source().refs().keySet());
        assertThat(originalRefs).contains(tag);
        var store = new JdbcMaterializationRetainedReadReleases(runtime.fixture().db());
        assertThat(store.pendingAfter(Optional.empty(), 1)).containsExactly(new PendingMember(id, RetainedReadRole.TARGET));
        var intent = store.begin(id, RetainedReadRole.TARGET);
        assertThat(intent.confirmed()).isFalse();
        assertThat(runtime.provider().releaseRetainedRead(intent.request()).matches(intent.request())).isTrue();
        // Actual SDK CAS succeeded; lose its acknowledgement before the durable confirmation.
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?")).isZero();
        var releases = new CoordinatorRetainedReadRelease(runtime.fixture().registry(), store);
        var report = releases.sweep(1);
        assertThat(report.examined()).isOne();
        assertThat(report.confirmed()).isOne();
        assertThat(report.failed()).isZero();
        var confirmed = releases.release(id, RetainedReadRole.TARGET);
        assertThat(confirmed.id()).isEqualTo(intent.id());
        assertThat(confirmed.confirmed()).isTrue();
        assertThat(releases.release(id, RetainedReadRole.TARGET)).isEqualTo(confirmed);
        assertThat(store.pendingAfter(Optional.empty(), 1)).isEmpty();
        assertThat(count(runtime, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?")).isOne();
        assertThat(runtime.holds().find(id).orElseThrow()).isEqualTo(hold);
        runtime.source().refresh();
        var remaining = new java.util.HashSet<>(originalRefs);
        remaining.remove(tag);
        assertThat(runtime.source().refs().keySet()).containsExactlyInAnyOrderElementsOf(remaining);
        assertThat(runtime.source().currentSnapshot().snapshotId()).isEqualTo(sourceHead);
        assertThat(runtime.source().snapshot(snapshot)).isNotNull();
        requireCandidateUnchanged(runtime, attempt, generation, candidate, physical);
    }

    private record CandidateIdentity(String uuid, String location, String metadataLocation) {}

    private static CandidateIdentity candidateIdentity(Runtime runtime, TableIdentifier candidate) {
        var table = runtime.fixture().sdk().loadTable(candidate);
        var metadata = ((HasTableOperations) table).operations().refresh();
        return new CandidateIdentity(metadata.uuid(), metadata.location(), metadata.metadataFileLocation());
    }

    private static void requireCandidateUnchanged(Runtime runtime, RefreshAttempt attempt, Generation generation,
            TableIdentifier candidate, CandidateIdentity physical) {
        assertThat(runtime.repository().findAttempt(attempt.id())).contains(attempt);
        assertThat(runtime.repository().findGenerationByAttempt(attempt.id())).contains(generation);
        assertThat(candidateIdentity(runtime, candidate)).isEqualTo(physical);
        Instant horizon = Instant.now().plusSeconds(86400);
        assertThat(runtime.repository().findCollectableGenerations(horizon, horizon, 100))
                .noneMatch(eligible -> eligible.id().equals(generation.id()));
    }

    private static void upgradeHistoricalQuarantine(Runtime runtime, AttemptId id) throws java.sql.SQLException {
        // The new bounded scheduling hint is not authority: the old V230 function still refuses this role.
        assertThat(new JdbcMaterializationRetainedReadReleases(runtime.fixture().db())
                .pendingAfter(Optional.empty(), 1)).isEmpty();
        assertThatThrownBy(() -> new JdbcMaterializationRetainedReadReleases(runtime.fixture().db())
                .begin(id, RetainedReadRole.TARGET))
                .hasMessageContaining("begin retained read release").rootCause().hasMessageContaining("settled original attempt");
        var previous = originalRows(runtime, id);
        var v232 = Flyway.configure().dataSource(runtime.fixture().db()).locations("classpath:db/migration")
                .target("232").load();
        assertThat(v232.migrate().migrationsExecuted).isOne();
        v232.validate();
        assertThat(v232.info().applied()).hasSize(218);
        assertThat(v232.migrate().migrationsExecuted).isZero();
        assertOriginalEvidencePreserved(previous, originalRows(runtime, id));
        var current = Flyway.configure().dataSource(runtime.fixture().db()).locations("classpath:db/migration").load();
        assertThat(current.migrate().migrationsExecuted).isPositive();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        assertOriginalEvidencePreserved(previous, originalRows(runtime, id));
    }

    private static void assertOriginalEvidencePreserved(List<String> previous, List<String> current) {
        assertThat(current).hasSameSizeAs(previous);
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        for (int index = 0; index < previous.size(); index++) {
            String before = previous.get(index);
            String after = current.get(index);
            int separator = before.indexOf('=');
            assertThat(after.substring(0, after.indexOf('='))).isEqualTo(before.substring(0, separator));
            try {
                var expected = json.readTree(before.substring(separator + 1));
                var actual = json.readTree(after.substring(after.indexOf('=') + 1));
                expected.fields().forEachRemaining(field -> {
                    assertThat(actual.has(field.getKey())).as("original evidence column %s", field.getKey()).isTrue();
                    assertThat(actual.get(field.getKey())).as("original evidence column %s", field.getKey())
                            .isEqualTo(field.getValue());
                });
            } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
                throw new AssertionError("cannot compare preserved original evidence", failure);
            }
        }
    }

    private static List<String> originalRows(Runtime runtime, AttemptId id) throws java.sql.SQLException {
        List<String> rows = new ArrayList<>();
        var tables = List.of("attempts", "generations", "write_capabilities", "source_pins", "commit_evidence",
                "retained_read_holds", "retained_execution_enrollments", "retained_execution_tasks",
                "retained_execution_terminals", "retained_execution_drain_receipts", "retained_read_releases",
                "retained_read_release_completions");
        try (var connection = runtime.fixture().db().getConnection()) {
            for (String table : tables) {
                String key = "generations".equals(table) ? "producing_attempt_id" : "attempt_id";
                try (var statement = connection.prepareStatement("SELECT to_jsonb(r)::text FROM materialization."
                        + table + " r WHERE r." + key + "=? ORDER BY 1")) {
                    statement.setObject(1, id.value());
                    try (var result = statement.executeQuery()) {
                        while (result.next()) rows.add(table + '=' + result.getString(1));
                    }
                }
            }
        }
        return List.copyOf(rows);
    }

    private static long count(Runtime runtime, AttemptId id, String sql) throws java.sql.SQLException {
        try (var connection = runtime.fixture().db().getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setObject(1, id.value());
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    private static QueryStateEvent event(ExecutionAnchor owner, String state, QueryTerminalOutcome outcome) {
        return new QueryStateEvent(JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()),
                owner.executionId(), null, null, state, null, null, outcome);
    }
}
