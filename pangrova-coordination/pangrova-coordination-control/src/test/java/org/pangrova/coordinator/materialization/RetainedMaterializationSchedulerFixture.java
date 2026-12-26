package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.PlanAdmissionOutcome;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.Allocation;
import org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.Fixture;
import org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.Reserved;
import org.pangrova.coordinator.query.execution.MaterializationSchedulerOracle;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.strategy.RefreshSql;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationPlanAdmissionStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.SOURCE;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.aggregateFile;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.authorityResolver;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.rawFile;
import static org.pangrova.coordinator.materialization.AffectedKeyInsertReadFenceIntegrationTest.security;

/** The actual retained scheduler predispatch exercised with ordinary SDK and database fixtures. */
final class RetainedMaterializationSchedulerFixture {
    private RetainedMaterializationSchedulerFixture() {}

    record Input(Fixture fixture, Reserved reserved, DefinitionRevision definition,
            RefreshPlan plan, IcebergMaterializationSourceProvider provider, PinnedSource target,
            JdbcMaterializationPlanAdmissions store) {}

    private record Paths(List<String> included, List<String> excluded) {
        Paths {
            included = List.copyOf(included);
            excluded = List.copyOf(excluded);
        }
    }

    static Allocation full(Input input, DynamicRbacAccessControl access, Table sourceTable,
            DataFile original, boolean equivalentRewrite,
            java.util.function.Consumer<MaterializationSchedulerOracle.Prepared> observer) throws Exception {
        var later = equivalentRewrite ? rawFile(sourceTable, 1, "x", 4) : rawFile(sourceTable, 2, "later", 9);
        if (equivalentRewrite) {
            sourceTable.newRewrite().rewriteFiles(Set.of(original), Set.of(later)).commit();
        } else {
            sourceTable.newAppend().appendFile(later).commit();
        }
        return allocate(input, Optional.empty(), access,
                new Paths(List.of(original.path().toString()), List.of(later.path().toString())), observer);
    }

    static Allocation affected(Input input, MaterializationAdmissionEvidence.BaseRead base, boolean baseOnly,
            java.util.function.Consumer<MaterializationSchedulerOracle.Prepared> observer) throws Exception {
        var fixture = input.fixture();
        var provider = input.provider();
        var target = input.target();
        var membership = input.plan().changeSets().get(SOURCE).affectedKeys().orElseThrow();
        assertThat(membership.keys().isEmpty()).isEqualTo(baseOnly);
        var physical = base.generation().physicalTable();
        var baseTable = fixture.sdk().loadTable(TableIdentifier.of(physical.schema(), physical.table()));
        var sourceTable = fixture.sdk().loadTable(TableIdentifier.of("raw", "events"));
        long baseSnapshot = provider.resolveExactSnapshot(base.physical()).snapshotId().orElseThrow();
        long targetSnapshot = provider.resolveExactSnapshot(target).snapshotId().orElseThrow();
        var expected = new ArrayList<String>();
        var excluded = new ArrayList<String>();
        try (var scans = baseTable.newScan().useSnapshot(baseSnapshot).planFiles()) {
            for (var file : scans) expected.add(file.file().path().toString());
        }
        if (baseOnly) {
            try (var scans = sourceTable.newScan().useSnapshot(targetSnapshot).planFiles()) {
                for (var file : scans) excluded.add(file.file().path().toString());
            }
        } else {
            for (var file : sourceTable.snapshot(targetSnapshot).addedDataFiles(sourceTable.io())) {
                expected.add(file.path().toString());
            }
        }
        // Two later physical commits must not be confused with the selected base and target snapshots.
        var futureSource = rawFile(sourceTable, 1000, "future", 999);
        sourceTable.newAppend().appendFile(futureSource).commit();
        var futureBase = aggregateFile(baseTable, "future-base", 1, 999);
        baseTable.newAppend().appendFile(futureBase).commit();
        excluded.add(futureSource.path().toString());
        excluded.add(futureBase.path().toString());
        return allocate(input, Optional.of(base), fixture.authority(physical), new Paths(expected, excluded), observer);
    }

    static Allocation interval(Input input, MaterializationAdmissionEvidence.BaseRead base,
            DynamicRbacAccessControl access, List<String> included, List<String> excluded,
            java.util.function.Consumer<MaterializationSchedulerOracle.Prepared> observer) throws Exception {
        return allocate(input, Optional.of(base), access, new Paths(included, excluded), observer);
    }

    private static Allocation allocate(Input input, Optional<MaterializationAdmissionEvidence.BaseRead> base,
            DynamicRbacAccessControl access, Paths paths,
            java.util.function.Consumer<MaterializationSchedulerOracle.Prepared> observer) throws Exception {
        var fixture = input.fixture();
        var reserved = input.reserved();
        var target = input.target();
        var plan = input.plan();
        var qualified = qualify(input, base, access);
        var admission = qualified.admission();
        var session = qualified.session();
        var retainedRead = qualified.retainedRead();
        var compiler = fixture.compiler(session);
        var result = MaterializationSchedulerOracle.prepare(fixture.registry(), session, compiler,
                security(compiler, access), compiler.parseToAst("INSERT INTO "
                        + RefreshSql.qualified(reserved.attempt().candidateTable()) + " " + plan.canonicalSql()),
                authorityResolver(fixture), admission);
        assertThat(result.splits().stream().flatMap(split -> split.filePaths().stream()).toList())
                .containsAll(paths.included()).doesNotContainAnyElementsOf(paths.excluded());
        if (retainedRead.flatMap(value -> value.scope().base()).isPresent()) {
            var generation = base.orElseThrow().generation();
            var physical = generation.physicalTable();
            var logical = org.pangrova.connector.api.metadata.table.QualifiedTableName.resolve(generation.object().name().parts());
            var permissions = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                    .decode(result.write().authorizationReceipt().authorizationScope()).permissions();
            assertThat(permissions.stream().filter(p -> p.privilege() == org.pangrova.security.api.enums.Privilege.SELECT)
                    .map(p -> p.table()).toList()).contains(logical).doesNotContain(
                    new org.pangrova.connector.api.metadata.table.QualifiedTableName(physical.catalog(), physical.schema(), physical.table()));
            var reader = org.pangrova.materialization.api.domain.ReaderId.query(
                    new org.pangrova.execution.api.identity.QueryId(session.queryId()));
            assertThat(new JdbcMaterializationRepository(fixture.db()).findReaderPins(generation.id()))
                    .anyMatch(pin -> pin.reader().equals(reader));
        }
        int expectedSources = plan.kind() == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_APPEND_ONLY
                || (base.isPresent()
                && (plan.kind() == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_PARTITION_REPLACE
                        ? !plan.changeSets().get(SOURCE).changedPartitions().isEmpty()
                        : !plan.changeSets().get(SOURCE).affectedKeys().orElseThrow().keys().isEmpty()))
                ? 2 : 1;
        assertThat(result.scope().readScope().sourceCount()).isEqualTo(expectedSources);
        var output = new MaterializationAdmissionEvidence.AllocatedOutput(result.write().outputHandle(),
                org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(result.write().writeOutputBinding()),
                result.write().authorizationReceipt());
        var protectedInput = new MaterializationAdmissionEvidence.ProtectedInput(fixture.registry(), session,
                new MaterializationAdmissionEvidence.ReadInput(result.scope().readScope(), result.insert(),
                        result.compiler()), input.provider(), target, base,
                retainedRead);
        var exact = MaterializationAdmissionEvidence.capture(reserved.attempt(), plan, reserved.anchor(), protectedInput, output);
        assertThat(input.store().admit(exact)).isEqualTo(PlanAdmissionOutcome.REPLAYED);
        if (observer != null) observer.accept(result);
        return new Allocation(exact, output);
    }

    private record Qualified(MaterializationRetainedAdmission admission,
            org.pangrova.query.api.session.QuerySession session,
            Optional<org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds> retainedRead) {}

    static org.pangrova.query.api.error.QueryFailure rejectBeforeAdmission(Input input,
            Optional<MaterializationAdmissionEvidence.BaseRead> base, DynamicRbacAccessControl access)
            throws java.sql.SQLException {
        var fixture = input.fixture();
        var qualified = qualify(input, base, access);
        var session = qualified.session();
        var compiler = fixture.compiler(session);
        // The original candidate is legal; the statement fails ordinary column validation
        // before any protected read/write admission is recorded.
        var invalid = compiler.parseToAst("INSERT INTO "
                + RefreshSql.qualified(input.reserved().attempt().candidateTable())
                + " SELECT nonexistent_amount FROM lake.raw.events");
        var error = org.assertj.core.api.Assertions.catchThrowable(() -> MaterializationSchedulerOracle.prepare(
                fixture.registry(), session, compiler, security(compiler, access), invalid, authorityResolver(fixture),
                qualified.admission()));
        assertThat(error).isNotNull().hasStackTraceContaining("nonexistent_amount");
        try (var connection = fixture.db().getConnection(); var statement = connection.prepareStatement(
                "SELECT count(*) FROM materialization.attempt_plan_admissions WHERE attempt_id=?")) {
            statement.setObject(1, input.reserved().attempt().id().value());
            try (var rows = statement.executeQuery()) {
                rows.next();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        return new org.pangrova.query.api.error.QueryFailure("VALIDATION", "COMPILATION", error.getMessage());
    }

    private static Qualified qualify(Input input, Optional<MaterializationAdmissionEvidence.BaseRead> base,
            DynamicRbacAccessControl access) {
        var fixture = input.fixture();
        var reserved = input.reserved();
        var target = input.target();
        var plan = input.plan();
        var anchors = new JdbcExecutionAnchorStore(fixture.db());
        List<PinnedSource> held = base.map(value -> List.of(target, value.before(), value.physical()))
                .orElse(List.of(target));
        var holdStore = new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds(
                fixture.db());
        var retainedRead = (base.isEmpty() || plan.kind()
                == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_PARTITION_REPLACE
                || plan.kind() == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_APPEND_ONLY)
                ? holdStore.find(reserved.attempt().id()).map(
                org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore.Recorded::reservation)
                : Optional.<org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds>empty();
        var request = new ExecutionRequest(reserved.attempt(), reserved.generation(), input.definition(), reserved.capability(), Map.of(),
                Optional.of(plan), held, retainedRead);
        MaterializationPlanAdmissionStore admissions = base.isEmpty() && retainedRead.isPresent()
                ? concurrentOriginalAdmission(input) : input.store();
        var authority = new MaterializationRetainedAdmission.RuntimeAuthority(admissions,
                holdStore, new JdbcNativeMaterializationCommits(fixture.db()),
                new JdbcMaterializationRepository(fixture.db())::findGeneration,
                query -> anchors.current(query).orElseThrow(), (query, token) -> anchors.current(query)
                        .filter(current -> current.fencingToken() == token).isPresent(),
                org.pangrova.materialization.extension.MaterializationExtensionRegistry.discover(
                        RetainedMaterializationSchedulerFixture.class.getClassLoader()), fixture::compiler, access);
        MaterializationRetainedAdmission admission = choose(input, base, request, authority);
        var session = admission.bindReadSession(fixture.actor());
        assertThat(session.snapshotReadFence()).isEmpty(); // separate internal route, not a weakened Dataset fence
        return new Qualified(admission, session, retainedRead);
    }

    private static MaterializationPlanAdmissionStore concurrentOriginalAdmission(Input input) {
        // Two independent ordinary JDBC callers race the same original, actually compiled
        // admission. The second must observe its exact receipt, not block owner lock upgrade.
        var firstCall = new java.util.concurrent.atomic.AtomicBoolean(true);
        return original -> {
            var peers = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                var start = new java.util.concurrent.CountDownLatch(2);
                java.util.concurrent.Callable<PlanAdmissionOutcome> admit = () -> {
                    start.countDown();
                    if (!start.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                        throw new AssertionError("both admission peers must start");
                    }
                    return new JdbcMaterializationPlanAdmissions(input.fixture().db()).admit(original);
                };
                var first = peers.submit(admit);
                var second = peers.submit(admit);
                var outcomes = List.of(first.get(15, java.util.concurrent.TimeUnit.SECONDS),
                        second.get(15, java.util.concurrent.TimeUnit.SECONDS));
                if (firstCall.getAndSet(false)) {
                    assertThat(outcomes).containsExactlyInAnyOrder(PlanAdmissionOutcome.ADMITTED,
                            PlanAdmissionOutcome.REPLAYED);
                    return PlanAdmissionOutcome.ADMITTED;
                }
                assertThat(outcomes).containsOnly(PlanAdmissionOutcome.REPLAYED);
                return PlanAdmissionOutcome.REPLAYED;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("original admission peers interrupted", interrupted);
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
                throw new AssertionError("original admission peers did not converge", failure);
            } finally {
                peers.shutdownNow();
            }
        };
    }

    private static MaterializationRetainedAdmission choose(Input input,
            Optional<MaterializationAdmissionEvidence.BaseRead> base, ExecutionRequest request,
            MaterializationRetainedAdmission.RuntimeAuthority authority) {
        var fixture = input.fixture();
        if (base.isEmpty()) {
            return MaterializationRetainedAdmission.selectFull(request, fixture.actor(), fixture.registry(), authority)
                    .orElseThrow();
        }
        if (request.attempt().refreshKind()
                == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_PARTITION_REPLACE
                || request.attempt().refreshKind()
                        == org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_APPEND_ONLY) {
            var actor = fixture.actor();
            var requester = new org.pangrova.query.api.session.QuerySession(actor.queryId(), actor.sessionProperties(),
                    actor.userIdentity(), actor.tenantId(), actor.queryAuthority(), actor.traceContext(),
                    new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            assertThat(requester.internalMaterializationExecution()).isFalse();
            return MaterializationRetainedAdmission.selectForCtas(request, requester.queryId(), requester,
                    fixture.registry(), authority).orElseThrow();
        }
        // The production CTAS route now resolves the same exact affected-key admission.
        var selected = MaterializationRetainedAdmission.selectForCtas(request, fixture.actor().queryId(),
                fixture.actor(), fixture.registry(), authority).orElseThrow();
        var missingPhysical = new ExecutionRequest(request.attempt(), request.generation(), request.definition(), request.capability(), Map.of(),
                request.plan(), List.of(input.target(), base.orElseThrow().before()), Optional.empty());
        assertThatThrownBy(() -> MaterializationRetainedAdmission.qualifyKeyed(
                missingPhysical, fixture.actor(), fixture.registry(), authority, base.orElseThrow()))
                .hasMessageContaining("actual target, before and physical base holds");
        var membership = input.plan().changeSets().get(SOURCE).affectedKeys().orElseThrow();
        assertThat(selected.selectors()).hasSize(membership.keys().isEmpty() ? 1 : 2);
        return selected;
    }
}
