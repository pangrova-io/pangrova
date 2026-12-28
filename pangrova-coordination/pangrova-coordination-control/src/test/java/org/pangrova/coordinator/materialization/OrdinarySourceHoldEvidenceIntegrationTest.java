package org.pangrova.coordinator.materialization;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.materialization.api.lifecycle.OrdinarySourceHoldEvidenceStore.Target;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcOrdinarySourceHoldEvidence;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionRetirement;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual ordinary provider, original FULL attempt and acquisition evidence, without qualifying execution. */
class OrdinarySourceHoldEvidenceIntegrationTest extends ContainerTestBase {
    private static final String TENANT = "ordinary-hold-fixture";
    private static final SourceRef SOURCE = new SourceRef("paimon", "lake", "raw", "items");
    private static final Identifier TABLE = Identifier.create("raw", "items");
    private static final String POLICY = Sha256Digests.sha256Hex("ordinary-hold-policy");

    @Test
    void actualOrdinaryFullTargetPersistsOriginalSdkObservation(@TempDir Path warehouse) throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        var properties = Map.of("warehouse", warehouse.toUri().toString());
        var options = new Options();
        properties.forEach(options::set);
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("raw", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "1").option("bucket-key", "id").build(), false);
            append(catalog, 1L);
        }
        Target target;
        org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition acquired;
        org.pangrova.execution.api.ownership.ExecutionAnchor anchor;
        var registry = registry(db);
        try {
            registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    properties, "", Set.of(TENANT)));
            var deployment = RetainedCatalogDeployment.open(registry, "lake", TENANT);
            var provider = deployment.serving().getMaterializationSourceProvider().orElseThrow();
            var description = provider.describe(SOURCE, TENANT, "1", POLICY);
            var observer = provider.ordinaryHoldObserver().orElseThrow();
            var original = reserve(db, description, deployment.fingerprint());
            anchor = original.owner();
            var selected = observer.select(new PinnedSource(TENANT, SOURCE, description,
                    original.attempt().id().value().toString()));
            var owner = original.owner();
            target = new Target(original.attempt(), new Owner(owner.executionId(), owner.ownerId(),
                    owner.ownerIncarnation(), owner.fencingToken()), deployment.fingerprint(),
                    selected, original.expiresAt());
            var evidence = new JdbcOrdinarySourceHoldEvidence(db);
            evidence.reserve(target);
            assertThat(evidence.findAcquired(target)).isEmpty();
            var pinned = new CoordinatorSourceSnapshotPinner(registry).pin(TENANT, SOURCE, description,
                    selected.intended().pinOwner());
            assertThat(pinned).isEqualTo(selected.intended());
            acquired = evidence.recordAcquired(target, observer.acquireObservation(selected));
            deployment.verifyCurrent();
        } finally {
            registry.shutdown();
        }
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            append(catalog, 2L);
        }
        var reopened = registry(db);
        try {
            reopened.initialize();
            var deployment = RetainedCatalogDeployment.open(reopened, "lake", TENANT)
                    .requireExpected(target.catalogSha256());
            var observer = deployment.serving().getMaterializationSourceProvider().orElseThrow()
                    .ordinaryHoldObserver().orElseThrow();
            var evidence = new JdbcOrdinarySourceHoldEvidence(db);
            assertThat(evidence.findAcquired(target)).contains(acquired);
            assertThat(evidence.recordAcquired(target, observer.acquireObservation(target.selected())))
                    .isEqualTo(acquired);
            assertThat(evidence.pendingReleases(10)).isEmpty();
            try (var connection = db.getConnection()) {
                assertThat(JdbcExecutionRetirement.retireQuery(connection, anchor)).isTrue();
            }
            var pending = evidence.pendingReleases(10);
            assertThat(pending).hasSize(1);
            assertThat(pending.get(0).selection()).isEqualTo(target.selected());
            try {
                observer.observeRelease(target.selected());
                throw new AssertionError("held ordinary target was observed released");
            } catch (org.pangrova.connector.api.exception.MaterializationSourceException expected) {
                assertThat(expected.getMessage()).contains("still present");
            }
            deployment.serving().getMaterializationSourceProvider().orElseThrow().unpin(target.selected().intended());
            evidence.confirmRelease(pending.get(0), observer.observeRelease(target.selected()));
            assertThat(evidence.pendingReleases(10)).isEmpty();
            deployment.verifyCurrent();
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    SELECT p.endpoint_role,p.evidence_contract,p.state,p.selected_hold,p.acquired_hold,
                        p.release_observation,a.ordinary_source_hold_drain_receipt FROM materialization.source_pins p
                    JOIN materialization.attempts a ON a.attempt_id=p.attempt_id WHERE a.attempt_id=?
                    """)) {
                statement.setObject(1, target.attempt().id().value());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("TARGET");
                    assertThat(rows.getInt(2)).isOne();
                    assertThat(rows.getString(3)).isEqualTo("RELEASED");
                    assertThat(rows.getBytes(4)).isNotEmpty();
                    assertThat(rows.getBytes(5)).isNotEmpty();
                    assertThat(rows.getBytes(6)).isNotEmpty();
                    assertThat(rows.getBytes(7)).isNotEmpty();
                    assertThat(rows.next()).isFalse();
                }
            }
        } finally {
            reopened.shutdown();
        }
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            assertThat(rows(catalog.getTable(TABLE).copy(Map.of("scan.snapshot-id", "1"))))
                    .containsExactly(1L);
            assertThat(rows(catalog.getTable(TABLE))).containsExactlyInAnyOrder(1L, 2L);
        }
    }

    private static CatalogRegistry registry(DataSource source) {
        return new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(source)),
                new PostgresCatalogDeploymentRepository(source),
                descriptor -> new ConnectorCatalogHandle(descriptor,
                        new PaimonConnectorFactory().create(descriptor.name(), descriptor.properties(), Optional::empty)),
                null, null);
    }

    private static void append(Catalog catalog, long value) throws Exception {
        var builder = catalog.getTable(TABLE).newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }

    private static List<Long> rows(org.apache.paimon.table.Table table) throws Exception {
        var builder = table.newReadBuilder();
        var values = new java.util.ArrayList<Long>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                values.add(rows.next().getLong(0));
            }
        }
        return List.copyOf(values);
    }

    private record Original(RefreshAttempt attempt, org.pangrova.execution.api.ownership.ExecutionAnchor owner,
            Instant expiresAt) {}

    private static Original reserve(DataSource db,
            org.pangrova.connector.api.materialization.SourceSnapshotRef description, String catalogSha) {
        Sha256Digests.requireSha256(catalogSha, "catalogSha");
        var repo = new JdbcMaterializationRepository(db);
        var process = new ExecutionProcess("ordinary-owner", "ordinary-incarnation");
        var leader = new JdbcDistributedLease(db).tryAcquire("coordinator_leader", process.leaseHolderId(),
                Duration.ofMinutes(10)).orElseThrow();
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire("ordinary-" + UUID.randomUUID(),
                process.ownerId(), process.incarnation(), Duration.ofMinutes(10)).orElseThrow();
        var now = Instant.now();
        var object = new MaterializationId(new TenantId(TENANT), QualifiedName.parse("lake.ordinary_result"));
        var principal = new Principal("user:fixture");
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var sql = "SELECT id FROM lake.raw.items";
        var definition = new DefinitionRevision(object, 1, sql,
                new DefinitionFingerprint(sql, Sha256Digests.sha256Hex(sql)),
                new OutputSchema(List.of(new ColumnDefinition("id", "BIGINT", false, 0))),
                Set.of(SOURCE), Set.of(), new PolicySnapshot(Map.of(SOURCE, POLICY)),
                SecurityMode.DEFINER, principal, Map.of(), now);
        var schedule = Schedule.manual(object);
        var command = CommandId.random();
        var intent = new AttemptCommandIntent.Definition(MaterializationDefinitionOperation.CREATE,
                header.kind(), definition.binding().canonicalSql(), definition.definer(), definition.definerGroups(),
                definition.securityMode(), header.refreshMode(), header.incrementalStrategy(), schedule.targetLag(),
                definition.sessionProperties(), false);
        repo.createObject(header, definition, schedule, command, intent,
                new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.OBJECT_CREATED,
                        object, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                        principal, principal, "", now));
        var attemptId = AttemptId.random();
        var generationId = GenerationId.random();
        var candidate = new PhysicalTableRef("lake", "__pangrova_materializations",
                "__pg_mat_" + UUID.randomUUID().toString().replace("-", ""));
        var vector = new SourceVector(Map.of(SOURCE, description), 1);
        var fence = new ExecutionFence(owner.executionId(), leader.epoch(), now.plusSeconds(300));
        var attempt = RefreshAttempt.reserve(attemptId, command, header, definition, principal,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, vector,
                        TriggerKind.CREATION, fence, candidate), now);
        var generation = Generation.candidate(generationId, object, header.incarnation(), definition.revision(),
                attemptId, Optional.empty(), candidate, RefreshKind.FULL, vector, now);
        var capability = new MaterializationWriteCapability(object, header.incarnation(), definition.revision(),
                attemptId, candidate, generationId, vector.canonicalHash(), principal, leader.epoch(),
                now, fence.leaseExpiresAt());
        repo.reserveAttempt(attempt, generation, List.of(), capability, intent, Optional.empty(),
                new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.ATTEMPT_RESERVED,
                        object, Optional.of(command), Optional.of(attemptId), Optional.of(generationId),
                        Optional.empty(), principal, principal, "selected only", now));
        return new Original(attempt, owner, now.plusSeconds(180));
    }
}
