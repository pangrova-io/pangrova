package org.pangrova.testing.integration.catalog;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual private server enrollment, never a public publication, native task or data-read qualification. */
final class PaimonDatasetEnrollmentTests {
    private PaimonDatasetEnrollmentTests() {}

    record Fixture(DataSource db, CatalogRegistry registry, QueryDispatcher dispatcher,
            JdbcGrantStore grants, DynamicRbacAccessControl access, CoordinatorTaskTracker tracker) {}

    record Sources(QualifiedTableName paimon, ConnectorReadSelection paimonSelection,
            QualifiedTableName iceberg, ConnectorReadSelection icebergSelection) {}

    static void verify(Fixture fixture, QuerySession actor, Sources sources, PaimonSourceAuthority observer)
            throws Exception {
        var name = Identifier.of(sources.paimon().catalog(), "ml", "paimon_ice_vector");
        var key = TrainingDatasetStatementService.key(name, 1, actor);
        var until = Instant.ofEpochMilli(System.currentTimeMillis() + 3_600_000);
        var statement = new CreateTrainingDatasetStatement(name, 1, true, definition(sources, until));
        var features = new JdbcFeatureCatalogStore(fixture.db());
        var lifecycle = metadataOnlyStore(fixture.db());
        var observations = new AtomicInteger();
        var borrowed = new PaimonDatasetQualificationTests.ObservedAuthority(observer, observations);
        var service = service(fixture, lifecycle, borrowed);
        var grants = fixture.grants();
        grants.addGrant(PrivilegeGrant.of("writer", Privilege.ALL, "SCHEMA", sources.paimon().catalog(),
                "ml", null, null));
        long owners = owners(fixture.db());
        var unowned = new QuerySession(actor.queryId() + "-unowned", actor.sessionProperties(), actor.userIdentity(),
                actor.tenantId(), Optional.empty(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatThrownBy(() -> service.createQualificationCandidate(statement, unowned))
                .hasMessageContaining("live query owner");
        assertThat(observations).hasValue(0);
        assertThat(lifecycle.find(key)).isEmpty();
        var ice = sources.iceberg();
        assertThat(grants.revokeGrants("writer", Privilege.SELECT, ice.catalog(), ice.schema(), ice.table()))
                .isPositive();
        assertThatThrownBy(() -> service.createQualificationCandidate(statement, actor))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(observations).hasValue(0);
        assertThat(features.findTrainingDataset(key.id(), key.version())).isEmpty();
        assertThat(lifecycle.find(key)).isEmpty();
        grants.addGrant(PrivilegeGrant.of("writer", Privilege.SELECT, "TABLE", ice.catalog(), ice.schema(),
                ice.table(), null));

        var created = service.createQualificationCandidate(statement, actor);
        assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(created.pinState()).isEqualTo(TrainingDatasetPinState.ABSENT);
        assertThat(observations).hasValue(2);
        assertThat(owners(fixture.db())).isEqualTo(owners);
        var members = lifecycle.sourceHolds(key);
        assertThat(members).hasSize(2).allMatch(member -> member.state() == TrainingDatasetPinState.ABSENT);
        var iceHold = members.get(0).hold();
        var paimonHold = members.get(1).hold();
        assertThat(iceHold.source().id()).isEqualTo(ice.toString());
        assertThat(iceHold.source().format()).isEqualTo("ICEBERG");
        assertThat(iceHold.readIdentity()).isEqualTo(sources.icebergSelection().sourceIdentity());
        assertThat(iceHold.owner()).isEqualTo(created.definition().pinOwner());
        assertThat(paimonHold.source().id()).isEqualTo(sources.paimon().toString());
        assertThat(paimonHold.source().format()).isEqualTo("PAIMON");
        assertThat(paimonHold.readIdentity()).isEqualTo(sources.paimonSelection().sourceIdentity());
        assertThat(paimonHold.source().uuid()).isEqualTo(sources.paimonSelection().schemaIdentity().orElseThrow()
                .tableIdentity().formatTableUuid());
        assertThat(paimonHold.owner()).isEqualTo(SnapshotPinOwner.forTrainingDataset(
                DatasetSourceHold.ownerDigest(created.definition().pinOwner(), paimonHold.source().id())).id());
        var deployment = RetainedCatalogDeployment.openPaimonMetadata(fixture.registry(),
                sources.paimon().catalog(), actor.tenantId());
        assertThat(deployment.fingerprint()).isEqualTo(paimonHold.catalogSha256());
        assertThatThrownBy(deployment::serving).hasMessageContaining("not a serving connector");

        boolean privateMetadata = fixture.registry()
                .requireRetainedSourceDescriptor(sources.paimon().catalog(), actor.tenantId()).deploymentUse()
                == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA;
        var restarted = metadataOnlyStore(fixture.db());
        var resumedService = service(fixture, restarted, borrowed);
        var resumedState = new QueryStateMachine();
        String queryId = actor.queryId() + "-enrollment-replay";
        var authority = resumedState.bindConnectorAuthority(fixture.tracker().openQueryIssuance(queryId));
        var resumed = new QuerySession(queryId, actor.sessionProperties(), actor.userIdentity(), actor.tenantId(),
                Optional.empty(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
        try {
            assertThat(resumedService.createQualificationCandidate(statement, resumed)).isEqualTo(created);
            assertThat(restarted.sourceHolds(key)).isEqualTo(members);
            assertThat(owners(fixture.db())).isEqualTo(owners);
            var rejected = assertThatThrownBy(() -> resumedService.create(statement, resumed));
            if (privateMetadata) {
                rejected.isInstanceOf(org.pangrova.metadata.api.exception.CatalogNotFoundException.class)
                        .hasMessageContaining(sources.paimon().catalog());
            } else {
                // Cold serving lookups reopen the durable descriptor and propagate its real validation failure.
                rejected.isExactlyInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Paimon object storage is not qualified for scoped Native execution");
                assertThat(fixture.registry().listCatalogNames()).doesNotContain(sources.paimon().catalog());
            }
            assertThat(owners(fixture.db())).isEqualTo(owners);
            assertThat(restarted.sourceHolds(key)).isEqualTo(members);
            assertThatThrownBy(() -> resumedService.publish(new PublishTrainingDatasetStatement(name, 1), resumed))
                    .hasMessageContaining("not yet qualified");
            assertThat(restarted.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.DEFINED);
            assertThat(resumedService.describeVersion(key, resumed).sourceVersions()).hasSize(2);
            var retired = resumedService.retire(key, resumed);
            assertThat(retired.state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(restarted.claimSourceReleases(key, until.plusSeconds(1))).isEmpty();
            assertThat(owners(fixture.db())).isEqualTo(owners);
        } finally {
            resumedState.tryTransition(QueryState.CANCELLED);
            fixture.tracker().sealQueryIssuance(queryId);
            authority.cleanupMetadata().requireSuccess();
            fixture.tracker().retireQueryIssuance(queryId);
        }
        PaimonDatasetQualificationTests.verify(fixture, actor, sources, borrowed);
        if (privateMetadata) {
            PaimonDatasetQualificationTests.verifySingleton(fixture, actor, sources, borrowed);
        } else {
            PaimonDatasetQualificationTests.verifyServingSingletonRejected(fixture, actor, sources, borrowed);
        }
    }

    static String definition(Sources sources, Instant until) {
        var versions = Map.of(sources.paimon().toString(),
                Long.toString(sources.paimonSelection().snapshotId().orElseThrow()), sources.iceberg().toString(),
                Long.toString(sources.icebergSelection().snapshotId().orElseThrow()));
        String sql = "SELECT p.id AS paimon_id, p.region AS region, i.id AS iceberg_id FROM "
                + sources.paimon() + " p JOIN " + sources.iceberg() + " i ON p.id=i.id";
        return CanonicalJsonMapper.writeValueAsStringUnchecked(DatasetProducerConsistencyFixture.attest(Map.of(
                "source_snapshots", versions, "source_query", sql,
                "schema", Map.of("paimon_id", "BIGINT", "region", "VARCHAR", "iceberg_id", "BIGINT"),
                "lineage", versions.keySet().stream().sorted().toList(), "read_strategy", "SNAPSHOT",
                "retention_until_epoch_ms", until.toEpochMilli())));
    }

    static TrainingDatasetStatementService service(Fixture fixture, JdbcTrainingDatasetLifecycleStore lifecycle,
            PaimonSourceAuthority observer) {
        return service(fixture, lifecycle, observer, java.time.Clock.systemUTC());
    }

    static TrainingDatasetStatementService service(Fixture fixture, JdbcTrainingDatasetLifecycleStore lifecycle,
            PaimonSourceAuthority observer, java.time.Clock clock) {
        var jobs = GenerationJobStore.class.cast(Proxy.newProxyInstance(GenerationJobStore.class.getClassLoader(),
                new Class<?>[]{GenerationJobStore.class}, (proxy, method, arguments) -> {
                    throw new AssertionError("No generation job for metadata-only enrollment");
                }));
        return new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(fixture.db()), lifecycle, jobs,
                fixture.access(), fixture.dispatcher()::compileAuthorizedRelation,
                new SnapshotGenerationSplitPlanner(fixture.registry()), "file:/unused-private-enrollment",
                fixture.registry(), reference -> { throw new AssertionError("No storage grant"); }, Optional.of(observer), clock);
    }

    private static JdbcTrainingDatasetLifecycleStore metadataOnlyStore(DataSource db) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String t, String job) {
                throw new AssertionError("No job admission");
            }
            @Override public void requireCurrent(java.sql.Connection c, GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch");
            }
            @Override public void requireCurrent(java.sql.Connection c, String t, String principal,
                    DeferredAuthorizationScope scope) {
                throw new AssertionError("No publication/reader admission");
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, (c, id, owner, incarnation, fence) -> { throw new AssertionError("No read execution"); });
    }

    static long owners(DataSource db) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement();
                var r = s.executeQuery("SELECT count(*) FROM paimon_retained_publication_owners")) {
            if (!r.next()) throw new AssertionError("Missing actual owner count");
            return r.getLong(1);
        }
    }
}
