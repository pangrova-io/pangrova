package org.pangrova.testing.integration.catalog;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.metadata.testinfra.GenerationStoreFixture;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.server.coordinator.bootstrap.CoordinatorTableWriteAuthority;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real V177/V180/V193/V208 mixed qualification, not a public publication or an executed data read. */
final class PaimonDatasetQualificationTests {
    private static final Duration RETENTION = Duration.ofSeconds(20);

    private PaimonDatasetQualificationTests() {}

    private static Clock qualificationClock(Instant retentionUntil) {
        return Clock.fixed(retentionUntil.minus(RETENTION), ZoneOffset.UTC);
    }

    /** A lost result happens after real PG owner effects, never a fabricated provider result. */
    static final class ObservedAuthority implements PaimonSourceAuthority {
        private final PaimonSourceAuthority delegate;
        private final AtomicInteger observations;
        private final AtomicBoolean losePin = new AtomicBoolean();
        private final AtomicBoolean loseRevoke = new AtomicBoolean();
        private final AtomicReference<Runnable> beforeInspection = new AtomicReference<>();
        private final AtomicInteger inspected = new AtomicInteger();

        ObservedAuthority(PaimonSourceAuthority delegate, AtomicInteger observations) {
            this.delegate = delegate;
            this.observations = observations;
        }

        @Override public PaimonRetainedPublication.ObservedMetadata observe(SourceCatalogDeployment deployment,
                String tenant, String principal, String schema, String table, long snapshot) {
            observations.incrementAndGet();
            return delegate.observe(deployment, tenant, principal, schema, table, snapshot);
        }

        @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            delegate.pin(publication, owner);
            if (losePin.compareAndSet(true, false)) {
                throw new IllegalStateException("Injected lost retained pin acknowledgement");
            }
        }

        @Override public PaimonRetainedPublication restore(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner) {
            return delegate.restore(reference, owner);
        }

        @Override public ConnectorReadSelection inspect(PaimonRetainedPublication.Reference reference,
                SnapshotPinOwner owner, Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor)
                throws Exception {
            var before = beforeInspection.getAndSet(null);
            if (before != null) before.run();
            return delegate.inspect(reference, owner, checkpoint, file -> {
                inspected.incrementAndGet();
                visitor.accept(file);
            });
        }

        @Override public void revoke(String tenant, DatasetSourceHold hold) {
            delegate.revoke(tenant, hold);
            if (loseRevoke.compareAndSet(true, false)) {
                throw new IllegalStateException("Injected lost retained revocation acknowledgement");
            }
        }
    }

    static void verify(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            PaimonDatasetEnrollmentTests.Sources sources, ObservedAuthority authority) throws Exception {
        var name = Identifier.of(sources.paimon().catalog(), "ml", "paimon_ice_qualification");
        var key = TrainingDatasetStatementService.key(name, 1, actor);
        var until = Instant.ofEpochMilli(System.currentTimeMillis()).plus(RETENTION);
        var clock = qualificationClock(until);
        var statement = new CreateTrainingDatasetStatement(name, 1, false,
                PaimonDatasetEnrollmentTests.definition(sources, until));
        var store = qualifiedStore(fixture.db());
        var service = PaimonDatasetEnrollmentTests.service(fixture, store, authority, clock);
        var created = service.createQualificationCandidate(statement, actor);
        var original = store.sourceHolds(key);
        assertThat(original).hasSize(2).allMatch(member -> member.state() == TrainingDatasetPinState.ABSENT);
        var paimon = original.get(1).hold();
        var ice = original.get(0).hold();
        assertThat(paimon.source().format()).isEqualTo("PAIMON");
        assertThat(ice.source().format()).isEqualTo("ICEBERG");
        long beforePins = PaimonDatasetEnrollmentTests.owners(fixture.db());

        assertThat(fixture.grants().revokeGrants("writer", Privilege.SELECT, sources.iceberg().catalog(),
                sources.iceberg().schema(), sources.iceberg().table())).isPositive();
        assertThatThrownBy(() -> service.qualifyPublication(key, actor)).isInstanceOf(AuthorizationDeniedException.class);
        assertThat(store.find(key)).contains(created);
        assertThat(store.sourceHolds(key)).isEqualTo(original);
        fixture.grants().addGrant(PrivilegeGrant.of("writer", Privilege.SELECT, "TABLE", sources.iceberg().catalog(),
                sources.iceberg().schema(), sources.iceberg().table(), null));

        authority.losePin.set(true);
        assertThatThrownBy(() -> service.qualifyPublication(key, actor))
                .hasStackTraceContaining("Injected lost retained pin acknowledgement");
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(store.sourceHolds(key)).extracting(member -> member.state())
                .containsExactly(TrainingDatasetPinState.PINNED, TrainingDatasetPinState.INTENDED);
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(beforePins + 1);

        var restartedStore = qualifiedStore(fixture.db());
        var restarted = PaimonDatasetEnrollmentTests.service(fixture, restartedStore, authority, clock);
        var receipt = restarted.qualifyPublication(key, actor);
        var pinned = restartedStore.find(key).orElseThrow();
        assertThat(pinned.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(pinned.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(pinned.readManifestSha256()).isEmpty();
        assertThat(receipt.memberCount()).isEqualTo(2);
        assertThat(restarted.qualifyPublication(key, actor)).isEqualTo(receipt);
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(beforePins + 1);
        assertThatThrownBy(() -> restarted.publish(new PublishTrainingDatasetStatement(name, 1), actor))
                .hasMessageContaining("not yet qualified");

        verifyMetadataLease(fixture, actor, restartedStore, restarted, pinned, receipt, paimon,
                Optional.of(ice), authority);
        assertThat(restartedStore.claimSourceReleases(key, clock.instant())).isEmpty();
        assertThat(revoked(fixture.db(), paimon.owner())).isFalse();
        // Only an actual expired retention promise permits release. No future-time claim affects provider.
        await().pollInSameThread().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(50))
                .until(() -> Instant.now().isAfter(until));
        authority.loseRevoke.set(true);
        PaimonDatasetEnrollmentTests.service(fixture, restartedStore, authority).reconcileRetention();
        assertThat(restartedStore.sourceHolds(key)).extracting(member -> member.state())
                .containsExactly(TrainingDatasetPinState.RELEASED, TrainingDatasetPinState.RELEASING);
        assertThat(restartedStore.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(revoked(fixture.db(), paimon.owner())).isTrue();
        // The real persistent maintenance scheduler may retry later; make the same exact claim due now.
        restartedStore.deferRetention(key, Instant.now());
        PaimonDatasetEnrollmentTests.service(fixture, qualifiedStore(fixture.db()), authority).reconcileRetention();
        assertThat(restartedStore.sourceHolds(key)).extracting(member -> member.state())
                .containsExactly(TrainingDatasetPinState.RELEASED, TrainingDatasetPinState.RELEASED);
        assertThat(restartedStore.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(revoked(fixture.db(), paimon.owner())).isTrue();
    }

    static void verifySingleton(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            PaimonDatasetEnrollmentTests.Sources sources, ObservedAuthority authority) throws Exception {
        var name = Identifier.of(sources.paimon().catalog(), "ml", "paimon_private_singleton");
        var key = TrainingDatasetStatementService.key(name, 1, actor);
        var until = Instant.ofEpochMilli(System.currentTimeMillis()).plus(RETENTION);
        var clock = qualificationClock(until);
        var store = qualifiedStore(fixture.db());
        var service = PaimonDatasetEnrollmentTests.service(fixture, store, authority, clock);
        long beforePins = PaimonDatasetEnrollmentTests.owners(fixture.db());
        var ordinary = new CreateTrainingDatasetStatement(name, 1, false,
                singletonDefinition(sources.iceberg().toString(), sources.icebergSelection(), until, false));
        assertThatThrownBy(() -> service.createQualificationCandidate(ordinary, actor))
                .hasMessageContaining("verified private Paimon deployment");
        assertThat(store.find(key)).isEmpty();
        var statement = new CreateTrainingDatasetStatement(name, 1, true,
                singletonDefinition(sources.paimon().toString(), sources.paimonSelection(), until, true));
        assertThatThrownBy(() -> service.create(statement, actor)).isInstanceOf(RuntimeException.class);
        assertThat(store.find(key)).isEmpty();
        var defined = service.createQualificationCandidate(statement, actor);
        assertThat(defined.definition().privateSingletonQualification()).isTrue();
        assertThat(defined.state()).isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(defined.pinState()).isEqualTo(TrainingDatasetPinState.ABSENT);
        var original = store.sourceHolds(key);
        assertThat(original).hasSize(1).allMatch(member -> member.state() == TrainingDatasetPinState.ABSENT);
        var paimon = original.get(0).hold();
        assertThat(paimon.owner()).isEqualTo(defined.definition().pinOwner());
        assertThat(paimon.readIdentity()).isEqualTo(sources.paimonSelection().sourceIdentity());
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(beforePins);
        var restartedStore = qualifiedStore(fixture.db());
        var restarted = PaimonDatasetEnrollmentTests.service(fixture, restartedStore, authority, clock);
        assertThat(restarted.createQualificationCandidate(statement, actor)).isEqualTo(defined);
        assertThatThrownBy(() -> restarted.publish(new PublishTrainingDatasetStatement(name, 1), actor))
                .hasMessageContaining("Private singleton Dataset qualification");
        assertThat(restartedStore.sourceHolds(key)).isEqualTo(original);
        var receipt = restarted.qualifyPublication(key, actor);
        var pinned = restartedStore.find(key).orElseThrow();
        assertThat(pinned.definition().privateSingletonQualification()).isTrue();
        assertThat(pinned.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(pinned.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(pinned.readManifestSha256()).isEmpty();
        assertThat(receipt.memberCount()).isOne();
        assertThat(restarted.qualifyPublication(key, actor)).isEqualTo(receipt);
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(beforePins + 1);
        requirePrivatePublicationBarrier(fixture.db(), pinned, receipt, paimon, restartedStore, restarted, name, actor);
        verifyMetadataLease(fixture, actor, restartedStore, restarted, pinned, receipt, paimon,
                Optional.empty(), authority);
        assertThat(restartedStore.claimSourceReleases(key, clock.instant())).isEmpty();
        assertThat(revoked(fixture.db(), paimon.owner())).isFalse();
        await().pollInSameThread().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(50))
                .until(() -> Instant.now().isAfter(until));
        PaimonDatasetEnrollmentTests.service(fixture, restartedStore, authority).reconcileRetention();
        assertThat(restartedStore.sourceHolds(key)).extracting(member -> member.state())
                .containsExactly(TrainingDatasetPinState.RELEASED);
        assertThat(restartedStore.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(restartedStore.find(key).orElseThrow().definition().privateSingletonQualification()).isTrue();
        assertThat(revoked(fixture.db(), paimon.owner())).isTrue();
    }

    static void verifyServingSingletonRejected(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            PaimonDatasetEnrollmentTests.Sources sources, PaimonSourceAuthority authority) throws Exception {
        var name = Identifier.of(sources.paimon().catalog(), "ml", "paimon_serving_singleton_denied");
        var key = TrainingDatasetStatementService.key(name, 1, actor);
        var until = Instant.ofEpochMilli(System.currentTimeMillis() + 60_000);
        var store = qualifiedStore(fixture.db());
        var service = PaimonDatasetEnrollmentTests.service(fixture, store, authority);
        var statement = new CreateTrainingDatasetStatement(name, 1, false,
                singletonDefinition(sources.paimon().toString(), sources.paimonSelection(), until, true));
        assertThat(fixture.registry().requireRetainedSourceDescriptor(sources.paimon().catalog(), actor.tenantId())
                .deploymentUse()).isEqualTo(org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING);
        long before = PaimonDatasetEnrollmentTests.owners(fixture.db());
        assertThatThrownBy(() -> service.createQualificationCandidate(statement, actor))
                .hasMessageContaining("verified private Paimon deployment");
        assertThat(store.find(key)).isEmpty();
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(before);
    }

    private static String singletonDefinition(String source, ConnectorReadSelection selection, Instant until,
            boolean paimon) {
        var columns = paimon ? java.util.Map.of("id", "BIGINT", "region", "VARCHAR")
                : java.util.Map.of("id", "BIGINT");
        String sql = "SELECT " + (paimon ? "id, region" : "id") + " FROM " + source;
        return org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(java.util.Map.of(
                "source_snapshots", java.util.Map.of(source, Long.toString(selection.snapshotId().orElseThrow())),
                "source_query", sql, "schema", columns, "lineage", java.util.List.of(source),
                "read_strategy", "SNAPSHOT", "retention_until_epoch_ms", until.toEpochMilli()));
    }

    private static void requirePrivatePublicationBarrier(DataSource db,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version pinned,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt receipt,
            DatasetSourceHold paimon, JdbcTrainingDatasetLifecycleStore store,
            TrainingDatasetStatementService service, Identifier name, QuerySession actor) throws Exception {
        var key = pinned.definition().key();
        assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(name, 1), actor))
                .hasMessageContaining("Private singleton Dataset qualification");
        var now = qualificationClock(pinned.definition().retentionUntil()).instant();
        var proposed = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication(
                receipt.manifestSha256(), paimon.readIdentity(), now);
        assertThatThrownBy(() -> store.markSnapshotPublished(key, proposed, pinned.intent().orElseThrow(), now))
                .hasStackTraceContaining("Private singleton qualification is not a public retained source");
        try (var c = db.getConnection(); var update = c.prepareStatement("""
                UPDATE training_dataset_lifecycle SET private_singleton_qualification=FALSE
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            update.setString(1, key.id().tenantId());
            update.setString(2, key.id().catalogName());
            update.setString(3, key.id().schemaName());
            update.setString(4, key.id().datasetName());
            update.setLong(5, key.version());
            assertThatThrownBy(update::executeUpdate).hasStackTraceContaining("qualification mode is immutable");
        }
        try (var c = db.getConnection(); var update = c.prepareStatement("""
                UPDATE training_dataset_lifecycle SET state='PUBLISHED',snapshot_manifest_sha256=?,
                    snapshot_source_identity=?,snapshot_published_at=clock_timestamp()
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            update.setString(1, receipt.manifestSha256());
            update.setString(2, paimon.readIdentity());
            update.setString(3, key.id().tenantId());
            update.setString(4, key.id().catalogName());
            update.setString(5, key.id().schemaName());
            update.setString(6, key.id().datasetName());
            update.setLong(7, key.version());
            assertThatThrownBy(update::executeUpdate).hasStackTraceContaining("dataset_private_singleton_shape");
        }
        assertThat(store.find(key)).contains(pinned);
    }

    static void verifyUnboundPolicyAndRebind(PaimonDatasetEnrollmentTests.Fixture fixture,
            QuerySession actor, PaimonDatasetEnrollmentTests.Sources sources, PaimonSourceAuthority authority)
            throws Exception {
        var name = Identifier.of(sources.paimon().catalog(), "ml", "paimon_ice_unbound");
        var key = TrainingDatasetStatementService.key(name, 1, actor);
        var until = Instant.ofEpochMilli(System.currentTimeMillis() + 3_600_000);
        var store = qualifiedStore(fixture.db());
        var service = PaimonDatasetEnrollmentTests.service(fixture, store, authority);
        long owners = PaimonDatasetEnrollmentTests.owners(fixture.db());
        assertThatThrownBy(() -> service.createQualificationCandidate(new CreateTrainingDatasetStatement(name, 1,
                false, PaimonDatasetEnrollmentTests.definition(sources, until)), actor))
                .hasStackTraceContaining("Row policy has no proven stable table binding");
        assertThat(store.find(key)).isEmpty();
        assertThat(new org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore(fixture.db())
                .findTrainingDataset(key.id(), key.version())).isEmpty();
        assertThatThrownBy(() -> store.sourceHolds(key)).hasMessageContaining("lifecycle does not exist");
        try (var connection = fixture.db().getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM dataset_source_retention_members
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            query.setString(1, key.id().tenantId());
            query.setString(2, key.id().catalogName());
            query.setString(3, key.id().schemaName());
            query.setString(4, key.id().datasetName());
            query.setLong(5, key.version());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        assertThat(PaimonDatasetEnrollmentTests.owners(fixture.db())).isEqualTo(owners);

        // Bind existing stable table control from the actual certified V215 root and selected metadata.
        var source = sources.paimon();
        var desc = fixture.registry().requireRetainedSourceDescriptor(source.catalog(), actor.tenantId());
        var observed = authority.observe(new SourceCatalogDeployment(desc.name(), desc.incarnationId(), desc.revision()),
                actor.tenantId(), source.schema(), source.table(), sources.paimonSelection().snapshotId().orElseThrow());
        var physical = observed.selection().schemaIdentity().orElseThrow().tableIdentity();
        assertThat(physical).isEqualTo(sources.paimonSelection().schemaIdentity().orElseThrow().tableIdentity());
        assertThat(physical.formatTableUuid()).isEqualTo(observed.publication().root().tableUuid().toString());
        assertThat(physical.location()).isEqualTo(observed.publication().root().scope().tableRoot());
        var deployment = observed.publication().root().deployment();
        var stores = new org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory()
                .create(Optional.of(fixture.db()));
        var control = new org.pangrova.table.ownership.TableControlService(stores.control(), catalog -> {
            var current = fixture.registry().requireRetainedSourceDescriptor(catalog, actor.tenantId());
            if (!deployment.catalog().equals(current.name()) || !deployment.incarnation().equals(current.incarnationId())
                    || deployment.revision() != current.revision()) {
                throw new IllegalStateException("Original private catalog deployment changed");
            }
            return new org.pangrova.table.api.identity.CatalogDeploymentIdentity(current.incarnationId(), current.revision());
        });
        // Compare the accepted SDK identity to the actual atomic CREATE registration, never manufacture a new owner.
        var createdRegistration = stores.control().find(source.catalog(), source.schema(), source.table()).orElseThrow();
        var owner = fixture.registry().retainedMetadataTableControl(source, deployment, actor.tenantId());
        var registered = owner.findForRead(source, "V215 retained owner").orElseThrow();
        assertThat(registered).isEqualTo(createdRegistration);
        assertThat(registered.ownerPrincipal()).isEqualTo(actor.userIdentity().principal());
        assertThat(registered.formatTableUuid()).isEqualTo(physical.formatTableUuid());
        assertThat(registered.formatLocation()).isEqualTo(physical.location());
        owner.requireRetainedReadIdentity(registered, physical, "V215 retained fixture owner");
        assertThatThrownBy(() -> owner.requireReadIdentity(registered, Optional.of(physical), "ordinary"))
                .hasMessageContaining("does not admit an ordinary live read");
        var wrong = new org.pangrova.connector.api.metadata.table.TableIdentity("PAIMON",
                java.util.UUID.randomUUID().toString(), physical.location(), physical.schemaFingerprint());
        assertThatThrownBy(() -> owner.requireRetainedReadIdentity(registered, wrong, "historical"))
                .hasMessageContaining("retained format identity differs");
        assertThat(owner.findForRead(source, "after rejected historical proof")).contains(registered);
        var scope = new org.pangrova.security.api.authorization.TableReadPolicySource.MetadataScope(
                deployment, actor.tenantId(), physical);
        var target = new org.pangrova.security.api.authorization.TableReadPolicySource.Target(
                source.catalog(), source.schema(), source.table(), Optional.of(scope));
        fixture.registry().requireRetainedMetadataPolicyTarget(target, Optional.of(registered.tableId()));
        assertThatThrownBy(() -> fixture.registry().requireRetainedMetadataPolicyTarget(target, Optional.empty()))
                .hasMessageContaining("policy table owner changed");
        var persisted = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(fixture.db());
        var unbound = persisted.getPolicies(source.catalog(), source.schema(), source.table()).get(0);
        assertThat(unbound.tableId()).isNull();
        var policies = new org.pangrova.metadata.security.TableControlRowPolicyStore(
                new org.pangrova.table.policy.TablePolicyAssignmentService(control, stores.governance()), persisted);
        policies.deletePolicy(unbound.policyId());
        policies.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, unbound.policyName(),
                unbound.catalogName(), unbound.schemaName(), unbound.tableName(), unbound.filterExpression(),
                unbound.applyToRoles(), unbound.enabled(), unbound.priority(), null));
        assertThat(policies.getPolicies(source.catalog(), source.schema(), source.table())).singleElement()
                .satisfies(policy -> {
                    assertThat(policy.tableId()).isEqualTo(registered.tableId());
                    assertThat(policy.filterExpression()).isEqualTo(unbound.filterExpression());
                });
        var selected = fixture.access().beginReadAuthorization(actor.userIdentity(), java.util.Set.of(target));
        selected.requireSelect(source.catalog(), source.schema(), source.table());
        selected.preparePolicies(java.util.Set.of(target));
        assertThat(selected.rowFilter(source.catalog(), source.schema(), source.table())).isPresent();
    }

    private static void verifyMetadataLease(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            JdbcTrainingDatasetLifecycleStore store, TrainingDatasetStatementService service,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version pinned,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt receipt,
            DatasetSourceHold paimon, Optional<DatasetSourceHold> ice, ObservedAuthority authority) throws Exception {
        verifyCancelledQualification(fixture, actor, store, service, pinned, receipt, authority);
        var key = pinned.definition().key();
        String queryId = actor.queryId() + "-paimon-qualification-read-" + key.id().datasetName();
        var anchors = new JdbcExecutionAnchorStore(fixture.db());
        var anchor = anchors.tryAcquireLimitedQuery(queryId, "coordinator", "paimon-qualification-fixture",
                Duration.ofMinutes(2), actor.tenantId(), 4).orElseThrow().anchor();
        var state = new QueryStateMachine();
        var owner = state.bindConnectorAuthority(fixture.tracker().openQueryIssuance(queryId));
        var caller = new QuerySession(queryId, actor.sessionProperties(), actor.userIdentity(), actor.tenantId(),
                Optional.empty(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(owner);
        var now = qualificationClock(pinned.definition().retentionUntil()).instant();
        var request = ReadRequest.snapshot(key, receipt.manifestSha256(), pinned.intent().orElseThrow().principal(),
                queryId, pinned.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                pinned.definition().retentionUntil());
        var expired = pinned.definition().retentionUntil().plusSeconds(1);
        try {
            var plan = service.prepareQualificationRead(request, caller);
            assertThat(plan.lease().state()).isEqualTo(TrainingDatasetReadState.PREPARING);
            assertThat(plan.coverageSha256()).isEqualTo(receipt.coverageSha256());
            var paimonPage = plan.page(paimon.source().id(), plan.start(paimon.source().id()), 1);
            assertThat(paimonPage.members()).hasSize(1).allMatch(member -> member.sourceId().equals(paimon.source().id()));
            if (ice.isPresent()) {
                String iceSource = ice.orElseThrow().source().id();
                var icePage = plan.page(iceSource, plan.start(iceSource), 1);
                assertThat(icePage.members()).hasSize(1).allMatch(member -> member.sourceId().equals(iceSource));
                assertThatThrownBy(() -> plan.page(iceSource, paimonPage.next(), 1))
                        .hasMessageContaining("exact source or lease");
            } else {
                assertThatThrownBy(() -> plan.start("lake.raw.ordinary"))
                        .hasMessageContaining("Unknown qualified Dataset source");
                assertThatThrownBy(() -> store.prepareRead(request, pinned.intent().orElseThrow(), now))
                        .hasStackTraceContaining("does not match a live published range");
                try (var c = fixture.db().getConnection(); var update = c.prepareStatement("""
                        UPDATE training_dataset_read_leases SET read_purpose='PUBLIC',
                            qualification_manifest_sha256=NULL WHERE tenant_id=? AND read_id=?
                        """)) {
                    update.setString(1, caller.tenantId());
                    update.setString(2, queryId);
                    assertThatThrownBy(update::executeUpdate).hasStackTraceContaining(
                            "Private singleton qualification has no public read route");
                }
            }
            var reopened = PaimonDatasetEnrollmentTests.service(fixture, qualifiedStore(fixture.db()),
                    authority, qualificationClock(pinned.definition().retentionUntil()))
                    .prepareQualificationRead(request, caller);
            assertThat(reopened.page(paimon.source().id(), paimonPage.next(), 2))
                    .isEqualTo(plan.page(paimon.source().id(), paimonPage.next(), 2));
            assertThat(store.findRead(caller.tenantId(), queryId)).isEmpty();
            assertThat(store.activateRead(request, now)).isFalse();
            service.retire(key, caller);
            assertThat(store.snapshotQualifications().closeQualification(request, now)).isTrue();
            assertThat(store.snapshotQualifications().reconcileQualification(request, expired)).isFalse();
            assertThat(store.claimSourceReleases(key, expired)).isEmpty();
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            fixture.tracker().sealQueryIssuance(queryId);
            owner.cleanupMetadata().requireSuccess();
            fixture.tracker().retireQueryIssuance(queryId);
        }
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(store.snapshotQualifications().reconcileQualification(request, expired)).isTrue();
        assertThat(store.snapshotQualifications().findQualification(caller.tenantId(), queryId).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
    }

    private static void verifyCancelledQualification(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            JdbcTrainingDatasetLifecycleStore store, TrainingDatasetStatementService service,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version pinned,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt receipt,
            ObservedAuthority authority) throws Exception {
        var key = pinned.definition().key();
        String queryId = actor.queryId() + "-paimon-cancelled-read-" + key.id().datasetName();
        var anchors = new JdbcExecutionAnchorStore(fixture.db());
        var anchor = anchors.tryAcquireLimitedQuery(queryId, "coordinator", "paimon-qualification-fixture",
                Duration.ofMinutes(2), actor.tenantId(), 4).orElseThrow().anchor();
        var state = new QueryStateMachine();
        var owner = state.bindConnectorAuthority(fixture.tracker().openQueryIssuance(queryId));
        var caller = new QuerySession(queryId, actor.sessionProperties(), actor.userIdentity(), actor.tenantId(),
                Optional.empty(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(owner);
        var request = ReadRequest.snapshot(key, receipt.manifestSha256(), pinned.intent().orElseThrow().principal(),
                queryId, pinned.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                pinned.definition().retentionUntil());
        int inspected = authority.inspected.get();
        var original = store.sourceHolds(key);
        authority.beforeInspection.set(() -> {
            assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
            assertThat(owner.isClosed()).isTrue();
        });
        try {
            assertThatThrownBy(() -> service.prepareQualificationRead(request, caller))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Dataset retained metadata query closed during planning");
            assertThat(authority.beforeInspection.get()).isNull();
            assertThat(authority.inspected.get()).isEqualTo(inspected);
            assertThat(store.snapshotQualifications().findQualification(caller.tenantId(), queryId)).isEmpty();
            assertThat(store.sourceHolds(key)).isEqualTo(original);
            assertThat(store.find(key)).contains(pinned);
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            fixture.tracker().sealQueryIssuance(queryId);
            owner.cleanupMetadata().requireSuccess();
            fixture.tracker().retireQueryIssuance(queryId);
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        }
    }

    private static JdbcTrainingDatasetLifecycleStore qualifiedStore(DataSource db) {
        var generation = new GenerationStoreFixture(new JdbcCurrentModelAuthority(),
                CoordinatorTableWriteAuthority.create());
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export from private qualification");
        }, generation.authority(), new JdbcExecutionTransactionFence());
    }

    static void verifyOriginalRelease(DataSource db, PaimonRetainedPublication publication,
            PaimonSourceAuthority authority) throws Exception {
        var root = publication.root();
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        var original = catalogs.getCatalogDescriptor(root.deployment().catalog()).orElseThrow();
        var source = new Source(original.name() + "." + root.schema() + "." + root.table(),
                Long.toString(publication.snapshot()), "PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        var owner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("original-pa-i-release"));
        var hold = new DatasetSourceHold(source,
                Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(original).toByteArray()),
                publication.reference().readIdentity(), owner.id());
        authority.pin(publication, owner);
        var queryOwner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "ordinary-query");
        var queryHold = new DatasetSourceHold(source, hold.catalogSha256(), hold.readIdentity(), queryOwner.id());
        var retained = new JdbcPaimonRetainedPublications(db);
        retained.pin(publication, queryOwner);
        assertThatThrownBy(() -> authority.pin(publication, queryOwner)).hasMessageContaining("Training Dataset");
        assertThatThrownBy(() -> authority.restore(publication.reference(), queryOwner)).hasMessageContaining("Training Dataset");
        assertThatThrownBy(() -> authority.inspect(publication.reference(), queryOwner, () -> {}, file -> {}))
                .hasMessageContaining("Training Dataset");
        assertThatThrownBy(() -> authority.revoke(root.tenant(), queryHold)).hasMessageContaining("Training Dataset");
        var aliasedOwner = new DatasetSourceHold(source, hold.catalogSha256(), hold.readIdentity(),
                hold.owner().replace(":generation:0:", ":generation:00:"));
        assertThatThrownBy(() -> authority.revoke(root.tenant(), aliasedOwner)).hasMessageContaining("canonical");
        retained.validate(publication, queryOwner);
        var next = new CatalogDescriptor(original.name(), original.type(), original.provider(), original.state(),
                original.properties(), "new descriptor revision", original.allowedTenants(), original.incarnationId(),
                original.revision() + 1, original.deploymentUse());
        catalogs.saveCatalogDescriptor(next);
        assertThatThrownBy(() -> authority.restore(publication.reference(), owner))
                .hasMessageContaining("deployment changed");
        var wrong = new DatasetSourceHold(source, "0".repeat(64), hold.readIdentity(), hold.owner());
        assertThatThrownBy(() -> authority.revoke(root.tenant(), wrong)).hasMessageContaining("original accepted owner");
        assertThat(revoked(db, owner.id())).isFalse();
        authority.revoke(root.tenant(), hold);
        authority.revoke(root.tenant(), hold);
        assertThat(revoked(db, owner.id())).isTrue();
        assertThat(revoked(db, queryOwner.id())).isFalse();
        retained.revoke(publication, queryOwner);
        assertThat(revoked(db, queryOwner.id())).isTrue();
        assertThat(catalogs.getCatalogDescriptor(original.name())).contains(next);
    }

    private static boolean revoked(DataSource db, String owner) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT revoked_at IS NOT NULL FROM paimon_retained_publication_owners WHERE tenant_id='tenant' AND owner_id=?")) {
            query.setString(1, owner);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getBoolean(1);
            }
        }
    }
}
