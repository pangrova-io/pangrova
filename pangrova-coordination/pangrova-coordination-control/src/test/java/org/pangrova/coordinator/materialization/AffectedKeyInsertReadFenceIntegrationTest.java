package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.PlanAdmissionOutcome;
import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.strategy.AffectedKeyRefreshStrategyFactory;
import org.pangrova.materialization.strategy.RefreshSql;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import org.apache.iceberg.ContentFileParser;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.SourcePin;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.strategy.FullRefreshStrategyFactory;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.query.api.write.WriteAuthorityResolver;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.Tenant;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HexFormat;
import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Qualifies exact protected INSERT input against previously selected base and
 * retained target snapshots. It does not dispatch the INSERT or claim durable
 * generation publication.
 */
@Tag("integration")
class AffectedKeyInsertReadFenceIntegrationTest extends ContainerTestBase {
    private static final String LAKE = "lake";
    private static final String TENANT = "fence-tenant";
    private static final String USER = "fence-owner";
    private static final String POLICY = "fixture-unfiltered";
    static final SourceRef SOURCE = new SourceRef("iceberg", LAKE, "raw", "events");
    private static final Schema RAW = new Schema(List.of(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "group_key", Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get())), Set.of(1));
    private static final Schema AGG = new Schema(
            Types.NestedField.optional(1, "g", Types.StringType.get()),
            Types.NestedField.required(2, "n", Types.LongType.get()),
            Types.NestedField.optional(3, "total", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void exactProtectedInsertReadsTwoSelectedPhysicalSnapshots() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    @Test
    void originalAdmissionSurvivesRealSdkPublicationAndQualifiesOnlyItsBase() throws Exception {
        verifyAdmissions(MigratedPostgres.create(), warehouse, true);
    }

    @Test
    void legacyPublishedBaseRequiresAnOriginalFullRebase() throws Exception {
        verifyAdmissions(MigratedPostgres.create(), warehouse, false);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        exercise(db, warehouse, Optional.empty(), MaterializationRuntimeQualification.NONE);
    }

    static void verifyAdmissions(DataSource db, Path warehouse, boolean enrolled) throws Exception {
        exercise(db, warehouse, Optional.of(enrolled), MaterializationRuntimeQualification.NONE);
    }

    static void verifyRuntimeAdmission(DataSource db, Path warehouse) throws Exception {
        exercise(db, warehouse, Optional.of(true), MaterializationRuntimeQualification.FULL);
    }

    static void verifyAffectedRuntimeAdmission(DataSource db, Path warehouse, boolean baseOnly) throws Exception {
        exercise(db, warehouse, Optional.of(true),
                baseOnly ? MaterializationRuntimeQualification.BASE_ONLY : MaterializationRuntimeQualification.AFFECTED_KEYS);
    }

    static void verifyRetainedHolds(DataSource db, Path warehouse) throws Exception {
        exercise(db, warehouse, Optional.of(true), MaterializationRuntimeQualification.DURABLE_HOLDS);
    }

    static AttemptCommandIntent.Definition definitionIntent(MaterializationObject header, DefinitionRevision definition,
            Optional<TargetLag> targetLag, MaterializationDefinitionOperation operation) {
        return new AttemptCommandIntent.Definition(operation, header.kind(), definition.binding().canonicalSql(),
                definition.definer(), definition.definerGroups(), definition.securityMode(), header.refreshMode(),
                header.incrementalStrategy(), targetLag, definition.sessionProperties(), false);
    }

    static void exercise(DataSource db, Path warehouse, Optional<Boolean> admissions,
            MaterializationRuntimeQualification runtime) throws Exception {
        var properties = RetainedMaterializationCatalogFixture.properties(db, warehouse, runtime);
        try (var sdk = RetainedMaterializationCatalogFixture.open(properties)) {
            RetainedMaterializationCatalogFixture.createNamespaces(sdk);
            var base = candidate();
            var destination = candidate();
            var descriptor = new CatalogDescriptor(LAKE, CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    properties, "", Set.of(TENANT));
            // Only the materialization journal is held at V231 for the retirement upgrade.
            // Current catalog registrations require the independently migrated storage contract.
            var catalogDb = runtime == MaterializationRuntimeQualification.KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE
                    ? MigratedPostgres.create() : db;
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(catalogDb)),
                    new PostgresCatalogDeploymentRepository(catalogDb),
                    d -> new ConnectorCatalogHandle(d, new IcebergConnector(d.name(),
                            RetainedMaterializationCatalogFixture.open(properties))), null, null);
            var metadata = new CatalogMetadata(registry, null, null, null);
            var lifetime = new TestConnectorQuery("affected-fence-" + UUID.randomUUID(), USER, TENANT,
                    Map.of("catalog", LAKE, "schema", "raw"));
            registry.register(descriptor);
            metadata.beginQuery(lifetime.metadataSession());
            try {
                var actor = new QuerySession(lifetime.authority().queryId(), Map.of("catalog", LAKE, "schema", "raw"),
                        new UserIdentity(USER, Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                        new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                        .withQueryAuthority(lifetime.authority()).withInternalMaterializationExecution();
                var fixture = new Fixture(db, sdk, registry, metadata, actor);
                if (admissions.isPresent()) {
                    runAdmissions(fixture, base, destination, admissions.orElseThrow(), runtime);
                } else {
                    run(fixture, base, destination);
                }
            } finally {
                lifetime.seal();
                metadata.cleanupQuery(lifetime.authority());
                lifetime.retire();
                registry.shutdown();
            }
        }
    }

    private static void runAdmissions(Fixture fixture, PhysicalTableRef base, PhysicalTableRef destination,
            boolean enrolled, MaterializationRuntimeQualification runtime) throws Exception {
        var setup = prepareAdmissionFixture(fixture, base, destination, runtime);
        var sourceTable = setup.source();
        var baseTable = setup.base();
        var initialFiles = setup.initialFiles();
        var originalFile = initialFiles.get(0);
        var access = setup.access();
        var provider = setup.provider();
        var repository = setup.repository();
        var store = setup.admissions();
        long epoch = setup.epoch();
        if (runtime.kernelRetained()) {
            KernelRetainedFullAllocationFixture.exercise(fixture, provider, repository, store, access,
                    sourceTable, baseTable.schema(), epoch, runtime);
            return;
        }
        var journal = new JdbcWriteCommitJournal(fixture.db());
        var principal = new Principal(USER);
        var object = new MaterializationId(new TenantId(TENANT),
                SuspendedPublicationFixture.objectName(runtime));
        var header = MaterializationObject.creating(object, SuspendedPublicationFixture.kind(runtime), IncarnationId.random(),
                principal, SecurityMode.DEFINER,
                runtime.scheduledClaim() ? RefreshMode.FULL : RefreshMode.INCREMENTAL,
                runtime.scheduledClaim() ? Optional.empty() : Optional.of(runtime.partitionRetained()
                        ? StrategyId.PARTITION_REPLACE : runtime.appendRetained() ? StrategyId.APPEND_ONLY : StrategyId.AFFECTED_KEY), Instant.now());
        String definitionSql = runtime.appendRetained()
                ? "SELECT id, group_key, amount FROM lake.raw.events WHERE amount >= 4" : sql();
        var validated = fixture.compile(definitionSql, fixture.actor(), access);
        var resultColumns = runtime.appendRetained()
                ? List.of(new ColumnDefinition("id", "BIGINT", false, 0),
                        new ColumnDefinition("group_key", "VARCHAR", true, 1),
                        new ColumnDefinition("amount", "BIGINT", false, 2))
                : List.of(new ColumnDefinition("g", "VARCHAR", true, 0),
                        new ColumnDefinition("n", "BIGINT", false, 1),
                        new ColumnDefinition("total", "BIGINT", true, 2));
        var definition = runtime == MaterializationRuntimeQualification.SOURCE_FRESHNESS
                ? MaterializationFreshnessFixture.definition(fixture, object, header.kind(), sql(), access)
                : new DefinitionRevision(object, 1, definitionSql, new DefinitionFingerprint(definitionSql,
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                                validated.plan().serializeValidated(validated.compiler()))),
                        new OutputSchema(resultColumns),
                        Set.of(SOURCE), Set.of(), new PolicySnapshot(Map.of(SOURCE, POLICY)), SecurityMode.DEFINER,
                        principal, Map.of(), Instant.now());
        var command = CommandId.random();
        repository.createObject(header, definition, Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)),
                Instant.now()), command, definitionIntent(header, definition, Optional.of(new TargetLag(Duration.ofMinutes(5))),
                        MaterializationDefinitionOperation.CREATE), event(MaterializationEventType.OBJECT_CREATED, object));
        if (runtime.pausedReplacement()) {
            MaterializationStatusFixture.creating(fixture, header, access);
        }
        var initialId = AttemptId.random();
        var observed = provider.describeExactSelected(SOURCE, TENANT, fixture.selected("raw", "events"),
                definition.policySnapshot().fingerprints().get(SOURCE));
        if (runtime.fullRetained()) {
            FullRetainedReadFixture.exercise(new FullRetainedReadFixture.Context(
                    fixture, repository, provider, store, header, definition, base),
                    epoch, command, observed, sourceTable, originalFile, access, runtime);
            return;
        }
        var initial = provider.pin(SOURCE, TENANT, observed, initialId.value().toString());
        var full = reserve(repository, fixture, header, definition,
                new ReservationInput(initialId, observed, RefreshKind.FULL, Optional.empty(), base),
                new ReservationFence(epoch, UUID.randomUUID().toString(), Optional.empty(), command), List.of(initial));
        var strategy = new FullRefreshStrategyFactory().create().plan(new RefreshContext(definition, Optional.empty(),
                full.attempt().sourceVector(), base, Map.of(), Optional.empty(),
                new PartitionAlignment(PartitionAlignmentShape.AGGREGATE,
                        List.of(new PartitionAlignment.Column("group_key", "g", true)))));
        var data = provider.resolveExactSnapshot(initial);
        var deployment = RetainedCatalogDeployment.open(fixture.registry(), LAKE, TENANT);
        var reads = Map.of(key("raw", "events"), Fixture.retained(data, deployment));
        Allocation allocated;
        if (runtime.fullRuntime() && !runtime.partitionRetained() && !runtime.appendRetained()) {
            allocated = RetainedMaterializationSchedulerFixture.full(
                    new RetainedMaterializationSchedulerFixture.Input(fixture, full, definition, strategy, provider,
                            initial, store), access, sourceTable, originalFile, runtime == MaterializationRuntimeQualification.BASE_ONLY, null);
        } else {
            allocated = allocate(fixture, full, strategy, provider, initial, Optional.empty(), reads, access);
            if (enrolled) admitConcurrently(fixture.db(), store, allocated.admission());
        }
        var baseFiles = runtime.partitionRetained() ? PartitionRetainedReadFixture.initialBase(baseTable)
                : List.of(runtime.appendRetained() ? rawFile(baseTable, 1, "x", 4)
                        : aggregateFile(baseTable, "x", 1, 4));
        byte[] fragment = ("[" + baseFiles.stream().map(file -> ContentFileParser.toJson(file, baseTable.spec()))
                .collect(java.util.stream.Collectors.joining(",")) + "]").getBytes(StandardCharsets.UTF_8);
        var intent = intent(full, allocated, List.of(fragment));
        assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
        assertThat(journal.tryBeginPublication(intent, full.anchor().fencingToken())).isTrue();
        // Actual connector SDK commit and genuine manifest digest, not a fabricated Native acknowledgement.
        var connectorSession = fixture.connectorSession(base.schema());
        var publisher = (DistributedWritePublicationMetadata) fixture.registry().metadataForQuery(LAKE, connectorSession);
        var nativePublication = publisher.finishDistributedWriteWithPublication(connectorSession, allocated.output().handle(),
                        intent.fragments(), intent.commitContext());
        journal.recordPublication(intent.queryId(), intent.commitFingerprint(), nativePublication.finalization());
        assertThat(journal.recordTerminalOutcome(intent, full.anchor().fencingToken(), WriteCommitState.COMMITTED)).isTrue();
        journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
        journal.purge(intent.queryId());
        assertThat(journal.findByFingerprint(intent.commitFingerprint())).isEmpty();
        var evidence = new CommitEvidence("iceberg", intent.commitFingerprint(),
                HexFormat.of().formatHex(nativePublication.finalization().manifestSha256()), "iceberg-v2", Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS));
        repository.recordCommitEvidence(full.attempt().id(), evidence, Instant.now());
        var published = repository.publish(new PublishCommand(object, full.generation(), full.attempt(), evidence,
                full.attempt().fence()), event(MaterializationEventType.GENERATION_PUBLISHED, object));
        assertThat(published.newlyPublished()).isTrue();
        baseTable.refresh();
        assertThat(baseTable.currentSnapshot().snapshotId()).isEqualTo(nativePublication.finalization().publishedVersion());
        if (runtime == MaterializationRuntimeQualification.ORIGINAL_BASE_LINKED) {
            PinnedPublishedOutputFixture.preserveLinked(fixture, repository, published.generation());
            provider.unpin(initial);
            return;
        }
        if (runtime == MaterializationRuntimeQualification.ORIGINAL_BASE_RETIREMENT) {
            PinnedPublishedOutputFixture.retireOriginal(fixture, repository, published.generation());
            provider.unpin(initial);
            return;
        }
        if (runtime == MaterializationRuntimeQualification.ORIGINAL_BASE_REOPEN) {
            long originalSnapshot = nativePublication.finalization().publishedVersion();
            baseTable.newAppend().appendFile(aggregateFile(baseTable, "second", 1, 8)).commit();
            assertThat(baseTable.currentSnapshot().snapshotId()).isNotEqualTo(originalSnapshot);
            // The transacted schema belongs to the published snapshot, not the later live table.
            baseTable.updateSchema().addColumn("later_note", org.apache.iceberg.types.Types.StringType.get()).commit();
            assertThat(baseTable.schema().findField("later_note")).isNotNull();
            assertThat(baseTable.schemas().get(baseTable.snapshot(originalSnapshot).schemaId()).findField("later_note"))
                    .isNull();
            var original = MaterializationAdmissionEvidence.reopenPublishedBase(
                    new JdbcNativeMaterializationCommits(fixture.db()), fixture.registry(), fixture.actor(), published.generation());
            assertThat(original.publishedSnapshot()).isEqualTo(originalSnapshot);
            assertThat(original.identity()).isEqualTo(allocated.admission().output().identity());
            PinnedPublishedOutputFixture.verify(fixture, repository, published.generation(), original);
            provider.unpin(initial);
            return;
        }
        if (enrolled) {
            assertThat(store.admit(allocated.admission())).isEqualTo(PlanAdmissionOutcome.REPLAYED);
            var changed = allocated.admission();
            var differentPlan = new MaterializationPlanAdmission(changed.attempt(), changed.owner(), changed.sourceVectorHash(),
                    "1".repeat(64), changed.affectedMembershipSha256(), changed.connectorInterval(), changed.read(), changed.base(), changed.output());
            assertThatThrownBy(() -> store.admit(differentPlan)).hasMessageContaining("Conflicting immutable");
        } else {
            assertThatThrownBy(() -> store.admit(allocated.admission())).hasMessageContaining("admit materialization plan");
        }
        provider.unpin(initial);
        if (runtime.appendRetained()) {
            AppendRetainedReadFixture.exercise(new RetainedIncrementalReadFixture.Context(fixture, repository,
                    provider, store, definition, published.generation(), destination, epoch),
                    sourceTable, baseTable, initialFiles, observed, runtime);
            return;
        }
        if (runtime.partitionRetained()) {
            PartitionRetainedReadFixture.exercise(new RetainedIncrementalReadFixture.Context(fixture, repository,
                    provider, store, definition, published.generation(), destination, epoch),
                    sourceTable, baseTable, initialFiles, observed, runtime);
            return;
        }
        if (runtime == MaterializationRuntimeQualification.SOURCE_FRESHNESS) {
            MaterializationFreshnessFixture.verify(fixture, repository, published.generation(), sourceTable, access);
            return;
        }
        if (runtime.modeChange()) {
            ModeChangeCompletionFixture.verify(fixture, repository, provider, definition, published.generation(),
                    destination, epoch, access);
            return;
        }
        if (runtime.scheduledClaim()) {
            if (runtime == MaterializationRuntimeQualification.SCHEDULE_CALLBACK_FAILURE) {
                ScheduleClaimFixture.verifyPublishedCallbackFailure(fixture, repository, provider, definition,
                        published.generation(), destination, epoch, access);
            } else {
                ScheduleClaimFixture.verify(fixture, repository, provider, definition, published.generation(),
                        destination, epoch, access,
                        runtime == MaterializationRuntimeQualification.SCHEDULE_CLAIM_RECOVERY);
            }
            return;
        }
        if (runtime.pausedReplacement()) {
            PausedReplacementFixture.verify(runtime, fixture, repository, provider, definition,
                    published.generation(), destination, epoch, access);
            return;
        }
        if (SuspendedPublicationFixture.exerciseIfEnabled(runtime, fixture, repository, published.generation(), access)) {
            return;
        }
        if (runtime != MaterializationRuntimeQualification.BASE_ONLY) {
            sourceTable.newAppend().appendFile(rawFile(sourceTable, runtime.fullRuntime() ? 3 : 2, "y", 7)).commit();
        }
        verifyNextAdmission(fixture, provider, new AdmissionStores(repository, store, journal), definition,
                published.generation(), destination, observed, epoch, enrolled, runtime);
    }

    private record AdmissionFixtureSetup(Table source, Table base, List<DataFile> initialFiles,
            DynamicRbacAccessControl access, IcebergMaterializationSourceProvider provider,
            JdbcMaterializationRepository repository, JdbcMaterializationPlanAdmissions admissions,
            long epoch) {
        private AdmissionFixtureSetup {
            initialFiles = List.copyOf(initialFiles);
        }
    }

    private static AdmissionFixtureSetup prepareAdmissionFixture(Fixture fixture, PhysicalTableRef base,
            PhysicalTableRef destination, MaterializationRuntimeQualification runtime) throws Exception {
        var sourceTable = fixture.sdk().createTable(TableIdentifier.of("raw", "events"), RAW,
                runtime.partitionRetained() ? PartitionSpec.builderFor(RAW).identity("group_key").build()
                        : PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        var resultSchema = runtime.appendRetained() ? RAW : AGG;
        var baseTable = fixture.sdk().createTable(TableIdentifier.of(base.schema(), base.table()), resultSchema,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        if (runtime != MaterializationRuntimeQualification.DURABLE_HOLDS) {
            fixture.sdk().createTable(TableIdentifier.of(destination.schema(), destination.table()), resultSchema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        }
        var initialFiles = runtime.partitionRetained() ? PartitionRetainedReadFixture.initialSource(sourceTable)
                : List.of(rawFile(sourceTable, 1, "x", 4));
        var append = sourceTable.newAppend();
        initialFiles.forEach(append::appendFile);
        append.commit();
        fixture.adopt("raw", "events");
        if (runtime == MaterializationRuntimeQualification.ORIGINAL_BASE_RETIREMENT
                || runtime == MaterializationRuntimeQualification.ORIGINAL_BASE_REOPEN) {
            fixture.registerCreated(base);
        } else {
            fixture.adopt(base.schema(), base.table());
        }
        if (runtime != MaterializationRuntimeQualification.DURABLE_HOLDS) {
            fixture.adopt(destination.schema(), destination.table());
        }
        var tenants = new JdbcTenantStore(fixture.db());
        tenants.createTenant(new Tenant(TENANT, TENANT, TenantStatus.ACTIVE, null,
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, USER));
        tenants.addUserToTenant(TENANT, USER, TenantRole.MEMBER);
        var access = runtime.appendRetained() || runtime.partitionRetained()
                ? fixture.sourceAuthority() : fixture.authority(base);
        var parser = new CoordinatorMaterializationPlanner(fixture.compiler(fixture.actor()), fixture.actor(),
                fixture.registry(), new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog(fixture.db()),
                new TenantId(TENANT), access);
        assertThat(parser.canonicalDefinitionSql("select id,  ' x ' from raw.events"))
                .isEqualTo(parser.canonicalDefinitionSql("SELECT id,' x ' FROM raw.events"));
        assertThat(parser.canonicalDefinitionSql("SELECT id,' x ' FROM raw.events"))
                .isNotEqualTo(parser.canonicalDefinitionSql("SELECT id,'x' FROM raw.events"));
        var provider = new IcebergMaterializationSourceProvider(LAKE, fixture.sdk());
        var repository = new JdbcMaterializationRepository(fixture.db());
        var store = new JdbcMaterializationPlanAdmissions(fixture.db());
        var lease = new JdbcDistributedLease(fixture.db()).tryAcquire("coordinator_leader", "fixture-owner",
                Duration.ofMinutes(20)).orElseThrow();
        return new AdmissionFixtureSetup(sourceTable, baseTable, initialFiles, access, provider,
                repository, store, lease.epoch());
    }

    private static void admitConcurrently(DataSource db, JdbcMaterializationPlanAdmissions store,
            MaterializationPlanAdmission admission) throws Exception {
        var concurrent = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var first = concurrent.submit(() -> store.admit(admission));
            var second = concurrent.submit(() -> new JdbcMaterializationPlanAdmissions(db).admit(admission));
            assertThat(List.of(first.get(10, java.util.concurrent.TimeUnit.SECONDS),
                    second.get(10, java.util.concurrent.TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(PlanAdmissionOutcome.ADMITTED,
                            PlanAdmissionOutcome.REPLAYED);
        } finally {
            concurrent.shutdownNow();
        }
    }

    private record AdmissionStores(JdbcMaterializationRepository repository, JdbcMaterializationPlanAdmissions store,
            JdbcWriteCommitJournal journal) {}

    private static void verifyNextAdmission(Fixture old, IcebergMaterializationSourceProvider provider,
            AdmissionStores stores,
            DefinitionRevision definition, Generation published, PhysicalTableRef destination,
            org.pangrova.connector.api.materialization.SourceSnapshotRef observed, long epoch, boolean enrolled,
            MaterializationRuntimeQualification runtime) throws Exception {
        var repository = stores.repository();
        var store = stores.store();
        var journal = stores.journal();
        var lifetime = new TestConnectorQuery("admission-next-" + UUID.randomUUID(), USER, TENANT,
                Map.of("catalog", LAKE, "schema", "raw"));
        old.metadata().beginQuery(lifetime.metadataSession());
        try {
            var actor = new QuerySession(lifetime.authority().queryId(), Map.of("catalog", LAKE, "schema", "raw"),
                    new UserIdentity(USER, Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                    .withQueryAuthority(lifetime.authority()).withInternalMaterializationExecution();
            var fixture = new Fixture(old.db(), old.sdk(), old.registry(), old.metadata(), actor);
            var id = AttemptId.random();
            var before = provider.pin(SOURCE, TENANT, observed, id.value().toString());
            var targetSnapshot = provider.describeExactSelected(SOURCE, TENANT,
                    fixture.selected("raw", "events"), POLICY);
            var target = provider.pin(SOURCE, TENANT, targetSnapshot, id.value().toString());
            var physical = published.physicalTable();
            var baseSource = new SourceRef("iceberg", LAKE, physical.schema(), physical.table());
            var baseSnapshot = provider.describeExactSelected(baseSource, TENANT,
                    fixture.selected(physical.schema(), physical.table()), POLICY);
            var basePin = provider.pin(baseSource, TENANT, baseSnapshot, id.value().toString());
            try (var drain = MaterializationRetainedExecutionDrainFixture.open(fixture.db(), runtime)) {
                var header = repository.findObject(published.object()).orElseThrow();
                var next = reserve(repository, fixture, header, definition,
                        new ReservationInput(id, targetSnapshot, RefreshKind.INCREMENTAL_AFFECTED_KEY,
                                Optional.of(published), destination), new ReservationFence(epoch,
                                drain == null ? UUID.randomUUID().toString() : drain.incarnation(), Optional.empty(), CommandId.random()), List.of(target));
                repository.pinReader(new ReaderPin(published.id(), ReaderId.refreshAttempt(id),
                        "materialization-attempt:" + id.value(), Instant.now().plusSeconds(900), Instant.now()));
                if (runtime == MaterializationRuntimeQualification.DURABLE_HOLDS) {
                    // The candidate CREATE belongs to this reservation and precedes any plan or task.
                    fixture.sdk().createTable(TableIdentifier.of(destination.schema(), destination.table()), AGG,
                            PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
                    fixture.registerCreated(destination);
                    MaterializationRetainedReadHoldFixture.exercise(fixture, next, published, provider,
                            target, before, basePin);
                    return;
                }
                if (drain != null) drain.acquire(fixture, next, published, provider, target, before, basePin);
                var change = provider.affectedKeyChangeSet(before, target, List.of("group_key"));
                var proof = provider.verify(before, target, change);
                var plan = new AffectedKeyRefreshStrategyFactory().create().plan(new RefreshContext(definition,
                        Optional.of(published), next.attempt().sourceVector(), destination, Map.of(SOURCE, change),
                        Optional.of(proof), new PartitionAlignment(PartitionAlignmentShape.AGGREGATE,
                                List.of(new PartitionAlignment.Column("group_key", "g", true)))));
                var retainedBase = new MaterializationAdmissionEvidence.BaseRead(published, basePin, before);
                if (runtime == MaterializationRuntimeQualification.ALLOCATION_AFFECTED_RECOVERED
                        || runtime == MaterializationRuntimeQualification.ALLOCATION_AFFECTED_QUARANTINED_LOCAL) {
                    var failure = RetainedMaterializationSchedulerFixture.rejectBeforeAdmission(
                            new RetainedMaterializationSchedulerFixture.Input(fixture, next, definition, plan, provider,
                                    target, store), Optional.of(retainedBase), fixture.authority(physical));
                    settleAffectedAllocationFailure(repository, next, published, runtime);
                    drain.finishAllocationFailure(failure);
                    MaterializationRetainedReadReleaseFixture.exerciseIfEnabled(
                            runtime, fixture, next, published, provider, repository, before, target, basePin);
                    return;
                }
                Allocation allocated;
                if (runtime.affectedRuntime()) {
                    allocated = RetainedMaterializationSchedulerFixture.affected(
                            new RetainedMaterializationSchedulerFixture.Input(fixture, next, definition, plan, provider,
                                    target, store), retainedBase, runtime == MaterializationRuntimeQualification.BASE_ONLY,
                            drain == null ? null : drain::issue);
                } else {
                    var reads = fixture.retained(physical, provider.resolveExactSnapshot(basePin),
                            provider.resolveExactSnapshot(target));
                    allocated = allocate(fixture, next, plan, provider, target, Optional.of(retainedBase),
                            reads, fixture.authority(physical));
                }
                if (enrolled) {
                    assertThat(store.admit(allocated.admission())).isEqualTo(runtime.affectedRuntime()
                            ? PlanAdmissionOutcome.REPLAYED
                            : PlanAdmissionOutcome.ADMITTED);
                    assertThat(store.admit(allocated.admission())).isEqualTo(PlanAdmissionOutcome.REPLAYED);
                    assertThat(allocated.admission().base()).isPresent();
                    var intent = intent(next, allocated, List.of());
                    assertThat(journal.recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
                    assertThat(journal.abortBeforePublication(intent, next.anchor().fencingToken())).isTrue();
                    MaterializationRetainedReadReleaseFixture.settleBeforeDrain(runtime, repository, next, published);
                    if (drain != null) drain.finish();
                    MaterializationRetainedReadReleaseFixture.exerciseIfEnabled(
                            runtime, fixture, next, published, provider, repository, before, target, basePin);
                } else {
                    assertThatThrownBy(() -> store.admit(allocated.admission()))
                            .hasMessageContaining("admit materialization plan");
                    assertThatThrownBy(() -> journal.recordIntent(intent(next, allocated, List.of())))
                            .hasMessageContaining("Failed to record write commit intent");
                }
            } finally {
                provider.unpin(before);
                provider.unpin(target);
                provider.unpin(basePin);
            }
        } finally {
            lifetime.seal();
            old.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }

    private static void settleAffectedAllocationFailure(JdbcMaterializationRepository repository, Reserved next,
            Generation published, MaterializationRuntimeQualification mode) {
        Instant now = Instant.now();
        boolean quarantined = mode == MaterializationRuntimeQualification.ALLOCATION_AFFECTED_QUARANTINED_LOCAL;
        repository.settleAttempt(next.attempt(), quarantined ? next.attempt().quarantine("validation", now)
                        : next.attempt().fail("validation", now),
                quarantined ? next.generation().quarantine() : next.generation(),
                event(quarantined ? MaterializationEventType.ATTEMPT_QUARANTINED
                        : MaterializationEventType.ATTEMPT_FAILED, published.object()));
    }

    record Reserved(RefreshAttempt attempt, Generation generation, ExecutionAnchor anchor,
            MaterializationWriteCapability capability) {}

    record ReservationFence(long epoch, String incarnation, Optional<ScheduleClaim> scheduleClaim,
            CommandId command, Optional<AttemptCommandIntent> requestedIntent) {
        ReservationFence(long epoch, String incarnation, Optional<ScheduleClaim> scheduleClaim, CommandId command) {
            this(epoch, incarnation, scheduleClaim, command, Optional.empty());
        }
    }

    record ReservationInput(AttemptId id, org.pangrova.connector.api.materialization.SourceSnapshotRef target,
            RefreshKind kind, Optional<Generation> base, PhysicalTableRef destination) {}

    static Reserved reserve(JdbcMaterializationRepository repository, Fixture fixture, MaterializationObject header,
            DefinitionRevision definition, ReservationInput input, ReservationFence owner, List<PinnedSource> pins) {
        var id = input.id();
        var target = input.target();
        var kind = input.kind();
        var base = input.base();
        var destination = input.destination();
        var anchor = new JdbcExecutionAnchorStore(fixture.db()).tryAcquire(fixture.actor().queryId(), "fixture-owner",
                owner.incarnation(), Duration.ofMinutes(15)).orElseThrow();
        var now = Instant.now();
        var vector = new SourceVector(Map.of(SOURCE, target), 1);
        var generation = Generation.candidate(GenerationId.random(), header.id(), header.incarnation(), definition.revision(), id,
                base.map(Generation::id), destination, kind, vector, now);
        var fence = new ExecutionFence(anchor.executionId(), owner.epoch(), now.plusSeconds(600));
        var attempt = RefreshAttempt.reserve(id, owner.command(), header, definition, new Principal(USER), new RefreshAttempt.AttemptScope(
                base.map(Generation::id), kind, vector,
                owner.scheduleClaim().isPresent() ? TriggerKind.SCHEDULED : base.isPresent() ? TriggerKind.MANUAL
                        : header.publishedGeneration().isPresent() ? TriggerKind.REPAIR : TriggerKind.CREATION,
                fence, destination), now);
        var capability = new MaterializationWriteCapability(header.id(), header.incarnation(), definition.revision(), id, destination,
                generation.id(), vector.canonicalHash(), new Principal(USER), owner.epoch(), now, now.plusSeconds(600));
        repository.reserveAttempt(attempt, generation, pins.stream().map(pin -> SourcePin.acquired(id, pin.source(),
                pin.snapshot(), now.plusSeconds(900))).toList(), capability,
                owner.requestedIntent().or(() -> repository.findAttemptCommand(attempt.object().tenant(), attempt.commandId())
                        .flatMap(org.pangrova.materialization.api.port.AttemptCommandReceipt::intent))
                        .orElseGet(() -> new AttemptCommandIntent.Refresh(attempt.trigger(),
                                owner.scheduleClaim().flatMap(claim -> claim.schedule().nextDueAt()))), owner.scheduleClaim(),
                new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.ATTEMPT_RESERVED,
                        header.id(), Optional.of(attempt.commandId()), Optional.of(attempt.id()), Optional.of(generation.id()),
                        Optional.empty(), attempt.requesting(), attempt.definer(), "reserved", attempt.createdAt()));
        repository.markAttemptBuilding(id, Instant.now());
        return new Reserved(repository.findAttempt(id).orElseThrow(), generation, anchor, capability);
    }

    static List<org.pangrova.execution.api.stage.MaterializationReadScope.Member> snapshotMembers(
            Map<String, QuerySession.RetainedReadSelection> selections) {
        return selections.entrySet().stream().<org.pangrova.execution.api.stage.MaterializationReadScope.Member>map(
                entry -> new org.pangrova.execution.api.stage.MaterializationReadScope.SnapshotMember(
                        entry.getKey(), entry.getValue().snapshot(), entry.getValue().sourceIdentity(),
                        entry.getValue().catalogSha256())).toList();
    }

    record Allocation(MaterializationPlanAdmission admission, MaterializationAdmissionEvidence.AllocatedOutput output) {}

    static Allocation allocate(Fixture fixture, Reserved reserved, RefreshPlan plan,
            IcebergMaterializationSourceProvider provider, PinnedSource target,
            Optional<MaterializationAdmissionEvidence.BaseRead> base, Map<String, QuerySession.RetainedReadSelection> reads,
            DynamicRbacAccessControl access) {
        var candidate = reserved.attempt().candidateTable();
        var selected = fixture.sessionFor(reads);
        var compiled = fixture.compile("INSERT INTO " + RefreshSql.qualified(candidate) + " " + plan.canonicalSql(),
                selected, access);
        var fence = RetainedScanEvidence.captureInsertInput(snapshotMembers(reads), compiled.plan(), compiled.compiler());
        var session = SessionContextConverter.toConnectorSession(selected, LAKE, candidate.schema());
        var metadata = fixture.registry().metadataForQuery(LAKE, session);
        var handle = metadata.beginInsert(session, metadata.getPhysicalTableHandle(session,
                new SchemaTableName(candidate.schema(), candidate.table())));
        var wire = ConnectorWriteBindingFactory.create(fixture.registry().getCatalog(LAKE), handle);
        var authority = authorityResolver(fixture);
        var permissions = compiled.plan().tableReferences().stream().map(QualifiedTableName::resolve).distinct().map(table -> {
            var policy = compiled.policies().get(table.toString());
            return new DeferredAuthorizationScope.TablePermission(table, policy.columnMasks().keySet(), Privilege.SELECT,
                    AuthorizedReadMode.SECURITY_TRANSFORMED, policy);
        }).toList();
        WriteAuthorizationReceipt receipt = authority.resolve(new WriteAuthorityRequest(
                new QualifiedTableName(LAKE, candidate.schema(), candidate.table()), session, "INSERT", permissions,
                Set.of(Privilege.INSERT), compiled.plan().dmlWriteTarget().orElseThrow().declaration().orElseThrow(), true));
        var output = new MaterializationAdmissionEvidence.AllocatedOutput(handle, wire, receipt);
        var protectedInput = new MaterializationAdmissionEvidence.ProtectedInput(fixture.registry(), selected,
                new MaterializationAdmissionEvidence.ReadInput(fence, compiled.plan(), compiled.compiler()),
                provider, target, base, Optional.empty());
        return new Allocation(MaterializationAdmissionEvidence.capture(reserved.attempt(), plan, reserved.anchor(),
                protectedInput, output), output);
    }

    static WriteAuthorityResolver authorityResolver(Fixture fixture) {
        return GeneratedValueMaterializationCoordinator.writeAuthoritySupplier(fixture.registry(), fixture.db(), null,
                new JdbcCurrentModelAuthority(), new PostgresDeferredTenantAuthority(),
                AuthorizationTransactionGate::lockPublication, (connection, principal, scope) -> {
                    throw new AssertionError("Reserved internal generation never uses the ordinary external-table gate");
                });
    }

    static WriteCommitEntry intent(Reserved reserved, Allocation allocated, List<byte[]> fragments) {
        var attempt = reserved.attempt();
        var output = allocated.output();
        var anchor = reserved.anchor();
        String name = attempt.candidateTable().schema() + "." + attempt.candidateTable().table();
        byte[] binding = output.issued().toByteArray();
        String digest = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(anchor.executionId(), TENANT,
                LAKE, name, "INSERT", -1, binding, USER, output.authority(), null), fragments);
        return new WriteCommitEntry(anchor.executionId(), LAKE, name, WriteCommitState.PENDING,
                System.currentTimeMillis(), fragments, "INSERT", digest, TENANT, USER, output.authority(), -1, binding,
                digest, anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), null, null, null);
    }

    static MaterializationEvent event(MaterializationEventType event, MaterializationId object) {
        return new MaterializationEvent(UUID.randomUUID().toString(), event, object, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), new Principal(USER), new Principal(USER), "", Instant.now());
    }

    private static void run(Fixture fixture, PhysicalTableRef base, PhysicalTableRef destination) throws Exception {
        var sourceTable = fixture.sdk().createTable(TableIdentifier.of("raw", "events"), RAW,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        var baseTable = fixture.sdk().createTable(TableIdentifier.of(base.schema(), base.table()), AGG,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        fixture.sdk().createTable(TableIdentifier.of(destination.schema(), destination.table()), AGG,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        var a = rawFile(sourceTable, 1, "x", 4);
        var b = rawFile(sourceTable, 2, "y", 7);
        sourceTable.newAppend().appendFile(a).appendFile(b).commit();
        var baseFile = aggregateFile(baseTable, "x", 1, 4);
        baseTable.newAppend().appendFile(baseFile).appendFile(aggregateFile(baseTable, "y", 1, 7)).commit();

        fixture.adopt("raw", "events");
        fixture.adopt(base.schema(), base.table());
        fixture.adopt(destination.schema(), destination.table());
        var provider = new IcebergMaterializationSourceProvider(LAKE, fixture.sdk());
        var initial = fixture.pin(provider);
        var initialBase = fixture.selected(base.schema(), base.table());
        var baseSource = new SourceRef("iceberg", LAKE, base.schema(), base.table());
        var baseObserved = provider.describeExactSelected(baseSource, TENANT, initialBase, POLICY);
        var basePin = provider.pin(baseSource, TENANT, baseObserved, UUID.randomUUID().toString());
        sourceTable.refresh();
        var moved = rawFile(sourceTable, 1, "y", 5);
        sourceTable.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                sourceTable, a.path().toString(), List.of(0L))).addRows(moved).commit();
        var target = fixture.pin(provider);
        sourceTable.refresh();
        var laterSource = rawFile(sourceTable, 3, "later", 10);
        sourceTable.newAppend().appendFile(laterSource).commit();
        baseTable.refresh();
        var laterBase = aggregateFile(baseTable, "later", 1, 10);
        baseTable.newAppend().appendFile(laterBase).commit();

        var targetRead = provider.resolveExactSnapshot(target);
        var baseRead = provider.resolveExactSnapshot(basePin);
        assertThat(baseRead.sourceIdentity()).isEqualTo(initialBase.sourceIdentity());
        assertThat(targetRead.snapshotId().orElseThrow()).isNotEqualTo(sourceTable.currentSnapshot().snapshotId());
        assertThat(baseRead.snapshotId().orElseThrow()).isNotEqualTo(baseTable.currentSnapshot().snapshotId());
        var plan = strategy(provider, initial, target, base, destination);
        String sql = "INSERT INTO " + RefreshSql.qualified(destination) + " " + plan.canonicalSql();
        var retained = fixture.retained(base, baseRead, targetRead);
        var session = fixture.sessionFor(retained);
        var authority = fixture.authority(base);
        var compiled = fixture.compile(sql, session, authority);
        var fence = RetainedScanEvidence.captureInsertInput(snapshotMembers(retained), compiled.plan(), compiled.compiler());
        RetainedScanEvidence.requireInsertInput(fence, compiled.plan(), compiled.compiler());
        assertThat(fence.sourceCount()).isEqualTo(2);
        assertThat(compiled.plan().insertReadInput().dmlWriteTarget()).isEmpty();
        assertThat(compiled.plan().dmlWriteTarget()).isPresent();
        var repeated = fixture.compile(sql, session, authority);
        RetainedScanEvidence.requireInsertInput(fence, repeated.plan(), repeated.compiler());
        // The existing Dataset read-fence session is deliberately read-only;
        // internal materialization execution cannot attach it without durable admission.
        assertThatThrownBy(() -> session.withSnapshotReadFence(QuerySession.SnapshotReadFence.forSources(retained, fence.planSha256())))
                .hasMessageContaining("Snapshot read fence differs");
        verifySplits(fixture, compiled, session, List.of(moved, baseFile), List.of(laterSource, laterBase));

        // Ordinary stale-version correctness: the same authorized query compiled
        // without its explicit selectors reads different current snapshots.
        var current = fixture.compile(sql, fixture.actor(), authority);
        assertThatThrownBy(() -> RetainedScanEvidence.requireInsertInput(fence, current.plan(), current.compiler()))
                .hasMessageContaining("exact source binding");
        assertThatThrownBy(() -> RetainedScanEvidence.captureInsertInput(snapshotMembers(
                Map.of(key("raw", "events"), retained.get(key("raw", "events")))), compiled.plan(), compiled.compiler()))
                .hasMessageContaining("Incomplete retained scan set");
        verifyBaseCopy(fixture, authority, base, destination, retained);
        provider.unpin(target);
        assertThatThrownBy(() -> provider.resolveExactSnapshot(target)).hasMessageContaining("pin");
        provider.unpin(initial);
        provider.unpin(basePin);
    }

    private static void verifyBaseCopy(Fixture fixture, DynamicRbacAccessControl authority,
            PhysicalTableRef base, PhysicalTableRef destination, Map<String, QuerySession.RetainedReadSelection> retained) {
        String source = RefreshSql.qualified(base);
        String prefix = "INSERT INTO " + RefreshSql.qualified(destination);
        var baseOnly = Map.of(key(base.schema(), base.table()), retained.get(key(base.schema(), base.table())));
        var selected = fixture.sessionFor(baseOnly);
        var copy = fixture.compile(prefix + " SELECT * FROM " + source, selected, authority);
        var fence = RetainedScanEvidence.captureInsertInput(snapshotMembers(baseOnly), copy.plan(), copy.compiler());
        assertThat(fence.sourceCount()).isEqualTo(1);
        RetainedScanEvidence.requireInsertInput(fence, copy.plan(), copy.compiler());
        assertThatThrownBy(() -> RetainedScanEvidence.captureInsertInput(snapshotMembers(retained), copy.plan(), copy.compiler()))
                .hasMessageContaining("Incomplete retained scan set");
        // A normal changed read expression of the same selected source is not the admitted copy.
        var changed = fixture.compile(prefix + " SELECT g, n, total + 1 FROM " + source, selected, authority);
        assertThatThrownBy(() -> RetainedScanEvidence.requireInsertInput(fence, changed.plan(), changed.compiler()))
                .hasMessageContaining("plan or selected source changed");
    }

    private static org.pangrova.materialization.api.domain.RefreshPlan strategy(
            IcebergMaterializationSourceProvider provider, PinnedSource from, PinnedSource to,
            PhysicalTableRef base, PhysicalTableRef destination) {
        String sql = "SELECT group_key AS g, COUNT(*) AS n, SUM(amount) AS total FROM lake.raw.events GROUP BY group_key";
        var object = new MaterializationId(new TenantId(TENANT), QualifiedName.parse("raw.rollup"));
        var definition = new DefinitionRevision(object, 1, sql, new DefinitionFingerprint(sql(), "fixture"),
                new OutputSchema(List.of(new ColumnDefinition("g", "VARCHAR", true, 0),
                        new ColumnDefinition("n", "BIGINT", false, 1),
                        new ColumnDefinition("total", "BIGINT", true, 2))),
                Set.of(SOURCE), Set.of(), new PolicySnapshot(Map.of(SOURCE, POLICY)), SecurityMode.DEFINER,
                new Principal(USER), Map.of(), Instant.now());
        Instant now = Instant.now();
        var generation = Generation.candidate(GenerationId.random(), object, IncarnationId.random(),
                1, AttemptId.random(), Optional.empty(), base, RefreshKind.FULL,
                new SourceVector(Map.of(SOURCE, from.snapshot()), 1), now)
                .commit(new CommitEvidence("fixture-iceberg", base.table(), "fixture", "1", now), now).publish(now);
        var change = provider.affectedKeyChangeSet(from, to, List.of("group_key"));
        var proof = provider.verify(from, to, change);
        var context = new RefreshContext(definition, Optional.of(generation),
                new SourceVector(Map.of(SOURCE, to.snapshot()), 1), destination, Map.of(SOURCE, change),
                Optional.of(proof), new PartitionAlignment(PartitionAlignmentShape.AGGREGATE,
                        List.of(new PartitionAlignment.Column("group_key", "g", true))));
        return new AffectedKeyRefreshStrategyFactory().create().plan(context);
    }

    private static String sql() {
        return "SELECT group_key AS g, COUNT(*) AS n, SUM(amount) AS total FROM lake.raw.events GROUP BY group_key";
    }

    record Compiled(org.pangrova.planner.analysis.PlannedQuery plan, SqlCompiler compiler,
            Map<String, DeferredAuthorizationScope.PolicySnapshot> policies) {}

    record Fixture(DataSource db, BaseMetastoreCatalog sdk, CatalogRegistry registry,
            CatalogMetadata metadata, QuerySession actor,
            Optional<org.pangrova.materialization.usecase.ReaderPinLeases> reading) {
        Fixture(DataSource db, BaseMetastoreCatalog sdk, CatalogRegistry registry, CatalogMetadata metadata, QuerySession actor) {
            this(db, sdk, registry, metadata, actor, Optional.empty());
        }

        ConnectorSession connectorSession(String schema) {
            return SessionContextConverter.toConnectorSession(actor, LAKE, schema);
        }

        ConnectorReadSelection selected(String schema, String name) {
            var session = connectorSession(schema);
            var connector = registry.metadataForQuery(LAKE, session);
            return connector.bindRead(session, connector.getPhysicalTableHandle(session, new SchemaTableName(schema, name)));
        }

        ConnectorReadSelection selectedAt(String schema, String name, long snapshot) {
            var session = connectorSession(schema);
            var connector = registry.metadataForQuery(LAKE, session);
            var selected = connector.getPhysicalTableHandle(session, new SchemaTableName(schema, name))
                    .withTimeTravelSnapshot(Long.toString(snapshot));
            return connector.bindRead(session, selected);
        }

        void registerCreated(PhysicalTableRef table) {
            var descriptor = registry.getCatalog(LAKE).getDescriptor();
            var session = connectorSession(table.schema());
            registry.tableControl().registrations().registerCreatedFromConnector(
                    registry.metadataForQuery(LAKE, session), session, LAKE, table.schema(), table.table(), USER,
                    new org.pangrova.table.api.identity.CatalogDeploymentIdentity(
                            descriptor.incarnationId(), descriptor.revision())).orElseThrow();
        }

        void adopt(String schema, String name) {
            var session = connectorSession(schema);
            var connector = registry.metadataForQuery(LAKE, session);
            var handle = connector.getPhysicalTableHandle(session, new SchemaTableName(schema, name));
            registry.tableControl().registrations().adopt(LAKE, schema, name, USER,
                    connector.getTableIdentity(session, handle), connector.observeVersion(session, handle));
        }

        PinnedSource pin(IcebergMaterializationSourceProvider provider) {
            var observed = provider.describeExactSelected(SOURCE, TENANT, selected("raw", "events"), POLICY);
            return provider.pin(SOURCE, TENANT, observed, UUID.randomUUID().toString());
        }

        Map<String, QuerySession.RetainedReadSelection> retained(PhysicalTableRef base,
                ConnectorReadSelection baseRead, ConnectorReadSelection target) {
            var deployment = RetainedCatalogDeployment.open(registry, LAKE, TENANT);
            var result = Map.of(key(base.schema(), base.table()), retained(baseRead, deployment),
                    key("raw", "events"), retained(target, deployment));
            deployment.verifyCurrent();
            return result;
        }

        static QuerySession.RetainedReadSelection retained(ConnectorReadSelection read,
                RetainedCatalogDeployment deployment) {
            return new QuerySession.RetainedReadSelection(read.snapshotId().orElseThrow(),
                    read.sourceIdentity(), deployment.fingerprint());
        }

        QuerySession sessionFor(Map<String, QuerySession.RetainedReadSelection> retained) {
            var selectors = new HashMap<String, Long>();
            retained.forEach((name, value) -> selectors.put(name, value.snapshot()));
            return actor.withSourceSnapshots(selectors);
        }

        SqlCompiler compiler(QuerySession session) {
            var connectorSession = SessionContextConverter.toConnectorSession(session);
            var root = new MetadataSchemaBuilder(metadata, registry).buildRootSchema(connectorSession);
            var planner = new PangrovaPlanner(root, List.of(LAKE, "raw"));
            if (reading.isPresent()) {
                var catalog = new org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog(db);
                var publications = new PlanningMaterializations(catalog, session.tenantId(), session.publicationRevision());
                var resolver = new org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver(publications,
                        LAKE, "raw", new MaterializationReadPin(reading, connectorSession));
                planner = new PangrovaPlanner(root, List.of(LAKE, "raw"), new org.pangrova.planner.analysis.PlannerContext(
                        null, null, new org.pangrova.planner.mv.DynamicTableRewriter(resolver,
                                session.internalMaterializationExecution()), null));
            }
            return new SqlCompiler(planner,
                    new SubstraitConverter(), new SubstraitPlanSerializer()).forSession(connectorSession);
        }

        Compiled compile(String sql, QuerySession session, DynamicRbacAccessControl access) {
            var compiler = compiler(session);
            var security = security(compiler, access);
            var observed = security.applyPoliciesObserved(
                    compiler.compileStatementToPlannedQuery(compiler.parseToAst(sql)), session);
            assertThat(observed.policies().values()).allSatisfy(policy -> {
                assertThat(policy.rowFilter()).isEmpty();
                assertThat(policy.columnMasks().values()).allMatch(Optional::isEmpty);
            });
            return new Compiled(observed.plan(), compiler, observed.policies());
        }

        DynamicRbacAccessControl sourceAuthority() {
            return authority(Optional.empty());
        }

        DynamicRbacAccessControl authority(PhysicalTableRef base) {
            return authority(Optional.of(base));
        }

        private DynamicRbacAccessControl authority(Optional<PhysicalTableRef> base) {
            var roles = new JdbcRoleStore(db);
            var grants = new JdbcGrantStore(db);
            String role = "fence-role-" + UUID.randomUUID().toString().substring(0, 8);
            roles.createRole(Role.of(role));
            roles.grantRoleToUser(UserRoleAssignment.of(USER, role));
            grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", LAKE, "raw", "events", null));
            base.ifPresent(table -> grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", LAKE,
                    table.schema(), table.table(), null)));
            return new DynamicRbacAccessControl(grants, roles, new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)),
                    new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        }
    }

    static SecurityPolicyApplier security(SqlCompiler compiler, DynamicRbacAccessControl access) {
        return new SecurityPolicyApplier(compiler, new AccessControlEnforcer(access),
                new ColumnMaskApplier(access), new RowFilterApplier(access));
    }

    private static void verifySplits(Fixture fixture, Compiled compiled, QuerySession selected,
            List<DataFile> admitted, List<DataFile> later) {
        var sources = compiled.plan().insertReadInput().splitSources();
        var splits = SplitFetcher.fetchSplitsWithFilePaths(sources, fixture.registry(), selected.sourceSnapshots(),
                List.of("id", "group_key", "amount", "g", "n", "total"), selected, FileGranularity.WHOLE_OBJECT);
        assertThat(splits).isNotEmpty();
        var paths = splits.stream().flatMap(split -> split.filePaths().stream()).toList();
        assertThat(paths).containsAll(admitted.stream().map(file -> file.path().toString()).toList())
                .doesNotContainAnyElementsOf(later.stream().map(file -> file.path().toString()).toList());
    }

    private static String key(String schema, String table) {
        return PlanningSnapshotSelectors.tableKey(LAKE, schema, table);
    }

    private static PhysicalTableRef candidate() {
        return new PhysicalTableRef(LAKE, InternalNamespace.SCHEMA_NAME,
                InternalNamespace.candidateTableName(UUID.randomUUID().toString().replace("-", "")));
    }

    static DataFile rawFile(Table table, long id, String group, long amount) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("group_key", group);
        row.setField("amount", amount);
        return write(table, row);
    }

    static DataFile aggregateFile(Table table, String group, long count, long total) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("g", group);
        row.setField("n", count);
        row.setField("total", total);
        return write(table, row);
    }

    private static DataFile write(Table table, GenericRecord row) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var builder = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec());
        if (table.spec().isPartitioned()) {
            var partition = new org.apache.iceberg.PartitionKey(table.spec(), table.schema());
            partition.partition(row);
            builder.withPartition(partition);
        }
        var writer = builder.build();
        try (writer) {
            writer.write(row);
        }
        return writer.toDataFile();
    }
}
