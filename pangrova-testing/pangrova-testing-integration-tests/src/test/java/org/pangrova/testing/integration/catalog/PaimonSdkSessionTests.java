package org.pangrova.testing.integration.catalog;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonCatalogAppendSession;
import org.pangrova.connector.paimon.PaimonCatalogSystemTables;
import org.pangrova.connector.paimon.PaimonRetainedFileScan;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy;
import org.pangrova.connector.paimon.enums.PaimonSystemTableView;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordinator.query.statement.CompactionAdmissionTestRequests;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCatalogAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.types.enums.PangrovaType;

import javax.sql.DataSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** Single genuine SDK -> filesystem SPI fixture -> PG -> official HTTP -> retained SDK scan qualification. */
final class PaimonSdkSessionTests {
    private static final PaimonCatalogAppendSession.Limits LIMITS = new PaimonCatalogAppendSession.Limits(
            16 * 1024 * 1024, 128 * 1024 * 1024, 32 * 1024 * 1024, 64, 256, 256, 512 * 1024);

    private PaimonSdkSessionTests() {}

    static void exerciseProvider(DataSource db, String provider) throws Exception {
        var scratch = Files.createTempDirectory("paimon-session-proof-");
        try {
            verify(db, provider, Files.createDirectory(scratch.resolve("qualified")));
        } finally {
            try (var tree = Files.walk(scratch)) {
                for (var path : tree.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    private static void verify(DataSource db, String provider, Path scratch) throws Exception {
        var type = "s3".equals(provider) ? StorageType.S3 : StorageType.OSS;
        var objects = new PaimonSdkObjectStoreFixture(type, Files.createDirectory(scratch.resolve("objects")));
        verify(db, provider, scratch, objects, "https://fixture.invalid", "region");
    }

    static void exerciseOfficialProvider(DataSource db, Path scratch, PaimonSdkStorageProbe storage,
            String endpoint, String region) throws Exception {
        verify(db, storage.storageType().name().toLowerCase(java.util.Locale.ROOT),
                Files.createDirectory(scratch.resolve("authoritative")), storage, endpoint, region);
    }

    private static void verify(DataSource db, String provider, Path scratch,
            PaimonSdkStorageProbe objects, String endpoint, String region) throws Exception {
        String warehouse = provider + "://session-test/wh";
        String uri = warehouse + "/db/docs";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                objects.storageType(), uri, endpoint, region,
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        var drafts = Files.createDirectory(scratch.resolve("drafts"));
        var schema = schema(scratch);
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse), "", Set.of("tenant"));
        catalogs.saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main", "db", "docs",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), schema.id(),
                PaimonTableIdentity.schemaFingerprint(schema));
        var original = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), UUID.randomUUID(), 0);
        installHead(db, root, original.revision());
        var security = new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(),
                new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget, PaimonSnapshotCommitPolicy::verifyPlannedAppend);
        var authority = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var retained = new JdbcPaimonRetainedPublications(db);
        var first = append(db, authority, root, original, schema, location, objects, drafts, 101L, false);
        objects.replaceCurrent(location);
        int priorPuts = objects.puts();
        var secondHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), first.revision(), first.snapshot());
        var callerOptions = new java.util.HashMap<>(schema.options());
        callerOptions.put("file.format", "orc");
        var fieldIdenticalButWrongOptions = schema.copy(callerOptions);
        var second = append(db, authority, root, secondHead, fieldIdenticalButWrongOptions,
                location, objects, drafts, 202L, true);
        assertThat(second.snapshot()).isEqualTo(2);
        assertThat(objects.puts()).isGreaterThan(priorPuts);
        assertThat(objects.ranges()).isPositive();
        objects.replaceCurrent(location);
        // Another small file in an existing partition exercises multiple physical
        // files from one SDK split group. All generations still use immutable objects.
        var thirdHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), second.revision(), second.snapshot());
        var third = append(db, authority, root, thirdHead, schema, location, objects, drafts, 303L, false);
        assertThat(third.snapshot()).isEqualTo(3);
        objects.replaceCurrent(location);
        var live = catalogs.getCatalogDescriptor("lake").orElseThrow();
        var declaration = new SourceCatalogDeclaration(deployment, live.provider(), live.properties(),
                live.allowedTenants());
        var historical = scan(db, retained, first, fieldIdenticalButWrongOptions, location, objects,
                Optional.empty(), declaration);
        assertThat(historical.rows()).containsExactly(101L);
        var later = scan(db, retained, second, fieldIdenticalButWrongOptions, location, objects,
                Optional.of(historical.splits().get(0)), declaration);
        assertThat(later.rows()).containsExactlyInAnyOrder(101L, 202L);
        var latest = scan(db, retained, third, schema, location, objects, Optional.of(later.splits().get(0)), declaration);
        assertThat(latest.rows()).containsExactlyInAnyOrder(101L, 202L, 303L);
        assertThat(latest.splits()).hasSize(3);
        assertThat(latest.splits().stream().map(PaimonRetainedFileScan.Split::id)).doesNotContainAnyElementsOf(
                later.splits().stream().map(PaimonRetainedFileScan.Split::id).toList());
        // A re-created same-name catalog must never make old retained Dataset evidence current.
        try (var historicalHold = PaimonDatasetReferenceTests.enroll(db, retained, first)) {
            assertThat(historicalHold.restore()).isEqualTo(first);
            assertThat(catalogs.deleteCatalogDescriptor(descriptor.identity())).isTrue();
            var replacement = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse), "", Set.of("tenant"));
            catalogs.saveCatalogDescriptor(replacement);
            try {
                assertThatThrownBy(historicalHold::restore).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> retained.restore(first.reference(), historicalHold.owner()))
                        .isInstanceOf(SecurityException.class);
            } finally {
                retained.revoke(first, historicalHold.owner());
                assertThat(catalogs.deleteCatalogDescriptor(replacement.identity())).isTrue();
            }
        }
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
    }

    /** Establish an actual SDK-published serving head before inspecting its original maintenance run. */
    static void exerciseCompactionAdmission(DataSource db, Path scratch, StorageType provider) throws Exception {
        exerciseCompactionAdmission(db, scratch, provider, () -> {});
    }

    /** Permit migration regression to upgrade a real already accepted SDK publication. */
    static void exerciseCompactionAdmission(DataSource db, Path scratch, StorageType provider,
            Runnable afterFirstPublication) throws Exception {
        var objects = new PaimonSdkObjectStoreFixture(provider, Files.createDirectory(scratch.resolve("objects")));
        exerciseCompactionAdmission(db, scratch, objects, "https://fixture.invalid", "region", null,
                afterFirstPublication, false);
    }

    static void exercisePagedCompactionAdmission(DataSource db, Path scratch, StorageType provider) throws Exception {
        var objects = new PaimonSdkObjectStoreFixture(provider, Files.createDirectory(scratch.resolve("objects")));
        exerciseCompactionAdmission(db, scratch, objects, "https://fixture.invalid", "region", null, () -> {}, true);
    }

    static void exerciseCompactionAdmission(DataSource db, Path scratch, PaimonSdkStorageProbe objects,
            String endpoint, String region, Path workerTrustMaterial, Runnable afterFirstPublication) throws Exception {
        exerciseCompactionAdmission(db, scratch, objects, endpoint, region, workerTrustMaterial,
                afterFirstPublication, false);
    }

    static void exerciseCompactionAdmission(DataSource db, Path scratch, PaimonSdkStorageProbe objects,
            String endpoint, String region, Path workerTrustMaterial, Runnable afterFirstPublication,
            boolean multiplePartitions) throws Exception {
        exerciseCompactionAdmission(db, scratch, objects, endpoint, region, workerTrustMaterial, afterFirstPublication,
                multiplePartitions, PaimonRetainedCompactionStageProbe.Completion.PUBLISH);
    }

    static void exerciseCompactionAdmission(DataSource db, Path scratch, PaimonSdkStorageProbe objects,
            String endpoint, String region, Path workerTrustMaterial, Runnable afterFirstPublication,
            boolean multiplePartitions, PaimonRetainedCompactionStageProbe.Completion completion) throws Exception {
        var provider = objects.storageType();
        String warehouse = provider.name().toLowerCase(java.util.Locale.ROOT) + "://session-test/wh";
        String uri = warehouse + "/db/docs";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider,
                uri, endpoint, region,
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        var definition = new ConnectorTableMetadata(new SchemaTableName("db", "docs"), List.of("id", "region"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                        new ConnectorTableMetadata.Column("region", PangrovaType.VARCHAR)),
                Map.of("partition-by", "region", "manifest.merge-min-count", "1000"));
        var seed = new PaimonSdkCatalogFormat().initialSchema(definition, uri);
        var schema = TableSchema.fromJson(seed.json());
        String prefix = "native.storage." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".";
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse, "metastore", "pangrova",
                        prefix + "endpoint", endpoint, prefix + "region", region,
                        prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                        prefix + "access-key", "fixture", prefix + "secret-key", "fixture"), "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", descriptor.properties(),
                descriptor.allowedTenants());
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main", "db", "docs",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), schema.id(),
                PaimonTableIdentity.schemaFingerprint(schema));
        var parent = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, root.scope().namespaceId(),
                UUID.randomUUID(), 0);
        installServingHead(db, root, parent.revision(), seed);
        var security = new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(),
                new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget, PaimonSnapshotCommitPolicy::verifyPlannedAppend);
        var authority = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var intent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, declaration, parent,
                root.schemaFingerprint(), schema.partitionKeys());
        var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(), intent.fingerprint());
        var drafts = Files.createDirectory(scratch.resolve("drafts"));
        try (var http = new PaimonCatalogWireHarness(authority, intent.owner())) {
            PaimonCatalogAppendSession.append(plan, schema,
                    compactionRows(101L, multiplePartitions).iterator(),
                    authority.session(intent.owner()), location, objects::provider, drafts, LIMITS,
                    () -> http.transport(root.tableUuid()));
        }
        assertThat(new JdbcWriteCommitJournal(db).getReceipt(intent.owner().executionId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.COMMITTED);
        var publicationRevision = currentRevision(db, root.tableUuid());
        var retained = new JdbcPaimonRetainedPublications(db).observe(root, publicationRevision, 1);
        // A fresh catalog host must recover the exact accepted result from the original committed intent.
        var resumed = new JdbcPaimonCatalogAuthority(db, deployment, security);
        int beforeReplayPuts = objects.puts();
        int beforeReplayReads = objects.ranges();
        assertThat(resumed.committedPublication(intent.owner(), plan)).isEqualTo(retained);
        var frozen = resumed.preparedForReplay(intent.owner()).orElseThrow();
        try (var http = new PaimonCatalogWireHarness(resumed, intent.owner())) {
            assertThat(http.commit(frozen)).isTrue();
        }
        assertThat(resumed.committedPublication(intent.owner(), plan)).isEqualTo(retained);
        assertThat(currentRevision(db, root.tableUuid())).isEqualTo(publicationRevision);
        assertThat(objects.puts()).isEqualTo(beforeReplayPuts);
        assertThat(objects.ranges()).isEqualTo(beforeReplayReads);
        afterFirstPublication.run();
        inspectCompaction(db, declaration, new PaimonAcceptedRequest(retained, frozen,
                PaimonAcceptedRequestKind.APPEND), objects, seed,
                resumed, schema, location, drafts,
                new CompactionFixture(workerTrustMaterial, multiplePartitions, completion));
    }

    private static UUID currentRevision(DataSource db, UUID tableId) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT reference_revision FROM paimon_catalog_heads WHERE table_uuid=? AND snapshot_id=1")) {
            query.setObject(1, tableId);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                return row.getObject(1, UUID.class);
            }
        }
    }

    private record CompactionFixture(Path workerTrustMaterial, boolean multiplePartitions,
            PaimonRetainedCompactionStageProbe.Completion completion) {}

    private static void inspectCompaction(DataSource db, SourceCatalogDeclaration declaration,
            PaimonAcceptedRequest original, PaimonSdkStorageProbe objects, PaimonInitialSchema seed,
            JdbcPaimonCatalogAuthority writer, TableSchema schema, ObjectLocation location, Path drafts,
            CompactionFixture fixture)
            throws Exception {
        var workerTrustMaterial = fixture.workerTrustMaterial();
        boolean multiplePartitions = fixture.multiplePartitions();
        var completion = fixture.completion();
        var retained = original.accepted();
        var root = retained.root();
        var version = PaimonCompactionAuthority.version(retained).token();
        var now = Instant.now();
        var table = TableControlRecord.builder().tableId(UUID.randomUUID()).name("lake", "db", "docs")
                .format("PAIMON").formatTableUuid(root.tableUuid().toString())
                .formatLocation(root.scope().tableRoot()).ownershipMode(OwnershipMode.MANAGED)
                .state(TableControlState.ACTIVE).provenance(TableControlProvenance.CREATED)
                .catalogIncarnationId(root.deployment().incarnation()).catalogRevision(root.deployment().revision())
                .metadataRevision(1).ownerPrincipal("alice").version(version, now)
                .createdAt(now).updatedAt(now).build();
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            new JdbcTableControlStore(db).insertFresh(c, table);
            c.commit();
        }
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var leaseStore = new JdbcDistributedLease(db);
        String leaseKey = "table-maintenance:" + table.tableId();
        var noRewrite = verifyNoRewrite(db, root, retained, key, table, leaseStore, leaseKey, objects, drafts);
        var lease = leaseStore.tryAcquire(leaseKey, "compaction-admission", Duration.ofMinutes(5)).orElseThrow();
        try {
            var run = TableMaintenanceRun.running(table, MaintenanceOperation.COMPACT, "MANUAL", version, "alice",
                    Instant.now(), ConnectorMaintenanceRun.admission(root.tenant(), lease.holderId(), lease.epoch()));
            var runs = new JdbcTableControlMaintenanceStore(db);
            runs.createRun(run);
            var context = new ConnectorMaintenanceRun(table.tableId(), run.runId(), lease.holderId(),
                    lease.epoch(), version);
            var serving = new JdbcPaimonServingCatalog(db, root.deployment());
            var selected = serving.select(key, OptionalLong.empty()).orElseThrow();
            int puts = objects.puts();
            int ranges = objects.ranges();
            var maintenance = new JdbcPaimonCompactionAuthority(db, root.deployment());
            var admission = maintenance.inspect(key, "alice", context);
            assertThat(admission.publication()).isEqualTo(retained).isEqualTo(selected.publication());
            assertThat(admission.source()).isEqualTo(original);
            assertThat(admission.source().kind()).isEqualTo(PaimonAcceptedRequestKind.APPEND);
            assertThat(admission.source().original().requestWire()).containsExactly(original.original().requestWire());
            assertThat(admission.seed()).isEqualTo(selected.seed()).isEqualTo(seed);
            assertThat(admission.declaration()).isEqualTo(declaration);
            assertThat(admission.run()).isEqualTo(context);
            assertThat(serving.select(key, OptionalLong.empty()).orElseThrow()).isEqualTo(selected);
            assertThat(runs.listRuns(table.tableId(), 1).get(0).state()).isEqualTo(MaintenanceRunState.RUNNING);
            assertThat(objects.puts()).isEqualTo(puts);
            assertThat(objects.ranges()).isEqualTo(ranges);
            assertThat(maintenance.reopen(key, "alice", context)).isEqualTo(admission);
            var recorded = maintenance.admit(key, "alice", context);
            assertThat(recorded.admission()).isEqualTo(admission);
            assertThat(maintenance.admit(key, "alice", context)).isEqualTo(recorded);
            assertThat(maintenance.reopenRecorded(key, "alice", context)).isEqualTo(recorded);
            assertUnissuedCompletion(db, context.runId());
            var originalMembers = new ArrayList<CatalogObjectMembership.Receipt>();
            while (originalMembers.size() < retained.memberCount()) {
                var page = maintenance.originalMembers(recorded, originalMembers.size(), 2);
                assertThat(page).isNotEmpty().hasSizeLessThanOrEqualTo(2);
                originalMembers.addAll(page);
            }
            assertThat(maintenance.originalMembers(recorded, retained.memberCount(), 2)).isEmpty();
            var firstMember = originalMembers.get(0);
            assertThat(maintenance.originalMember(recorded, firstMember.uri())).contains(firstMember);
            assertThat(maintenance.originalMember(recorded,
                    root.scope().tableRoot() + "/unregistered-object")).isEmpty();
            assertThat(CatalogObjectMembership.retained(root.scope(), originalMembers.iterator()).digest(root.scope()))
                    .isEqualTo(retained.membershipSha256());
            assertThat(objects.puts()).isEqualTo(puts);
            assertThat(objects.ranges()).isEqualTo(ranges);
            assertOwner(db, retained.fingerprint(), false);
            assertOwner(db, admission.fingerprint(), true);
            assertThat(serving.select(key, OptionalLong.empty()).orElseThrow()).isEqualTo(selected);
            assertThat(runs.listRuns(table.tableId(), 1).get(0).state()).isEqualTo(MaintenanceRunState.RUNNING);

            var successor = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), root.branch(),
                    root.scope().tableRoot(), root.scope().namespaceId(), retained.revision(), retained.snapshot());
            var nextIntent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, declaration, successor,
                    root.schemaFingerprint(), schema.partitionKeys());
            var nextPlan = new PaimonStagedObject.Plan(root, successor.revision(), successor.snapshotId(),
                    nextIntent.fingerprint());
            try (var http = new PaimonCatalogWireHarness(writer, nextIntent.owner())) {
                PaimonCatalogAppendSession.append(nextPlan, schema,
                        compactionRows(202L, multiplePartitions).iterator(),
                        writer.session(nextIntent.owner()), location, objects::provider, drafts, LIMITS,
                        () -> http.transport(root.tableUuid()));
            }
            var latest = serving.select(key, OptionalLong.empty()).orElseThrow();
            assertThat(latest.publication().snapshot()).isEqualTo(2);
            assertThat(maintenance.originalMember(recorded, firstMember.uri())).contains(firstMember);
            assertThat(serving.historyPage(key, retained, 0, 1)).containsExactly(retained);
            assertThat(serving.historyPage(key, retained, 1, 1)).isEmpty();
            assertThat(serving.historyPage(key, latest.publication(), 0, 1)).containsExactly(retained);
            assertThat(serving.historyPage(key, latest.publication(), 1, 1)).containsExactly(latest.publication());
            assertThatThrownBy(() -> serving.historyPage(new SourceTableKey("foreign", key.table()),
                    latest.publication(), 0, 1)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> serving.historyPage(key, retained, 2, 1))
                    .isInstanceOf(IllegalArgumentException.class);
            int afterAppendPuts = objects.puts();
            int afterAppendRanges = objects.ranges();
            assertThat(new JdbcPaimonCompactionAuthority(db, root.deployment()).reopen(key, "alice", context))
                    .isEqualTo(admission);
            var recoveredMaintenance = new JdbcPaimonCompactionAuthority(db, root.deployment());
            var recovered = recoveredMaintenance.reopenRecorded(key, "alice", context);
            assertThat(recovered).isEqualTo(recorded);
            var recoveredMembers = new ArrayList<CatalogObjectMembership.Receipt>();
            while (recoveredMembers.size() < retained.memberCount()) {
                recoveredMembers.addAll(recoveredMaintenance.originalMembers(recovered, recoveredMembers.size(), 2));
            }
            assertThat(recoveredMembers).containsExactlyElementsOf(originalMembers);
            assertOwner(db, latest.publication().fingerprint(), false);
            assertOwner(db, admission.fingerprint(), true);
            assertThat(serving.select(key, OptionalLong.empty()).orElseThrow()).isEqualTo(latest);
            assertThat(runs.listRuns(table.tableId(), 1).get(0).state()).isEqualTo(MaintenanceRunState.RUNNING);
            assertThat(objects.puts()).isEqualTo(afterAppendPuts);
            assertThat(objects.ranges()).isEqualTo(afterAppendRanges);
        } finally {
            leaseStore.release(leaseKey, lease.holderId(), lease.epoch());
        }

        // Separate original lease and exact current accepted source for a real SDK
        // physical stage, not the historical earlier admission.
        var servingLatest = new JdbcPaimonServingCatalog(db, root.deployment());
        var compactOptions = new org.apache.paimon.CoreOptions(
                org.apache.paimon.options.Options.fromMap(schema.options()));
        int minimum = compactOptions.compactionMinFileNum();
        assertThat(minimum).isBetween(2, 16);
        // Match the admitted SDK working-set estimate to the actual fixture input cohort.
        // The independent Worker process is provisioned with this heap allowance, not an
        // imaginary grant much greater than its own JVM and node pool.
        long workingSet = Math.max(16_000_000L,
                Math.multiplyExact((long) minimum, compactOptions.targetFileSize(false)));
        var budget = new CompactionPlan.Budget(1, 65_536, minimum, 16_000_000,
                workingSet, 8, 16_000_000);
        int expectedGroups = multiplePartitions ? 2 : 1;
        // Populate the actual SDK's default bounded compaction group without inventing
        // a format receipt or extending the serving CREATE option contract.
        for (int i = 2; i < minimum; i++) {
            var previous = servingLatest.select(key, OptionalLong.empty()).orElseThrow().publication();
            var parent = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), root.branch(),
                    root.scope().tableRoot(), root.scope().namespaceId(), previous.revision(), previous.snapshot());
            var intent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, declaration, parent,
                    root.schemaFingerprint(), schema.partitionKeys());
            var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(), intent.fingerprint());
            try (var http = new PaimonCatalogWireHarness(writer, intent.owner())) {
                PaimonCatalogAppendSession.append(plan, schema,
                        compactionRows(300L + i, multiplePartitions).iterator(),
                        writer.session(intent.owner()), location, objects::provider, drafts, LIMITS,
                        () -> http.transport(root.tableUuid()));
            }
        }
        var latest = servingLatest.select(key, OptionalLong.empty()).orElseThrow();
        var stageLease = leaseStore.tryAcquire(leaseKey, "stage-owner", Duration.ofMinutes(5)).orElseThrow();
        try {
            var outcome = compactPublished(db, new PublishedCompactionInput(declaration, table,
                    latest.publication(), objects, location, drafts, workerTrustMaterial, budget,
                    expectedGroups, minimum), stageLease, completion);
            if (completion != PaimonRetainedCompactionStageProbe.Completion.PUBLISH) {
                assertThat(outcome).isEmpty();
                return;
            }
            var compacted = outcome.orElseThrow();
            var publishedCompact = compacted.publication();
            var originalStage = compacted.recorded();
            var authority = new JdbcPaimonCompactionAuthority(db, root.deployment());
            var serving = new JdbcPaimonServingCatalog(db, root.deployment());
            // A later ordinary APPEND must inherit the exact compact owner, not
            // assume every accepted parent had an ordinary write receipt.
            var compactHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), root.branch(),
                    root.scope().tableRoot(), root.scope().namespaceId(), publishedCompact.revision(),
                    publishedCompact.snapshot());
            var appendIntent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, declaration, compactHead,
                    root.schemaFingerprint(), schema.partitionKeys());
            var appendPlan = new PaimonStagedObject.Plan(root, compactHead.revision(), compactHead.snapshotId(),
                    appendIntent.fingerprint());
            try (var http = new PaimonCatalogWireHarness(writer, appendIntent.owner())) {
                PaimonCatalogAppendSession.append(appendPlan, schema,
                        List.<InternalRow>of(GenericRow.of(999L, BinaryString.fromString("west"))).iterator(),
                        writer.session(appendIntent.owner()), location, objects::provider, drafts, LIMITS,
                        () -> http.transport(root.tableUuid()));
            }
            var appended = serving.select(key, OptionalLong.empty()).orElseThrow().publication();
            assertThat(appended.snapshot()).isEqualTo(publishedCompact.snapshot() + 1);
            assertThat(serving.select(key, OptionalLong.of(publishedCompact.snapshot())).orElseThrow().publication())
                    .isEqualTo(publishedCompact);
            assertThat(authority.published(originalStage)).contains(publishedCompact);
            verifyGeneratedRetention(db, declaration, publishedCompact);
            // The exact no-rewrite receipt remains observable after its original lease and
            // source head no longer exist as the current generation.
            assertThat(new JdbcPaimonCompactionAuthority(db, root.deployment())
                    .noRewriteCompleted(noRewrite.recorded(), noRewrite.page())).isTrue();
            var retainedAuthority = new JdbcPaimonRetainedPublications(db);
            try (var hold = PaimonDatasetReferenceTests.enrollServing(db, retainedAuthority, publishedCompact)) {
                var accepted = retainedAuthority.acceptedRequest(publishedCompact, hold.owner());
                assertThat(accepted.kind()).isEqualTo(PaimonAcceptedRequestKind.COMPACT);
                var members = new ArrayList<CatalogObjectMembership.Receipt>();
                while (members.size() < publishedCompact.memberCount()) {
                    members.addAll(retainedAuthority.members(publishedCompact, hold.owner(), members.size(), 256));
                }
                objects.replaceCurrent(location);
                var values = new ArrayList<Long>();
                try (var read = PaimonRetainedFileScan.open(accepted, members.iterator(), location, objects::provider,
                        expected -> assertThat(hold.restore()).isEqualTo(expected))) {
                    assertThat(read.splits()).hasSize(expectedGroups);
                    for (var split : read.splits()) read.read(split, row -> values.add(row.getLong(0)));
                }
                var expectedRows = new ArrayList<Long>(List.of(101L, 202L));
                for (int i = 2; i < minimum; i++) expectedRows.add(300L + i);
                if (multiplePartitions) {
                    var east = expectedRows.stream().map(value -> value + 10_000L).toList();
                    expectedRows.addAll(east);
                }
                assertThat(values).containsExactlyInAnyOrderElementsOf(expectedRows);
            }
        } finally {
            leaseStore.release(leaseKey, stageLease.holderId(), stageLease.epoch());
        }
    }

    /** Actual private serving connector -> independent generated owner -> official version-aware SDK reopen. */
    private static void verifyGeneratedRetention(DataSource db, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication publication) {
        var root = publication.root();
        var source = new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(db,
                root.deployment(), ignored -> {
                    throw new AssertionError("Generated retention must not dispatch writes");
                }, new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
        var connector = new org.pangrova.connector.paimon.PaimonConnectorFactory().create(
                root.deployment().catalog(), declaration.properties(),
                new org.pangrova.connector.api.plugin.ConnectorContext() {
                    @Override
                    public Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane>
                            nativeDatasetControlPlane() {
                        return Optional.empty();
                    }

                    @Override
                    public Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>
                            managedSourceCatalog() {
                        return Optional.of(source);
                    }
                });
        var session = new org.pangrova.connector.api.session.ConnectorSession() {
            @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of(root.deployment().catalog()); }
            @Override public Optional<String> getSchema() { return Optional.of(root.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", root.tenant()); }
        };
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(Sha256Digests.sha256Hex(
                "generated:" + publication.fingerprint() + ":" + root.tenant()));
        try (var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            compilation.execute(session, scoped -> {
                var metadata = connector.getMetadata(scoped);
                var current = metadata.getTableHandle(scoped, key.table());
                var selected = metadata.bindRead(scoped,
                        current.withTimeTravelSnapshot(Long.toString(publication.snapshot())));
                assertThat(selected.sourceIdentity()).isEqualTo(publication.reference().readIdentity());
                assertThat(selected.physicalOwner()).isPresent().isEqualTo(metadata.bindRead(scoped, current)
                        .physicalOwner());
                var expected = selected.schemaIdentity().orElseThrow().tableIdentity();
                assertThat(metadata.getRetainedSnapshotPinProvider(scoped)).isEmpty();
                var pins = metadata.getGeneratedValueSnapshotPinProvider(scoped).orElseThrow();
                String token = Long.toString(publication.snapshot());
                pins.pinRetainedSnapshot(root.deployment().catalog(), root.schema(), root.table(), token,
                        owner, expected);
                pins.validateRetainedSnapshot(root.deployment().catalog(), root.schema(), root.table(), token,
                        owner, expected);
                var actual = new JdbcPaimonServingCatalog(db, root.deployment());
                assertThat(actual.retainedGeneratedValuePublication(key, publication.snapshot(), owner, expected))
                        .contains(publication);
                pins.unpinRetainedSnapshot(root.deployment().catalog(), root.schema(), root.table(), token,
                        owner, expected);
                pins.unpinRetainedSnapshot(root.deployment().catalog(), root.schema(), root.table(), token,
                        owner, expected);
                assertThat(actual.retainedGeneratedValuePublication(key, publication.snapshot(), owner, expected))
                        .contains(publication); // Original immutable release tombstone survives the retry.
                return Boolean.TRUE;
            });
        } finally {
            connector.shutdown();
        }
    }

    record PublishedCompactionInput(SourceCatalogDeclaration declaration, TableControlRecord table,
            PaimonRetainedPublication source, PaimonSdkStorageProbe objects, ObjectLocation location,
            Path drafts, Path workerTrustMaterial, CompactionPlan.Budget budget, int expectedGroups, int filesPerGroup) {}

    record Compacted(PaimonRetainedPublication publication, PaimonCompactionAuthority.Recorded recorded) {}

    /** Reuse the actual persisted run, original exact pages, and real independent SDK Worker. */
    static Compacted compactPublished(DataSource db, PublishedCompactionInput input, LeaseEntry stageLease)
            throws Exception {
        return compactPublished(db, input, stageLease, PaimonRetainedCompactionStageProbe.Completion.PUBLISH)
                .orElseThrow();
    }

    private static Optional<Compacted> compactPublished(DataSource db, PublishedCompactionInput input,
            LeaseEntry stageLease, PaimonRetainedCompactionStageProbe.Completion completion) throws Exception {
        var declaration = input.declaration();
        var table = input.table();
        var root = input.source().root();
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var latest = new JdbcPaimonServingCatalog(db, root.deployment()).select(key, OptionalLong.empty()).orElseThrow();
        assertThat(latest.publication()).isEqualTo(input.source());
        var objects = input.objects();
        var location = input.location();
        var drafts = input.drafts();
        var workerTrustMaterial = input.workerTrustMaterial();
        var budget = input.budget();
        long workingSet = budget.maxWorkingSetBytesPerGroup();
        int expectedGroups = input.expectedGroups();
        int filesPerGroup = input.filesPerGroup();
        var latestVersion = PaimonCompactionAuthority.version(latest.publication()).token();
        var runId = UUID.randomUUID();
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquireQuery(runId.toString(),
                "leader", "coordinator-incarnation", Duration.ofMinutes(5), root.tenant()).orElseThrow().anchor();
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(root.deployment().catalog())
                .setConnectorProvider("paimon").setCatalogIncarnationId(root.deployment().incarnation())
                .setCatalogRevision(root.deployment().revision())
                .setConfigurationFingerprint(org.pangrova.protocol.catalog.CatalogDeploymentFingerprint
                        .checksum(declaration)).build();
        var stageSecurity = SecurityContext.newBuilder().setTenantId(root.tenant()).setPrincipal("alice").build();
        var admitted = WorkerCompactionRunAdmission.capture(
                budget, Instant.now().plus(Duration.ofMinutes(5)), binding,
                new org.pangrova.connector.api.metadata.table.TableIdentity("PAIMON", root.tableUuid().toString(),
                        root.scope().tableRoot(), root.schemaFingerprint()), root.schema(), root.table(), anchor,
                stageSecurity);
        var run = TableMaintenanceRun.running(runId, table, MaintenanceOperation.COMPACT, "MANUAL", latestVersion,
                "alice", Instant.now(), admitted.details(root.tenant(), stageLease));
        var history = new JdbcTableControlMaintenanceStore(db);
        history.createRun(run);
        var storedRun = history.findRun(runId).orElseThrow();
        var storedAdmission = WorkerCompactionRunAdmission.reopen(storedRun);
        assertThat(storedAdmission).isEqualTo(admitted);
        var context = storedAdmission.requireOriginal(storedRun, stageLease, binding, anchor, stageSecurity);
        var authority = new JdbcPaimonCompactionAuthority(db, root.deployment());
        var originalStage = authority.admit(key, "alice", context);
        int before = objects.puts();
        var workerDirectory = drafts.resolveSibling("worker");
        Optional<PaimonRetainedPublication> outcome;
        try (var worker = workerTrustMaterial == null ? null
                : PaimonIndependentCompactionWorker.start(db, workerDirectory, workerTrustMaterial,
                        objects.storageType(), workingSet)) {
            if (worker != null) registerCompactionWorker(db, worker.endpoint());
            outcome = PaimonRetainedCompactionStageProbe.execute(db, authority, originalStage,
                location, objects::provider, drafts, worker, budget, anchor, stageLease, completion,
                (page, endpoint) -> {
                    var issued = new JdbcCompactionPageAuthority(db).issue(page).issued();
                    var work = new CompactionStageCodec.Work(binding,
                            root.schema(), root.table(), page.cursor().ordinal(), issued.attempts().get(0));
                    if (worker == null) registerCompactionWorker(db, endpoint);
                    var grant = originalCompactionGrant(storedAdmission.budget());
                    var request = CompactionAdmissionTestRequests.create(work, anchor, stageSecurity,
                            storedAdmission.deadline().toEpochMilli(), 1, endpoint.identity(), grant);
                    if (worker != null) {
                        int beforeProbePuts = objects.puts();
                        int beforeProbeReads = objects.ranges();
                        worker.preflight(request);
                        assertThat(objects.puts()).isEqualTo(beforeProbePuts);
                        assertThat(objects.ranges()).isEqualTo(beforeProbeReads);
                    }
                    var seal = CanonicalTaskAdmissionSeals.create(request);
                    var event = new TaskStateEvent(new JournalEventContext(work.attempt().attemptId(),
                            System.currentTimeMillis(), anchor.ownerId()), run.runId().toString(),
                            request.getAttempt().getTaskId(),
                            endpoint.workerId(), "SCHEDULED", 0, 0,
                            new TaskIssuance(endpoint.host(), endpoint.port(),
                            anchor.ownerIncarnation(), anchor.fencingToken(), seal.toByteArray(), null, null,
                                new TaskIssuance.DrainIdentity(
                                        Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false)));
                    var issuance = new JdbcCompactionWorkerAuthority(db);
                    assertThat(issuance.enroll(event, request.toByteArray())).isTrue();
                    var retainedRequest = issuance.originalRequest(runId, work.pageOrdinal(),
                            work.attempt().group().ordinal(), work.attempt().attemptId()).orElseThrow();
                    assertThat(retainedRequest.bytes()).isEqualTo(request.toByteArray());
                    return new PaimonRetainedCompactionStageProbe.Issued(issued, request, event);
                });
        }
        assertThat(objects.puts()).isGreaterThan(before);
        assertProducedCompactionFiles(db, originalStage, expectedGroups);
        var serving = new JdbcPaimonServingCatalog(db, root.deployment());
        if (outcome.isEmpty()) {
            assertThat(completion).isNotEqualTo(PaimonRetainedCompactionStageProbe.Completion.PUBLISH);
            assertThat(serving.select(key, OptionalLong.empty()).orElseThrow()).isEqualTo(latest);
            return Optional.empty();
        }
        var publishedCompact = outcome.orElseThrow();
        assertThat(serving.select(key, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(publishedCompact);
        assertThat(publishedCompact.snapshot()).isEqualTo(latest.publication().snapshot() + 1);
        assertThat(serving.select(key, OptionalLong.of(latest.publication().snapshot())).orElseThrow())
                .isEqualTo(latest);
        assertThat(new JdbcPaimonCompactionAuthority(db, root.deployment()).published(originalStage))
                .contains(publishedCompact);
        var terminal = new JdbcTableControlMaintenanceStore(db).listRuns(table.tableId(), 1).get(0);
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        var publishedCounts = CompactionPublicationMetrics.fromDetails(terminal.details()).orElseThrow();
        assertThat(publishedCounts.outputFilesPublished()).isEqualTo(expectedGroups);
        assertThat(publishedCounts.inputFilesReplaced()).isEqualTo((long) filesPerGroup * expectedGroups);
        return Optional.of(new Compacted(publishedCompact, originalStage));
    }

    private static void assertProducedCompactionFiles(DataSource db, PaimonCompactionAuthority.Recorded originalStage,
            int expectedGroups) throws SQLException {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT output_object_count,output_file_count,output_bytes,sealed_at
                  FROM paimon_compaction_stage_executions WHERE fingerprint=?
                """)) {
            q.setString(1, originalStage.admission().fingerprint());
            try (var rows = q.executeQuery()) {
                for (int group = 0; group < expectedGroups; group++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isPositive();
                    assertThat(rows.getInt(2)).isOne();
                    assertThat(rows.getLong(3)).isPositive();
                    assertThat(rows.getTimestamp(4)).isNotNull();
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static StageResourceGrant originalCompactionGrant(CompactionPlan.Budget budget) {
        return StageResourceGrant.newBuilder().setCpuSlots(1)
                .setJvmHeapBytes(budget.maxWorkingSetBytesPerGroup()).setSpillBytes(128_000_000)
                .setObjectStoreReadBytes(Math.addExact(budget.maxInputBytesPerGroup(), budget.maxOutputBytesPerGroup()))
                .setObjectStoreWriteBytes(budget.maxOutputBytesPerGroup()).build();
    }

    private static List<InternalRow> compactionRows(long value, boolean multiplePartitions) {
        var west = GenericRow.of(value, BinaryString.fromString("west"));
        return multiplePartitions
                ? List.of(west, GenericRow.of(value + 10_000L, BinaryString.fromString("east")))
                : List.of(west);
    }

    private static PaimonRetainedCompactionStageProbe.NoRewrite verifyNoRewrite(
            DataSource db, PaimonRetainedPublication.Root root,
            PaimonRetainedPublication retained, SourceTableKey key, TableControlRecord table,
            JdbcDistributedLease leases, String leaseKey, PaimonSdkStorageProbe objects, Path drafts) throws Exception {
        var lease = leases.tryAcquire(leaseKey, "no-rewrite-owner", Duration.ofMinutes(5)).orElseThrow();
        try {
            String before = PaimonCompactionAuthority.version(retained).token();
            var run = TableMaintenanceRun.running(table, MaintenanceOperation.COMPACT, "MANUAL", before,
                    "alice", Instant.now(), ConnectorMaintenanceRun.admission(root.tenant(), lease.holderId(),
                            lease.epoch()));
            var runs = new JdbcTableControlMaintenanceStore(db);
            runs.createRun(run);
            var context = new ConnectorMaintenanceRun(table.tableId(), run.runId(), lease.holderId(),
                    lease.epoch(), before);
            var authority = new JdbcPaimonCompactionAuthority(db, root.deployment());
            int puts = objects.puts();
            var decided = PaimonRetainedCompactionStageProbe.executeNoRewrite(db, authority,
                    authority.inspect(key, "alice", context), objects::provider, drafts);
            var terminal = runs.listRuns(table.tableId(), 1).get(0);
            assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SKIPPED);
            assertThat(terminal.versionAfter()).isEqualTo(before);
            assertThat(terminal.details()).containsEntry("reason", "NO_ELIGIBLE_COMPACTION");
            assertThat(terminal.details()).containsKey("paimon_no_rewrite");
            assertThat(objects.puts()).isEqualTo(puts);
            assertThat(new JdbcPaimonServingCatalog(db, root.deployment()).select(key, OptionalLong.empty())
                    .orElseThrow().publication()).isEqualTo(retained);
            return decided;
        } finally {
            leases.release(leaseKey, lease.holderId(), lease.epoch());
        }
    }

    private static void registerCompactionWorker(DataSource db, PaimonRetainedCompactionStageProbe.Endpoint endpoint)
            throws SQLException {
        try (var c = db.getConnection(); var insert = c.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,registered_at_ms,
                    admission_domain_id,incarnation_id,capability_inventory_proto) VALUES (?,?,?,8082,?,?,?,?,?)
                """)) {
            insert.setString(1, endpoint.workerId());
            insert.setString(2, endpoint.host());
            insert.setInt(3, endpoint.port());
            insert.setLong(4, System.currentTimeMillis());
            insert.setLong(5, System.currentTimeMillis());
            insert.setString(6, endpoint.identity().getAdmissionDomainId());
            insert.setString(7, endpoint.identity().getIncarnationId());
            // Raw issuance-only fixture. Never qualify a Native Worker inventory or scheduler membership.
            insert.setString(8, "fixture-unqualified-no-native-inventory");
            insert.executeUpdate();
        }
    }

    private static void assertUnissuedCompletion(DataSource db, UUID runId) throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT paimon_compaction_worker_completion(a)
                FROM paimon_compaction_admissions a WHERE a.run_id=?
                """)) {
            query.setObject(1, runId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBoolean(1)).isFalse();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void assertOwner(DataSource db, String fingerprint, boolean maintenance) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT write_fingerprint,compaction_fingerprint,
                       (SELECT count(*) FROM paimon_catalog_preparations p WHERE p.fingerprint=o.fingerprint),
                       (SELECT count(*) FROM paimon_reserved_append_objects s WHERE s.fingerprint=o.fingerprint),
                       (SELECT count(*) FROM paimon_catalog_publications p WHERE p.fingerprint=o.fingerprint),
                       (SELECT count(*) FROM paimon_accepted_publication_inventory a WHERE a.fingerprint=o.fingerprint)
                  FROM paimon_catalog_owners o WHERE fingerprint=?
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo(maintenance ? null : fingerprint);
                assertThat(row.getString(2)).isEqualTo(maintenance ? fingerprint : null);
                if (maintenance) {
                    assertThat(row.getLong(3)).isZero();
                    assertThat(row.getLong(4)).isZero();
                    assertThat(row.getLong(5)).isZero();
                    assertThat(row.getLong(6)).isZero();
                } else {
                    assertThat(row.getLong(3)).isEqualTo(1);
                    assertThat(row.getLong(4)).isPositive();
                    assertThat(row.getLong(5)).isEqualTo(1);
                    assertThat(row.getLong(6)).isEqualTo(1);
                }
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static TableSchema schema(Path scratch) throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(),
                new org.apache.paimon.fs.Path(scratch.resolve("schema").toString()))) {
            catalog.createDatabase("db", true);
            var identifier = Identifier.create("db", "docs");
            catalog.createTable(identifier, Schema.newBuilder().column("id", DataTypes.BIGINT()).column("region", DataTypes.STRING())
                    .partitionKeys("region").option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            var table = (FileStoreTable) catalog.getTable(identifier);
            return table.schemaManager().schema(table.schema().id());
        }
    }

    private static void installHead(DataSource db, PaimonRetainedPublication.Root root, UUID revision)
            throws Exception {
        try (var c = db.getConnection()) {
            insertHead(c, root, revision);
        }
    }

    /** Model the empty enrolled table, including the immutable SDK declaration, before its first append. */
    private static void installServingHead(DataSource db, PaimonRetainedPublication.Root root, UUID revision,
            PaimonInitialSchema seed) throws SQLException {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            insertHead(c, root, revision);
            try (var insert = c.prepareStatement("""
                    INSERT INTO paimon_catalog_initial_schemas(table_uuid,branch,schema_id,schema_fingerprint,
                        schema_uri,schema_wire,schema_sha256) VALUES(?,?,?,?,?,?,?)
                    """)) {
                insert.setObject(1, root.tableUuid());
                insert.setString(2, root.branch());
                insert.setLong(3, root.schemaId());
                insert.setString(4, seed.fingerprint());
                insert.setString(5, seed.objectUri());
                insert.setBytes(6, seed.wire());
                insert.setBytes(7, java.util.HexFormat.of().parseHex(seed.sha256()));
                insert.executeUpdate();
            }
            c.commit();
        }
    }

    private static void insertHead(Connection c, PaimonRetainedPublication.Root root, UUID revision)
            throws SQLException {
        try (var insert = c.prepareStatement("""
                INSERT INTO paimon_catalog_heads(table_uuid,branch,catalog_name,catalog_incarnation,catalog_revision,
                    tenant_id,schema_name,table_name,storage_namespace,table_root,schema_id,schema_fingerprint,
                    reference_revision) VALUES(?,'main','lake',?,1,'tenant','db','docs',?,?,?,?,?)
                """)) {
            insert.setObject(1, root.tableUuid());
            insert.setString(2, root.deployment().incarnation());
            insert.setString(3, root.scope().namespaceId());
            insert.setString(4, root.scope().tableRoot());
            insert.setLong(5, root.schemaId());
            insert.setString(6, root.schemaFingerprint());
            insert.setObject(7, revision);
            insert.executeUpdate();
        }
    }

    private static PaimonRetainedPublication append(DataSource db, JdbcPaimonCatalogAuthority jdbc,
            PaimonRetainedPublication.Root root, PaimonSnapshotCommitPolicy.Head parent, TableSchema schema,
            ObjectLocation location, PaimonSdkStorageProbe objects, Path drafts, long value, boolean loseReply)
            throws Exception {
        var intent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, root.deployment(), parent,
                root.schemaFingerprint(), schema.partitionKeys());
        var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(), intent.fingerprint());
        var port = jdbc.session(intent.owner());
        var originalParent = port.parent().load(plan);
        try (var http = new PaimonCatalogWireHarness(jdbc, intent.owner())) {
            if (parent.snapshotId() == 0) {
                int priorPuts = objects.puts();
                assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                        List.<InternalRow>of().iterator(), port, alternateProfile(location, root.scope().tableRoot()),
                        () -> { throw new AssertionError("Unqualified profile must not open storage"); },
                        drafts, LIMITS, () -> { throw new AssertionError("Unqualified profile must not open SDK HTTP"); }))
                        .hasMessageContaining("canonical Paimon retained publication profile");
                assertThat(jdbc.preparedForReplay(intent.owner())).isEmpty();
                assertThat(objects.puts()).isEqualTo(priorPuts);
            }
            if (parent.snapshotId() == 0 && objects.storageType() == StorageType.OSS) {
                int putsBefore = objects.puts();
                var before = reservations(db, plan.fingerprint());
                assertThat(before.original()).isZero();
                assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                        List.<InternalRow>of(GenericRow.of(value, BinaryString.fromString("west"))).iterator(),
                        port, location, () -> org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor.provider(
                                objects.provider()), drafts, LIMITS, () -> http.transport(root.tableUuid())))
                        .hasStackTraceContaining("Reservation-addressed PUT target validation is unavailable");
                assertThat(reservations(db, plan.fingerprint())).isEqualTo(before);
                assertThat(objects.puts()).isEqualTo(putsBefore);
                assertThat(jdbc.preparedForReplay(intent.owner())).isEmpty();
            }
            if (loseReply) http.loseNextAcceptedReply();
            try {
                PaimonCatalogAppendSession.append(plan, schema, List.<InternalRow>of(GenericRow.of(value, BinaryString.fromString(value == 101L ? "west" : "east"))).iterator(),
                        port, location, objects::provider, drafts, LIMITS, () -> http.transport(root.tableUuid()));
            } catch (Exception response) {
                if (!loseReply || !http.replyLost()) throw response;
            }
            assertThat(http.replyLost()).isEqualTo(loseReply);
            var journal = new JdbcWriteCommitJournal(db).getReceipt(intent.owner().executionId()).orElseThrow();
            assertThat(journal.state()).isEqualTo(WriteCommitState.COMMITTED);
            var frozen = jdbc.preparedForReplay(intent.owner()).orElseThrow();
            int puts = objects.puts();
            int ranges = objects.ranges();
            assertThat(PaimonCatalogAppendSession.retry(plan, originalParent, port.preparations(), LIMITS, () -> http.transport(root.tableUuid())))
                    .isTrue();
            assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                    List.<InternalRow>of(GenericRow.of(-1L, BinaryString.fromString("foreign"))).iterator(), port, location, objects::provider,
                    drafts, LIMITS, () -> http.transport(root.tableUuid()))).hasMessageContaining("sealed prepare");
            assertThat(objects.puts()).isEqualTo(puts);
            assertThat(objects.ranges()).isEqualTo(ranges);
            assertThat(jdbc.preparedForReplay(intent.owner()).orElseThrow().requestWire())
                    .containsExactly(frozen.requestWire());
        }
        UUID revision;
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT reference_revision FROM paimon_catalog_heads WHERE table_uuid=? AND snapshot_id=?")) {
            query.setObject(1, root.tableUuid());
            query.setLong(2, parent.snapshotId() + 1);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                revision = row.getObject(1, UUID.class);
            }
        }
        return new JdbcPaimonRetainedPublications(db).observe(root, revision, parent.snapshotId() + 1);
    }

    private record ReservationCounts(long total, long original) {}

    private static ReservationCounts reservations(DataSource db, String fingerprint) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT count(*),count(*) FILTER (WHERE fingerprint=?) FROM paimon_reserved_append_objects")) {
            query.setString(1, fingerprint);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return new ReservationCounts(rows.getLong(1), rows.getLong(2));
            }
        }
    }

    private record ScanProof(List<Long> rows, List<PaimonRetainedFileScan.Split> splits) {
        ScanProof {
            rows = List.copyOf(rows);
            splits = List.copyOf(splits);
        }
    }

    private static ScanProof scan(DataSource db, JdbcPaimonRetainedPublications retained, PaimonRetainedPublication proof,
            TableSchema schema, ObjectLocation location, PaimonSdkStorageProbe storage,
            Optional<PaimonRetainedFileScan.Split> foreign, SourceCatalogDeclaration declaration) throws Exception {
        try (var dataset = PaimonDatasetReferenceTests.enroll(db, retained, proof)) {
            var owner = dataset.owner();
            try {
                var restored = dataset.restore();
                assertThat(restored).isEqualTo(proof);
                var accepted = retained.acceptedRequest(restored, owner);
                var members = new ArrayList<CatalogObjectMembership.Receipt>();
                while (members.size() < restored.memberCount()) {
                    members.addAll(retained.members(restored, owner, members.size(), 64));
                }
                var retainedContext = new PaimonSdkRetainedWorkerReads.Context(db, retained, owner);
                verifyUnavailableDataBeforeDelivery(accepted, members, schema, location, storage,
                        ownerValidator(retainedContext));
                retained.validate(restored, owner);
                var result = new ArrayList<Long>();
                PaimonCatalogAppendSession.read(accepted, members.iterator(), schema, location, storage::provider,
                        row -> result.add(row.getLong(0)));
                verifySystemViews(accepted, members, location, storage, result.size());
                return new ScanProof(result, verifyFileSplits(accepted, members, location, storage, result, foreign,
                        declaration, retainedContext, dataset.status().hold()));
            } finally {
                retained.revoke(proof, owner);
                assertThatThrownBy(dataset::restore).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> retained.acceptedRequest(proof, owner)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> retained.members(proof, owner, 0, 1)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> retained.validate(proof, owner)).isInstanceOf(IllegalStateException.class);
            }
        }
    }

    private static List<PaimonRetainedFileScan.Split> verifyFileSplits(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            List<Long> expected, Optional<PaimonRetainedFileScan.Split> foreign, SourceCatalogDeclaration declaration,
            PaimonSdkRetainedWorkerReads.Context retained,
            org.pangrova.ai.control.feature.DatasetSourceHold hold) throws Exception {
        List<PaimonRetainedFileScan.Split> first;
        org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection;
        List<DataSplit> nativeDescriptors;
        var read = new ArrayList<Long>();
        var firstFile = new ArrayList<Long>();
        // A single validated session is reused across files; checkpoint only a completed file.
        var requireOwner = ownerValidator(retained);
        var foreignLocation = alternateProfile(location, accepted.accepted().root().scope().tableRoot());
        assertThatThrownBy(() -> PaimonRetainedFileScan.open(accepted, members.iterator(), foreignLocation,
                () -> { throw new AssertionError("Unqualified profile must not open storage"); },
                ignored -> { throw new AssertionError("Unqualified profile must not borrow an owner"); }))
                .hasMessageContaining("canonical Paimon retained publication profile");
        var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, store::provider, requireOwner);
        try (reader) {
            first = reader.splits();
            assertThat(first.stream().mapToLong(PaimonRetainedFileScan.Split::rows).sum()).isEqualTo(expected.size());
            assertThat(first.stream().map(PaimonRetainedFileScan.Split::id)).doesNotHaveDuplicates();
            assertThat(first).isNotEmpty();
            nativeDescriptors = verifyNativeDescriptors(reader, accepted, members, declaration, store, location);
            selection = PaimonRetainedSelectionTests.verify(
                    retained.db(), reader, accepted.accepted(), hold, nativeDescriptors);
            PaimonSdkRetainedWorkerReads.verify(retained, accepted.accepted(), reader,
                    declaration, store, location);
            reader.read(first.get(0), row -> {
                assertThat(DataSplitProtoCodec.stringPartitionValues(nativeDescriptors.get(0)))
                        .containsEntry("region", row.getString(1).toString());
                firstFile.add(row.getLong(0));
            });
            assertThat(firstFile.size()).isEqualTo(first.get(0).rows());
        }
        assertThatThrownBy(reader::splits).hasMessageContaining("closed");
        assertThatThrownBy(reader::readSelection).hasMessageContaining("closed");
        assertThatThrownBy(() -> reader.nativeSplit(first.get(0), declaration)).hasMessageContaining("closed");
        read.addAll(firstFile);
        // Reopen after process-local state is discarded. The old completed split's identity remains stable.
        try (var reopened = PaimonRetainedFileScan.open(
                accepted, members.iterator(), location, store::provider, requireOwner)) {
            assertThat(reopened.splits()).containsExactlyElementsOf(first);
            assertThat(reopened.readSelection()).isEqualTo(selection);
            assertThat(first.stream().map(split -> reopened.nativeSplit(split, declaration)).toList())
                    .containsExactlyElementsOf(nativeDescriptors);
            for (int i = 1; i < first.size(); i++) {
                var split = first.get(i);
                var fileRows = new ArrayList<Long>();
                var descriptor = reopened.nativeSplit(split, declaration);
                reopened.read(split, row -> {
                    assertThat(DataSplitProtoCodec.stringPartitionValues(descriptor))
                            .containsEntry("region", row.getString(1).toString());
                    fileRows.add(row.getLong(0));
                });
                assertThat(fileRows.size()).isEqualTo(split.rows());
                read.addAll(fileRows);
            }
            assertThat(read).containsExactlyInAnyOrderElementsOf(expected);
            var repeat = new ArrayList<Long>();
            reopened.read(first.get(0), row -> repeat.add(row.getLong(0)));
            assertThat(repeat).containsExactlyElementsOf(firstFile);
            var wrong = new PaimonRetainedFileScan.Split("0".repeat(64), 1);
            assertThatThrownBy(() -> reopened.read(wrong, row -> { throw new AssertionError("Unexpected row"); }))
                    .hasMessageContaining("not in this accepted");
            var split = first.get(0);
            var wrongCount = new PaimonRetainedFileScan.Split(split.id(), split.rows() + 1);
            assertThatThrownBy(() -> reopened.read(wrongCount, row -> { throw new AssertionError("Unexpected row"); }))
                    .hasMessageContaining("not in this accepted");
            if (foreign.isPresent()) {
                assertThatThrownBy(() -> reopened.nativeSplit(foreign.orElseThrow(), declaration))
                        .hasMessageContaining("not in this accepted");
                assertThatThrownBy(() -> reopened.read(foreign.orElseThrow(), row -> {
                    throw new AssertionError("Unexpected row");
                })).hasMessageContaining("not in this accepted");
            }
            // A callback failure does not complete the file or hide an open reader.
            assertThatThrownBy(() -> reopened.read(split, row -> { throw new IllegalStateException("consumer stopped"); }))
                    .hasMessageContaining("consumer stopped");
            var retry = new ArrayList<Long>();
            reopened.read(split, row -> retry.add(row.getLong(0)));
            assertThat(retry).containsExactlyElementsOf(firstFile);
        }
        var incomplete = new ArrayList<>(members);
        incomplete.remove(0);
        assertThatThrownBy(() -> PaimonRetainedFileScan.open(
                accepted, incomplete.iterator(), location, store::provider, requireOwner))
                .isInstanceOf(IllegalArgumentException.class);
        verifyFailedClose(accepted, members, location, store, requireOwner);
        verifyRevokedOpen(accepted, members, location, store, retained.store());
        verifyRevokedReader(accepted, members, location, store, declaration, retained.store());
        verifyRevokedCompletion(accepted, members, location, store, retained.store());
        return first;
    }

    private static ObjectLocation alternateProfile(ObjectLocation location, String root) {
        var profile = location.profile();
        return ObjectLocation.forRoot("unqualified-retained-profile", profile.type(), root, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
    }

    private static Consumer<PaimonRetainedPublication> ownerValidator(PaimonSdkRetainedWorkerReads.Context retained) {
        return publication -> retained.store().validate(publication, retained.owner());
    }

    private static void verifyRevokedOpen(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            JdbcPaimonRetainedPublications retained) throws Exception {
        var publication = accepted.accepted();
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sdk-revoked-open");
        retained.pin(publication, owner);
        var checks = new AtomicInteger();
        var closes = new AtomicInteger();
        try {
            assertThatThrownBy(() -> {
                try (var ignored = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
                    var underlying = store.provider();
                    return new ObjectStoreAccessorProvider() {
                        @Override public StorageType storageType() { return underlying.storageType(); }
                        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                            return underlying.accessor(profile);
                        }
                        @Override public void close() {
                            underlying.close();
                            closes.incrementAndGet();
                        }
                    };
                }, proof -> {
                    if (checks.incrementAndGet() == 2) retained.revoke(publication, owner);
                    retained.validate(proof, owner);
                })) {
                    throw new AssertionError("Owner lost while planning must not return a reader");
                }
            }).hasMessageContaining("terminally revoked");
            assertThat(checks).hasValue(2);
            assertThat(closes).hasValue(1);
        } finally {
            retained.revoke(publication, owner);
        }
    }

    private static void verifyRevokedReader(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            SourceCatalogDeclaration declaration, JdbcPaimonRetainedPublications retained) throws Exception {
        var publication = accepted.accepted();
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sdk-revoked-reader");
        retained.pin(publication, owner);
        Consumer<PaimonRetainedPublication> requireOwner = proof -> retained.validate(proof, owner);
        try (var reader = PaimonRetainedFileScan.open(
                accepted, members.iterator(), location, store::provider, requireOwner)) {
            var selected = reader.splits().get(0);
            reader.readSelection();
            retained.revoke(publication, owner);
            int before = store.ranges();
            assertThatThrownBy(reader::readSelection).hasMessageContaining("terminally revoked");
            assertThatThrownBy(reader::splits).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.nativeSplit(selected, declaration)).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.nativeCandidate(selected, declaration)).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.read(selected, row -> {
                throw new AssertionError("Revoked owner must not start another read");
            })).hasMessageContaining("terminally revoked");
            assertThat(store.ranges()).isEqualTo(before);
        } finally {
            retained.revoke(publication, owner);
        }
        assertThatThrownBy(() -> {
            try (var ignored = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
                throw new AssertionError("Revoked owner must not open storage");
            }, requireOwner)) {
                throw new AssertionError("Revoked owner admitted reader");
            }
        }).hasMessageContaining("terminally revoked");
    }

    private static void verifyRevokedCompletion(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            JdbcPaimonRetainedPublications retained) throws Exception {
        var publication = accepted.accepted();
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sdk-revoked-completion");
        retained.pin(publication, owner);
        var observed = new AtomicBoolean();
        try (var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, store::provider,
                proof -> retained.validate(proof, owner))) {
            var selected = reader.splits().get(0);
            // An in-flight callback can have effects. Owner loss cannot report completed-file progress.
            assertThatThrownBy(() -> reader.read(selected, row -> {
                if (observed.compareAndSet(false, true)) retained.revoke(publication, owner);
            })).hasMessageContaining("terminally revoked");
            assertThat(observed).isTrue();
            assertThatThrownBy(reader::splits).hasMessageContaining("terminally revoked");
        } finally {
            retained.revoke(publication, owner);
        }
    }

    private static List<DataSplit> verifyNativeDescriptors(PaimonRetainedFileScan reader,
            PaimonAcceptedRequest accepted, List<CatalogObjectMembership.Receipt> members,
            SourceCatalogDeclaration declaration, PaimonSdkStorageProbe store, ObjectLocation location)
            throws Exception {
        int before = store.ranges();
        var descriptors = reader.splits().stream().map(split -> reader.nativeSplit(split, declaration)).toList();
        assertThat(store.ranges()).as("Descriptor assembly must not read storage data").isEqualTo(before);
        var root = accepted.accepted().root();
        assertThat(descriptors.stream().map(DataSplit::getOpaqueLocation)).containsExactlyInAnyOrderElementsOf(
                members.stream().map(CatalogObjectMembership.Receipt::uri)
                        .filter(uri -> uri.endsWith(".parquet")).toList());
        for (int i = 0; i < descriptors.size(); i++) {
            var descriptor = descriptors.get(i);
            assertThat(descriptor.getSourceId()).isEqualTo("lake.db.docs");
            assertThat(descriptor.getSourceSnapshot()).isEqualTo(Long.toString(accepted.accepted().snapshot()));
            var revision = ExactSourceReadContract.require(descriptor);
            var member = members.stream().filter(row -> row.uri().equals(descriptor.getOpaqueLocation()))
                    .findFirst().orElseThrow();
            assertThat(revision).isEqualTo(location.exactRevision(
                    member.uri().substring(root.scope().tableRoot().length() + 1), member.version(), member.bytes()));
            var physical = descriptor.getFileDetail().getPhysicalFileScan();
            assertThat(physical.getFileSchemaId()).isEqualTo(root.schemaId());
            assertThat(physical.getPhysicalRows()).isEqualTo(reader.splits().get(i).rows());
            assertThat(DataSplitProtoCodec.requireStableSplitId(descriptor)).isEqualTo(descriptor.getSplitId());
            assertThat(DataSplit.parseFrom(descriptor.toByteArray())).isEqualTo(descriptor);
            // Independent exact SPI range oracle over actual historical Parquet; current keys were replaced.
            try (var provider = store.provider();
                    var input = provider.accessor(location.profile()).openRevisionRange(location, revision, 0, 4)) {
                assertThat(input.readAllBytes()).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
            }
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(descriptor))
                    .hasMessageContaining("qualified version-aware Native reader");
        }
        var wrong = new SourceCatalogDeclaration(declaration.deployment(), declaration.provider(),
                Map.of("warehouse", root.scope().tableRoot() + "-other"), declaration.allowedTenants());
        assertThatThrownBy(() -> reader.nativeSplit(reader.splits().get(0), wrong))
                .hasMessageContaining("scoped warehouse");
        var denied = new SourceCatalogDeclaration(declaration.deployment(), declaration.provider(),
                declaration.properties(), Set.of("other"));
        assertThatThrownBy(() -> reader.nativeSplit(reader.splits().get(0), denied))
                .hasMessageContaining("retained catalog authority");
        return descriptors;
    }

    private static void verifyFailedClose(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            Consumer<PaimonRetainedPublication> requireOwner) throws Exception {
        var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
            var underlying = store.provider();
            return new ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return underlying.storageType(); }
                @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                    return underlying.accessor(profile);
                }
                @Override public void close() {
                    underlying.close();
                    throw new IllegalStateException("fixture provider retirement failed");
                }
            };
        }, requireOwner);
        assertThatThrownBy(reader::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(reader::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(reader::splits).hasMessageContaining("closed");
    }

    private static void verifyUnavailableDataBeforeDelivery(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, TableSchema schema, ObjectLocation location,
            PaimonSdkStorageProbe storage, Consumer<PaimonRetainedPublication> requireOwner) throws Exception {
        var data = members.stream().filter(member -> member.uri().endsWith(".parquet")).toList();
        assertThat(data).isNotEmpty();
        String root = accepted.accepted().root().scope().tableRoot();
        // Try each real historical data file, including the second partition. The later current
        // version remains present. No consumer may see a row while any exact retained member is unavailable.
        for (var member : data) {
            var revision = location.exactRevision(member.uri().substring(root.length() + 1),
                    member.version(), member.bytes());
            try (var withdrawn = storage.withdrawRevision(location, revision)) {
                var delivered = new ArrayList<Long>();
                Throwable failure = catchThrowable(() -> PaimonCatalogAppendSession.read(accepted, members.iterator(), schema,
                        location, storage::provider, row -> delivered.add(row.getLong(0))));
                assertThat(delivered).as("Retained version must be available before any row delivery").isEmpty();
                assertThat(failure).isInstanceOf(java.io.IOException.class)
                        .hasMessageContaining("Retained Paimon object version is unavailable");
                assertThatThrownBy(() -> {
                    try (var ignored = PaimonRetainedFileScan.open(
                            accepted, members.iterator(), location, storage::provider, requireOwner)) {
                        throw new AssertionError("Incomplete exact publication must not yield split identities");
                    }
                }).isInstanceOf(java.io.IOException.class)
                        .hasMessageContaining("Retained Paimon object version is unavailable");
            }
        }
    }

    private static void verifySystemViews(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkStorageProbe storage, long expected) throws Exception {
        var incomplete = members.subList(1, members.size());
        assertThatThrownBy(() -> PaimonCatalogSystemTables.read(PaimonSystemTableView.FILES, accepted, incomplete.iterator(),
                location, storage::provider, row -> { throw new AssertionError("Unqualified partial row"); }))
                .hasMessageContaining("inventory count");
        var snapshots = new ArrayList<Long>();
        system(PaimonSystemTableView.SNAPSHOTS, accepted, members, location, storage, row -> {
            snapshots.add(row.getLong(field(PaimonSystemTableView.SNAPSHOTS, "snapshot_id")));
            assertThat(row.getLong(field(PaimonSystemTableView.SNAPSHOTS, "total_record_count"))).isEqualTo(expected);
            assertThat(row.getString(field(PaimonSystemTableView.SNAPSHOTS, "commit_kind")).toString()).isEqualTo("APPEND");
        });
        assertThat(snapshots).containsExactly(accepted.accepted().snapshot());
        var schemas = new ArrayList<Long>();
        system(PaimonSystemTableView.SCHEMAS, accepted, members, location, storage, row -> {
            schemas.add(row.getLong(field(PaimonSystemTableView.SCHEMAS, "schema_id")));
            assertThat(row.getString(field(PaimonSystemTableView.SCHEMAS, "fields")).toString()).contains("id");
        });
        assertThat(schemas).containsExactly(accepted.accepted().root().schemaId());
        var options = new java.util.HashMap<String, String>();
        system(PaimonSystemTableView.OPTIONS, accepted, members, location, storage, row -> options.put(
                row.getString(field(PaimonSystemTableView.OPTIONS, "key")).toString(),
                row.getString(field(PaimonSystemTableView.OPTIONS, "value")).toString()));
        assertThat(options).containsEntry("file.format", "parquet").doesNotContainKey("access-key-id");
        var files = new java.util.HashSet<String>();
        var records = new java.util.concurrent.atomic.AtomicLong();
        system(PaimonSystemTableView.FILES, accepted, members, location, storage, row -> {
            files.add(row.getString(field(PaimonSystemTableView.FILES, "file_path")).toString());
            records.addAndGet(row.getLong(field(PaimonSystemTableView.FILES, "record_count")));
        });
        assertThat(files).containsExactlyInAnyOrderElementsOf(members.stream().map(
                CatalogObjectMembership.Receipt::uri).filter(uri -> uri.endsWith(".parquet")).toList());
        assertThat(records).hasValue(expected);
        var manifests = new java.util.HashSet<String>();
        var adds = new java.util.concurrent.atomic.AtomicLong();
        system(PaimonSystemTableView.MANIFESTS, accepted, members, location, storage, row -> {
            manifests.add(row.getString(field(PaimonSystemTableView.MANIFESTS, "file_name")).toString());
            adds.addAndGet(row.getLong(field(PaimonSystemTableView.MANIFESTS, "num_added_files")));
            assertThat(row.getLong(field(PaimonSystemTableView.MANIFESTS, "num_deleted_files"))).isZero();
        });
        assertThat(manifests).isNotEmpty();
        assertThat(adds).hasValue(expected);
        var total = new java.util.concurrent.atomic.AtomicLong();
        var fileCount = new java.util.concurrent.atomic.AtomicLong();
        var regions = new java.util.HashSet<String>();
        system(PaimonSystemTableView.PARTITIONS, accepted, members, location, storage, row -> {
            String partition = row.getString(field(PaimonSystemTableView.PARTITIONS, "partition")).toString();
            assertThat(partition).matches(".*(west|east).*");
            regions.add(partition);
            total.addAndGet(row.getLong(field(PaimonSystemTableView.PARTITIONS, "record_count")));
            fileCount.addAndGet(row.getLong(field(PaimonSystemTableView.PARTITIONS, "file_count")));
        });
        assertThat(total).hasValue(expected);
        assertThat(fileCount).hasValue(expected);
        assertThat(regions).hasSize((int) Math.min(expected, 2));
    }

    private static int field(PaimonSystemTableView view, String name) {
        return PaimonCatalogSystemTables.rowType(view).getFieldIndex(name);
    }

    private static void system(PaimonSystemTableView view, PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkStorageProbe storage, java.util.function.Consumer<InternalRow> row) throws Exception {
        PaimonCatalogSystemTables.read(view, accepted, members.iterator(), location, storage::provider, row);
    }

}
