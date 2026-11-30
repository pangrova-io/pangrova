package org.pangrova.testing.integration.catalog;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonAppendAuthority;
import org.pangrova.connector.paimon.PaimonCatalogAppendSession;
import org.pangrova.connector.paimon.PaimonCatalogSystemTables;
import org.pangrova.connector.paimon.PaimonCatalogSystemTables.View;
import org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCatalogAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Single genuine SDK -> filesystem SPI fixture -> PG -> official HTTP -> retained SDK scan qualification. */
final class PaimonSdkSessionTests {
    private static final PaimonCatalogAppendSession.Limits LIMITS = new PaimonCatalogAppendSession.Limits(
            16 * 1024 * 1024, 128 * 1024 * 1024, 32 * 1024 * 1024, 64, 256, 256, 512 * 1024);

    private PaimonSdkSessionTests() {}

    static void exerciseProvider(DataSource db, String provider) throws Exception {
        var scratch = Files.createTempDirectory("paimon-session-proof-");
        try {
            verify(db, provider, scratch);
        } finally {
            try (var tree = Files.walk(scratch)) {
                for (var path : tree.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    private static void verify(DataSource db, String provider, Path scratch) throws Exception {
        var type = "s3".equals(provider) ? StorageType.S3 : StorageType.OSS;
        String warehouse = provider + "://session-test/wh";
        String uri = warehouse + "/db/docs";
        var location = ObjectLocation.forRoot("sdk-session", type, uri, "https://fixture.invalid", "region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"), Map.of());
        var objects = new PaimonSdkObjectStoreFixture(type, Files.createDirectory(scratch.resolve("objects")));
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
                new JdbcCurrentModelAuthority(new JdbcCurrentDirectRoleReader()),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget, PaimonSnapshotCommitPolicy::verifyPlannedAppend);
        var authority = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var retained = new JdbcPaimonRetainedPublications(db);
        var first = append(db, authority, root, original, schema, location, objects, drafts, 101L, false);
        int priorPuts = objects.puts();
        objects.replaceCurrent(location);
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
        assertThat(scan(retained, first, fieldIdenticalButWrongOptions, location, objects)).containsExactly(101L);
        assertThat(scan(retained, second, fieldIdenticalButWrongOptions, location, objects)).containsExactlyInAnyOrder(101L, 202L);
        assertThat(catalogs.deleteCatalogDescriptor(descriptor.identity())).isTrue();
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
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
        try (var c = db.getConnection(); var insert = c.prepareStatement("""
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
            ObjectLocation location, PaimonSdkObjectStoreFixture objects, Path drafts, long value, boolean loseReply)
            throws Exception {
        var intent = PaimonCatalogAuthorityIntegrationTest.originalIntent(db, root.deployment(), parent,
                root.schemaFingerprint(), schema.partitionKeys());
        var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(), intent.fingerprint());
        var bound = new Bound(jdbc, intent.owner());
        var port = new PaimonAppendAuthority(bound, bound, bound);
        try (var http = new PaimonCatalogWireHarness(jdbc, intent.owner())) {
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
            assertThat(PaimonCatalogAppendSession.retry(plan, bound, LIMITS, () -> http.transport(root.tableUuid())))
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

    private static List<Long> scan(JdbcPaimonRetainedPublications retained, PaimonRetainedPublication proof,
            TableSchema schema, ObjectLocation location, PaimonSdkObjectStoreFixture storage) throws Exception {
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sdk-reader");
        retained.pin(proof, owner);
        try {
            var accepted = retained.acceptedRequest(proof, owner);
            var members = new ArrayList<CatalogObjectMembership.Receipt>();
            while (members.size() < proof.memberCount()) {
                members.addAll(retained.members(proof, owner, members.size(), 64));
            }
            var result = new ArrayList<Long>();
            PaimonCatalogAppendSession.read(accepted, members.iterator(), schema, location, storage::provider,
                    row -> result.add(row.getLong(0)));
            verifySystemViews(accepted, members, location, storage, result.size());
            return result;
        } finally {
            retained.revoke(proof, owner);
            assertThatThrownBy(() -> retained.acceptedRequest(proof, owner)).isInstanceOf(IllegalStateException.class);
        }
    }

    private static void verifySystemViews(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkObjectStoreFixture storage, long expected) throws Exception {
        var incomplete = members.subList(1, members.size());
        assertThatThrownBy(() -> PaimonCatalogSystemTables.read(View.FILES, accepted, incomplete.iterator(),
                location, storage::provider, row -> { throw new AssertionError("Unqualified partial row"); }))
                .hasMessageContaining("inventory count");
        var snapshots = new ArrayList<Long>();
        system(View.SNAPSHOTS, accepted, members, location, storage, row -> {
            snapshots.add(row.getLong(field(View.SNAPSHOTS, "snapshot_id")));
            assertThat(row.getLong(field(View.SNAPSHOTS, "total_record_count"))).isEqualTo(expected);
            assertThat(row.getString(field(View.SNAPSHOTS, "commit_kind")).toString()).isEqualTo("APPEND");
        });
        assertThat(snapshots).containsExactly(accepted.accepted().snapshot());
        var schemas = new ArrayList<Long>();
        system(View.SCHEMAS, accepted, members, location, storage, row -> {
            schemas.add(row.getLong(field(View.SCHEMAS, "schema_id")));
            assertThat(row.getString(field(View.SCHEMAS, "fields")).toString()).contains("id");
        });
        assertThat(schemas).containsExactly(accepted.accepted().root().schemaId());
        var options = new java.util.HashMap<String, String>();
        system(View.OPTIONS, accepted, members, location, storage, row -> options.put(
                row.getString(field(View.OPTIONS, "key")).toString(),
                row.getString(field(View.OPTIONS, "value")).toString()));
        assertThat(options).containsEntry("file.format", "parquet").doesNotContainKey("access-key-id");
        var files = new java.util.HashSet<String>();
        var records = new java.util.concurrent.atomic.AtomicLong();
        system(View.FILES, accepted, members, location, storage, row -> {
            files.add(row.getString(field(View.FILES, "file_path")).toString());
            records.addAndGet(row.getLong(field(View.FILES, "record_count")));
        });
        assertThat(files).containsExactlyInAnyOrderElementsOf(members.stream().map(
                CatalogObjectMembership.Receipt::uri).filter(uri -> uri.endsWith(".parquet")).toList());
        assertThat(records).hasValue(expected);
        var manifests = new java.util.HashSet<String>();
        var adds = new java.util.concurrent.atomic.AtomicLong();
        system(View.MANIFESTS, accepted, members, location, storage, row -> {
            manifests.add(row.getString(field(View.MANIFESTS, "file_name")).toString());
            adds.addAndGet(row.getLong(field(View.MANIFESTS, "num_added_files")));
            assertThat(row.getLong(field(View.MANIFESTS, "num_deleted_files"))).isZero();
        });
        assertThat(manifests).isNotEmpty();
        assertThat(adds).hasValue(expected);
        var total = new java.util.concurrent.atomic.AtomicLong();
        var fileCount = new java.util.concurrent.atomic.AtomicLong();
        var regions = new java.util.HashSet<String>();
        system(View.PARTITIONS, accepted, members, location, storage, row -> {
            String partition = row.getString(field(View.PARTITIONS, "partition")).toString();
            assertThat(partition).matches(".*(west|east).*");
            regions.add(partition);
            total.addAndGet(row.getLong(field(View.PARTITIONS, "record_count")));
            fileCount.addAndGet(row.getLong(field(View.PARTITIONS, "file_count")));
        });
        assertThat(total).hasValue(expected);
        assertThat(fileCount).hasValue(expected);
        assertThat(regions).hasSize((int) expected);
    }

    private static int field(View view, String name) {
        return PaimonCatalogSystemTables.rowType(view).getFieldIndex(name);
    }

    private static void system(View view, PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkObjectStoreFixture storage, java.util.function.Consumer<InternalRow> row) throws Exception {
        PaimonCatalogSystemTables.read(view, accepted, members.iterator(), location, storage::provider, row);
    }

    private record Bound(JdbcPaimonCatalogAuthority jdbc, ExecutionAnchor owner)
            implements PaimonAppendAuthority.Parent, PaimonAppendAuthority.Reservations,
            PaimonAppendAuthority.Preparations {
        @Override public Optional<PaimonAcceptedRequest> load(PaimonStagedObject.Plan plan) {
            return jdbc.originalAppendParent(owner, plan.root(), plan.parentRevision(), plan.parentSnapshot());
        }
        @Override public List<CatalogObjectMembership.Receipt> members(PaimonStagedObject.Plan plan,
                PaimonRetainedPublication accepted) {
            return jdbc.originalAppendMembers(owner, plan, accepted);
        }
        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha) {
            return jdbc.reserveStage(owner, plan, uri, bytes, sha);
        }
        @Override public void start(PaimonStagedObject slot) { jdbc.beginStage(owner, slot); }
        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision version) {
            jdbc.acknowledgeStage(owner, slot, version);
        }
        @Override public ExactObjectRevision observed(PaimonStagedObject slot) { return jdbc.observedStage(owner, slot); }
        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision version,
                String hash) {
            return jdbc.confirmStage(owner, slot, version, hash);
        }
        @Override public Optional<PaimonCatalogProposal> restore() { return jdbc.preparedForReplay(owner); }
        @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> members) {
            jdbc.prepare(owner, proposal, members.iterator());
        }
    }
}
