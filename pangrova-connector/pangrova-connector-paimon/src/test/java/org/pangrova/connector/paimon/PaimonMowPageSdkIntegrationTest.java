package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the original bounded window with the official SDK's actual fixed MOW bucket inventory. */
class PaimonMowPageSdkIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "fixed_mow_page");
    private static final int BUCKETS = 4;
    private static final long FILE_BOUND = 8L * 1024 * 1024;

    @TempDir Path directory;

    @Test
    void officialMowBucketsAllSurviveAByteLimitedPageAndReopenInOrder() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", Integer.toString(BUCKETS))
                    .option("file.format", "parquet").option("write-only", "true")
                    .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "false")
                    .option("changelog-producer", "none")
                    .option(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false").build(), false);
            write(catalog, "original");
            write(catalog, "new");
            var table = reload(catalog);
            var snapshot = table.latestSnapshot().orElseThrow();
            assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var admitted = PaimonManifestClosure.inspectFixedMowSelection(table, snapshot, table.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            assertThat(admitted.buckets().keySet()).containsExactlyInAnyOrder(0, 1, 2, 3);

            var actual = groups(table, snapshot, admitted);
            var plan = plan(table, snapshot, actual);
            var start = PaimonCompactionPageWindow.cursor(plan, 0);
            var first = page(start, actual);
            assertThat(first.groups()).containsExactlyElementsOf(actual.subList(0, 2));

            // Resolve the original SDK inventory independently rather than reusing the first in-memory page.
            var reopened = reload(catalog);
            var reopenedSnapshot = reopened.snapshotManager().snapshot(snapshot.id());
            assertThat(reopenedSnapshot.uuid()).isEqualTo(snapshot.uuid());
            var original = PaimonManifestClosure.inspectFixedMowSelection(reopened, reopenedSnapshot,
                    reopened.fileIO(), PaimonManifestClosure.Budget.maximum(), () -> {});
            var after = groups(reopened, reopenedSnapshot, original);
            assertThat(page(start, after)).isEqualTo(first);
            assertRemainingGroups(first, after);
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                verifyRetainedOwnerCloses(reopened, reopenedSnapshot, original, provider);
            }
        }
    }

    private static void verifyRetainedOwnerCloses(FileStoreTable table, Snapshot snapshot,
            PaimonManifestClosure.MowSelection selected, StorageType provider) throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String tableRoot = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider, tableRoot,
                profile.endpoint(), profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot);
        var members = transferSdkMembers(table, selected, scope, fixture.store);
        var recorded = retainedOwner(table, snapshot, scope, members);
        PaimonDeletionVectorCompactionIntegrationTest.verifyQualifiedMaintenanceDeclaration(
                table, recorded.admission().publication(), profile, provider, true);
        verifyRetainedServingPages(recorded.admission(), location, fixture, members);
        var authority = new PaimonStagedFileIOTest.OriginalCompactionOwner(recorded, members);
        var limits = new PaimonCompactionGroupBudget(16, FILE_BOUND, 16, FILE_BOUND);
        var schema = PaimonManifestClosure.Budget.maximum();
        var planBudget = new CompactionPlan.Budget(BUCKETS, 1_000_000, 16, FILE_BOUND,
                1_000_000_000L, 16, FILE_BOUND);
        var closes = new AtomicInteger();
        var opening = new PaimonRetainedCompactionPlanning.Opening();
        try (opening) {
            var session = opening.open(authority, recorded, location, () -> new ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return provider; }
                @Override public ObjectStoreAccessor accessor(StorageProfile ignored) { return fixture.store; }
                @Override public void close() { closes.incrementAndGet(); }
            }, limits, schema, true, () -> {});
            var plan = session.plan(planBudget, () -> {});
            var page = session.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).hasSize(BUCKETS);
            assertThat(session.retainedInputs(page, page.groups().get(0), () -> {})).isNotEmpty();
            assertThat(authority.memberLookups()).isPositive();
            verifyWorkerGroupConstruction(fixture, location, members, recorded, page.groups().get(0), limits);
            assertThat(closes).hasValue(0);
        }
        opening.close();
        assertThat(closes).hasValue(1);
        assertThat(fixture.store.reservedPuts).isZero();
    }

    private static void verifyRetainedServingPages(PaimonCompactionAuthority.Admission admitted,
            ObjectLocation location, PaimonSharedObjectFileIOTest.Owner fixture,
            List<CatalogObjectMembership.Receipt> members) throws Exception {
        var publication = admitted.publication();
        String warehouse = location.profile().type() == StorageType.S3 ? "s3://bucket/root" : "oss://bucket/root";
        var declaration = new SourceCatalogDeclaration(admitted.declaration().deployment(), "paimon",
                Map.of("metastore", "pangrova", "warehouse", warehouse), Set.of(publication.root().tenant()));
        var requestedPages = new ArrayList<Integer>();
        var ordered = publication.sdkMembers(start -> {
            requestedPages.add(start);
            return members.subList(start, Math.min(start + 2, members.size()));
        }, () -> {});
        var splits = new ArrayList<PaimonRetainedFileRead>();
        var selection = PaimonRetainedMowScan.inspect(admitted.source(), ordered, location,
                () -> new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                declaration, fixture.storageType() == StorageType.OSS,
                proof -> assertThat(proof).isEqualTo(publication), () -> {}, batch -> {
                    for (var candidate : batch) {
                        var selected = candidate.ordinals().stream().map(Math::toIntExact).map(members::get).toList();
                        splits.add(new PaimonRetainedFileRead(publication, candidate, selected));
                    }
                });
        assertThat(requestedPages).hasSize((members.size() + 1) / 2).startsWith(0, 2);
        assertThat(ordered.hasNext()).isFalse();
        // This write-only fixture contains pending Level-0 files. The catalog
        // must verify every member, but the official MOW reader exposes none.
        assertThat(splits).isEmpty();
        assertThat(selection.statistics().sourceWorkUnits()).isZero();
        assertThat(selection.statistics().rowCount()).isZero();
    }

    private static void verifyWorkerGroupConstruction(PaimonSharedObjectFileIOTest.Owner fixture,
            ObjectLocation location, List<CatalogObjectMembership.Receipt> members,
            PaimonCompactionAuthority.Recorded recorded, CompactionPlan.Group issued,
            PaimonCompactionGroupBudget budget) throws Exception {
        var admission = recorded.admission();
        var root = admission.publication().root();
        var sourceView = new PaimonCompactionAuthority.OriginalSource() {
            @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }
            @Override public void requireActive() {}
            @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int count) {
                int first = Math.toIntExact(start);
                return members.subList(first, first + count);
            }
            @Override public java.util.Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
                return members.stream().filter(row -> row.uri().equals(uri)).findFirst();
            }
        };
        try (var input = PaimonCatalogAppendSession.openOriginalCompact(sourceView,
                location, () -> new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                ignored -> {}, () -> {}, () -> {})) {
            var parent = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), root.schemaFingerprint(), parent, input.io(),
                    PaimonManifestClosure.Budget.maximum());
            var selected = PaimonSnapshotCommitPolicy.mowReadMembership(input.head(), parent, bound, input.io(),
                    () -> {});
            var publication = admission.publication();
            var membership = selected.sealed().membership();
            assertThat(membership.matches(publication)).isTrue();
            assertThat(membership.matches(new PaimonRetainedPublication(root, publication.revision(),
                    publication.snapshot(), publication.fingerprint(), publication.requestSha256(),
                    publication.membershipSha256(), publication.memberCount() - 1))).isFalse();
            var table = selected.table();
            var retained = input.io().retainedInventory();
            assertThatThrownBy(retained::members).isInstanceOf(IllegalStateException.class);
            var source = new PaimonAppendCompactionStage.OriginalMowGroup(issued, retained, root.scope());
            var groupChecks = new AtomicInteger();
            var group = PaimonMowCompactionEffects.group(table, parent, selected.inventory(),
                    issued.scope().bucket().orElseThrow(), budget.maxInputObjects(), budget.maxInputBytes(),
                    groupChecks::incrementAndGet);
            var referenceChecks = new AtomicInteger();
            var reference = PaimonMowCompactionGroupCodec.reference(table, parent, group, retained, root.scope(),
                    referenceChecks::incrementAndGet);
            assertThat(PaimonMowCompactionReference.fromOriginalGroup(issued)).contains(reference);
            assertThat(groupChecks.get()).isGreaterThan(1);
            int finalCheck = groupChecks.get() + referenceChecks.get() + 1;
            assertWorkerAssemblyDoesNotOpenStorage(fixture.store, parent, selected, source, budget, finalCheck);
        }
    }

    private static void assertWorkerAssemblyDoesNotOpenStorage(PaimonSharedObjectFileIOTest.Store store,
            Snapshot parent, PaimonSnapshotCommitPolicy.MowVerified selected,
            PaimonAppendCompactionStage.OriginalMowGroup source, PaimonCompactionGroupBudget budget,
            int finalCheck) throws Exception {
        int stats = store.exactStats();
        int ranges = store.ranges.size();
        int heads = store.heads;
        int lists = store.lists;
        var checks = new AtomicInteger();
        var spill = Path.of("unused-ordinary-mow-stage-fixture");
        try (var stage = PaimonAppendCompactionStage.fixedMow(selected.table(), parent, selected.inventory(),
                source, "original", spill, budget, 64 * 1024, checks::incrementAndGet)) {
            assertThat(stage).isNotNull();
            assertThat(checks).hasValue(finalCheck);
        }
        checks.set(0);
        assertThatThrownBy(() -> PaimonAppendCompactionStage.fixedMow(selected.table(), parent, selected.inventory(),
                source, "original", spill, budget, 64 * 1024, () -> {
                    if (checks.incrementAndGet() == finalCheck) throw new CancellationException("Worker stopped");
                })).isInstanceOf(CancellationException.class).hasMessage("Worker stopped");
        assertThat(checks).hasValue(finalCheck);
        assertThat(store.exactStats()).isEqualTo(stats);
        assertThat(store.ranges).hasSize(ranges);
        assertThat(store.heads).isEqualTo(heads);
        assertThat(store.lists).isEqualTo(lists);
        assertThat(store.reservedPuts).isZero();
        assertThat(store.createCalls).isZero();
    }

    private static List<CatalogObjectMembership.Receipt> transferSdkMembers(FileStoreTable table,
            PaimonManifestClosure.MowSelection selected, CatalogObjectMembership.Scope scope,
            PaimonSharedObjectFileIOTest.Store store) throws Exception {
        var result = new ArrayList<CatalogObjectMembership.Receipt>();
        for (var object : selected.physical().objects()) {
            var path = new org.apache.paimon.fs.Path(object.uri());
            String relative = object.uri().substring(table.location().toString().length() + 1);
            byte[] payload;
            try (var input = table.fileIO().newInputStream(path)) {
                payload = input.readAllBytes();
            }
            String version = "sdk-" + Sha256Digests.sha256Hex(relative);
            store.replace(relative, version, payload);
            result.add(new CatalogObjectMembership.Receipt(scope.namespaceId(), scope.tableRoot() + "/" + relative,
                    version, payload.length, Sha256Digests.sha256Hex(payload)));
        }
        // The SDK artifacts and the fixture scope have ASCII paths and retain the durable ordinal order.
        return result.stream().sorted(Comparator.comparing(CatalogObjectMembership.Receipt::uri)).toList();
    }

    private static PaimonCompactionAuthority.Recorded retainedOwner(FileStoreTable table, Snapshot snapshot,
            CatalogObjectMembership.Scope scope, List<CatalogObjectMembership.Receipt> members) throws Exception {
        var deployment = new SourceCatalogDeployment("lake", "installed", 1);
        String fingerprint = PaimonTableIdentity.schemaFingerprint(table.schema());
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main", "db",
                "events", scope, snapshot.schemaId(), fingerprint);
        var base = table.snapshotManager().snapshot(snapshot.id() - 1);
        var head = PaimonCatalogAppendSession.head(root, UUID.randomUUID(), base.id());
        var proof = PaimonSnapshotCommitPolicy.membership(head, snapshot,
                members.stream().map(CatalogObjectMembership.Receipt::uri).iterator(), members.iterator());
        var marked = PaimonSnapshotCommitPolicy.mark(snapshot, PaimonSnapshotCommitPolicy.properties(head, proof));
        var request = new CommitTableRequest(root.tableUuid().toString(), base.uuid(), marked, List.of());
        var claim = new PaimonSnapshotCommitPolicy.Claim(snapshot.commitUser(),
                PaimonSnapshotCommitPolicy.requestDigest(request));
        var proposal = PaimonSnapshotCommitPolicy.proposal(head, claim, proof, request);
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), snapshot.id(), proposal.fingerprint(),
                proposal.requestDigest(), proposal.membershipDigest(), members.size());
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                PaimonCompactionAuthority.version(publication).token());
        String json = org.apache.paimon.utils.JsonSerdeUtil.toJson(table.schema());
        var admission = new PaimonCompactionAuthority.Admission(
                new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table())), "maintainer",
                run, new PaimonAcceptedRequest(publication, proposal, PaimonAcceptedRequestKind.APPEND),
                new PaimonInitialSchema(fingerprint, scope.tableRoot() + "/schema/schema-0", json,
                        Sha256Digests.sha256Hex(json)),
                new SourceCatalogDeclaration(deployment, "paimon", Map.of("metastore", "pangrova"),
                        Set.of(root.tenant())));
        return new PaimonCompactionAuthority.Recorded(admission, Instant.now());
    }

    private static void assertRemainingGroups(CompactionPlanPage first, List<CompactionPlan.Group> expected) {
        var all = new ArrayList<>(first.groups());
        var next = first.next();
        while (next.isPresent()) {
            var page = page(next.orElseThrow(), expected);
            assertThat(page.groups()).isNotEmpty();
            all.addAll(page.groups());
            next = page.next();
        }
        assertThat(all).containsExactlyElementsOf(expected);
    }

    private static CompactionPlanPage page(CompactionPlanPage.Cursor cursor, List<CompactionPlan.Group> groups) {
        return PaimonCompactionPageWindow.page(cursor, groups.size(), groups::get, () -> {});
    }

    private static CompactionPlan plan(FileStoreTable table, Snapshot snapshot, List<CompactionPlan.Group> groups) {
        var source = PaimonReadBinder.version(table, snapshot);
        var run = new ConnectorMaintenanceRun(new UUID(0, 1), new UUID(0, 2), "sdk-page-fixture", 1, source.token());
        var identity = new TableIdentity("PAIMON", run.tableId().toString(), table.location().toString(), "schema");
        int bytes = groups.get(0).inputReference().length() + groups.get(1).inputReference().length();
        bytes += Integer.toString(2).length() + 1 + 64; // Original ASCII ordinal, separator and SHA-256.
        return new CompactionPlan(run, identity, source, "e".repeat(64),
                new CompactionPlan.Budget(BUCKETS, bytes, 16, FILE_BOUND, FILE_BOUND, 16, FILE_BOUND));
    }

    private static List<CompactionPlan.Group> groups(FileStoreTable table, Snapshot snapshot,
            PaimonManifestClosure.MowSelection original) throws Exception {
        var result = new ArrayList<CompactionPlan.Group>();
        for (int bucket : new TreeSet<>(original.buckets().keySet())) {
            var group = PaimonMowCompactionEffects.group(table, snapshot, original, bucket, 16, FILE_BOUND, () -> {});
            assertThat(group.files()).hasSizeGreaterThanOrEqualTo(2);
            var reference = localReference(table, snapshot, group);
            var scope = new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(bucket));
            result.add(new CompactionPlan.Group(result.size(), scope, reference.digest(), reference.wire(),
                    reference.dataFiles(), reference.bytes(), reference.bytes()));
        }
        return List.copyOf(result);
    }

    private static PaimonMowCompactionReference localReference(FileStoreTable table, Snapshot snapshot,
            PaimonMowCompactionEffects.Group group) throws Exception {
        // A local SDK fixture has no versioned object-service or accepted catalog authority.
        var members = Sha256Digests.sha256();
        long bytes = 0;
        for (var input : group.inputs()) {
            var actual = table.fileIO().getFileStatus(new org.apache.paimon.fs.Path(input.uri())).getLen();
            assertThat(actual).isEqualTo(input.expectedBytes());
            Sha256Digests.updateUtf8Frame(members, input.uri());
            Sha256Digests.updateUtf8Frame(members, Long.toString(actual));
            bytes = Math.addExact(bytes, actual);
        }
        return new PaimonMowCompactionReference(snapshot.id(), group.bucket(), group.files().size(),
                group.inputs().size(), bytes, Sha256Digests.sha256Hex(snapshot.uuid()),
                HexFormat.of().formatHex(members.digest()));
    }

    private void write(Catalog catalog, String value) throws Exception {
        var table = reload(catalog);
        String owner = Sha256Digests.sha256Hex("fixed-mow-page:" + value);
        try (var io = new IOManagerImpl(directory.resolve(value).toString());
                var writer = table.newWrite(owner); var commit = table.newCommit(owner)) {
            commit.withOperation(Snapshot.Operation.WRITE);
            writer.withIOManager(io);
            for (int id = 1; id <= 128; id++) writer.write(GenericRow.of(id, BinaryString.fromString(value + id)));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
