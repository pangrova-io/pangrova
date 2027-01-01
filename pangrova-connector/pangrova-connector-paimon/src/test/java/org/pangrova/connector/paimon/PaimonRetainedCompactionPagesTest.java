package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.CanonicalConnectorSplit;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK fixed-bucket planning across several bounded retained pages. */
class PaimonRetainedCompactionPagesTest {
    @TempDir java.nio.file.Path scratch;

    @Test
    void fixedRetainedPlanningReusesOnlyOneBoundedPage() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local, new Path(scratch.resolve("fixed-plan").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "16").option("bucket-key", "id").option("file.format", "parquet")
                    .option("write-only", "true").option("manifest.merge-min-count", "1000").build(), false);
            var schema = (FileStoreTable) catalog.getTable(id);
            var provider = StorageType.S3;
            var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
            var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
            String uri = "s3://bucket/root/events";
            var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                    provider, uri, profile.endpoint(), profile.region(), profile.credentials(), profile.options());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri);
            var deploy = new SourceCatalogDeployment("lake", "installed", 1);
            var root = new PaimonRetainedPublication.Root(deploy, "tenant", UUID.randomUUID(), "main",
                    "db", "events", scope, 0, PaimonTableIdentity.schemaFingerprint(schema.schema()));
            var head = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                    scope.namespaceId(), UUID.randomUUID(), 0);
            var first = PaimonSdkAppendFixture.appendRows(catalog, schema, location, fixture, root, head,
                    Optional.empty(), Optional.empty(), new PaimonSdkAppendFixture.AppendRows(
                            scratch, 0L, 512, 1024 * 1024));
            var next = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                    scope.namespaceId(), UUID.randomUUID(), 1);
            var firstPublished = new PaimonRetainedPublication(root, next.revision(), 1,
                    first.proposal().fingerprint(), first.proposal().requestDigest(), first.proposal().membershipDigest(),
                    first.receipts().size());
            var second = PaimonSdkAppendFixture.appendRows(catalog, schema, location, fixture, root, next,
                    Optional.of(new PaimonAcceptedRequest(firstPublished, first.proposal(),
                            PaimonAcceptedRequestKind.APPEND)), Optional.of(first.acceptedInventory(scope)),
                    new PaimonSdkAppendFixture.AppendRows(scratch, 512L, 512, 1024 * 1024));
            var published = new PaimonRetainedPublication(root, UUID.randomUUID(), 2,
                    second.proposal().fingerprint(), second.proposal().requestDigest(), second.proposal().membershipDigest(),
                    second.receipts().size());
            PaimonDynamicStatisticsAssertions.verifyScalar(schema, fixture, profile, new PaimonAcceptedRequest(
                    firstPublished, first.proposal(), PaimonAcceptedRequestKind.APPEND), first.receipts());
            verifyStatistics(location, fixture, firstPublished, first, 512);
            verifyStatistics(location, fixture, published, second, 1024);
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonCompactionAuthority.version(published).token());
            String json = org.apache.paimon.utils.JsonSerdeUtil.toJson(schema.schema());
            var admission = new PaimonCompactionAuthority.Admission(
                    new SourceTableKey(root.tenant(), new SchemaTableName("db", "events")),
                    "maintainer", run, new PaimonAcceptedRequest(published, second.proposal(),
                            PaimonAcceptedRequestKind.APPEND),
                    new PaimonInitialSchema(root.schemaFingerprint(), uri + "/schema/schema-0",
                            json, Sha256Digests.sha256Hex(json)),
                    new SourceCatalogDeclaration(deploy, "paimon", Map.of("type", "meta"),
                            Set.of(root.tenant())));
            verifyServingStatistics(new PaimonAcceptedRequest(firstPublished, first.proposal(),
                    PaimonAcceptedRequestKind.APPEND), admission.source(),
                    PaimonDynamicStatisticsAssertions.selection(schema, published, profile), fixture,
                    Map.of(firstPublished, first.receipts(), published, second.receipts()));
            var recorded = new PaimonCompactionAuthority.Recorded(admission, Instant.now());
            var authority = new PaimonStagedFileIOTest.OriginalCompactionOwner(recorded, second.receipts());
            var groupBudget = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var schemaBudget = new PaimonManifestClosure.Budget(16_000_000, 32, 200, 200, 200_000);
            var planBudget = new CompactionPlan.Budget(4, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var open = (Callable<PaimonRetainedCompactionSession>) () ->
                    PaimonRetainedCompactionPlanning.open(authority, recorded, location,
                            () -> new PaimonSharedObjectFileIOTest.Owner(provider, fixture.store),
                            groupBudget, schemaBudget, () -> {});
            verifyFixedPlanPages(open, second.receipts(), planBudget, fixture, 4);
            var parent = admission.source();
            var capture = second;
            for (int batch = 2; batch < 4; batch++) {
                var version = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                        scope.namespaceId(), parent.accepted().revision(), parent.accepted().snapshot());
                capture = PaimonSdkAppendFixture.appendRows(catalog, schema, location, fixture, root, version,
                        Optional.of(parent), Optional.of(capture.acceptedInventory(scope)),
                        new PaimonSdkAppendFixture.AppendRows(scratch, 512L * batch, 512, 1024 * 1024));
                var proposal = capture.proposal();
                var accepted = new PaimonRetainedPublication(root, UUID.randomUUID(), batch + 1, proposal.fingerprint(),
                        proposal.requestDigest(), proposal.membershipDigest(), capture.receipts().size());
                parent = new PaimonAcceptedRequest(accepted, proposal, PaimonAcceptedRequestKind.APPEND);
            }
            var bounded = new CompactionPlan.Budget(4, 1_000_000, 2, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var finalRun = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonCompactionAuthority.version(parent.accepted()).token());
            var segments = new PaimonCompactionAuthority.Admission(
                    new SourceTableKey(root.tenant(), new SchemaTableName("db", "events")),
                    "maintainer", finalRun, parent, admission.seed(), admission.declaration());
            var original = new PaimonCompactionAuthority.Recorded(segments, Instant.now());
            var issuer = new PaimonStagedFileIOTest.OriginalCompactionOwner(original, capture.receipts());
            var reopen = (Callable<PaimonRetainedCompactionSession>) () ->
                    PaimonRetainedCompactionPlanning.open(issuer, original, location,
                            () -> new PaimonSharedObjectFileIOTest.Owner(provider, fixture.store),
                            groupBudget, schemaBudget, () -> {});
            verifyFixedPlanPages(reopen, capture.receipts(), bounded, fixture, 8);
            try (var session = reopen.call()) {
                var exact = session.plan(bounded, () -> {});
                session.nextPage(CompactionPlanPage.Cursor.start(exact), () -> {});
                assertThatThrownBy(() -> {
                    var changed = session.plan(planBudget, () -> {});
                    session.nextPage(CompactionPlanPage.Cursor.start(changed), () -> {});
                }).hasMessageContaining("budget");
            }
        }
    }

    private static TableStatistics physicalStats(List<CatalogObjectMembership.Receipt> members, long rows) {
        var files = members.stream().filter(row -> row.uri().endsWith(".parquet")).toList();
        return new TableStatistics(rows, files.stream().mapToLong(CatalogObjectMembership.Receipt::bytes).sum(),
                files.size(), Map.of());
    }

    private static void verifyServingStatistics(PaimonAcceptedRequest first, PaimonAcceptedRequest current,
            PaimonServingCatalog.Selected selected, PaimonSharedObjectFileIOTest.Owner fixture,
            Map<PaimonRetainedPublication, List<CatalogObjectMembership.Receipt>> inventory) {
        var servingSeed = selected.seed();
        var snapshotCatalog = selected.declaration();
        verifyNativeSnapshotDescriptor(first, snapshotCatalog);
        verifyNativeSnapshotDescriptor(current, snapshotCatalog);
        var permits = new AtomicInteger();
        var wrongReceipt = new AtomicBoolean();
        var wrongKind = new AtomicBoolean();
        var qualifiedHistory = new AtomicBoolean();
        var manifestGrant = new java.util.concurrent.atomic.AtomicReference<MetadataTableKind>();
        var onlyFirstPublished = new AtomicBoolean();
        var pins = new HashMap<PaimonRetainedPublication, SnapshotPinOwner>();
        var authority = new ConnectorQueryAuthority() {
            @Override public String queryId() { return "retained-statistics"; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() { assertThat(permits.get()).isZero(); }
            @Override public ConnectorQueryOperation enterOperation() {
                permits.incrementAndGet();
                return permits::decrementAndGet;
            }
        };
        var host = (PaimonServingCatalog) Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[] {PaimonServingCatalog.class}, (ignored, method, original) -> {
                    final Object[] args = original != null && original.length > 0
                            && original[0] instanceof ConnectorSession
                            ? java.util.Arrays.copyOfRange(original, 1, original.length) : original;
                    return switch (method.getName()) {
                    case "select" -> {
                        var version = (OptionalLong) args[1];
                        var request = version.orElse(onlyFirstPublished.get() ? 1 : 2) == 1 ? first : current;
                        yield Optional.of(new PaimonServingCatalog.Selected(request.accepted(), servingSeed,
                                snapshotCatalog));
                    }
                    case "supportsSnapshotHistory" -> qualifiedHistory.get();
                    case "supportsManifestMetadata" -> manifestGrant.get() == args[1];
                    case "historyPage" -> {
                        assertThat(permits.get()).isPositive();
                        var boundary = (PaimonRetainedPublication) args[1];
                        assertThat(args[0]).isEqualTo(new SourceTableKey("tenant",
                                new SchemaTableName("db", "events")));
                        var pages = boundary.equals(first.accepted())
                                ? List.of(first.accepted()) : List.of(first.accepted(), current.accepted());
                        int after = Math.toIntExact((Long) args[2]);
                        yield pages.subList(after, Math.min(pages.size(), after + (Integer) args[3]));
                    }
                    case "pin" -> {
                        assertThat(permits.get()).isPositive();
                        pins.put((PaimonRetainedPublication) args[0], (SnapshotPinOwner) args[1]);
                        yield null;
                    }
                    case "members" -> {
                        assertThat(permits.get()).isPositive();
                        assertThat(args[1]).isEqualTo(pins.get(args[0])).isNotNull();
                        var members = inventory.get(args[0]);
                        int start = Math.toIntExact((Long) args[2]);
                        yield members.subList(start, Math.min(members.size(), start + (Integer) args[3]));
                    }
                    case "acceptedRequest", "validate" -> {
                        assertThat(permits.get()).isPositive();
                        assertThat(args[1]).isEqualTo(pins.get(args[0])).isNotNull();
                        if (method.getName().equals("validate")) yield null;
                        if (wrongKind.get()) yield new PaimonAcceptedRequest(current.accepted(), current.original(),
                                PaimonAcceptedRequestKind.COMPACT);
                        yield !wrongReceipt.get() && first.accepted().equals(args[0]) ? first : current;
                    }
                    default -> throw new AssertionError(method);
                    };
                });
        var session = new ConnectorSession() {
            @Override public String getUser() { return "reader"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(authority); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        };
        var opened = new AtomicInteger();
        var reads = new PaimonServingReads("lake", snapshotCatalog.properties(), host, Optional.empty(), route -> {
            assertThat(permits.get()).isPositive();
            opened.incrementAndGet();
            return new PaimonSharedObjectFileIOTest.Owner(route.type(), fixture.store);
        });
        reads.beginQuery(authority);
        var table = reads.getTableHandle(session, new SchemaTableName("db", "events"));
        assertThat(reads.getTableStatistics(session, table))
                .isEqualTo(physicalStats(inventory.get(current.accepted()), 1024));
        assertThat(reads.getTableStatistics(session, table.withTimeTravelSnapshot("1")))
                .isEqualTo(physicalStats(inventory.get(first.accepted()), 512));
        assertThat(opened.get()).isEqualTo(2);
        assertThat(pins).containsOnlyKeys(first.accepted(), current.accepted());
        verifyHistorySplits(session, host, authority, pins, first, current, servingSeed, snapshotCatalog);
        var base = new SchemaTableName("db", "events");
        assertThat(reads.getMetadataListing(session, MetadataTableKind.SNAPSHOTS))
                .contains(new org.pangrova.connector.api.metadata.MetadataTableListing(
                        MetadataTableKind.SNAPSHOTS));
        for (var kind : List.of(MetadataTableKind.FILES, MetadataTableKind.PARTITIONS)) {
            assertThat(reads.getMetadataListing(session, kind))
                    .contains(new org.pangrova.connector.api.metadata.MetadataTableListing(kind));
            assertThatThrownBy(() -> reads.getMetadataTableHandle(session, base, kind))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("not qualified");
        }
        manifestGrant.set(MetadataTableKind.FILES);
        var files = reads.getMetadataTableHandle(session, base, MetadataTableKind.FILES);
        var historical = reads.bindRead(session, files.withTimeTravelSnapshot("1"));
        assertThat(historical.sourceIdentity()).isEqualTo(first.accepted().reference().readIdentity());
        assertThat(historical.snapshotId()).hasValue(1);
        assertThat(reads.getColumnHandles(session, files)).containsKeys("file_path", "record_count");
        assertThatThrownBy(() -> files.withTimeTravelSnapshot("3")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> reads.getMetadataTableHandle(session, base, MetadataTableKind.PARTITIONS))
                .isInstanceOf(ConnectorException.class);
        manifestGrant.set(MetadataTableKind.PARTITIONS);
        assertThatThrownBy(() -> reads.validateReadBinding(session, historical))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("not qualified");
        var partitions = reads.getMetadataTableHandle(session, base, MetadataTableKind.PARTITIONS);
        var partitionBinding = reads.bindRead(session, partitions.withTimeTravelSnapshot("1"));
        assertThat(partitionBinding.snapshotId()).hasValue(1);
        assertThat(partitionBinding.declaration().metadata().columns())
                .containsExactlyElementsOf(org.apache.paimon.table.system.PartitionsTable.TABLE_TYPE.getFieldNames());
        reads.validateReadBinding(session, partitionBinding);
        manifestGrant.set(null);
        assertThatThrownBy(() -> reads.getMetadataTableHandle(session, base, MetadataTableKind.SNAPSHOTS))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("not qualified");
        qualifiedHistory.set(true);
        onlyFirstPublished.set(true);
        var history = reads.getMetadataTableHandle(session, base, MetadataTableKind.SNAPSHOTS);
        onlyFirstPublished.set(false);
        assertThatThrownBy(() -> history.withTimeTravelSnapshot("2"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("time travel");
        var binding = reads.bindRead(session, history);
        var root = first.accepted().root();
        var identity = new org.pangrova.connector.api.metadata.table.TableIdentity("PAIMON",
                root.tableUuid().toString(), root.scope().tableRoot(), root.schemaFingerprint());
        assertThat(history.tableIdentity()).contains(identity);
        assertThat(binding.handle().tableIdentity()).contains(identity);
        assertThat(reads.getTableIdentity(session, history)).contains(identity);
        assertThat(reads.getTableReadMetadata(session, history)).isEqualTo(binding.declaration());
        assertThat(binding.state()).isEqualTo(ReadSnapshotState.METADATA);
        assertThat(binding.declaration().metadata().table()).isEqualTo(new SchemaTableName("db", "events$snapshots"));
        assertThat(reads.getColumnHandles(session, history)).containsKeys("snapshot_id", "schema_id", "commit_time");
        var source = reads.getBoundSplits(null, session, reads, binding,
                DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
        try {
            assertThat(source.getNextBatch(8)).singleElement().satisfies(split ->
                    assertThat(CanonicalConnectorSplit.from(split))
                            .isEqualTo(PaimonAcceptedSnapshot.metadataSplit(first, snapshotCatalog)));
            assertThat(source.isFinished()).isTrue();
        } finally {
            source.close();
        }
        qualifiedHistory.set(false);
        assertThatThrownBy(() -> reads.getBoundSplits(null, session, reads, binding,
                DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("not qualified");

        // Historical descriptors and the snapshot summary consume no additional storage authority.
        assertThat(opened.get()).isEqualTo(2);
        wrongReceipt.set(true);
        assertThatThrownBy(() -> reads.getTableStatistics(session, table.withTimeTravelSnapshot("1")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("selected publication");
        wrongKind.set(true);
        assertThatThrownBy(() -> reads.getTableStatistics(session, table))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("COMPACT");
        assertThat(permits.get()).isZero();
    }

    private static void verifyHistorySplits(ConnectorSession session, PaimonServingCatalog host,
            ConnectorQueryAuthority authority, Map<PaimonRetainedPublication, SnapshotPinOwner> pins,
            PaimonAcceptedRequest first,
            PaimonAcceptedRequest current, PaimonInitialSchema seed, SourceCatalogDeclaration catalog) {
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
        var upper = new PaimonServingCatalog.Selected(current.accepted(), seed, catalog);
        var scope = PaimonSnapshotHistoryQualification.source(upper);
        assertThat(scope).isEqualTo(PaimonAcceptedSnapshotReadContract.placementSource(
                PaimonAcceptedSnapshot.metadataSplit(first, catalog), "tenant"));
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var replacement = new WorkerExecutionIdentity(worker.admissionDomainId(), UUID.randomUUID().toString());
        var inventory = ActualNativeCatalogue.inventory();
        var qualification = new PaimonSnapshotHistoryQualification(
                Set.of(PaimonSnapshotHistoryQualification.cohort(scope, "native-worker", worker.admissionDomainId())),
                Sha256Digests.sha256Hex(inventory.toByteArray()));
        qualification.requireInventory(inventory);
        assertThat(qualification.supports(scope, "native-worker", worker, inventory)).isTrue();
        assertThat(qualification.supports(scope, "native-worker", replacement, inventory)).isTrue();
        for (var kind : List.of(MetadataTableKind.FILES, MetadataTableKind.PARTITIONS)) {
            var sibling = PaimonSnapshotHistoryQualification.source(upper, kind);
            assertThat(qualification.supports(sibling, "native-worker", worker, inventory)).isFalse();
        }
        assertThat(qualification.supports(scope, "another-worker", worker, inventory)).isFalse();
        assertThat(qualification.supports(scope, "native-worker", worker, inventory.toBuilder()
                .setNativeEngineVersion("different-release").build())).isFalse();

        var source = new PaimonSnapshotHistorySplitSource(session, host, key, upper, authority, pins::get,
                SplitPlanningBudget.standard());
        assertThat(source.isFinished()).isFalse();
        var firstSplit = CanonicalConnectorSplit.from(source.getNextBatch(1).get(0));
        assertThat(firstSplit).isEqualTo(PaimonAcceptedSnapshot.metadataSplit(first, catalog));
        assertThat(source.isFinished()).isFalse();
        var lastSplit = CanonicalConnectorSplit.from(source.getNextBatch(1).get(0));
        assertThat(lastSplit).isEqualTo(PaimonAcceptedSnapshot.metadataSplit(current, catalog));
        assertThat(source.isFinished()).isTrue();

        var original = new PaimonServingCatalog.Selected(first.accepted(), seed, catalog);
        var frozen = new PaimonSnapshotHistorySplitSource(session, host, key, original, authority, pins::get,
                SplitPlanningBudget.standard());
        assertThat(frozen.getNextBatch(2)).hasSize(1);
        assertThat(frozen.isFinished()).isTrue();

        var bytes = new SplitPlanningBudget.EncodedMetadataBudget(1);
        var limited = new PaimonSnapshotHistorySplitSource(session, host, key, upper, authority, pins::get,
                new SplitPlanningBudget(SplitPlanningBudget.standard().deadlineNanos(),
                        2, FileGranularity.WHOLE_OBJECT, bytes));
        assertThatThrownBy(() -> limited.getNextBatch(2)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("byte grant");
        assertThat(bytes.remainingBytes()).isEqualTo(1);
        assertThat(limited.isFinished()).isTrue();
    }

    private static void verifyNativeSnapshotDescriptor(PaimonAcceptedRequest request,
            SourceCatalogDeclaration declaration) {
        var publication = request.accepted();
        var split = PaimonAcceptedSnapshot.metadataSplit(request, declaration);
        var detail = split.getFileDetail().getSystemTable();
        var metadata = detail.getPaimonAcceptedSnapshot();
        var json = metadata.getSnapshotJson().toByteArray();
        assertThat(split.getSourceId()).isEqualTo("lake.db.events$snapshots");
        assertThat(split.getSourceSnapshot()).isEqualTo(publication.reference().readIdentity());
        assertThat(split.getOpaqueLocation()).isEqualTo("paimon-receipt:" + Sha256Digests.sha256Hex(json));
        assertThat(split.getLength()).isEqualTo(json.length);
        assertThat(detail.getObjectSha256().toByteArray()).isEqualTo(Sha256Digests.sha256().digest(json));
        assertThat(detail.getSnapshotId()).isEqualTo(publication.snapshot());
        assertThat(metadata.getPublicationRevision()).isEqualTo(publication.revision().toString());
        assertThat(metadata.getPublicationFingerprint()).isEqualTo(publication.fingerprint());
        var snapshot = org.apache.paimon.utils.JsonSerdeUtil.fromJson(
                metadata.getSnapshotJson().toStringUtf8(), Snapshot.class);
        assertThat(snapshot).isEqualTo(PaimonAcceptedSnapshot.require(request));
        assertThat(PaimonAcceptedSnapshot.metadataSplit(request, declaration)).isEqualTo(split);
    }

    private static void verifyStatistics(ObjectLocation location, PaimonSharedObjectFileIOTest.Owner fixture,
            PaimonRetainedPublication publication, PaimonSdkAppendFixture.Capture captured, long rows) throws Exception {
        var request = new PaimonAcceptedRequest(publication, captured.proposal(), PaimonAcceptedRequestKind.APPEND);
        var files = captured.receipts().stream().filter(receipt -> receipt.uri().endsWith(".parquet")).toList();
        long bytes = files.stream().mapToLong(CatalogObjectMembership.Receipt::bytes).sum();
        var receipts = captured.receipts();
        var declaration = new SourceCatalogDeclaration(publication.root().deployment(), "paimon",
                Map.of("type", "meta", "warehouse", "s3://bucket/root"), Set.of(publication.root().tenant()));
        var expected = new java.util.ArrayList<PaimonRetainedFileRead.Candidate>();
        var members = publication.sdkMembers(start -> receipts.subList(start, Math.min(start + 5, receipts.size())),
                () -> {});
        try (var scan = PaimonRetainedFileScan.openOrdered(request, members, location,
                () -> new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                observed -> assertThat(observed).isEqualTo(publication), () -> {})) {
            assertThat(members.hasNext()).isFalse();
            var selected = scan.readSelection();
            assertThat(selected.snapshotId()).hasValue(publication.snapshot());
            assertThat(selected.statistics()).isEqualTo(new TableStatistics(rows, bytes, files.size(), Map.of()));
            assertThat(scan.readSelection()).isSameAs(selected);
            scan.visitNativeCandidates(declaration, () -> {}, expected::addAll);
            var scalar = scan.scalarFiles(() -> {});
            assertThat(PaimonRetainedScalarIndex.delta(scalar, scalar).added()).isEmpty();
            var item = scalar.get(0);
            assertThatThrownBy(() -> PaimonRetainedScalarIndex.delta(List.of(item, item), scalar))
                    .hasMessageContaining("Duplicate Paimon scalar path in the original inventory");
            assertThatThrownBy(() -> PaimonRetainedScalarIndex.delta(scalar, List.of(item, item)))
                    .hasMessageContaining("Duplicate Paimon scalar path in the target inventory");
            var file = item.file();
            var inflated = new org.pangrova.connector.api.index.SnapshotDataFile(
                    file.path(), file.rowCount() + 1, file.sizeBytes(), file.format());
            var inconsistent = new PaimonRetainedFileScan.ScalarFile(inflated, item.split(), item.original());
            assertThatThrownBy(() -> PaimonRetainedScalarIndex.delta(scalar, List.of(inconsistent)))
                    .hasMessageContaining("Physical statistics changed");
            var original = item.original();
            var rev = original.revision();
            var changed = new org.pangrova.common.file.ExactObjectRevision(rev.provider(), rev.scopeSha256(),
                    rev.objectKey(), "different-version", rev.sizeBytes());
            var replacement = new PaimonRetainedObjects.Member(original.namespace(), changed, original.sha256());
            var rebound = new PaimonRetainedFileScan.ScalarFile(item.file(), item.split(), replacement);
            assertThatThrownBy(() -> PaimonRetainedScalarIndex.delta(scalar, List.of(rebound)))
                    .hasMessageContaining("another immutable data revision");
        }
        var original = publication.sdkMembers(
                start -> receipts.subList(start, Math.min(start + 5, receipts.size())), () -> {});
        var pointReads = new AtomicInteger();
        var index = receipts.stream().collect(java.util.stream.Collectors.toMap(
                CatalogObjectMembership.Receipt::uri, java.util.function.Function.identity()));
        try (var scan = PaimonRetainedFileScan.openPaged(request, original, key -> {
            assertThat(original.hasNext()).isFalse();
            pointReads.incrementAndGet();
            return Optional.ofNullable(index.get(key));
        }, location, () -> new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                observed -> assertThat(observed).isEqualTo(publication), () -> {})) {
            assertThat(scan.readSelection().statistics())
                    .isEqualTo(new TableStatistics(rows, bytes, files.size(), Map.of()));
            assertThat(pointReads.get()).isPositive();
            var actual = new java.util.ArrayList<PaimonRetainedFileRead.Candidate>();
            scan.visitNativeCandidates(declaration, () -> {}, actual::addAll);
            assertThat(actual).containsExactlyElementsOf(expected);
        }
        var reordered = new java.util.ArrayList<>(receipts);
        java.util.Collections.swap(reordered, 4, 5);
        var mismatched = publication.sdkMembers(
                start -> reordered.subList(start, Math.min(start + 5, reordered.size())), () -> {});
        assertThatThrownBy(() -> PaimonRetainedFileScan.openOrdered(request, mismatched, location, () -> {
            throw new AssertionError("Invalid catalog order opened the SDK provider");
        }, observed -> assertThat(observed).isEqualTo(publication), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void verifyFixedPlanPages(Callable<PaimonRetainedCompactionSession> open,
            List<CatalogObjectMembership.Receipt> original, CompactionPlan.Budget planBudget,
            PaimonSharedObjectFileIOTest.Owner fixture, int expectedPages) throws Exception {
        var visited = new HashSet<String>();
        var callbacks = new AtomicInteger();
        Runnable checkpoint = callbacks::incrementAndGet;
        CompactionPlanPage first;
        try (var session = open.call()) {
            var plan = session.plan(planBudget, () -> {});
            first = session.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            var page = first;
            int pages = 0;
            while (true) {
                assertThat(page.groups()).hasSize(4);
                int beforeRanges = fixture.store.ranges.size();
                callbacks.set(0);
                for (var group : page.groups()) {
                    var selected = session.retainedInputs(page, group, checkpoint);
                    assertThat(selected).hasSize(2);
                    assertThat(selected.stream().mapToLong(receipt -> receipt.revision().sizeBytes()).sum())
                            .isEqualTo(group.inputBytes());
                    for (var receipt : selected) assertThat(visited.add(receipt.uri())).isTrue();
                }
                // The exact selected objects still receive their ordinary checks, but
                // each lookup must not serialize all four groups again.
                assertThat(callbacks.get()).isLessThan(4 * 12);
                assertThat(fixture.store.ranges).hasSize(beforeRanges);
                assertThat(session.nextPage(page.cursor(), () -> {})).isEqualTo(page);
                pages++;
                if (page.next().isEmpty()) break;
                page = session.nextPage(page.next().orElseThrow(), () -> {});
            }
            assertThat(pages).isEqualTo(expectedPages);
            callbacks.set(0);
            assertThat(session.nextPage(first.cursor(), checkpoint)).isEqualTo(first);
            // The first page was evicted when subsequent pages were traversed.
            assertThat(callbacks.get()).isGreaterThan(8);
        }
        assertThat(visited).containsExactlyInAnyOrderElementsOf(original.stream()
                .filter(receipt -> receipt.uri().endsWith(".parquet")).map(CatalogObjectMembership.Receipt::uri).toList());
        assertThat(visited).hasSize(8 * expectedPages);
        try (var reopened = open.call()) {
            assertThat(reopened.nextPage(first.cursor(), () -> {})).isEqualTo(first);
        }
    }

}
