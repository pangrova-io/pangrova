package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

class PaimonStagedFileIOTest {
    @TempDir java.nio.file.Path scratch;

    @Test
    void catalogExecutionEnvironmentCannotSerializeItsBoundAuthority() throws Exception {
        var environment = PaimonCatalogAppendSession.environment(null, null);
        try (var bytes = new java.io.ByteArrayOutputStream(); var out = new java.io.ObjectOutputStream(bytes)) {
            assertThatThrownBy(() -> out.writeObject(environment))
                    .isInstanceOf(java.io.NotSerializableException.class)
                    .hasMessageContaining("current execution");
        }
    }

    @Test
    void actualOfficialSdkFileStoreWriterUsesReservedSharedIoForSuccessiveAppends() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local, new Path(scratch.resolve("local").toString()))) {
            var original = PaimonAppendManifestClosureTest.table(catalog);
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                writeTwoGenerations(catalog, original, provider);
            }
        }
    }

    private void writeTwoGenerations(FileSystemCatalog catalog, FileStoreTable schema, StorageType provider)
            throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
        var location = ObjectLocation.forRoot(profile.name(), provider, uri, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, 0,
                PaimonTableIdentity.schemaFingerprint(schema.schema()));
        var head = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 0);
        var first = append(catalog, schema, location, fixture, root, head, Optional.empty(), Optional.empty(), 101L);
        var next = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 1);
        var published = new PaimonRetainedPublication(root, next.revision(), 1, first.proposal().fingerprint(),
                first.proposal().requestDigest(), first.proposal().membershipDigest(), first.receipts().size());
        // Every mutable current key is replaced with the same byte count, including the prior manifests.
        for (var entry : fixture.store.current.entrySet()) {
            fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(), new byte[(int) entry.getValue().size()]);
        }
        var second = append(catalog, schema, location, fixture, root, next,
                Optional.of(new PaimonAcceptedRequest(published, first.proposal(), PaimonAcceptedRequestKind.APPEND)),
                Optional.of(first.acceptedInventory(root.scope())), 202L);
        verifyStageOutputDelta(location, fixture, root, next, published, first);
        var previousData = first.receipts().stream().filter(r -> r.uri().endsWith(".parquet")).toList();
        var currentData = second.receipts().stream().filter(r -> r.uri().endsWith(".parquet")).toList();
        assertThat(previousData).hasSize(1);
        assertThat(currentData).hasSize(2).containsAll(previousData);
        // Scan both accepted generations through the SDK's real manifest/parquet readers while current objects lie.
        var finalHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 2);
        var latest = new PaimonRetainedPublication(root, finalHead.revision(), 2, second.proposal().fingerprint(),
                second.proposal().requestDigest(), second.proposal().membershipDigest(), second.receipts().size());
        for (var entry : fixture.store.current.entrySet()) {
            fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(), new byte[(int) entry.getValue().size()]);
        }
        assertThat(readAccepted(schema, location, fixture, root, next, published, first)).containsExactly(101L);
        assertThat(readAccepted(schema, location, fixture, root, finalHead, latest, second))
                .containsExactlyInAnyOrder(101L, 202L);
        assertThat(fixture.store.heads).isZero();
        assertThat(fixture.store.lists).isZero();
        assertThat(fixture.store.createCalls).isZero();
        assertThat(fixture.store.reservedPuts).isGreaterThan(0);
    }

    private void verifyStageOutputDelta(ObjectLocation location, PaimonSharedObjectFileIOTest.Owner fixture,
            PaimonRetainedPublication.Root root, PaimonSnapshotCommitPolicy.Head head,
            PaimonRetainedPublication published, PaimonSdkAppendFixture.Capture first) throws Exception {
        var accepted = new PaimonAcceptedRequest(published, first.proposal(), PaimonAcceptedRequestKind.APPEND);
        var parent = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(), Optional.of(accepted));
        var previous = first.acceptedInventory(root.scope());
        var plan = new PaimonStagedObject.Plan(root, head.revision(), head.snapshotId(), "7".repeat(64));
        var journal = new PaimonSharedObjectFileIOTest.StageJournal();
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.of(previous), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 1024, 4096)) {
            var output = new Path(root.scope().tableRoot() + "/manifest/delta-output");
            try (var writer = io.newOutputStream(output, false)) {
                writer.write(7);
            }
            var delta = io.freezeStageOutputs(root.scope());
            assertThat(delta).containsOnlyKeys(output.toString());
            var full = io.freezeStagedMembers().members();
            assertThat(full).hasSize(previous.members().size() + 1).containsAllEntriesOf(previous.members())
                    .containsAllEntriesOf(delta);
        }
    }

    private static List<Long> readAccepted(FileStoreTable schema, ObjectLocation location,
            PaimonSharedObjectFileIOTest.Owner fixture, PaimonRetainedPublication.Root root,
            PaimonSnapshotCommitPolicy.Head head, PaimonRetainedPublication receipt,
            PaimonSdkAppendFixture.Capture captured) throws Exception {
        var loader = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(),
                Optional.of(new PaimonAcceptedRequest(receipt, captured.proposal(), PaimonAcceptedRequestKind.APPEND)));
        try (var io = PaimonSharedObjectFileIO.published(root.scope().tableRoot(), location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                captured.acceptedInventory(root.scope()), loader)) {
            var env = PaimonCatalogAppendSession.environment(loader, null);
            var remote = FileStoreTableFactory.create(io, new Path(root.scope().tableRoot()), schema.schema(), env);
            var builder = remote.newReadBuilder();
            var scan = builder.newScan().plan();
            var result = new java.util.ArrayList<Long>();
            try (var rows = builder.newRead().createReader(scan).toCloseableIterator()) {
                while (rows.hasNext()) result.add(rows.next().getLong(0));
            }
            return result;
        }
    }

    @Test
    void recordedCompactionPlansReopenExactAcceptedSdkInputWithoutPhysicalWriteAuthority() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local, new Path(scratch.resolve("local-plan").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "2").option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var schema = (FileStoreTable) catalog.getTable(id);
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
                var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
                String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
                var location = ObjectLocation.forRoot(
                        ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                        provider, uri, profile.endpoint(), profile.region(), profile.credentials(), profile.options());
                var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri);
                var deploy = new SourceCatalogDeployment("lake", "installed", 1);
                var root = new PaimonRetainedPublication.Root(deploy, "tenant", UUID.randomUUID(), "main",
                        "db", "events", scope, 0, PaimonTableIdentity.schemaFingerprint(schema.schema()));
                var head = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                        scope.namespaceId(), UUID.randomUUID(), 0);
                var first = append(catalog, schema, location, fixture, root, head, Optional.empty(), Optional.empty(), 1L);
                var next = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                        scope.namespaceId(), UUID.randomUUID(), 1);
                var firstPublished = new PaimonRetainedPublication(root, next.revision(), 1,
                        first.proposal().fingerprint(), first.proposal().requestDigest(), first.proposal().membershipDigest(),
                        first.receipts().size());
                var second = append(catalog, schema, location, fixture, root, next,
                        Optional.of(new PaimonAcceptedRequest(firstPublished, first.proposal(),
                                PaimonAcceptedRequestKind.APPEND)), Optional.of(first.acceptedInventory(scope)), 2L);
                var published = new PaimonRetainedPublication(root, UUID.randomUUID(), 2,
                        second.proposal().fingerprint(), second.proposal().requestDigest(),
                        second.proposal().membershipDigest(), second.receipts().size());
                var accepted = new PaimonAcceptedRequest(published, second.proposal(), PaimonAcceptedRequestKind.APPEND);
                requireIndependentReaderCapability(accepted, second, location, provider);
                var run = new ConnectorMaintenanceRun(UUID.randomUUID(),
                        UUID.randomUUID(), "leader", 1,
                        PaimonCompactionAuthority.version(published).token());
                String json = org.apache.paimon.utils.JsonSerdeUtil.toJson(schema.schema());
                var seed = new PaimonInitialSchema(root.schemaFingerprint(),
                        uri + "/schema/schema-0", json, Sha256Digests.sha256Hex(json));
                var admission = new PaimonCompactionAuthority.Admission(
                        new SourceTableKey(root.tenant(),
                                new SchemaTableName("db", "events")),
                        "maintainer", run, accepted, seed,
                        new SourceCatalogDeclaration(deploy, "paimon",
                                Map.of("metastore", "pangrova"), Set.of(root.tenant())));
                var recorded = new PaimonCompactionAuthority.Recorded(admission,
                        Instant.now());
                var authority = new OriginalCompactionOwner(recorded, second.receipts());
                int putsBefore = fixture.store.reservedPuts;
                // Current-key metadata and underlying data bytes belong to unrelated revisions.
                for (var entry : fixture.store.current.entrySet()) {
                    fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(),
                            new byte[(int) entry.getValue().size()]);
                }
                var groupBudget = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
                var schemaBudget = new PaimonManifestClosure.Budget(16_000_000, 32, 200, 200, 200_000);
                var planBudget = new CompactionPlan.Budget(
                        1, 1_000_000, 16, 16_000_000, 1_000_000_000L, 8, 16_000_000);
                try (var planning = PaimonRetainedCompactionPlanning.open(authority, recorded, location,
                        () -> new PaimonSharedObjectFileIOTest.Owner(provider, fixture.store),
                        groupBudget, schemaBudget, () -> {})) {
                    var plan = planning.plan(planBudget, () -> {});
                    assertThat(plan.source().token()).isEqualTo(run.versionBefore());
                    assertThat(plan.table().formatTableUuid()).isEqualTo(root.tableUuid().toString());
                    var cursor = CompactionPlanPage.Cursor.start(plan);
                    var page = planning.nextPage(cursor, () -> {});
                    int plannedRanges = fixture.store.ranges.size();
                    assertThat(planning.nextPage(cursor, () -> {})).isEqualTo(page);
                    assertThat(fixture.store.ranges).hasSize(plannedRanges);
                    assertThat(page.groups()).singleElement().extracting(CompactionPlan.Group::inputFiles).isEqualTo(2);
                    assertThat(page.next()).isEmpty();
                    var exactInputs = planning.retainedInputs(page, page.groups().get(0), () -> {});
                    assertThat(exactInputs).hasSize(4);
                    assertThat(page.groups().get(0).inputBytes())
                            .isEqualTo(exactInputs.stream().mapToLong(receipt -> receipt.revision().sizeBytes()).sum());
                    assertThat(exactInputs.stream().filter(receipt -> receipt.uri().endsWith(
                            DataFilePathFactory.INDEX_PATH_SUFFIX))).hasSize(2);
                    assertThat(exactInputs.stream().map(receipt -> receipt.toMembershipReceipt(scope)).toList())
                            .containsExactlyInAnyOrderElementsOf(second.receipts().stream().filter(row ->
                                    row.uri().endsWith(".parquet") || row.uri().endsWith(
                                            DataFilePathFactory.INDEX_PATH_SUFFIX)).toList());
                    var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
                    var stageOwner = new OriginalStageReservations(authority, recorded, attempt);
                    var output = planning.stage(page, attempt, stageOwner, scratch,
                            scratch.resolve("compact-spill"), 16_000_000, 128_000_000, () -> {});
                    assertThat(output.receipt().identity()).isEqualTo(attempt.identity());
                    assertThat(output.receipt().outputFiles()).isOne();
                    assertThat(output.outputs()).hasSize(2);
                    assertThat(output.outputs().stream().filter(r -> r.uri().endsWith(
                            DataFilePathFactory.INDEX_PATH_SUFFIX))).hasSize(1);
                    assertThat(output.outputs().stream().mapToLong(r -> r.revision().sizeBytes()).sum())
                            .isEqualTo(output.receipt().outputBytes());
                    assertThat(output.outputs().stream().map(CatalogObjectMembership.ExactReceipt::uri).toList())
                            .doesNotContainAnyElementsOf(second.receipts().stream()
                                    .map(CatalogObjectMembership.Receipt::uri).toList());
                    assertThat(stageOwner.sealed).isEqualTo(output.receipt());
                    int actualPuts = fixture.store.reservedPuts;
                    assertThat(actualPuts).isEqualTo(putsBefore + 2);
                    assertThatThrownBy(() -> planning.stage(page, attempt, stageOwner, scratch,
                            scratch.resolve("compact-spill"), 16_000_000, 128_000_000, () -> {}))
                            .hasMessageContaining("already started");
                    assertThat(fixture.store.reservedPuts).isEqualTo(actualPuts);
                    // The fixture owns preparation; the real SDK builds and commits exact manifests.
                    var prepared = new OriginalPreparation(authority, recorded, page, attempt, stageOwner);
                    var acceptedCompact = planning.publish(plan, prepared, scratch, 16_000_000, 128_000_000, () -> {});
                    assertThat(acceptedCompact.snapshot()).isEqualTo(published.snapshot() + 1);
                    assertThat(acceptedCompact.fingerprint()).isEqualTo(recorded.admission().fingerprint());
                    assertThat(prepared.members).isNotNull();
                    assertThat(prepared.members.stream().filter(r -> r.uri().endsWith(".parquet"))).hasSize(1);
                    assertThat(prepared.members.stream().filter(r -> r.uri().endsWith(
                            DataFilePathFactory.INDEX_PATH_SUFFIX))).hasSize(1);
                    new PaimonSdkCatalogFormat().verifyCompactionProposal(recorded, prepared.proposal);
                    var compactRequest = new PaimonAcceptedRequest(acceptedCompact, prepared.proposal,
                            PaimonAcceptedRequestKind.COMPACT);
                    // The SDK reads the accepted COMPACT generation despite later provider-key revisions.
                    for (var entry : fixture.store.current.entrySet()) {
                        fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(),
                                new byte[(int) entry.getValue().size()]);
                    }
                    assertThat(readAcceptedRows(compactRequest, prepared.members, location, provider,
                            fixture.store, root, schema.schema())).containsExactlyInAnyOrder(1L, 2L);
                    int afterPublication = fixture.store.reservedPuts;
                    int publishedAttempts = prepared.publishAttempts;
                    assertThatThrownBy(() -> planning.publish(plan, prepared, scratch, 16_000_000, 128_000_000,
                            () -> {
                                if (prepared.readRetainedProposal) {
                                    throw new IllegalStateException("Compaction owner stopped during recovery");
                                }
                            })).hasMessageContaining("stopped during recovery");
                    assertThat(prepared.publishAttempts).isEqualTo(publishedAttempts);
                    assertThat(prepared.proposal).isEqualTo(compactRequest.original());
                    assertThat(fixture.store.reservedPuts).isEqualTo(afterPublication);
                    assertThat(planning.publish(plan, prepared, scratch, 16_000_000, 128_000_000, () -> {}))
                            .isEqualTo(acceptedCompact);
                    assertThat(fixture.store.reservedPuts).isEqualTo(afterPublication);
                    assertUnjoinedStageRetainsOwner(authority, recorded, location, provider, fixture.store,
                            groupBudget, schemaBudget, planBudget);
                    assertPartialOpenRetainsProvider(authority, recorded, location, provider, fixture.store, groupBudget);
                    authority.active = false;
                    assertThatThrownBy(() -> planning.nextPage(cursor, () -> {}))
                            .hasMessageContaining("Original maintenance lease");
                }
                assertThat(fixture.store.heads).isZero();
                assertThat(fixture.store.lists).isZero();
                assertThat(fixture.store.reservedPuts).isGreaterThan(putsBefore + 2);
                assertThat(authority.membersOpened).isPositive();
            }
        }
    }

    private static void requireIndependentReaderCapability(PaimonAcceptedRequest accepted,
            PaimonSdkAppendFixture.Capture capture, ObjectLocation location, StorageType provider) {
        // The SDK writer used a qualified provider. A separately opened reader can expose
        // the same SPI methods and provider type without declaring historical-read support.
        var denied = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        denied.store.exactReads = false;
        var meter = new PaimonStageReadBudget(1024);
        assertThatThrownBy(() -> PaimonCatalogAppendSession.openManifestMetadata(accepted,
                capture.receipts().iterator(), location, () -> denied, meter, () -> {}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires exact version reads");
        assertThat(denied.closes()).isOne();
        assertThat(meter.charged()).isZero();
        assertThat(denied.store.heads).isZero();
        assertThat(denied.store.lists).isZero();
        assertThat(denied.store.exactStats()).isZero();
        assertThat(denied.store.ranges).isEmpty();

        // Direct inventory views use the same gate. Ownership transfers only on success.
        var direct = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        direct.store.exactReads = false;
        var scope = accepted.accepted().root().scope();
        try (direct) {
            assertThatThrownBy(() -> PaimonSharedObjectFileIO.retained(scope.tableRoot(), location,
                    direct, capture.acceptedInventory(scope)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("requires exact version reads");
            assertThat(direct.closes()).isZero();
        }
        assertThat(direct.closes()).isOne();
    }

    private void assertUnjoinedStageRetainsOwner(OriginalCompactionOwner authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location, StorageType provider,
            PaimonSharedObjectFileIOTest.Store store, PaimonCompactionGroupBudget groupBudget,
            PaimonManifestClosure.Budget schemaBudget, CompactionPlan.Budget planBudget) throws Exception {
        var parentCloses = new java.util.concurrent.atomic.AtomicInteger();
        var physicalCloses = new java.util.concurrent.atomic.AtomicInteger();
        var openings = new java.util.concurrent.atomic.AtomicInteger();
        var planning = PaimonRetainedCompactionPlanning.open(authority, recorded, location, () -> {
            boolean parent = openings.incrementAndGet() == 1;
            return new org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return provider; }
                @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                        org.pangrova.filesystem.api.profile.StorageProfile profile) {
                    return store;
                }
                @Override
                public void close() {
                    if (parent) parentCloses.incrementAndGet();
                    else {
                        physicalCloses.incrementAndGet();
                        throw new IllegalStateException("Original fixture provider retirement pending");
                    }
                }
            };
        }, groupBudget, schemaBudget, () -> {});
        var plan = planning.plan(planBudget, () -> {});
        var page = planning.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
        var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
        var reservations = new OriginalStageReservations(authority, recorded, attempt);
        assertThatThrownBy(() -> planning.stage(page, attempt, reservations, scratch,
                scratch.resolve("pending-spill"), 16_000_000, 128_000_000, () -> {}))
                .hasMessageContaining("provider retirement failed");
        // Neither a failed stage nor its close can erase the original failed sub-owner.
        assertThat(reservations.sealed).isNull();
        assertThatThrownBy(planning::close).hasMessageContaining("provider retirement failed");
        assertThatThrownBy(planning::close).hasMessageContaining("provider retirement failed");
        assertThat(parentCloses).hasValue(0);
        assertThat(physicalCloses).hasValue(1);
    }

    private static void assertPartialOpenRetainsProvider(OriginalCompactionOwner authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location, StorageType provider,
            PaimonSharedObjectFileIOTest.Store store, PaimonCompactionGroupBudget groupBudget) throws Exception {
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var partial = new PaimonRetainedCompactionPlanning.Opening();
        // A deliberately small, valid decoding budget stops ordinary schema
        // acquisition after the original exact provider has been opened.
        var tooSmall = new PaimonManifestClosure.Budget(1, 2, 100, 100, 200_000);
        assertThatThrownBy(() -> partial.open(authority, recorded, location,
                () -> new org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider() {
                    @Override public StorageType storageType() { return provider; }
                    @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                            org.pangrova.filesystem.api.profile.StorageProfile profile) {
                        return store;
                    }
                    @Override public void close() {
                        closes.incrementAndGet();
                        throw new IllegalStateException("Fixture metadata owner retirement pending");
                    }
                }, groupBudget, tooSmall, () -> {})).hasMessageContaining("schema exceeds its decoding budget");
        assertThatThrownBy(partial::close).hasMessageContaining("provider retirement failed");
        assertThatThrownBy(partial::close).hasMessageContaining("provider retirement failed");
        assertThat(closes).hasValue(1);
        assertFailedFileOpenKeepsOneOwner(authority, recorded, location, provider, groupBudget);
    }

    private static void assertFailedFileOpenKeepsOneOwner(OriginalCompactionOwner authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location, StorageType provider,
            PaimonCompactionGroupBudget groupBudget) throws Exception {
        var setup = new UnavailableProvider(provider, true);
        var opening = new PaimonRetainedCompactionPlanning.Opening();
        var schemaBudget = PaimonManifestClosure.Budget.maximum();
        assertThatThrownBy(() -> opening.open(authority, recorded, location, () -> setup,
                groupBudget, schemaBudget, () -> {})).isSameAs(setup.unavailable);
        assertThat(setup.closeCalls).isZero(); // FileIO never received ownership.
        assertThatThrownBy(opening::close).isSameAs(setup.closePending);
        opening.close();
        opening.close();
        assertThat(setup.closeCalls).isEqualTo(2); // Retry only the unconfirmed close.
        var coordinatorSetup = new UnavailableProvider(provider, false);
        assertThatThrownBy(() -> PaimonRetainedCompactionPlanning.open(authority, recorded, location,
                () -> coordinatorSetup, groupBudget, schemaBudget, () -> {})).isSameAs(coordinatorSetup.unavailable);
        assertThat(coordinatorSetup.closeCalls).isOne();
        var ordinary = new UnavailableProvider(provider, true);
        assertThatThrownBy(() -> PaimonCatalogAppendSession.openAccepted(recorded.admission().source(),
                authority.members.iterator(), location, () -> ordinary)).isSameAs(ordinary.unavailable);
        assertThat(ordinary.unavailable.getSuppressed()).containsExactly(ordinary.closePending);
        assertThat(ordinary.closeCalls).isOne();
    }

    private static final class UnavailableProvider implements ObjectStoreAccessorProvider {
        private final StorageType provider;
        private final boolean retryClose;
        private final IllegalStateException unavailable = new IllegalStateException("SDK storage setup is unavailable");
        private final IllegalStateException closePending = new IllegalStateException("Storage owner close pending");
        private int closeCalls;

        UnavailableProvider(StorageType provider, boolean retryClose) {
            this.provider = provider;
            this.retryClose = retryClose;
        }

        @Override public StorageType storageType() { return provider; }
        @Override public ObjectStoreAccessor accessor(StorageProfile ignored) { throw unavailable; }
        @Override public void close() {
            if (++closeCalls == 1 && retryClose) throw closePending;
        }
    }

    private static List<Long> readAcceptedRows(PaimonAcceptedRequest request,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, StorageType provider,
            PaimonSharedObjectFileIOTest.Store store, PaimonRetainedPublication.Root root, TableSchema schema)
            throws Exception {
        var values = new java.util.ArrayList<Long>();
        try (var selected = PaimonCatalogAppendSession.openAccepted(request, members.iterator(), location,
                () -> new PaimonSharedObjectFileIOTest.Owner(provider, store))) {
            var remote = FileStoreTableFactory.create(selected.io(), new Path(root.scope().tableRoot()),
                    schema, PaimonCatalogAppendSession.environment(selected.loader(), null));
            var read = remote.newReadBuilder();
            try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) values.add(rows.next().getLong(0));
            }
        }
        return values;
    }

    /** Fixture for the still-independent Worker-owned durable session port, not a production JDBC grant. */
    private static final class OriginalStageReservations implements PaimonCompactionAuthority.StageReservations {
        private final OriginalCompactionOwner owner;
        private final PaimonCompactionAuthority.Recorded recorded;
        private final CompactionStage.Attempt attempt;
        private final PaimonSharedObjectFileIOTest.StageJournal slots = new PaimonSharedObjectFileIOTest.StageJournal();
        private final java.util.Map<String, CatalogObjectMembership.ExactReceipt> verified = new java.util.HashMap<>();
        private final java.util.Map<java.util.UUID, PaimonCompactionAuthority.CompletedObject> originalSlots = new java.util.HashMap<>();
        private boolean started;
        private CompactionStage.Receipt sealed;

        OriginalStageReservations(OriginalCompactionOwner owner, PaimonCompactionAuthority.Recorded recorded,
                CompactionStage.Attempt attempt) {
            this.owner = owner;
            this.recorded = recorded;
            this.attempt = attempt;
        }

        @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }

        @Override public CompactionStage.Attempt attempt() { return attempt; }

        @Override public void requireActive() {
            var admission = recorded.admission();
            owner.reopenRecorded(admission.key(), admission.principal(), admission.run());
        }

        @Override public java.util.List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
            requireActive();
            return owner.originalMembers(recorded, start, limit);
        }

        @Override public Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
            return owner.originalMember(recorded, uri);
        }

        @Override public void beginStage() {
            requireActive();
            if (started) throw new IllegalStateException("Original Worker stage already started");
            started = true;
        }

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String digest) {
            requireActive();
            assertThat(started).isTrue();
            assertThat(sealed).isNull();
            assertThat(plan.fingerprint()).isEqualTo(recorded.admission().fingerprint());
            return slots.reserve(plan, uri, bytes, digest);
        }

        @Override public void start(PaimonStagedObject slot) {
            requireActive();
            slots.start(slot);
        }

        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            requireActive();
            slots.acknowledge(slot, revision);
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            requireActive();
            return slots.observed(slot);
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision,
                String digest) {
            requireActive();
            var receipt = slots.confirm(slot, revision, digest);
            var exact = new CatalogObjectMembership.ExactReceipt(slot.uri(), revision, digest);
            verified.put(slot.uri(), exact);
            originalSlots.put(slot.reservation(), new PaimonCompactionAuthority.CompletedObject(slot, exact));
            return receipt;
        }

        @Override public void sealOutputs(CompactionStage.Receipt receipt,
                PaimonStageOutputCommitment outputs) {
            requireActive();
            assertThat(started).isTrue();
            assertThat(sealed).isNull();
            assertThat(receipt.identity()).isEqualTo(attempt.identity());
            assertThat(outputs).isEqualTo(PaimonStageOutputCommitment.selected(
                    recorded.admission().publication().root().scope(), verified.values()));
            sealed = receipt;
        }
    }

    /** Connector fixture only: independent host completion/acceptance is not a real Worker drain or JDBC publication. */
    private static final class OriginalPreparation implements PaimonCompactionAuthority.Preparation {
        private final OriginalCompactionOwner owner;
        private final PaimonCompactionAuthority.Recorded recorded;
        private final CompactionPlanPage page;
        private final CompactionStage.Attempt attempt;
        private final OriginalStageReservations staged;
        private final PaimonSharedObjectFileIOTest.StageJournal metadata = new PaimonSharedObjectFileIOTest.StageJournal();
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> members;
        private PaimonRetainedPublication accepted;
        private boolean started;
        private boolean readRetainedProposal;
        private int publishAttempts;

        OriginalPreparation(OriginalCompactionOwner owner, PaimonCompactionAuthority.Recorded recorded,
                CompactionPlanPage page, CompactionStage.Attempt attempt, OriginalStageReservations staged) {
            this.owner = owner;
            this.recorded = recorded;
            this.page = page;
            this.attempt = attempt;
            this.staged = staged;
        }

        @Override public PaimonCompactionAuthority.CompletedStages completed() {
            return new PaimonCompactionAuthority.CompletedStages() {
                @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }
                @Override public void requireActive() {
                    var admission = recorded.admission();
                    owner.reopenRecorded(admission.key(), admission.principal(), admission.run());
                }
                @Override public PaimonCompactionAuthority.CompletedPage page(CompactionPlanPage expected) {
                    assertThat(expected).isEqualTo(page);
                    return new PaimonCompactionAuthority.CompletedPage(page, List.of(attempt), List.of(staged.sealed));
                }
                @Override public List<PaimonCompactionAuthority.CompletedObject> outputs(CompactionStage.Attempt a,
                        CompactionStage.Receipt receipt) {
                    assertThat(a).isEqualTo(attempt);
                    assertThat(receipt).isEqualTo(staged.sealed);
                    return List.copyOf(staged.originalSlots.values());
                }
            };
        }

        @Override public Optional<PaimonCatalogProposal> restore() {
            readRetainedProposal = proposal != null;
            return Optional.ofNullable(proposal);
        }
        @Override public void begin() {
            assertThat(started).isFalse();
            started = true;
        }
        @Override public void retain(PaimonCatalogProposal value, List<CatalogObjectMembership.Receipt> rows) {
            assertThat(started).isTrue();
            assertThat(proposal).isNull();
            proposal = value;
            members = List.copyOf(rows);
        }
        @Override public PaimonRetainedPublication publish(PaimonCatalogProposal value) {
            assertThat(value).isEqualTo(proposal);
            publishAttempts++;
            if (accepted == null) {
                var source = recorded.admission().publication();
                accepted = new PaimonRetainedPublication(source.root(), UUID.randomUUID(), source.snapshot() + 1,
                        proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), members.size());
            }
            return accepted;
        }
        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String digest) {
            assertThat(started).isTrue();
            assertThat(uri).contains("/manifest/");
            return metadata.reserve(plan, uri, bytes, digest);
        }
        @Override public void start(PaimonStagedObject slot) { metadata.start(slot); }
        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            metadata.acknowledge(slot, revision);
        }
        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            if (staged.originalSlots.containsKey(slot.reservation())) {
                return staged.originalSlots.get(slot.reservation()).receipt().revision();
            }
            return metadata.observed(slot);
        }
        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision,
                String digest) {
            if (staged.originalSlots.containsKey(slot.reservation())) {
                return slot.verified(revision, digest);
            }
            return metadata.confirm(slot, revision, digest);
        }
    }

    static final class OriginalCompactionOwner
            implements PaimonCompactionAuthority {
        private final Recorded original;
        private final List<CatalogObjectMembership.Receipt> members;
        private boolean active = true;
        private int membersOpened;
        private int memberLookups;

        int memberLookups() { return memberLookups; }

        OriginalCompactionOwner(Recorded original, List<CatalogObjectMembership.Receipt> members) {
            this.original = original;
            this.members = List.copyOf(members);
        }

        @Override public Admission inspect(SourceTableKey key, String principal,
                ConnectorMaintenanceRun run) {
            return reopenRecorded(key, principal, run).admission();
        }
        @Override public Admission reopen(SourceTableKey key, String principal,
                ConnectorMaintenanceRun run) {
            return inspect(key, principal, run);
        }
        @Override public Recorded admit(SourceTableKey key, String principal,
                ConnectorMaintenanceRun run) {
            return reopenRecorded(key, principal, run);
        }
        @Override public Recorded reopenRecorded(SourceTableKey key, String principal,
                ConnectorMaintenanceRun run) {
            if (!active || !original.admission().run().equals(run) || !original.admission().key().equals(key)
                    || !original.admission().principal().equals(principal)) {
                throw new IllegalStateException("Original maintenance lease is no longer active");
            }
            return original;
        }
        @Override public List<CatalogObjectMembership.Receipt> originalMembers(Recorded owner, long start, int limit) {
            if (!active || !original.equals(owner)) {
                throw new IllegalStateException("Original maintenance lease is no longer active");
            }
            membersOpened++;
            int first = Math.toIntExact(start);
            return members.subList(first, Math.min(members.size(), first + limit));
        }

        @Override public Optional<CatalogObjectMembership.Receipt> originalMember(Recorded owner, String uri) {
            if (!active || !original.equals(owner)) {
                throw new IllegalStateException("Original maintenance lease is no longer active");
            }
            memberLookups++;
            return members.stream().filter(row -> row.uri().equals(uri)).findFirst();
        }
    }

    @Test
    void sdkIndexOpenHintCreatesOnlyTheExactActiveDataDraftSidecar() throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
            var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
            String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
            var location = ObjectLocation.forRoot(profile.name(), provider, uri, profile.endpoint(),
                    profile.region(), profile.credentials(), profile.options());
            var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                    "tenant", UUID.randomUUID(), "main", "db", "events",
                    new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), 0, "1".repeat(64));
            var genesis = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                    root.scope().namespaceId(), UUID.randomUUID(), 0);
            var parent = PaimonOriginalAppendParent.from(genesis, root, root.schemaFingerprint(), Optional.empty());
            var plan = new PaimonStagedObject.Plan(root, genesis.revision(), 0, "2".repeat(64));
            var journal = new PaimonSharedObjectFileIOTest.StageJournal();
            var paths = new DataFilePathFactory(new Path(uri + "/bucket-0"), "parquet", "data", "changelog",
                    false, "zstd", null);
            var data = paths.newPath();
            var index = DataFilePathFactory.dataFileToFileIndexPath(data);
            var another = DataFilePathFactory.dataFileToFileIndexPath(paths.newPath());
            byte[] dataBytes = {1, 2, 3};
            byte[] indexBytes = {4, 5, 6};

            try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                    new PaimonSharedObjectFileIOTest.Owner(provider, fixture.store), scratch, 1024, 4096)) {
                // A canonical deletion vector name grants no index authority to an ordinary writer.
                var vector = new Path(uri + "/index/index-" + UUID.randomUUID() + "-0");
                assertThatThrownBy(() -> io.newOutputStream(vector, true)).hasMessageContaining("data-file draft");
                // Auxiliary creation requires the already-open data writer and the exact SDK pairing.
                assertThatThrownBy(() -> io.newOutputStream(index, true)).hasMessageContaining("data-file draft");
                try (var primary = io.newOutputStream(data, false)) {
                    assertThatThrownBy(() -> io.newOutputStream(data, false)).hasMessageContaining("active object");
                    assertThatThrownBy(() -> io.newOutputStream(another, true)).hasMessageContaining("data-file draft");
                    primary.write(dataBytes);
                    try (var auxiliary = io.newOutputStream(index, true)) {
                        assertThatThrownBy(() -> io.newOutputStream(index, true)).hasMessageContaining("active object");
                        auxiliary.write(indexBytes);
                    }
                    assertThatThrownBy(() -> io.newOutputStream(index, true)).hasMessageContaining("admitted");
                }
                var sealed = io.freezeStagedMembers();
                var dataMember = sealed.members().get(data.toString());
                var indexMember = sealed.members().get(index.toString());
                assertThat(dataMember.sha256()).isEqualTo(Sha256Digests.sha256Hex(dataBytes));
                assertThat(indexMember.sha256()).isEqualTo(Sha256Digests.sha256Hex(indexBytes));
                assertThat(fixture.store.reservedPuts).isEqualTo(2);
                assertThat(fixture.store.heads).isZero();
                assertThat(fixture.store.lists).isZero();
            }
            assertThat(fixture.store.reservedPuts).isEqualTo(2);
        }
    }

    @Test
    void aggregateSpoolFailureAndUncertainPutCannotBeSealedOrRetried() throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String uri = "s3://bucket/root/events";
        var location = ObjectLocation.forRoot(profile.name(), fixture.storageType(), uri, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), 0, "1".repeat(64));
        var genesis = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), UUID.randomUUID(), 0);
        var plan = new PaimonStagedObject.Plan(root, genesis.revision(), 0, "2".repeat(64));
        var parent = PaimonOriginalAppendParent.from(genesis, root, root.schemaFingerprint(), Optional.empty());
        var journal = new PaimonSharedObjectFileIOTest.StageJournal();
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 7)) {
            var first = io.newOutputStream(new Path(uri + "/manifest/first"), false);
            assertThatThrownBy(() -> io.freezeStagedMembers()).hasMessageContaining("drafts");
            assertThatThrownBy(() -> io.newOutputStream(new Path(uri + "/manifest/second"), false))
                    .hasMessageContaining("aggregate SDK spool");
            assertThatThrownBy(first::close).isInstanceOf(java.io.IOException.class);
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
        }
        assertThat(fixture.store.reservedPuts).isZero();
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 8)) {
            var output = io.newOutputStream(new Path(uri + "/manifest/too-big"), false);
            assertThatThrownBy(() -> output.write(new byte[5])).hasMessageContaining("byte limit");
            assertThatThrownBy(output::close).hasMessageContaining("draft aborted");
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
        }
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 8)) {
            var unknown = new Path(uri + "/manifest/unknown");
            var output = io.newOutputStream(unknown, false);
            output.write(7);
            fixture.store.losePutReply = true;
            assertThatThrownBy(output::close).hasMessageContaining("reply");
            assertThatThrownBy(() -> io.newOutputStream(unknown, false)).hasMessageContaining("no longer admits");
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
            assertThat(io.delete(unknown, false)).isFalse();
        }
        assertThat(fixture.store.reservedPuts).isOne();
        try (var leftovers = java.nio.file.Files.list(scratch)) {
            assertThat(leftovers).isEmpty();
        }
    }

    @Test
    void multiWindowDraftVerifiesExactRangesWithoutWholeFileBufferInTheStagingLayer() throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
            var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
            String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
            var location = ObjectLocation.forRoot(profile.name(), provider, uri, profile.endpoint(),
                    profile.region(), profile.credentials(), profile.options());
            var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                    "tenant", UUID.randomUUID(), "main", "db", "events",
                    new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), 0, "1".repeat(64));
            var genesis = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                    root.scope().namespaceId(), UUID.randomUUID(), 0);
            var parent = PaimonOriginalAppendParent.from(genesis, root, root.schemaFingerprint(), Optional.empty());
            var plan = new PaimonStagedObject.Plan(root, genesis.revision(), 0, "2".repeat(64));
            int mib = 1024 * 1024;
            try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(),
                    new PaimonSharedObjectFileIOTest.StageJournal(), location, fixture, scratch, 20L * mib, 20L * mib)) {
                var path = new Path(uri + "/manifest/wide");
                try (var output = io.newOutputStream(path, false)) {
                    byte[] block = new byte[mib];
                    for (int i = 0; i < 17; i++) {
                        java.util.Arrays.fill(block, (byte) i);
                        output.write(block);
                    }
                    assertThat(output.getPos()).isEqualTo(17L * mib);
                }
                var inventory = io.freezeStagedMembers();
                var member = inventory.members().get(path.toString());
                assertThat(member.revision().sizeBytes()).isEqualTo(17L * mib);
                String version = member.revision().versionId();
                assertThat(fixture.store.ranges).containsExactly(version + ":0:" + 8L * mib,
                        version + ":" + 8L * mib + ":" + 8L * mib, version + ":" + 16L * mib + ":" + mib);
                assertThat(fixture.store.reservedPuts).isOne();
                assertThat(fixture.store.heads).isZero();
                assertThat(fixture.store.lists).isZero();
            }
            try (var localDrafts = java.nio.file.Files.list(scratch)) {
                assertThat(localDrafts).isEmpty();
            }
        }
    }

    private PaimonSdkAppendFixture.Capture append(FileSystemCatalog catalog, FileStoreTable schema, ObjectLocation location,
            PaimonSharedObjectFileIOTest.Owner fixture, PaimonRetainedPublication.Root root,
            PaimonSnapshotCommitPolicy.Head head, Optional<PaimonAcceptedRequest> previous,
            Optional<PaimonRetainedObjects> members, long value) throws Exception {
        return PaimonSdkAppendFixture.appendRows(catalog, schema, location, fixture, root, head,
                previous, members, new PaimonSdkAppendFixture.AppendRows(scratch, value, 1, 16L * 1024 * 1024));
    }

}
