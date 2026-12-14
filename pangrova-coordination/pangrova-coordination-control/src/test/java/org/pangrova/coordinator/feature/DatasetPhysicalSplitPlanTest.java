package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;

import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;

class DatasetPhysicalSplitPlanTest {
    private static final String TABLE_ROOT = "s3://bucket/warehouse/table";
    private static final String SOURCE = "lake.db.records";
    private static final long SIZE = 200;
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogIncarnationId("instance").setCatalogRevision(1)
            .setConnectorProvider("iceberg")
            .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
    private final ObjectLocation route = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
            StorageType.S3, TABLE_ROOT, "", "us-east-1", Map.of(), Map.of());

    @Test
    void durableEnrollmentBudgetKeepsTheIndependentInMemoryAndPageLimits() {
        var budget = DatasetPhysicalSplitPlan.durableEnrollmentBudget();
        assertThat(budget.remainingSplits()).isEqualTo(500_000);
        assertThat(budget.encodedMetadata().remainingBytes()).isEqualTo(1024L * 1024 * 1024);
        assertThat(budget.expired()).isFalse();
        assertThat(DatasetPhysicalSplitPlan.MAX_SPLITS).isEqualTo(100_000);
        assertThat(DatasetPhysicalSplitPlan.MAX_PLAN_BYTES).isEqualTo(64L * 1024 * 1024);
        assertThat(DatasetPhysicalManifest.MAX_PAGE_MEMBERS).isEqualTo(256);
        assertThat(DatasetPhysicalManifest.MAX_PAGE_BYTES).isEqualTo(1024L * 1024);
    }

    @Test
    void retainedPaimonCoverageAndPhysicalReplayUseDistinctOriginalDescriptorDomains() {
        var paimonRoute = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                StorageType.S3, TABLE_ROOT, "", "us-east-1", Map.of(), Map.of());
        var retained = retainedPaimon(paimonRoute);
        var coverage = RetainedDescriptorUse.COVERAGE.fromPaimon(retained);
        var serving = RetainedDescriptorUse.PHYSICAL_LOCATOR.fromPaimon(retained);
        assertThat(coverage).isEqualTo(retained.candidate().descriptor());
        assertThat(ExactSourceReadContract.publicationScope(coverage)).isEmpty();
        assertThat(serving.getPaimonExactTableRoot()).isEqualTo(TABLE_ROOT);
        assertThat(serving.getSplitId()).isNotEqualTo(coverage.getSplitId());
        assertThat(ExactSourceReadContract.require(serving)).isEqualTo(ExactSourceReadContract.require(coverage));
        var context = new DatasetPhysicalSplitPlan.Context("a".repeat(64), "b".repeat(64), "c".repeat(64),
                SOURCE, "1", retained.publication().reference().readIdentity(),
                Sha256Digests.sha256Hex(serving.getCatalog().toByteArray()), paimonRoute.revisionScopeSha256(),
                ConnectorFormat.PAIMON, TABLE_ROOT);
        var plan = DatasetPhysicalSplitPlan.prepare(context, paimonRoute,
                List.of(new DatasetPhysicalSplitPlan.QualifiedFile(serving)));
        var pages = new ArrayList<DatasetPhysicalSplitManifest.Page>();
        DatasetPhysicalSplitManifest.visit(plan, pages::add);
        var reopened = DatasetPhysicalSplitManifest.reopen(DatasetPhysicalSplitManifest.header(plan),
                context, paimonRoute, visitor -> pages.forEach(visitor));
        var initial = reopened.begin().orElseThrow();
        assertThat(reopened.requireCheckpoint(initial).file().descriptor()).isEqualTo(serving);
        assertThat(reopened.resume(new DatasetPhysicalSplitPlan.Checkpoint(
                initial.planSha256(), initial.memberId(), 0))).isPresent();
        assertThat(reopened.resume(new DatasetPhysicalSplitPlan.Checkpoint(
                initial.planSha256(), initial.memberId(), 1, true))).isEmpty();
    }

    private static org.pangrova.protocol.catalog.PaimonRetainedFileRead retainedPaimon(ObjectLocation route) {
        var catalog = CATALOG.toBuilder().setConnectorProvider("paimon").build();
        String uri = TABLE_ROOT + "/data.parquet";
        var scan = org.pangrova.protocol.v2.PhysicalFileScanDetail.newBuilder().setPhysicalRows(2).setRowEnd(2)
                .setFileSchemaId(1).setSchemaEvolution(org.pangrova.protocol.v2.SchemaEvolution.getDefaultInstance());
        var file = org.pangrova.protocol.v2.PhysicalFileReference.newBuilder().setOpaqueLocation(uri)
                .setFileSize(SIZE).setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(scan).setPaimon(org.pangrova.protocol.v2.PaimonSplitDetail.newBuilder()
                        .setReadMode(org.pangrova.protocol.v2.PaimonReadMode.PAIMON_READ_MODE_APPEND)
                        .setSnapshotId(1).setMergeEngine(org.pangrova.protocol.v2.PaimonMergeEngine
                                .PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(org.pangrova.protocol.v2.PaimonChangelogProducer
                                .PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(org.pangrova.protocol.v2.PaimonMergePolicy.getDefaultInstance())
                        .addLsmLevels(org.pangrova.protocol.v2.LsmLevelDetail.newBuilder()
                                .setTotalRecordCount(2).addFiles(file))).build();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "paimon", SOURCE, "1", uri, uri, 0, SIZE, Map.of(), detail)).toBuilder().setCatalog(catalog).build();
        var candidate = ExactSourceReadContract.attach(raw, route.exactRevision("data.parquet", "v1", SIZE));
        var scope = new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(
                route.revisionScopeSha256(), TABLE_ROOT);
        var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "instance", 1),
                "tenant", java.util.UUID.randomUUID(), "main", "db", "records", scope, 1, "a".repeat(64));
        var publication = new org.pangrova.protocol.catalog.PaimonRetainedPublication(root,
                java.util.UUID.randomUUID(), 1, "a".repeat(64), "b".repeat(64), "c".repeat(64), 1);
        return new org.pangrova.protocol.catalog.PaimonRetainedFileRead(publication,
                new org.pangrova.protocol.catalog.PaimonRetainedFileRead.Candidate(0, candidate),
                new org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt(
                        scope.namespaceId(), uri, "v1", SIZE, "d".repeat(64)));
    }

    @Test
    void retainedConnectorReceiptSurvivesCanonicalPagingAndConsumption() {
        var a = exactFile("a.parquet", "v1");
        var b = exactFile("b.parquet", "v2");
        var c = exactFile("c.parquet", "v3");
        var plan = plan(List.of(a, b, c));
        var reconstructed = plan(List.of(c, a, b));

        assertThat(reconstructed.sha256()).isEqualTo(plan.sha256());
        var memberIds = new ArrayList<String>();
        var page = plan.metadataPage(Optional.empty(), 2);
        memberIds.addAll(page.memberIds());
        assertThat(page.memberIds()).hasSize(2);
        var last = reconstructed.metadataPage(page.next(), 2);
        memberIds.addAll(last.memberIds());
        assertThat(last.next()).isEmpty();
        assertThat(last.memberIds()).hasSize(1);
        assertThat(memberIds).containsExactlyElementsOf(plan.members().stream()
                .map(DatasetPhysicalSplitPlan.Member::id).toList());

        var first = plan.begin().orElseThrow();
        var firstMember = reconstructed.requireCheckpoint(first);
        assertThat(List.of(a, b, c)).contains(firstMember.file().descriptor());
        assertThat(firstMember.file().descriptor().getIcebergExactTableRoot()).isEqualTo(TABLE_ROOT);
        assertThat(ExactSourceReadContract.require(firstMember.file().descriptor()))
                .isEqualTo(firstMember.file().revision());

        var confirmed = new DatasetPhysicalSplitPlan.Checkpoint(first.planSha256(), first.memberId(), 17);
        var saved = DatasetPhysicalSplitPlan.Checkpoint.fromToken(confirmed.token());
        assertThat(reconstructed.resume(saved)).contains(confirmed);
        for (String member : memberIds) {
            var checkpoint = reconstructed.resume(new DatasetPhysicalSplitPlan.Checkpoint(
                    plan.sha256(), member, 17, false)).orElseThrow();
            assertThat(checkpoint.memberId()).isEqualTo(member);
            var exhausted = new DatasetPhysicalSplitPlan.Checkpoint(plan.sha256(), member, 17, true);
            int next = memberIds.indexOf(member) + 1;
            if (next == memberIds.size()) {
                assertThat(reconstructed.resume(exhausted)).isEmpty();
            } else {
                assertThat(reconstructed.resume(exhausted).orElseThrow().memberId())
                        .isEqualTo(memberIds.get(next));
            }
        }
    }

    @Test
    void fullMetadataPageCarriesOnlyOpaqueMemberIds() {
        var files = new ArrayList<DataSplit>();
        for (int i = 0; i < 257; i++) {
            files.add(exactFile("member-" + i + ".parquet", "revision-" + i));
        }
        var plan = plan(files);
        var full = plan.metadataPage(Optional.empty(), 256);
        assertThat(full.memberIds()).hasSize(256);
        var tail = plan.metadataPage(full.next(), 256);
        assertThat(tail.memberIds()).hasSize(1);
        assertThat(tail.next()).isEmpty();
        assertThat(full.memberIds()).doesNotContainAnyElementsOf(tail.memberIds());
        var pages = new ArrayList<DatasetPhysicalSplitManifest.Page>();
        DatasetPhysicalSplitManifest.visit(plan, pages::add);
        assertThat(pages).hasSize(2);
        assertThat(pages.get(0).members()).hasSize(256);
        assertThat(pages.get(1).previousMemberId()).contains(pages.get(0).lastMemberId());
        var restored = DatasetPhysicalSplitManifest.reopen(
                DatasetPhysicalSplitManifest.header(plan), context(), route, visitor -> pages.forEach(visitor));
        assertThat(restored.sha256()).isEqualTo(plan.sha256());
        assertThat(restored.members()).isEqualTo(plan.members());
        var checkpoint = plan.begin().orElseThrow();
        assertThat(restored.resume(checkpoint)).contains(checkpoint);
    }

    @Test
    void descriptorManifestPagesAlsoRespectByteBudget() {
        var files = new ArrayList<DataSplit>();
        var partition = Map.of("region", "r".repeat(32 * 1024));
        for (int i = 0; i < 25; i++) {
            files.add(exactFile("large-" + i + ".parquet", "revision-" + i, partition));
        }
        var plan = DatasetPhysicalSplitPlan.prepareIncrementally(context(), route, 4L * 1024 * 1024,
                visitor -> files.forEach(split -> visitor.accept((CanonicalConnectorSplit) () -> split)));
        var pages = new ArrayList<DatasetPhysicalSplitManifest.Page>();
        DatasetPhysicalSplitManifest.visit(plan, pages::add);
        assertThat(pages).hasSizeGreaterThan(1).allSatisfy(page -> {
            assertThat(page.members().size()).isLessThan(256);
            assertThat(page.members().stream().mapToLong(member ->
                    DatasetPhysicalSplitPlan.retainedBytes(member.file())).sum())
                    .isLessThanOrEqualTo(DatasetPhysicalSplitManifest.MAX_PAGE_BYTES);
        });
        var restored = DatasetPhysicalSplitManifest.reopen(
                DatasetPhysicalSplitManifest.header(plan), context(), route, visitor -> pages.forEach(visitor));
        assertThat(restored.members()).isEqualTo(plan.members());
        var repeated = new ArrayList<DatasetPhysicalSplitManifest.Page>();
        DatasetPhysicalSplitManifest.visit(restored, repeated::add);
        assertThat(repeated).isEqualTo(pages);
    }

    @Test
    void durablePreparationSealsOnceAndReopensCommittedMembersAcrossRequests() {
        var key = new TrainingDatasetLifecycleStore.Key(new TrainingDatasetId("tenant", "lake", "db", "train"), 1);
        var intent = new TrainingDatasetLifecycleStore.Intent("trainer", DeferredAuthorizationScope.raw(
                new QualifiedTableName("lake", "db", "records"), Set.of("id"),
                new QualifiedTableName("lake", "db", "train")));
        var now = Instant.parse("2026-01-01T00:00:00Z");
        var clock = java.time.Clock.fixed(now, java.time.ZoneOffset.UTC);
        var readPages = new AtomicInteger();
        var pointReads = new AtomicInteger();
        var prepared = new AtomicReference<DatasetPhysicalManifest.Header>();
        var storedHeader = new AtomicReference<DatasetPhysicalManifest.Header>();
        var storedPages = new ArrayList<DatasetPhysicalManifest.Page>();
        var files = new ArrayList<DataSplit>();
        for (int index = 0; index < 257; index++) {
            files.add(exactFile("member-" + index + ".parquet", "version-" + index));
        }
        var original = plan(files);
        var store = new DatasetPhysicalManifest.Store() {
            @Override
            public DatasetPhysicalManifest.Header seal(TrainingDatasetLifecycleStore.Key requestedKey,
                    TrainingDatasetLifecycleStore.Intent requestedIntent, DatasetPhysicalManifest.Header header,
                    DatasetPhysicalManifest.Pages pages, Instant instant) {
                assertThat(requestedKey).isEqualTo(key);
                assertThat(requestedIntent).isEqualTo(intent);
                assertThat(instant).isEqualTo(now);
                pages.visit(storedPages::add);
                storedHeader.set(header);
                return header;
            }

            @Override
            public Optional<DatasetPhysicalManifest.Header> resumePrepared(TrainingDatasetLifecycleStore.Key requested,
                    TrainingDatasetLifecycleStore.Intent owner, String scope, java.time.Clock lifecycleClock) {
                assertThat(requested).isEqualTo(key);
                assertThat(owner).isEqualTo(intent);
                assertThat(scope).isEqualTo(route.revisionScopeSha256());
                var pending = Optional.ofNullable(prepared.getAndSet(null));
                pending.ifPresent(storedHeader::set);
                return pending;
            }

            @Override
            public DatasetPhysicalManifest.Header sealMembers(TrainingDatasetLifecycleStore.Key requestedKey,
                    TrainingDatasetLifecycleStore.Intent requestedIntent, String storageScopeSha256,
                    DatasetPhysicalManifest.Members source, java.time.Clock lifecycleClock) {
                assertThat(requestedKey).isEqualTo(key);
                assertThat(requestedIntent).isEqualTo(intent);
                assertThat(storageScopeSha256).isEqualTo(route.revisionScopeSha256());
                var staged = new ArrayList<DatasetPhysicalManifest.Member>();
                source.visit(staged::add);
                assertThat(staged).containsExactlyElementsOf(original.members().stream()
                        .map(member -> new DatasetPhysicalManifest.Member(member.id(), member.file().encoded()))
                        .toList());
                var header = new DatasetPhysicalManifest.Header(original.sha256(), context().manifestSha256(),
                        storageScopeSha256, original.members().size());
                return seal(requestedKey, requestedIntent, header, consumer ->
                        DatasetPhysicalSplitManifest.visit(original, page ->
                                consumer.accept(new DatasetPhysicalManifest.Page(page.planSha256(), page.ordinal(),
                                        page.previousMemberId().orElse(""), page.members().stream()
                                                .map(m -> new DatasetPhysicalManifest.Member(m.id(), m.file().encoded()))
                                                .toList(), page.pageSha256()))), lifecycleClock.instant());
            }

            @Override
            public Optional<DatasetPhysicalManifest.Header> find(TrainingDatasetLifecycleStore.Key requestedKey,
                    TrainingDatasetLifecycleStore.Intent requestedIntent, Instant instant) {
                assertThat(requestedKey).isEqualTo(key);
                assertThat(requestedIntent).isEqualTo(intent);
                return Optional.ofNullable(storedHeader.get());
            }

            @Override
            public Optional<DatasetPhysicalManifest.LocatedPage> page(TrainingDatasetLifecycleStore.Key requestedKey,
                    TrainingDatasetLifecycleStore.Intent requestedIntent, String planSha256, String previousMemberId,
                    Instant instant) {
                assertThat(requestedKey).isEqualTo(key);
                assertThat(requestedIntent).isEqualTo(intent);
                readPages.incrementAndGet();
                return storedPages.stream().filter(page -> page.planSha256().equals(planSha256)
                        && page.previousMemberId().equals(previousMemberId))
                        .map(page -> new DatasetPhysicalManifest.LocatedPage(page,
                                page.ordinal() == storedPages.size() - 1)).findFirst();
            }

            @Override
            public Optional<DatasetPhysicalManifest.LocatedPage> pageContaining(
                    TrainingDatasetLifecycleStore.Key requestedKey, TrainingDatasetLifecycleStore.Intent requestedIntent,
                    String planSha256, String memberId, Instant instant) {
                assertThat(requestedKey).isEqualTo(key);
                assertThat(requestedIntent).isEqualTo(intent);
                pointReads.incrementAndGet();
                return storedPages.stream().filter(page -> page.planSha256().equals(planSha256)
                        && page.members().stream().anyMatch(member -> member.memberId().equals(memberId)))
                        .map(page -> new DatasetPhysicalManifest.LocatedPage(page,
                                page.ordinal() == storedPages.size() - 1)).findFirst();
            }
        };
        var enumerations = new AtomicInteger();
        DatasetPhysicalManifest.Members inventory = visitor -> {
            enumerations.incrementAndGet();
            original.members().forEach(member ->
                    visitor.accept(new DatasetPhysicalManifest.Member(member.id(), member.file().encoded())));
        };
        var prior = plan(List.of(exactFile("prior.parquet", "v1"))).begin().orElseThrow();
        var priorPlan = Optional.of(prior.planSha256());
        assertThatThrownBy(() -> DatasetPhysicalSplitManifest.open(
                context(), route, store, key, intent, clock, priorPlan, inventory))
                .isInstanceOf(IllegalStateException.class).hasMessage("Checkpoint belongs to another Dataset plan");
        assertThat(enumerations.get()).isZero();
        assertThat(storedHeader.get()).isNull();
        assertThat(storedPages).isEmpty();
        assertThatThrownBy(() -> DatasetStoredManifest.requireReopenHeader(context().manifestSha256(),
                context().storageScopeSha256(), store, key, intent, clock, prior.planSha256()))
                .isInstanceOf(IllegalStateException.class).hasMessage("Checkpoint belongs to another Dataset plan");
        var first = DatasetPhysicalSplitManifest.open(context(), route, store, key, intent, clock,
                Optional.empty(), inventory);
        assertThatThrownBy(() -> DatasetPhysicalSplitManifest.open(
                context(), route, store, key, intent, clock, priorPlan, inventory))
                .isInstanceOf(IllegalStateException.class).hasMessage("Checkpoint belongs to another Dataset plan");
        prepared.set(storedHeader.getAndSet(null));
        var resumed = DatasetPhysicalSplitManifest.open(context(), route, store, key, intent, clock,
                Optional.empty(), ignored -> { throw new AssertionError("Unexpected re-enumeration"); });
        assertThat(resumed.sha256()).isEqualTo(original.sha256());
        assertThat(prepared.get()).isNull();
        var reopened = DatasetPhysicalSplitManifest.open(context(), route, store, key, intent, clock,
                Optional.of(first.sha256()), inventory);
        assertThat(enumerations.get()).isEqualTo(1);
        assertThat(storedPages).hasSize(2);
        assertThat(readPages.get()).isZero();
        assertThat(pointReads.get()).isZero();
        assertThat(reopened.sha256()).isEqualTo(first.sha256()).isEqualTo(original.sha256());
        var boundHeader = DatasetStoredManifest.requireReopenHeader(context().manifestSha256(),
                context().storageScopeSha256(), store, key, intent, clock, reopened.sha256());
        var unopened = DatasetStoredManifest.openValidated(boundHeader, store, key, intent, clock,
                member -> { throw new AssertionError("Header validation must not decode partitions"); });
        assertThat(unopened.sha256()).isEqualTo(reopened.sha256());
        assertThat(readPages.get()).isZero();
        assertThat(pointReads.get()).isZero();
        var checkpoint = first.begin().orElseThrow();
        assertThat(readPages.get()).isEqualTo(1);
        assertThat(reopened.resume(checkpoint)).contains(checkpoint);
        assertThat(pointReads.get()).isEqualTo(1);
        assertThat(readPages.get()).isEqualTo(1);

        var endOfFirst = new DatasetPhysicalSplitPlan.Checkpoint(reopened.sha256(),
                storedPages.get(0).lastMemberId(), 99, true);
        var next = reopened.resume(endOfFirst).orElseThrow();
        assertThat(next.memberId()).isEqualTo(storedPages.get(1).members().get(0).memberId());
        assertThat(next.confirmedPosition()).isEqualTo(-1);
        assertThat(pointReads.get()).isEqualTo(2);
        assertThat(readPages.get()).isEqualTo(2);
        assertThat(reopened.requireCheckpoint(next)).isEqualTo(original.requireCheckpoint(next));
        assertThat(pointReads.get()).isEqualTo(3);
        assertThat(readPages.get()).isEqualTo(2);
        assertThat(reopened.resume(new DatasetPhysicalSplitPlan.Checkpoint(
                next.planSha256(), next.memberId(), 17, true))).isEmpty();
        assertThat(pointReads.get()).isEqualTo(4);
        assertThat(readPages.get()).isEqualTo(2);

        // Discovery is independent of row consumption. Restart after an emitted
        // member ID and collect further complete, ordered, bounded metadata.
        Optional<DatasetPhysicalSplitPlan.MetadataCursor> cursor = Optional.empty();
        var discovered = new ArrayList<String>();
        int readsBefore = readPages.get() + pointReads.get();
        while (true) {
            int before = readPages.get() + pointReads.get();
            var cursorPlan = cursor.map(DatasetPhysicalSplitPlan.MetadataCursor::planSha256);
            var discoveredPlan = DatasetPhysicalSplitManifest.open(
                    context(), route, store, key, intent, clock, cursorPlan, inventory);
            var page = discoveredPlan.metadataPage(cursor, 100);
            assertThat(page.memberIds()).hasSizeBetween(1, 100);
            assertThat(readPages.get() + pointReads.get() - before).isBetween(1, 2);
            discovered.addAll(page.memberIds());
            cursor = page.next();
            if (cursor.isEmpty()) break;
        }
        assertThat(discovered).containsExactlyElementsOf(original.members().stream()
                .map(DatasetPhysicalSplitPlan.Member::id).toList());
        assertThat(readPages.get() + pointReads.get() - readsBefore).isEqualTo(5);
        assertThat(reopened.metadataPage(Optional.of(new DatasetPhysicalSplitPlan.MetadataCursor(
                reopened.sha256(), discovered.get(discovered.size() - 1))), 100).memberIds()).isEmpty();
        assertThat(enumerations.get()).isEqualTo(1);

        verifyAllPageMembers(store, key, intent, clock, original, storedPages.get(0));
    }

    private void verifyAllPageMembers(DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, java.time.Clock clock, DatasetPhysicalSplitPlan original,
            DatasetPhysicalManifest.Page firstPage) {
        // The common manifest owner may discard nonselected typed descriptors only after verifying them.
        var decoded = new ArrayList<String>();
        var common = DatasetStoredManifest.openOrSeal(context(), store, key, intent, clock,
                visitor -> { throw new AssertionError("Existing sealed root must not be enumerated again"); },
                member -> {
                    decoded.add(member.memberId());
                    var file = new DatasetPhysicalSplitPlan.QualifiedFile(member.split(),
                            original.requireCheckpoint(new DatasetPhysicalSplitPlan.Checkpoint(
                                    original.sha256(), member.memberId(), -1)).file().revision());
                    return new DatasetStoredManifest.Decoded<>(file.descriptor(),
                            DatasetPhysicalSplitPlan.retainedBytes(file), java.util.OptionalLong.of(32));
                });
        var firstPageIds = firstPage.members().stream()
                .map(DatasetPhysicalManifest.Member::memberId).toList();
        var firstId = common.begin().orElseThrow();
        assertThat(decoded).containsExactlyElementsOf(firstPageIds);
        decoded.clear();
        assertThat(common.requireCheckpoint(firstId).descriptor()).isEqualTo(
                original.requireCheckpoint(firstId).file().descriptor());
        assertThat(decoded).containsExactlyElementsOf(firstPageIds);
        decoded.clear();
        assertThat(common.metadataPage(Optional.empty(), 7).memberIds()).containsExactlyElementsOf(
                firstPageIds.subList(0, 7));
        assertThat(decoded).containsExactlyElementsOf(firstPageIds);
        decoded.clear();
        assertThat(common.resume(firstId)).contains(firstId);
        assertThat(decoded).containsExactlyElementsOf(firstPageIds);

        var lastRow = new DatasetPhysicalSplitPlan.Checkpoint(common.sha256(), firstId.memberId(), 31);
        assertThat(common.resume(lastRow)).contains(lastRow);
        for (boolean exhausted : List.of(false, true)) {
            var beyond = new DatasetPhysicalSplitPlan.Checkpoint(common.sha256(), firstId.memberId(), 32, exhausted);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> common.resume(beyond))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original physical row extent");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> common.requireCheckpoint(beyond))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original physical row extent");
        }

        var lateFailure = DatasetStoredManifest.openOrSeal(context(), store, key, intent, clock,
                visitor -> { throw new AssertionError("Existing sealed root must not be enumerated again"); },
                member -> {
                    if (member.memberId().equals(firstPageIds.get(firstPageIds.size() - 1))) {
                        throw new IllegalStateException("Invalid trailing descriptor");
                    }
                    return new DatasetStoredManifest.Decoded<>(member.split(), 1);
                });
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> lateFailure.requireCheckpoint(firstId))
                .isInstanceOf(IllegalStateException.class).hasMessage("Invalid trailing descriptor");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> lateFailure.metadataPage(Optional.empty(), 1))
                .isInstanceOf(IllegalStateException.class).hasMessage("Invalid trailing descriptor");
    }

    @Test
    void emptyPublicationHasNoMetadataOrConsumptionWork() {
        var plan = plan(List.of());
        var pages = new ArrayList<DatasetPhysicalSplitManifest.Page>();
        DatasetPhysicalSplitManifest.visit(plan, pages::add);
        assertThat(pages).isEmpty();
        var reopened = DatasetPhysicalSplitManifest.reopen(
                DatasetPhysicalSplitManifest.header(plan), context(), route, visitor -> {});
        assertThat(reopened.sha256()).isEqualTo(plan.sha256());
        assertThat(plan.metadataPage(Optional.empty(), 256).memberIds()).isEmpty();
        assertThat(plan.metadataPage(Optional.empty(), 256).next()).isEmpty();
        assertThat(plan.begin()).isEmpty();
        var otherRoot = TABLE_ROOT + "-other";
        var otherRoute = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                StorageType.S3, otherRoot, "", "us-east-1", Map.of(), Map.of());
        var otherContext = new DatasetPhysicalSplitPlan.Context(
                "d".repeat(64), "b".repeat(64), "c".repeat(64), SOURCE, "1", "selected",
                Sha256Digests.sha256Hex(CATALOG.toByteArray()), otherRoute.revisionScopeSha256(),
                ConnectorFormat.ICEBERG, otherRoot);
        var other = DatasetPhysicalSplitPlan.prepareIncrementally(otherContext, otherRoute, 1024 * 1024,
                visitor -> {});
        assertThat(other.begin()).isEmpty();
        assertThat(other.sha256()).isNotEqualTo(plan.sha256());
    }

    @Test
    void exactPageTaskCarriesOnlyItsCommittedMemberAndExistingReadOwner() {
        var split = exactFile("only.parquet", "version");
        var plan = plan(List.of(split));
        var from = plan.begin().orElseThrow();
        var positionType = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64
                .newBuilder().setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("id")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(positionType));
        var original = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .addNames("id").setInput(io.substrait.proto.Rel.newBuilder()
                                .setRead(io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema)
                                        .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                                                .addAllNames(List.of("lake", "db", "records")))))))
                .build();
        var pagePlan = new PhysicalLocatorPagePlan(original.toByteArray(), List.of("lake", "db", "records"))
                .page(from.confirmedPosition(), 8);
        var page = new DatasetPhysicalSplitPlan.PreparedPage(plan.requireCheckpoint(from), from, pagePlan);
        var now = Instant.parse("2026-01-01T00:00:00Z");
        var session = new org.pangrova.query.api.session.QuerySession("read", Map.of(),
                new org.pangrova.security.api.identity.UserIdentity("trainer", Set.of(), Map.of(), now),
                "tenant", Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var key = new TrainingDatasetLifecycleStore.Key(new TrainingDatasetId("tenant", "lake", "db", "train"), 1);
        var lease = TrainingDatasetLifecycleStore.ReadRequest.snapshot(key, context().manifestSha256(),
                "trainer", "read", List.of("id"), "coordinator", "incarnation", 3, now.plusSeconds(60));
        var grant = org.pangrova.protocol.v2.StageResourceGrant.newBuilder().setGrantId("grant")
                .setCpuSlots(1).setNativeMemoryBytes(64 * 1024 * 1024).setShuffleBufferBytes(1024 * 1024)
                .setObjectStoreReadBytes(1024).build();
        var request = DatasetReadPageTasks.wholeObject(session, page, grant, lease, List.of(), now)
                .taskRequest();
        assertThat(request.getSplitsList()).containsExactly(split);
        assertThat(request.getAttempt().getQueryOrJobId()).isEqualTo(lease.readId());
        assertThat(request.getAttempt().getExecutionOwner().getOwnerId()).isEqualTo(lease.ownerId());
        assertThat(request.getAttempt().getExecutionOwner().getFencingToken()).isEqualTo(lease.ownerFence());
        assertThat(request.getDeadlineEpochMs()).isEqualTo(lease.expiresAt().toEpochMilli());
        assertThat(request.getSubstraitPlan().toByteArray()).isEqualTo(pagePlan);
        assertThat(request.getResourceGrant().getObjectStoreWriteBytes()).isZero();
        assertThat(request.getExecutionOptions().getDirectResultOutput()).isTrue();
    }

    private DatasetPhysicalSplitPlan.Context context() {
        return new DatasetPhysicalSplitPlan.Context("a".repeat(64), "b".repeat(64), "c".repeat(64),
                SOURCE, "1", "selected", Sha256Digests.sha256Hex(CATALOG.toByteArray()),
                route.revisionScopeSha256(), ConnectorFormat.ICEBERG, TABLE_ROOT);
    }

    private DatasetPhysicalSplitPlan plan(List<DataSplit> splits) {
        return DatasetPhysicalSplitPlan.prepareIncrementally(context(), route, 1024 * 1024,
                visitor -> splits.forEach(split -> visitor.accept((CanonicalConnectorSplit) () -> split)));
    }

    private DataSplit exactFile(String name, String version) {
        return exactFile(name, version, Map.of());
    }

    private DataSplit exactFile(String name, String version, Map<String, String> partition) {
        String file = TABLE_ROOT + "/" + name;
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", SOURCE, "1", file, file, 0, SIZE, partition,
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder()
                                .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(1).setDataFileSizeBytes(SIZE)).build()))
                .toBuilder().setCatalog(CATALOG).build();
        return ExactSourceReadContract.attachIceberg(raw, route.exactRevision(name, version, SIZE), TABLE_ROOT);
    }
}
