package org.pangrova.indexing.pruning;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexBuild;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexPublication;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexReader;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.connector.iceberg.enums.IcebergSystemTableKind;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableSplit;
import org.pangrova.testing.testkit.LocalFileSystemAccessor;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Dynamic RBAC, actual filesystem reads and split hints from complete scalar publication views. */
@Tag("integration")
class IndexEvaluationAuthorityIntegrationTest {

    @TempDir Path directory;
    private final MutableGrantStore grants = new MutableGrantStore();
    private final View view = new View();
    private final ScalarIndexReader metadata = new ScalarIndexReader(view);
    private DynamicRbacAccessControl accessControl;
    private final UserIdentity user = new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH);
    private ConnectorSplit split;
    private Path dataFile;

    @BeforeEach
    void setUp() throws Exception {
        var roles = new InMemoryRoleStore();
        assertThat(roles.createRole(Role.of("reader"))).isTrue();
        assertThat(roles.grantRoleToUser(UserRoleAssignment.of("alice", "reader"))).isTrue();
        accessControl = new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
        dataFile = directory.resolve("metadata.json");
        Files.writeString(dataFile, "{\"snapshots\":[]}");
        split = new IcebergSystemTableSplit("lake.public.items",
                IcebergSystemTableKind.SNAPSHOTS, dataFile.toString(), Files.size(dataFile));
    }

    @Test
    void actualGrantedReadCompletesAndRevokedReadAbortsAtFutureBoundary() throws Exception {
        grantSelect();
        try (var filter = filter(10_000)) {
            CompletableFuture<ConnectorSplit> allowed = authorizedRead();
            assertThat(filter.awaitFuture(allowed, split, 0)).isSameAs(split);
            assertThat(allowed).isCompletedWithValue(split);
            assertThat(grants.revokeGrants("reader", Privilege.SELECT, "lake", "public", "items"))
                    .isEqualTo(1);
            CompletableFuture<ConnectorSplit> denied = authorizedRead();
            Throwable original = denied.handle((value, failure) -> {
                assertThat(value).isNull();
                return failure instanceof CompletionException ? failure.getCause() : failure;
            }).get(10, TimeUnit.SECONDS);
            assertThat(original).isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> filter.awaitFuture(denied, split, 0)).isSameAs(original);
            assertThat(denied).isCompletedExceptionally();
        }
    }

    @Test
    void deniedSuffixAbortsCollectionWithoutReturningAnAlreadyCompletedPrefix() throws Exception {
        grantSelect();
        CompletableFuture<ConnectorSplit> allowed = authorizedRead();
        assertThat(allowed.get(10, TimeUnit.SECONDS)).isSameAs(split);
        assertThat(grants.revokeGrants("reader", Privilege.SELECT, "lake", "public", "items"))
                .isEqualTo(1);
        CompletableFuture<ConnectorSplit> denied = authorizedRead();
        CompletableFuture<ConnectorSplit> pending = new CompletableFuture<>();
        try (var filter = filter(10_000)) {
            assertThatThrownBy(() -> filter.collectL1Results(List.of(split, split, split),
                    List.of(allowed, denied, pending)))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(allowed).isCompletedWithValue(split);
            assertThat(denied).isCompletedExceptionally();
            assertThat(pending).isCancelled();
        } finally {
            pending.cancel(true);
        }
    }

    @Test
    void actualCancellationCannotBecomeACompletedSplit() {
        CompletableFuture<ConnectorSplit> pending = new CompletableFuture<>();
        assertThat(pending.cancel(true)).isTrue();
        try (var filter = filter(10_000)) {
            assertThatThrownBy(() -> filter.awaitFuture(pending, split, 0))
                    .isInstanceOf(CancellationException.class);
            assertThat(pending).isCancelled();
        }
    }

    @Test
    void ownerInterruptionAbortsTheWaitAndPreservesItsFlag() throws Exception {
        CompletableFuture<ConnectorSplit> pending = new CompletableFuture<>();
        var entered = new CountDownLatch(1);
        var outcome = new CompletableFuture<Throwable>();
        var flag = new CompletableFuture<Boolean>();
        try (var filter = filter(10_000)) {
            Thread owner = new Thread(() -> {
                entered.countDown();
                try {
                    filter.awaitFuture(pending, split, 0);
                    outcome.completeExceptionally(new AssertionError("Interrupted owner returned a split"));
                } catch (Throwable failure) {
                    outcome.complete(failure);
                    flag.complete(Thread.currentThread().isInterrupted());
                }
            }, "index-eval-interrupted-owner");
            owner.start();
            try {
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                owner.interrupt();
                assertThat(outcome.get(10, TimeUnit.SECONDS)).isInstanceOf(CancellationException.class);
                assertThat(flag.get(10, TimeUnit.SECONDS)).isTrue();
            } finally {
                owner.interrupt();
                owner.join(10_000);
                pending.cancel(true);
            }
            assertThat(owner.isAlive()).isFalse();
        }
    }

    @Test
    void ordinaryFilesystemFailureKeepsTheSameSplitAndPlan() {
        CompletableFuture<ConnectorSplit> missing = CompletableFuture.supplyAsync(() -> {
            try (var input = new LocalFileSystemAccessor().openInputStream(
                    directory.resolve("absent.data").toString())) {
                input.readAllBytes();
                return split;
            } catch (java.io.IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
        try (var filter = filter(10_000)) {
            assertThat(filter.awaitFuture(missing, split, 0)).isSameAs(split);
            assertThat(missing).isCompletedExceptionally();
        }
    }

    @Test
    void optionalIndexTimeoutKeepsSplitAndCancelsOnlyItsFuture() {
        CompletableFuture<ConnectorSplit> pending = new CompletableFuture<>();
        try (var filter = filter(0)) {
            assertThat(filter.awaitFuture(pending, split, 0)).isSameAs(split);
            assertThat(pending).isCancelled();
        }
    }

    @Test
    void sqlWithoutIndexHintsRetainsTheOriginalSplits() {
        List<ConnectorSplit> splits = List.of(split);
        try (var filter = filter(10_000)) {
            assertThat(filter.filterSplits(splits, List.of(), "lake", null, null, null, Map.of(), 0)).isSameAs(splits);
        }
    }

    @Test
    void onlyTheSelectedPublishedGenerationReachesTheWorkerSplit() throws Exception {
        String path = dataFile.toString();
        String indexId = "split-index";
        var initial = new IndexDescriptor(indexId, "split_idx", "lake", "public", "items",
                List.of("id"), IndexType.BLOOM_FILTER, Map.of(), IndexState.BUILDING, null, 0,
                "1", "1", Instant.EPOCH, Instant.EPOCH, "split-tenant");
        var build = new ScalarIndexBuild(initial, "builder", 1);
        assertThat(build.matches("builder", indexId, 0, 1)).isTrue();
        assertThat(build.matches("stranger", indexId, 0, 1)).isFalse();
        var firstFiles = List.of(new IndexFileMapping(indexId, path, "published-0", 1, 12,
                "a".repeat(64), 0, "object-snapshot", 0, Instant.EPOCH, 0));
        var format = IndexGenerationFormat.currentScalar();
        var predicate = new EqualTo("id", 7L);
        var first = new IndexHint(initial, predicate);
        var next = new IndexHint(initial.withGeneration(1, Instant.EPOCH.plusSeconds(1)), predicate);
        var splits = List.<ConnectorSplit>of(physicalSplit(path, 1));
        var nextSplits = List.<ConnectorSplit>of(physicalSplit(path, 2));
        try (var filter = filter(10_000)) {
            assertThat(filter.filterSplits(splits, List.of(first), "lake", null,
                    "1", "selected-1", Map.of(), 0)).isSameAs(splits);
            var publish = new IndexPublicationRequest(indexId, "selected-1", "a".repeat(64), 0, "1",
                    "BLOOM_FILTER", format, 1, Instant.EPOCH, Instant.EPOCH.plusSeconds(1));
            assertThatThrownBy(() -> build.prepare("builder", 2, publish, firstFiles, 1))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> build.prepare("builder", 1, publish, List.of(), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            var original = build.prepare("builder", 1, publish, firstFiles, 1);
            view.install(original);
            var ready = original.descriptor();
            var stagedAt = ready.updatedAt().plusSeconds(1);
            assertThat(ScalarIndexBuild.rebuild(original, "builder", 2, 1, "2", stagedAt, 2)).isEmpty();
            var staged = ScalarIndexBuild.rebuild(original, "builder", 1, 1, "2", stagedAt, 2).orElseThrow();
            assertThat(staged.matches("builder", indexId, 1, 2)).isTrue();
            var nextFiles = List.of(new IndexFileMapping(indexId, path, "published-1", 1, 12,
                    "c".repeat(64), 1, "2", 0, Instant.EPOCH, 0));
            assertThat(filter.filterSplits(nextSplits, List.of(next), "lake", null,
                    "2", "selected-2", Map.of(), 0)).isSameAs(nextSplits);
            assertThat(filter.filterSplits(splits, List.of(first), "lake", null, "1", null, Map.of(), 0))
                    .isSameAs(splits);
            assertThat(filter.filterSplits(splits, List.of(first), "lake", null, "1", "other-source", Map.of(), 0))
                    .isSameAs(splits);
            var active = (IndexEvaluatedSplit) filter.filterSplits(splits, List.of(first), "lake",
                    null, "1", "selected-1", Map.of(), 0).get(0);
            var enriched = IndexEvalHintProtoCodec.withHints(
                    DataSplit.parseFrom(CanonicalConnectorSplit.from(active.unwrap()).toByteArray()), active.evalResult());
            var wireHints = IndexEvalHintProtoCodec.extractHints(DataSplit.parseFrom(enriched.toByteArray()));
            assertThat(wireHints).singleElement().satisfies(hint -> {
                assertThat(hint.indexFilePath()).isEqualTo("published-0");
                assertThat(hint.indexSizeBytes()).isEqualTo(12L);
                assertThat(hint.checksum()).isEqualTo("a".repeat(64));
                assertThat(hint.generation()).isZero();
            });
            var replacement = new IndexPublicationRequest(indexId, "selected-2", "a".repeat(64), 1, "2",
                    "BLOOM_FILTER", format, 1, stagedAt, stagedAt.plusSeconds(1));
            assertThatThrownBy(() -> staged.prepare("builder", 2, replacement, firstFiles, 2))
                    .isInstanceOf(IllegalArgumentException.class);
            view.install(staged.prepare("builder", 2, replacement, nextFiles, 2));
            assertThat(filter.filterSplits(splits, List.of(first), "lake", null,
                    "1", "selected-1", Map.of(), 0)).isSameAs(splits);
            assertThat(filter.filterSplits(splits, List.of(next), "lake", null,
                    "1", "selected-1", Map.of(), 0)).isSameAs(splits);
            view.reads.set(0);
            try (var readOnly = new IndexSplitFilter(metadata,
                    new IndexEvalConfig(null, 10_000, 0))) {
                var published = (IndexEvaluatedSplit) readOnly.filterSplits(nextSplits, List.of(next), "lake",
                        null, "2", "selected-2", Map.of(), 0).get(0);
                assertThat(published.evalResult().hintsForFile(path)).singleElement().satisfies(hint -> {
                    assertThat(hint.indexFilePath()).isEqualTo("published-1");
                    assertThat(hint.generation()).isEqualTo(1);
                });
            }
            assertThat(view.reads).as("one consistent active artifact lookup").hasValue(1);
        }
    }

    private IndexSplitFilter filter(long timeoutMillis) {
        return new IndexSplitFilter(metadata, new IndexEvalConfig(null, timeoutMillis, 0));
    }

    private static final class View implements ScalarIndexReader.Source {
        private final AtomicInteger reads = new AtomicInteger();
        private volatile Map<String, ScalarIndexPublication> rows = Map.of();

        void install(ScalarIndexPublication publication) {
            rows = Map.of(publication.descriptor().indexId(), publication);
        }

        @Override
        public List<ScalarIndexPublication> forTable(String tenant, String catalog, String schema, String table) {
            throw new AssertionError("Split selection must not search a table");
        }

        @Override
        public Map<String, ScalarIndexPublication> forIndexes(Set<String> ids) {
            reads.incrementAndGet();
            assertThat(ids).containsExactly("split-index");
            return rows;
        }
    }

    private CompletableFuture<ConnectorSplit> authorizedRead() {
        return CompletableFuture.supplyAsync(() -> {
            checkSelect();
            try (var input = new LocalFileSystemAccessor().openInputStream(dataFile.toString())) {
                assertThat(new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8))
                        .isEqualTo("{\"snapshots\":[]}");
                return split;
            } catch (java.io.IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
    }

    private void grantSelect() {
        grants.addGrant(PrivilegeGrant.of("reader", Privilege.SELECT, "TABLE",
                "lake", "public", "items", null));
    }

    private void checkSelect() {
        accessControl.checkCanSelectFromTable(user, "lake", "public", "items");
    }

    private static ConnectorSplit physicalSplit(String path, long snapshot) {
        return org.pangrova.connector.iceberg.handle.IcebergSplit.builder(path, 0, 16, "parquet")
                .tableName("lake.public.items").snapshotId(snapshot).dataFileSizeBytes(16).build();
    }
}
