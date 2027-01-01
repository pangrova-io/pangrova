package org.pangrova.indexing.build;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.api.codec.TypeSerializer;
import org.pangrova.indexing.api.data.IndexData;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.testing.testkit.LocalFileSystemAccessor;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;
import org.pangrova.indexing.strategies.bloom.serializer.BloomFilterSerializer;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexBuildSnapshotPinTest {
    @TempDir Path storage;
    private static final PhysicalSourceOwner TEST_PHYSICAL_OWNER = new PhysicalSourceOwner("a".repeat(64));

    @Test
    void pinFailurePreventsSuccessfulBuildResult() {
        var provider = new RecordingPinProvider();
        provider.fail = true;
        try (var builder = builder(provider)) {
            assertThatThrownBy(() -> builder.submitBuildTask(descriptor("42"), List.of(), null, null).join())
                    .isInstanceOf(CompletionException.class)
                    .hasRootCauseMessage("pin denied");
            assertThat(provider.pins.get()).isEqualTo(1);
        }
    }

    @Test
    void connectorRejectionPreventsSuccessfulBuildResult() {
        var provider = new RecordingPinProvider();
        provider.fail = true;
        try (var builder = builder(provider)) {
            assertThatThrownBy(() -> builder.submitBuildTask(descriptor("bad-id"), List.of(), null, null).join())
                    .isInstanceOf(CompletionException.class)
                    .hasRootCauseMessage("pin denied");
            assertThat(provider.snapshot).isEqualTo("bad-id");
        }
    }

    @Test
    void opaqueSnapshotIdentifierIsPassedToTheConnectorWithoutNumericCoercion() {
        var provider = new RecordingPinProvider();
        try (var builder = builder(provider)) {
            assertThat(builder.submitBuildTask(descriptor("snapshot/opaque"), List.of(), null, null).join()
                    .isFullySuccessful()).isTrue();
            assertThat(provider.snapshot).isEqualTo("snapshot/opaque");
            assertThat(provider.owner.indexId()).isEqualTo("index-1");
            assertThat(provider.owner.generation()).isZero();
            assertThat(provider.owner.attemptId()).isNotBlank();
        }
    }

    @Test
    void successfulPinAllowsCompletedBuild() {
        var provider = new RecordingPinProvider();
        try (var builder = builder(provider)) {
            assertThat(builder.submitBuildTask(descriptor("42"), List.of(), null, null).join()
                    .isFullySuccessful()).isTrue();
            assertThat(provider.pins.get()).isEqualTo(1);
        }
    }

    @Test
    void pinFailurePreventsSourceFileBuild() {
        var provider = new RecordingPinProvider();
        provider.fail = true;
        var context = new IndexBuildContext(new IndexingConfig("test-index", false, null, null),
                new IndexEngineRegistry(List.of()), new IndexStorageManager(),
                new IndexSerializer(null, true), null, null, provider, null);
        try (var builder = new IndexBuildCoordinator(context, null)) {
            var file = new DataFileInfo("/data/source.parquet", 1, 100, "parquet");
            assertThatThrownBy(() -> builder.submitBuildTask(
                    descriptor("42"), List.of(file), null, null).join())
                    .isInstanceOf(CompletionException.class)
                    .hasRootCauseMessage("pin denied");
        }
    }

    @Test
    void failedFileBuildReleasesTheExactAttemptPin() {
        var provider = new RecordingPinProvider();
        var context = new IndexBuildContext(new IndexingConfig("test-index", false, null, null),
                new IndexEngineRegistry(List.of()), new IndexStorageManager(),
                new IndexSerializer(null, true), null, null, provider, null);
        try (var builder = new IndexBuildCoordinator(context, null)) {
            var file = new DataFileInfo("/data/source.parquet", 1, 100, "parquet");
            var result = builder.submitBuildTask(descriptor("42"), List.of(file), null, null).join();

            assertThat(result.isFullySuccessful()).isFalse();
            assertThat(provider.unpins.get()).isOne();
            assertThat(provider.snapshot).isEqualTo("42");
            assertThat(provider.owner.indexId()).isEqualTo("index-1");
        }
    }

    @Test
    void durableProviderRecordsExactDrainBeforeSuccessfulFutureCompletesWithoutUnpinning() {
        var provider = new DurableRecordingPinProvider();
        try (var builder = builder(provider)) {
            assertThat(builder.submitBuildTask(descriptor("opaque-snapshot"), List.of(), null, null,
                    TEST_PHYSICAL_OWNER, null).join()
                    .isFullySuccessful()).isTrue();
            assertThat(provider.drainedOwner).isEqualTo(provider.owner);
            assertThat(provider.selectedPhysicalOwner).isEqualTo(TEST_PHYSICAL_OWNER);
            assertThat(provider.drainedSnapshot).isEqualTo("opaque-snapshot");
            assertThat(provider.unpins.get()).isZero();
        }
    }

    @Test
    void durableConstructionCannotSubmitWithoutSelectedPhysicalOwner() {
        var provider = new DurableRecordingPinProvider();
        try (var builder = builder(provider)) {
            assertThatThrownBy(() -> builder.submitBuildTask(descriptor("42"), List.of(), null, null))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("physical owner");
            assertThat(provider.selectedPhysicalOwner).isNull();
            assertThat(provider.drainedOwner).isNull();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void emptyPublicationUsesOriginalAttemptAndReleasesAfterPublication(boolean rejectPublication) {
        var provider = new DurableRecordingPinProvider();
        var events = new java.util.ArrayList<String>();
        var context = new IndexBuildContext(new IndexingConfig("test-index", false, null, null),
                null, null, null, null, null, provider, null);
        try (var builder = new IndexBuildCoordinator(context, null,
                new org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents() {})) {
            var result = builder.submitPublication(descriptor("42"), List.of(), null, null,
                    new PhysicalSourceOwner("a".repeat(64)), id -> {
                        events.add("acquire");
                        return java.util.Optional.of(new ScalarBuildPublication.Attempt() {
                            public void pin(SnapshotPinOwner owner) {
                                provider.pinScalarSnapshot("cat","sch","tbl","42",owner,TEST_PHYSICAL_OWNER);
                                events.add("pin");
                            }
                            public void drain() { events.add("drain"); }
                            public void heartbeat() { throw new AssertionError("No data files"); }
                            public void publish(List<BuildFileMapping> files) {
                                assertThat(files).isEmpty();
                                assertThat(provider.owner.attemptId()).isEqualTo(id.toString());
                                events.add("publish");
                                if (rejectPublication) throw new IllegalStateException("stale claim");
                            }
                            public void release() { events.add("release"); }
                        });
                    });
            if (rejectPublication) assertThatThrownBy(result::join).hasRootCauseMessage("stale claim");
            else assertThat(result.join().isFullySuccessful()).isTrue();
        }
        assertThat(events).containsExactly("acquire", "pin", "drain", "publish", "release");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void originalReservationPrecedesPhysicalOutputAndSealPrecedesPublication(boolean loseSeal) {
        var events = new java.util.ArrayList<String>();
        var closed = new AtomicInteger();
        var engine = new BloomFilterStrategyProvider();
        var resources = new IndexBuildContext(new IndexingConfig(storage.toString(), true, null, null),
                new IndexEngineRegistry(List.of(engine)), new IndexStorageManager(),
                new IndexSerializer(TypeSerializerRegistry.builder()
                        .register(IndexType.BLOOM_FILTER, new BloomFilterSerializer()).build(), true));
        try (var builder = new IndexBuildCoordinator(resources, null)) {
            var result = builder.submitPublication(descriptor("42"), List.of(new DataFileInfo("first", 2, 10, "test")),
                    new LocalFileSystemAccessor(), scenarioReader(DrainScenario.COMPLETE,
                            new AtomicReference<>(builder), closed), TEST_PHYSICAL_OWNER, attempt ->
                            java.util.Optional.of(new ScalarBuildPublication.Attempt() {
                                public void pin(SnapshotPinOwner owner) { events.add("pin"); }
                                public void heartbeat() {}
                                public void drain() { events.add("drain"); }
                                public void reserve(String data, String artifact, long sequence) {
                                    assertThat(data).isEqualTo("first");
                                    assertThat(sequence).isZero();
                                    assertThat(Path.of(artifact)).doesNotExist();
                                    events.add("reserved");
                                }
                                public void seal(BuildFileMapping mapping) {
                                    assertThat(mapping.attemptId()).isEqualTo(attempt);
                                    assertThat(closed.get()).isOne();
                                    try {
                                        byte[] bytes = java.nio.file.Files.readAllBytes(Path.of(mapping.indexFilePath()));
                                        assertThat(mapping.checksum()).isEqualTo(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
                                        assertThat(mapping.indexSizeBytes()).isEqualTo(bytes.length);
                                    } catch (IOException failure) { throw new AssertionError(failure); }
                                    events.add("seal");
                                    if (loseSeal) throw new IllegalStateException("uncertain seal");
                                }
                                public void publish(List<BuildFileMapping> files) {
                                    assertThat(files).hasSize(1);
                                    events.add("publish");
                                }
                                public void release() { events.add("release"); }
                            }));
            if (loseSeal) assertThatThrownBy(result::join).hasRootCauseMessage("uncertain seal");
            else assertThat(result.join().isFullySuccessful()).isTrue();
        }
        if (loseSeal) assertThat(events).containsExactly("pin", "reserved", "seal", "drain", "release");
        else assertThat(events).containsExactly("pin", "reserved", "seal", "drain", "publish", "release");
    }

    enum CancellationPoint {
        DRAIN, PUBLISH, UNCONFIRMED_PUBLISH, RELEASE, UNCONFIRMED_RELEASE
    }

    @ParameterizedTest
    @EnumSource(CancellationPoint.class)
    void directFutureCancellationCannotHideOriginalPublicationOrRelease(CancellationPoint point) {
        var events = new java.util.ArrayList<String>();
        var pending = new AtomicReference<CompletableFuture<IndexBuildResult>>();
        var context = new IndexBuildContext(new IndexingConfig("test-index", false, null, null),
                null, null, null, null, null, null, null);
        try (var builder = new IndexBuildCoordinator(context, null)) {
            builder.pauseBuilds();
            var result = builder.submitPublication(descriptor("42"), List.of(), null, null,
                    TEST_PHYSICAL_OWNER, attempt -> java.util.Optional.of(new ScalarBuildPublication.Attempt() {
                        public void pin(SnapshotPinOwner owner) {
                            assertThat(owner.attemptId()).isEqualTo(attempt.toString());
                        }

                        public void heartbeat() { throw new AssertionError("No source files"); }

                        public void drain() {
                            events.add("drain");
                            if (point == CancellationPoint.DRAIN) cancel();
                        }

                        public void publish(List<BuildFileMapping> files) {
                            events.add("publish");
                            if (point == CancellationPoint.PUBLISH || point == CancellationPoint.UNCONFIRMED_PUBLISH) {
                                cancel();
                                if (point == CancellationPoint.UNCONFIRMED_PUBLISH) {
                                    throw new IllegalStateException("unconfirmed publication");
                                }
                            }
                        }

                        public void release() {
                            events.add("release");
                            if (point == CancellationPoint.RELEASE || point == CancellationPoint.UNCONFIRMED_RELEASE) {
                                cancel();
                                if (point == CancellationPoint.UNCONFIRMED_RELEASE) {
                                    throw new IllegalStateException("unconfirmed release");
                                }
                            }
                        }

                        private void cancel() {
                            assertThat(pending.get().cancel(true)).isFalse();
                            assertThat(pending.get().isDone()).isFalse();
                        }
                    }));
            pending.set(result);
            builder.resumePendingBuilds();
            switch (point) {
                case DRAIN -> assertThat(result.join().outcome())
                        .isEqualTo(org.pangrova.indexing.enums.IndexBuildOutcome.CANCELLED);
                case UNCONFIRMED_PUBLISH -> assertThatThrownBy(result::join)
                        .hasRootCauseMessage("unconfirmed publication");
                case UNCONFIRMED_RELEASE -> assertThatThrownBy(result::join)
                        .hasRootCauseMessage("unconfirmed release");
                default -> assertThat(result.join().isFullySuccessful()).isTrue();
            }
            if (point == CancellationPoint.DRAIN) assertThat(events).containsExactly("drain", "release");
            else assertThat(events).containsExactly("drain", "publish", "release");
        }
    }

    enum DrainScenario {
        COMPLETE, PARTIAL_STRATEGY, SHORT_SOURCE, EXTRA_SOURCE, STRATEGY_FAILURE,
        CLOSE_FAILURE, HAS_NEXT_FAILURE, NEXT_FAILURE, OPEN_FAILURE, UNPROVEN_CLOSE,
        CANCEL_AFTER_OPEN, CANCEL_IN_NEXT, UNKNOWN_THEN_SUCCESS, POSITIVE_FAILURE_THEN_SUCCESS,
        SWALLOWED_READ_FAILURE, WITNESS_FAILURE, FAILED_CLOSE_THEN_SUCCESS, STRATEGY_AND_CLOSE_FAILURE
    }

    @ParameterizedTest
    @EnumSource(DrainScenario.class)
    void sourceDrainIsIndependentOfArtifactSuccessButRequiresEveryPositiveCursor(DrainScenario scenario) {
        var provider = new DurableRecordingPinProvider();
        var captured = new AtomicReference<Iterator<List<Comparable<?>>>>();
        var active = new AtomicReference<IndexBuildCoordinator>();
        var closed = new AtomicInteger();
        var strategy = scenarioStrategy(scenario, captured);
        var context = new IndexBuildContext(new IndexingConfig(storage.toString(), true, null, null),
                new IndexEngineRegistry(List.of(strategy)), new IndexStorageManager(),
                new IndexSerializer(TypeSerializerRegistry.builder()
                        .register(IndexType.BLOOM_FILTER, new BloomFilterSerializer()).build(), true),
                null, null, provider, null);
        var reader = scenarioReader(scenario, active, closed);
        boolean multiple = scenario == DrainScenario.UNKNOWN_THEN_SUCCESS
                || scenario == DrainScenario.FAILED_CLOSE_THEN_SUCCESS
                || scenario == DrainScenario.POSITIVE_FAILURE_THEN_SUCCESS;
        List<DataFileInfo> files = multiple
                ? List.of(new DataFileInfo("first", 2, 10, "test"), new DataFileInfo("second", 2, 10, "test"))
                : List.of(new DataFileInfo("first", 2, 10, "test"));
        try (var builder = new IndexBuildCoordinator(context, null)) {
            active.set(builder);
            var result = builder.submitBuildTask(descriptor("42"), files,
                    new LocalFileSystemAccessor(), reader, TEST_PHYSICAL_OWNER, null).join();
            assertThat(result.isFullySuccessful()).isEqualTo(scenario == DrainScenario.COMPLETE);
            boolean expectedDrain = switch (scenario) {
                case COMPLETE, PARTIAL_STRATEGY, SHORT_SOURCE, EXTRA_SOURCE, STRATEGY_FAILURE,
                     CANCEL_AFTER_OPEN, CANCEL_IN_NEXT, POSITIVE_FAILURE_THEN_SUCCESS -> true;
                default -> false;
            };
            assertThat(provider.drainedOwner != null).isEqualTo(expectedDrain);
            if (expectedDrain) {
                assertThat(provider.drainedOwner).isEqualTo(provider.owner);
                assertThat(provider.drainedSnapshot).isEqualTo("42");
            }
            assertThat(provider.unpins.get()).isZero(); // Existing async terminal/owner CAS only.
            assertThat(closed.get()).isEqualTo(scenario == DrainScenario.OPEN_FAILURE ? 0 : multiple ? 2 : 1);
            if (captured.get() != null) {
                assertThatThrownBy(() -> captured.get().hasNext()).hasMessageContaining("cursor has been sealed");
            }
            if (multiple) {
                assertThat(result.successCount()).isOne();
                assertThat(result.failureCount()).isOne();
            }
            if (scenario == DrainScenario.CANCEL_AFTER_OPEN || scenario == DrainScenario.CANCEL_IN_NEXT) {
                assertThat(result.outcome()).isEqualTo(org.pangrova.indexing.enums.IndexBuildOutcome.CANCELLED);
            }
        }
    }

    private static IndexStrategyProvider scenarioStrategy(DrainScenario scenario,
            AtomicReference<Iterator<List<Comparable<?>>>> captured) {
        var delegate = new BloomFilterStrategyProvider();
        var calls = new AtomicInteger();
        return new IndexStrategyProvider() {
            @Override public IndexType supportedType() { return IndexType.BLOOM_FILTER; }
            @Override public TypeSerializer<?> payloadSerializer() { return delegate.payloadSerializer(); }
            @Override public IndexData build(Iterator<List<Comparable<?>>> rows, Map<String, String> props) {
                captured.set(rows);
                int call = calls.incrementAndGet();
                if (scenario == DrainScenario.PARTIAL_STRATEGY) {
                    return delegate.build(List.<List<Comparable<?>>>of().iterator(), props);
                }
                if (scenario == DrainScenario.STRATEGY_FAILURE
                        || scenario == DrainScenario.STRATEGY_AND_CLOSE_FAILURE
                        || (scenario == DrainScenario.POSITIVE_FAILURE_THEN_SUCCESS && call == 1)) {
                    rows.next();
                    throw new IllegalStateException("ordinary strategy failure after a valid row");
                }
                if (scenario == DrainScenario.SWALLOWED_READ_FAILURE) {
                    // An ordinary strategy cannot promote a failed read to
                    // trusted source evidence by catching its exception.
                    assertThatThrownBy(rows::next).hasMessageContaining("source read failed");
                }
                return delegate.build(rows, props);
            }
            @Override public IndexEvalResult evaluate(IndexData data, IndexPredicate predicate) {
                return delegate.evaluate(data, predicate);
            }
        };
    }

    private static ColumnValueReader scenarioReader(DrainScenario scenario,
            AtomicReference<IndexBuildCoordinator> active, AtomicInteger closed) {
        return new ColumnValueReader() {
            @Override public RowCursor readColumns(String path, List<String> columns) throws IOException {
                if (scenario == DrainScenario.OPEN_FAILURE) throw new IOException("source open failed");
                var values = switch (scenario) {
                    case SHORT_SOURCE -> List.<List<Comparable<?>>>of(List.of(1L)).iterator();
                    case EXTRA_SOURCE -> List.<List<Comparable<?>>>of(List.of(1L), List.of(2L), List.of(3L)).iterator();
                    default -> List.<List<Comparable<?>>>of(List.of(1L), List.of(2L)).iterator();
                };
                if (scenario == DrainScenario.CANCEL_AFTER_OPEN) active.get().cancelBuild("index-1");
                return new ScenarioCursor(scenario, path, values, active, closed);
            }
            @Override public void close() { throw new AssertionError("Borrowed reader must not be closed"); }
        };
    }

    private static final class ScenarioCursor implements ColumnValueReader.RowCursor {
        private final DrainScenario scenario;
        private final String path;
        private final Iterator<List<Comparable<?>>> values;
        private final AtomicReference<IndexBuildCoordinator> active;
        private final AtomicInteger closes;
        private boolean closed;
        private boolean drained;
        private int returned;

        private ScenarioCursor(DrainScenario scenario, String path, Iterator<List<Comparable<?>>> values,
                AtomicReference<IndexBuildCoordinator> active, AtomicInteger closes) {
            this.scenario = scenario;
            this.path = path;
            this.values = values;
            this.active = active;
            this.closes = closes;
        }

        @Override
        public boolean hasNext() {
            if (scenario == DrainScenario.HAS_NEXT_FAILURE) throw new IllegalStateException("source read failed");
            return values.hasNext();
        }

        @Override
        public List<Comparable<?>> next() {
            var row = values.next();
            returned++;
            if (scenario == DrainScenario.CANCEL_IN_NEXT) active.get().cancelBuild("index-1");
            if (scenario == DrainScenario.NEXT_FAILURE
                    || (scenario == DrainScenario.UNKNOWN_THEN_SUCCESS && "first".equals(path))
                    || (scenario == DrainScenario.SWALLOWED_READ_FAILURE && returned == 1)) {
                throw new IllegalStateException("source read failed");
            }
            return row;
        }

        @Override
        public boolean isDrained() {
            if (scenario == DrainScenario.WITNESS_FAILURE) throw new IllegalStateException("drain observation failed");
            return drained;
        }

        @Override
        public void close() throws IOException {
            assertThat(closed).isFalse();
            closed = true;
            closes.incrementAndGet();
            if (scenario == DrainScenario.CLOSE_FAILURE) throw new IOException("cursor close failed");
            drained = scenario != DrainScenario.UNPROVEN_CLOSE;
            if (scenario == DrainScenario.STRATEGY_AND_CLOSE_FAILURE
                    || (scenario == DrainScenario.FAILED_CLOSE_THEN_SUCCESS && "first".equals(path))) {
                throw new IOException("cursor close failed after reporting drain");
            }
        }
    }

    @Test
    void sourceDrainObservationPreservesOriginalFailureAndCloseFailure() {
        var primary = new IllegalStateException("ordinary strategy failure");
        var closeFailure = new IOException("ordinary close failure");
        var witnessFailure = new IllegalStateException("ordinary observation failure");
        var delegate = new BloomFilterStrategyProvider();
        var strategy = new IndexStrategyProvider() {
            @Override public IndexType supportedType() { return IndexType.BLOOM_FILTER; }
            @Override public TypeSerializer<?> payloadSerializer() { return delegate.payloadSerializer(); }
            @Override public IndexData build(Iterator<List<Comparable<?>>> rows, Map<String, String> props) {
                rows.next();
                throw primary;
            }
            @Override public IndexEvalResult evaluate(IndexData data, IndexPredicate predicate) {
                return delegate.evaluate(data, predicate);
            }
        };
        var context = new IndexBuildContext(new IndexingConfig(storage.toString(), true, null, null),
                new IndexEngineRegistry(List.of(strategy)), new IndexStorageManager(),
                new IndexSerializer(TypeSerializerRegistry.builder()
                        .register(IndexType.BLOOM_FILTER, new BloomFilterSerializer()).build(), true),
                null, null, new DurableRecordingPinProvider(), null);
        var reader = new ColumnValueReader() {
            @Override public RowCursor readColumns(String path, List<String> columns) {
                var values = List.<List<Comparable<?>>>of(List.of(1L), List.of(2L)).iterator();
                return new RowCursor() {
                    @Override public boolean hasNext() { return values.hasNext(); }
                    @Override public List<Comparable<?>> next() { return values.next(); }
                    @Override public boolean isDrained() { throw witnessFailure; }
                    @Override public void close() throws IOException { throw closeFailure; }
                };
            }
            @Override public void close() { throw new AssertionError("Borrowed reader must not be closed"); }
        };
        var proof = new IndexFileBuilder.ReadDrain();
        assertThatThrownBy(() -> new IndexFileBuilder(context, null).build(descriptor("42"),
                java.util.UUID.randomUUID(), 0, new DataFileInfo("file", 2, 10, "test"),
                new LocalFileSystemAccessor(), reader, () -> false, proof))
                .isSameAs(primary).satisfies(failure ->
                        assertThat(failure.getSuppressed()).containsExactly(closeFailure, witnessFailure));
        assertThat(proof.proven()).isFalse();
    }

    @Test
    void tableWithoutAnySnapshotNeedsNoPin() {
        var provider = new RecordingPinProvider();
        try (var builder = builder(provider)) {
            assertThat(builder.submitBuildTask(descriptor(""), List.of(), null, null).join()
                    .isFullySuccessful()).isTrue();
            assertThat(provider.pins.get()).isZero();
        }
    }

    private static IndexBuildCoordinator builder(SnapshotPinProvider provider) {
        return new IndexBuildCoordinator(new IndexBuildContext(
                new IndexingConfig("test-index", false, null, null),
                null, null, null, null, null, provider, null), null);
    }

    private static IndexDescriptor descriptor(String snapshotId) {
        var now = Instant.now();
        return new IndexDescriptor("index-1", "idx", "cat", "sch", "tbl", List.of("col"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.BUILDING, null, 0,
                snapshotId, snapshotId, now, now, "tenant-a");
    }

    private static final class DurableRecordingPinProvider extends RecordingPinProvider
            implements ScalarSnapshotPinLifecycle {
        private SnapshotPinOwner drainedOwner;
        private String drainedSnapshot;
        private PhysicalSourceOwner selectedPhysicalOwner;

        @Override
        public void pinScalarSnapshot(String catalog, String schema, String table, String snapshot,
                SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
            selectedPhysicalOwner = physicalOwner;
            pinSnapshot(catalog, schema, table, snapshot, owner);
        }

        @Override
        public void markBuildDrained(SnapshotPinOwner owner, String snapshot) {
            drainedOwner = owner;
            drainedSnapshot = snapshot;
        }
    }

    private static class RecordingPinProvider implements SnapshotPinProvider {
        private final AtomicInteger pins = new AtomicInteger();
        final AtomicInteger unpins = new AtomicInteger();
        private String snapshot;
        SnapshotPinOwner owner;
        private boolean fail;

        @Override
        public void pinSnapshot(String catalog, String schema, String table, String snapshotToken,
                                SnapshotPinOwner pinOwner) {
            pins.incrementAndGet();
            snapshot = snapshotToken;
            owner = pinOwner;
            if (fail) {
                throw new IllegalStateException("pin denied");
            }
        }

        @Override
        public void unpinSnapshot(String catalog, String schema, String table, String snapshotToken,
                                  SnapshotPinOwner pinOwner) {
            unpins.incrementAndGet();
        }

        @Override
        public void validateSnapshotPin(String catalog, String schema, String table, String snapshotToken,
                                        SnapshotPinOwner pinOwner) {
        }

        @Override
        public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
            return List.of();
        }

        @Override
        public List<SnapshotPinReference> getSnapshotPinsForIndex(
                String catalog, String schema, String table, String indexId) {
            return List.of();
        }
    }
}
