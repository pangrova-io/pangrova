package org.pangrova.connector.runtime.lifecycle;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.api.data.MutationPageSink;
import org.pangrova.connector.api.enums.RowMutationAction;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.exception.ConfigurationException;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorPluginInventoryTest {
    @TempDir Path root;
    private final ClassLoader parent = getClass().getClassLoader();

    private static org.pangrova.connector.api.session.ConnectorSession indexSession() {
        return new org.pangrova.connector.api.session.ConnectorSession() {
            @Override public String getUser() { return "runtime-test"; }
            @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of("runtime"); }
            @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of("schema"); }
            @Override public java.util.Map<String, String> getProperties() {
                return java.util.Map.of("tenant_id", "test-tenant");
            }
            @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                    getQueryAuthority() { return java.util.Optional.empty(); }
        };
    }

    @Test
    void externalFactoryExecutesWithItsOwnResourcesAndRestoresTheCallingThread() throws Exception {
        writePluginJar("external", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var factory = plugins.registry().require("test-plugin");
            assertThat(plugins.registry().storageContract("test-plugin"))
                    .isEqualTo(ConnectorStorageContract.unscoped("test-plugin"));
            factory.validateConfiguration(Map.of());
            assertThatThrownBy(() -> factory.create("catalog", Map.of(), null))
                    .isInstanceOf(IllegalArgumentException.class).hasMessage("plugin-local-catalog");
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        }
        try (var worker = open(ConnectorRole.WORKER)) {
            assertThat(worker.registry().names()).doesNotContain("test-plugin");
        }
    }

    @Test
    void mutationActionsBorrowTheOriginalHostArrowBatchAndRestoreBothOwners() throws Exception {
        writePluginJar("mutation", true);
        var caller = Thread.currentThread().getContextClassLoader();
        var expected = List.of(RowMutationAction.DELETE, RowMutationAction.UPDATE_AFTER, RowMutationAction.INSERT);
        var visited = new ArrayList<Integer>();
        try (var plugins = open(ConnectorRole.COORDINATOR);
             var allocator = new RootAllocator(1024 * 1024)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            try (var batch = ColumnarBatch.open(ByteBuffer.wrap(mutationBatch(allocator, expected)), allocator, 3, 2);
                 var rows = batch.project(List.of("id"), new int[]{0}, new int[]{-1});
                 var sink = connector.getPageSinkProvider().createPageSink(null, null, null)) {
                assertThat(sink).isInstanceOf(MutationPageSink.class);
                ((MutationPageSink) sink).appendMutationBatch(rows, row -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    visited.add(row);
                    return RowMutationAction.fromCode((Integer) batch.value(row, 1));
                });
                assertThat(visited).containsExactly(0, 1, 2);
                assertThat(sink.finishWithMetadata()).containsExactly(0, 1, 2);
                assertThat(batch.value(0, 0)).isEqualTo(1);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
            } finally {
                connector.shutdown();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    private static byte[] mutationBatch(RootAllocator allocator, List<RowMutationAction> rows) throws IOException {
        var type = FieldType.notNullable(new ArrowType.Int(Integer.SIZE, true));
        var schema = new Schema(List.of(new Field("id", type, null), new Field("action", type, null)));
        var bytes = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
             var writer = new ArrowStreamWriter(root, null, Channels.newChannel(bytes))) {
            root.allocateNew();
            var ids = (IntVector) root.getVector(0);
            var actions = (IntVector) root.getVector(1);
            for (int row = 0; row < rows.size(); row++) {
                ids.setSafe(row, row + 1);
                actions.setSafe(row, rows.get(row).code());
            }
            root.setRowCount(rows.size());
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return bytes.toByteArray();
    }

    @Test
    void runtimeSpiAndDeferredServicesRetainTheOriginalCatalogOwner() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var factory = plugins.registry().require("test-plugin");
            var connector = factory.create("runtime", Map.of(), null);
            try {
                var metadata = connector.getMetadata(null);
                assertThat(connector.getMetadata(null)).isSameAs(metadata);
                assertThat(metadata).isInstanceOf(CopyFilePublicationMetadata.class);
                assertThat(metadata.listSchemaNames(null)).containsExactly("schema");

                var discovery = metadata.discoverRead(null, new SchemaTableName("schema", "table"));
                assertThat(discovery.metadata()).isSameAs(metadata);
                assertThat(discovery.referenceSnapshot().apply("BRANCH", "main")).hasValue(17);
                var read = discovery.binder().bind(null, discovery.handle(), identity ->
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller));
                assertThat(read.handle()).isSameAs(discovery.handle());

                var external = metadata.discoverRead(null, new SchemaTableName("schema", "external"));
                assertThatThrownBy(() -> external.referenceSnapshot().apply("TAG", "original"))
                        .isInstanceOf(UnsupportedOperationException.class);
                var externalBinder = external.externalBinder().orElseThrow();
                assertThatThrownBy(() -> externalBinder.bind(null, external.handle(), (session, table) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    throw new SecurityException("Original SELECT denied");
                }, identity -> {
                    throw new AssertionError("External identity read before SELECT approval");
                })).isInstanceOf(SecurityException.class).hasMessage("Original SELECT denied");
                var authorized = externalBinder.bind(null, external.handle(), (session, table) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    assertThat(table.table()).isEqualTo("external");
                }, identity -> assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller));
                assertThat(authorized.handle()).isSameAs(external.handle());

                var manager = connector.getSplitManager();
                var splits = manager.getBoundSplits(null, null, metadata, read, null, null, null);
                assertThat(splits.getNextBatch(1)).isEmpty();
                assertThat(splits.isFinished()).isTrue();
                splits.close();

                var evaluator = metadata
                        .getScopedIndexSupport(indexSession())
                        .orElseThrow().getNativeIndexEvaluator().orElseThrow();
                assertThat(evaluator.evaluate("file", List.of(), List.of())).isEqualTo(IndexEvalResult.UNKNOWN);
                try (var accessor = metadata
                        .getScopedIndexSupport(indexSession())
                        .orElseThrow().getFileSystemAccessor().orElseThrow()) {
                    assertThat(accessor.exists("file")).isTrue();
                    assertThatThrownBy(() -> accessor.exists("unavailable"))
                            .isInstanceOf(IOException.class).hasMessage("fixture IO failure");
                    verifyIsolatedStreams(accessor);
                }

                var source = connector.getPageSourceProvider().createPageSource(
                        null, null, null, discovery.handle(), List.of(), null);
                assertThat(source.isFinished()).isTrue();
                source.close();

                try (var sink = connector.getPageSinkProvider().createPageSink(null, null, null)) {
                    assertThat(sink.finishWithMetadata()).containsExactly(1);
                }
                assertThat(connector.healthCheck().errorMessage()).isEmpty();
                assertThatThrownBy(() -> metadata.getTableMetadata(null, null))
                        .isInstanceOf(IllegalArgumentException.class).hasMessage("plugin metadata failure");
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
            } finally {
                connector.shutdown();
            }
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        }
    }

    @Test
    void externalCompactionMetadataSupportsBothDeferredTraversalsUnderItsOriginalOwner() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            try {
                var metadata = connector.getMetadata(null);
                var handle = metadata.getTableHandle(null, new SchemaTableName("schema", "table"));
                var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "fixture", 1, "v1");
                var table = new TableIdentity("test-plugin", "physical-table", "file:/warehouse/table", "");
                var budget = new CompactionPlan.Budget(1, 4096, 2, 4096, 4096, 1, 4096);
                var checkpoints = new AtomicInteger();
                Runnable checkpoint = () -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    checkpoints.incrementAndGet();
                };
                var maintenance = CompactionMaintenanceProvider.resolve(metadata, null, handle, run).orElseThrow();
                var plan = maintenance.plan(run, table, budget, checkpoint);
                var first = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), checkpoint);
                var second = maintenance.nextPage(first.next().orElseThrow(), checkpoint);
                var visited = new ArrayList<CompactionPlanPage>();
                var source = maintenance.planPages(plan, checkpoint).orElseThrow();
                source.visit(page -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    visited.add(page);
                });
                assertThat(visited).containsExactly(first, second);
                var cursor = maintenance.openPlanCursor(plan, checkpoint).orElseThrow();
                assertThatThrownBy(connector::shutdown).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("undrained invocations or resources");
                verifyDeferredCompactionCursor(cursor, checkpoint, first, second);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                assertThat(checkpoints).hasValue(8);
            } finally {
                connector.shutdown();
            }
        }
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    @Test
    void compactionStageAndSettlementRestoreBothOriginalOwners() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            try {
                var metadata = connector.getMetadata(null);
                var handle = metadata.getTableHandle(null, new SchemaTableName("schema", "table"));
                var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "fixture", 1, "v1");
                var table = new TableIdentity("test-plugin", "physical-table", "file:/warehouse/table", "");
                var budget = new CompactionPlan.Budget(1, 4096, 2, 4096, 4096, 1, 4096);
                var checkpoints = new AtomicInteger();
                Runnable checkpoint = () -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    checkpoints.incrementAndGet();
                };
                var maintenance = CompactionMaintenanceProvider.resolve(metadata, null, handle, run).orElseThrow();
                var plan = maintenance.plan(run, table, budget, checkpoint);
                var first = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), checkpoint);
                var second = maintenance.nextPage(first.next().orElseThrow(), checkpoint);
                var settled = new ArrayList<CompactionMaintenance.Settlement>();
                for (var page : List.of(first, second)) {
                    var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
                    var receipt = maintenance.stage(attempt, checkpoint);
                    assertThat(receipt.identity()).isEqualTo(attempt.identity());
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    settled.add(new CompactionMaintenance.Settlement(page, List.of(receipt)));
                }
                assertThat(checkpoints).hasValue(5);
                var visits = new AtomicInteger();
                var publication = maintenance.publish(plan, visitor -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    settled.forEach(page -> {
                        visitor.accept(page);
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                        visits.incrementAndGet();
                    });
                }, checkpoint);
                assertThat(publication).isEqualTo(new CompactionMaintenance.Publication(4, 2, false));
                assertThat(visits).hasValue(2);
                assertThat(checkpoints).hasValue(9);
                var emptyRun = new ConnectorMaintenanceRun(run.tableId(), UUID.randomUUID(), "fixture", 1, "v1");
                var emptyPlan = maintenance.plan(emptyRun, table, budget, checkpoint);
                var emptyPage = new CompactionPlanPage(CompactionPlanPage.Cursor.start(emptyPlan),
                        List.of(), Optional.empty());
                assertThat(maintenance.settlesDurableNoRewrite()).isTrue();
                maintenance.completeNoRewrite(emptyPlan, emptyPage, checkpoint);
                assertThat(checkpoints).hasValue(11);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
            } finally {
                connector.shutdown();
            }
        }
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    @Test
    void clusteringDispatchRestoresHostAndNestedFormatContexts() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            try {
                var metadata = connector.getMetadata(null);
                var handle = metadata.getTableHandle(null, new SchemaTableName("schema", "table"));
                var maintenance = metadata.clusteringMaintenance(null, handle).orElseThrow();
                var checkpoints = new AtomicInteger();
                Runnable checkpoint = () -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    checkpoints.incrementAndGet();
                };
                maintenance.setOrder(List.of("id"), ClusteringMode.LINEAR, checkpoint);
                var run = UUID.randomUUID();
                var attempt = UUID.randomUUID();
                var revision = maintenance.revision();
                var result = maintenance.rewrite(run, revision, (expected, nested) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    assertThat(expected).isEqualTo(revision);
                    nested.run();
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    var files = maintenance.stage(expected, attempt, nested);
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                    return new ClusteringMaintenance.StagedRewrite(attempt, files);
                }, checkpoint);
                assertThat(result).hasValue(2L);
                assertThat(maintenance.reconcile(run, revision, checkpoint).snapshot()).isEqualTo(result);
                assertThat(checkpoints).hasValue(6);
                assertThat(maintenance.status()).isEqualTo(
                        new ClusteringMaintenance.Status(List.of("id"), ClusteringMode.LINEAR, 2, 1));
            } finally {
                connector.shutdown();
            }
        }
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    private static void verifyDeferredCompactionCursor(CompactionMaintenance.PlanPageCursor cursor,
            Runnable checkpoint, CompactionPlanPage first, CompactionPlanPage second) throws Exception {
        try (cursor) {
            var executor = Executors.newSingleThreadExecutor();
            try {
                assertThat(executor.submit(() -> cursor.next(checkpoint)).get(5, TimeUnit.SECONDS)).isEqualTo(first);
                assertThat(executor.submit(() -> cursor.next(checkpoint)).get(5, TimeUnit.SECONDS)).isEqualTo(second);
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private static void verifyIsolatedStreams(org.pangrova.connector.api.index.FileSystemAccessor accessor)
            throws IOException {
        try (var input = accessor.openInputStream("file")) {
            assertThat(input.available()).isEqualTo(1);
            assertThat(input.readAllBytes()).containsExactly(2);
        }
        try (var output = accessor.openOutputStream("new-file")) {
            output.write(new byte[] {3});
            output.flush();
        }
    }

    @Test
    void catalogResourcesDrainBeforePluginLoaderClosesAndFailedCloseCanRetry() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        var captured = new java.util.ArrayList<org.pangrova.connector.runtime.classloader.PluginClassLoader>();
        var isolation = new org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory();
        var plugins = ConnectorPluginInventory.open(parent, ConnectorRole.COORDINATOR, Optional.of(root),
                (name, urls, host) -> {
                    var loader = isolation.createClassLoader(name, urls, host);
                    captured.add(loader);
                    return loader;
                }, TestConnectorServiceDiscovery.INSTANCE);
        var factory = plugins.registry().require("test-plugin");
        var connector = factory.create("runtime", Map.of(), null);
        var metadata = connector.getMetadata(null);
        var discovery = metadata.discoverRead(null, new SchemaTableName("schema", "table"));
        var accessor = metadata
                .getScopedIndexSupport(indexSession())
                .orElseThrow().getFileSystemAccessor().orElseThrow();
        var input = accessor.openInputStream("retry-close");
        var output = accessor.openOutputStream("output");
        var page = connector.getPageSourceProvider().createPageSource(null, null, null,
                discovery.handle(), List.of(), null);
        var sink = connector.getPageSinkProvider().createPageSink(null, null, null);
        var splits = connector.getSplitManager().getSplits(null, null, discovery.handle(), null, null);
        assertThatThrownBy(connector::shutdown).hasMessageContaining("6 resources");
        assertThatThrownBy(plugins::close).hasMessageContaining("1 catalogs");
        assertThat(captured.get(0).getResource("plugin-test-resource")).isNotNull();
        assertThatThrownBy(() -> factory.validateConfiguration(Map.of())).hasMessageContaining("closing or closed");

        assertThat(input.readAllBytes()).containsExactly(2);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasMessage("fixture close failed");
        assertThatThrownBy(input::available).hasMessageContaining("requires close retry");
        output.close();
        page.close();
        sink.finishWithMetadata();
        sink.close();
        splits.close();
        accessor.close();
        assertThatThrownBy(connector::shutdown).hasMessageContaining("1 resources");
        input.close();
        input.close();
        connector.shutdown();
        connector.shutdown();
        plugins.close();
        assertThat(captured.get(0).getResource("plugin-test-resource")).isNull();
        assertThatThrownBy(() -> discovery.referenceSnapshot().apply("BRANCH", "main"))
                .hasMessageContaining("shutting down or closed");
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    @Test
    void successfulCursorDrainRemainsObservableAfterReleaseAndShutdownCanRetry() throws Exception {
        writePluginJar("runtime", true);
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime-retry-shutdown", Map.of(), null);
            var metadata = connector.getMetadata(null);
            var reader = metadata
                    .getScopedIndexSupport(indexSession())
                    .orElseThrow().getColumnValueReader(null, List.of()).orElseThrow();
            var cursor = reader.readColumns("retry-cursor", List.of());
            assertThat(cursor.isDrained()).isFalse();
            assertThatThrownBy(connector::shutdown).hasMessageContaining("2 resources");
            assertThatThrownBy(cursor::close).isInstanceOf(IOException.class).hasMessage("fixture cursor close failed");
            assertThat(cursor.isDrained()).isFalse();
            assertThatThrownBy(connector::shutdown).hasMessageContaining("2 resources");
            cursor.close();
            assertThat(cursor.isDrained()).isTrue();
            reader.close();
            assertThatThrownBy(connector::shutdown).hasMessage("fixture shutdown failed");
            assertThatThrownBy(() -> metadata.listSchemaNames(null)).hasMessageContaining("shutting down or closed");
            assertThatThrownBy(plugins::close).hasMessageContaining("1 catalogs");
            connector.shutdown();
            assertThat(cursor.isDrained()).isTrue();
        }
    }

    @Test
    void activeCommitCallbackRetainsCatalogAndRestoresHostContext() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            connector.registerCommitListener(event -> {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                assertThat(event.addedFiles()).containsExactly("file");
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("Timed out awaiting release");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(connector::healthCheck);
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(connector::shutdown).hasMessageContaining("undrained invocations");
                release.countDown();
                assertThat(result.get(5, TimeUnit.SECONDS).errorMessage()).isEmpty();
            } finally {
                release.countDown();
                executor.shutdownNow();
            }
            connector.shutdown();
        }
    }

    @Test
    void streamTransferRetainsItsOwnerWhileInvokingHostDestination() throws Exception {
        writePluginJar("runtime", true);
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            var connector = plugins.registry().require("test-plugin").create("runtime", Map.of(), null);
            try (var accessor = connector.getMetadata(null)
                    .getScopedIndexSupport(indexSession())
                    .orElseThrow().getFileSystemAccessor().orElseThrow();
                    var input = accessor.openInputStream("file")) {
                var entered = new CountDownLatch(1);
                var release = new CountDownLatch(1);
                var destination = new java.io.ByteArrayOutputStream() {
                    @Override
                    public synchronized void write(byte[] buffer, int offset, int length) {
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("Timed out awaiting release");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        super.write(buffer, offset, length);
                    }
                };
                var executor = Executors.newSingleThreadExecutor();
                try {
                    var transfer = executor.submit(() -> input.transferTo(destination));
                    assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(input::close).hasMessageContaining("in use or closing");
                    assertThatThrownBy(connector::shutdown).hasMessageContaining("undrained invocations");
                    release.countDown();
                    assertThat(transfer.get(5, TimeUnit.SECONDS)).isEqualTo(1);
                    assertThat(destination.toByteArray()).containsExactly(2);
                } finally {
                    release.countDown();
                    executor.shutdownNow();
                }
            }
            connector.shutdown();
        }
    }

    @Test
    void leasedServicePinsItsArtifactAndRestoresCallerDuringRetryableDrain() throws Exception {
        var artifact = writePluginJar("service", true);
        var caller = Thread.currentThread().getContextClassLoader();
        var plugins = open(ConnectorRole.COORDINATOR);
        try (var lease = plugins.acquireService("test-plugin", java.util.function.Supplier.class).orElseThrow()) {
            var sha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(Files.readAllBytes(artifact));
            var closure = org.pangrova.common.crypto.Sha256Digests.sha256();
            org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(closure,
                    "pangrova-connector-role-artifact-closure-v1");
            org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(closure, artifact.getFileName().toString());
            org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(closure, sha);
            assertThat(lease.requireIsolatedArtifactIdentity()).isEqualTo(new ConnectorServiceLease.ArtifactIdentity(
                    sha, java.util.HexFormat.of().formatHex(closure.digest())));
            assertThat(plugins.acquireService("missing", java.util.function.Supplier.class)).isEmpty();
            assertThat(lease.<Boolean>call(service -> Thread.currentThread().getContextClassLoader()
                    == service.getClass().getClassLoader())).isTrue();
            assertThatThrownBy(plugins::close).hasMessageContaining("1 services");
            var seen = new java.util.concurrent.atomic.AtomicReference<ClassLoader>();
            var checkpoint = ConnectorServiceLease.hostCallback(
                    () -> seen.set(Thread.currentThread().getContextClassLoader()));
            assertThat(lease.<Boolean>call(service -> {
                checkpoint.run();
                return "plugin-owned".equals(service.get())
                        && Thread.currentThread().getContextClassLoader() == service.getClass().getClassLoader();
            })).isTrue();
            assertThat(seen.get()).isSameAs(caller);
            assertThatThrownBy(() -> lease.closeAfter(() -> {
                throw new IllegalStateException("physical drain failed");
            })).hasMessage("physical drain failed");
            assertThatThrownBy(() -> lease.call(java.util.function.Supplier::get)).hasMessageContaining("closing");
            assertThatThrownBy(plugins::close).hasMessageContaining("1 services");
            lease.closeAfter(() -> assertThat(Thread.currentThread().getContextClassLoader()).isNotSameAs(caller));
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        } finally {
            plugins.close();
        }
    }

    @Test
    void shutdownReleasesJarResourcesAndClosesAdmission() throws Exception {
        writePluginJar("external", true);
        var plugins = open(ConnectorRole.COORDINATOR);
        var factory = plugins.registry().require("test-plugin");
        factory.validateConfiguration(Map.of());
        plugins.close();
        plugins.close();
        assertThatThrownBy(plugins::registry).hasMessageContaining("closed");
        assertThatThrownBy(() -> factory.validateConfiguration(Map.of())).hasMessageContaining("installation is closing or closed");
    }

    @Test
    void duplicateNamesAbortStartupAndARepairedDirectoryCanOpen() throws Exception {
        writePluginJar("a", true);
        var other = writePluginJar("b", true);
        var loaders = new java.util.ArrayList<org.pangrova.connector.runtime.classloader.PluginClassLoader>();
        var isolation = new org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory();
        assertThatThrownBy(() -> ConnectorPluginInventory.open(parent, ConnectorRole.COORDINATOR, Optional.of(root),
                (name, urls, host) -> {
                    var loader = isolation.createClassLoader(name, urls, host);
                    loaders.add(loader);
                    return loader;
                }, TestConnectorServiceDiscovery.INSTANCE)).isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Duplicate ConnectorFactory");
        assertThat(loaders).hasSize(2).allSatisfy(loader ->
                assertThat(loader.getResource("plugin-test-resource")).isNull());
        Files.delete(other);
        Files.delete(other.getParent());
        try (var plugins = open(ConnectorRole.COORDINATOR)) {
            plugins.registry().require("test-plugin").validateConfiguration(Map.of());
        }
    }

    @Test
    void rejectsParentFactoryAccidentallyListedByPlugin() throws Exception {
        writePluginJar("descriptor-only", false);
        assertThatThrownBy(() -> open(ConnectorRole.COORDINATOR)).isInstanceOf(java.util.ServiceConfigurationError.class)
                .hasMessageContaining(TestConnectorFactory.class.getName());
    }

    @Test
    void missingConfiguredRootAndEmptyPluginFailWhileEmptyRootCanOpen() throws Exception {
        try (var plugins = open(ConnectorRole.WORKER)) {
            assertThat(plugins.registry().names()).isEmpty();
        }
        assertThatThrownBy(() -> ConnectorPluginInventory.open(parent, ConnectorRole.WORKER,
                Optional.of(root.resolve("missing")), TestConnectorServiceDiscovery.INSTANCE))
                .isInstanceOf(ConfigurationException.class);
        Files.createDirectory(root.resolve("missing-provider"));
        assertThatThrownBy(() -> open(ConnectorRole.COORDINATOR)).hasMessageContaining("No connector factory");
    }

    private ConnectorPluginInventory open(ConnectorRole role) {
        return ConnectorPluginInventory.open(parent, role, Optional.of(root), TestConnectorServiceDiscovery.INSTANCE);
    }

    private Path writePluginJar(String directory, boolean includeFactory) throws IOException {
        Path path = Files.createDirectory(root.resolve(directory)).resolve("connector.jar");
        try (var jar = new JarOutputStream(Files.newOutputStream(path))) {
            jar.putNextEntry(new JarEntry("META-INF/services/" + ConnectorFactory.class.getName()));
            jar.write((TestConnectorFactory.class.getName() + "\n").getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
            if (includeFactory) {
                jar.putNextEntry(new JarEntry("META-INF/services/java.util.function.Supplier"));
                jar.write((TestConnectorFactory.Label.class.getName() + "\n").getBytes(StandardCharsets.UTF_8));
                jar.closeEntry();
            }
            jar.putNextEntry(new JarEntry("plugin-test-resource"));
            jar.write(1);
            jar.closeEntry();
            if (includeFactory) {
                writeClass(jar, TestConnectorFactory.class);
                writeClass(jar, RuntimeConnectorFixture.class);
            }
        }
        return path;
    }

    private void writeClass(JarOutputStream jar, Class<?> type) throws IOException {
        String name = type.getName().replace('.', '/') + ".class";
        jar.putNextEntry(new JarEntry(name));
        try (var bytes = java.util.Objects.requireNonNull(parent.getResourceAsStream(name))) {
            bytes.transferTo(jar);
        }
        jar.closeEntry();
        for (Class<?> child : type.getDeclaredClasses()) {
            writeClass(jar, child);
        }
    }
}
