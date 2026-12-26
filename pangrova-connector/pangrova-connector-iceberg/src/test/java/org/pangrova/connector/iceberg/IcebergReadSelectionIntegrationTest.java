package org.pangrova.connector.iceberg;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.IcebergInitialWriteSeed;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK commits and physical Parquet files; not a SQL/JNI execution proof. */
class IcebergReadSelectionIntegrationTest {
    @TempDir Path warehouse;
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("bound"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("queryId", "read", "tenant_id", "tenant"); }
    };

    @Test
    void originalCreateResolvesSnapshotAndBranchMetadataOnlyFromItsVerifiedEmptySeed() throws Exception {
        var name = new SchemaTableName("db", "seed");
        try (var catalog = catalog();
                var ca = new TestTlsAuthority(warehouse);
                var wire = IcebergRetainedFileIOTest.versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("iceberg-seed", "localhost", false)))) {
            Table live = create(catalog, name.table());
            write(live, 1);
            long newer = live.currentSnapshot().snapshotId();
            var ordinary = new IcebergMetadata(catalog, "bound");
            assertThat(ordinary.resolveSnapshotTimestamp(SESSION, name.schema(), name.table(), newer)).isPresent();
            assertThat(ordinary.resolveRefSnapshotId(SESSION, name, "BRANCH", "main")).hasValue(newer);

            var tls = TestHttpsEndpoint.trustContext(ca.root());
            var seed = originalSeed(name, wire.endpoint(), tls);
            var host = (ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                    ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "deployment" -> seed.catalog().deployment();
                        case "retainedIcebergSnapshot" -> Optional.empty();
                        case "initialIcebergWriteSeed", "retainedIcebergInitialSeed" -> {
                            assertThat(args[0]).isEqualTo(seed.key());
                            yield Optional.of(seed);
                        }
                        default -> throw new AssertionError(method);
                    });
            var reads = new IcebergAcceptedReads(Optional.of(host), () -> IcebergRetainedFileIOTest.provider(tls));
            var metadata = new IcebergMetadata(catalog, "bound", IcebergMetadata.DEFAULT_PIN_TTL_MS,
                    IcebergMetadata.DEFAULT_COMMIT_TIMEOUT_MS, Set.of(), null, true,
                    new IcebergMetadata.HostPorts(reads, Optional.empty()));
            var handle = metadata.getTableHandle(SESSION, name);
            wire.clearRequests();
            assertThat(metadata.resolveSnapshotTimestamp(SESSION, name.schema(), name.table(), newer)).isEmpty();
            assertThat(metadata.resolveRefSnapshotId(SESSION, name, "BRANCH", "main")).isEmpty();
            assertThat(metadata.listSnapshotReferences(SESSION, handle)).isEmpty();
            assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isIn("GET", "HEAD");
                assertThat(request.query()).isEqualTo("versionId=" + seed.metadata().revision().versionId());
            });
            assertThatThrownBy(() -> metadata.getSystemTable(SESSION, handle, "refs"))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("original manifest");
        }
    }

    @Test
    void selectedNativePublicReadRechecksActualQueryAndNeverFallsBackToOrdinaryCatalog() throws Exception {
        var name = new SchemaTableName("db", "seed");
        try (var catalog = catalog();
                var ca = new TestTlsAuthority(warehouse);
                var wire = IcebergRetainedFileIOTest.versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("iceberg-selected-seed", "localhost", false)))) {
            // Actual ordinary catalog contains a different nonempty table under
            // the same name. A missed selected result must not read it.
            Table ordinary = create(catalog, name.table());
            write(ordinary, 19);
            long foreignSnapshot = ordinary.currentSnapshot().snapshotId();
            var tls = TestHttpsEndpoint.trustContext(ca.root());
            var seed = originalSeed(name, wire.endpoint(), tls);
            var query = new TestSelectedQuery();
            var allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
            var present = new java.util.concurrent.atomic.AtomicBoolean(true);
            var selected = (ManagedSourceCatalog.SelectedNative) java.lang.reflect.Proxy.newProxyInstance(
                    ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.SelectedNative.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("deployment")) return seed.catalog().deployment();
                        if (method.getName().equals("selectedDeclaration")) return seed.catalog();
                        var caller = (ConnectorSession) args[0];
                        if (caller.getQueryAuthority().orElse(null) != query || !allowed.get()
                                || !caller.getUser().equals("reader")
                                || !caller.getProperties().get("tenant_id").equals("tenant")) {
                            throw new SecurityException("Test selected owner denied this original read");
                        }
                        return switch (method.getName()) {
                            case "selectedIcebergSnapshot" -> Optional.empty();
                            case "selectedIcebergInitialSeed" -> {
                                assertThat(args[1]).isEqualTo(seed.key());
                                yield present.get() ? Optional.of(seed) : Optional.empty();
                            }
                            default -> throw new AssertionError(method);
                        };
                    });
            var reads = new IcebergAcceptedReads(Optional.of(selected), () -> IcebergRetainedFileIOTest.provider(tls));
            var metadata = new IcebergMetadata(catalog, "bound", IcebergMetadata.DEFAULT_PIN_TTL_MS,
                    IcebergMetadata.DEFAULT_COMMIT_TIMEOUT_MS, Set.of(), null, true,
                    new IcebergMetadata.HostPorts(reads, Optional.empty()));
            var session = selectedSession(Optional.of(query), "tenant", "reader");
            wire.clearRequests();
            assertThatThrownBy(() -> metadata.getTableHandle(SESSION, name))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.getTableHandle(selectedSession(Optional.of(query), "foreign", "reader"),
                    name)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.getTableHandle(selectedSession(Optional.of(query), "tenant", "other"),
                    name)).isInstanceOf(SecurityException.class);
            assertThat(wire.requests()).isEmpty();

            var handle = metadata.getTableHandle(session, name);
            assertThat(handle).isNotNull();
            assertThat(metadata.describeNamedTable(session, name)).isPresent();
            assertThat(metadata.resolveSnapshotTimestamp(session, name.schema(), name.table(), foreignSnapshot)).isEmpty();
            assertThat(metadata.listSnapshotReferences(session, handle)).isEmpty();
            assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isIn("GET", "HEAD");
                assertThat(request.query()).isEqualTo("versionId=" + seed.metadata().revision().versionId());
            });
            assertThat(query.operations.get()).isZero();
            present.set(false);
            wire.clearRequests();
            assertThat(metadata.getTableHandle(session, name)).isNull();
            assertThat(metadata.describeNamedTable(session, name)).isEmpty();
            assertThat(wire.requests()).isEmpty();

            present.set(true);
            allowed.set(false);
            assertThatThrownBy(() -> metadata.getTableHandle(session, name)).isInstanceOf(SecurityException.class);
            assertThat(wire.requests()).isEmpty();
            allowed.set(true);
            query.closed.set(true);
            assertThatThrownBy(() -> metadata.getTableHandle(session, name)).isInstanceOf(SecurityException.class);
            assertThat(wire.requests()).isEmpty();
            assertThat(query.operations.get()).isZero();
        }
    }

    @Test
    void selectedSplitCloseWaitsForInFlightOriginalAuthorizationAndReleasesExactlyOnce() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var closeStarted = new java.util.concurrent.CountDownLatch(2);
        var physicalCloses = new java.util.concurrent.atomic.AtomicInteger();
        var permitCloses = new java.util.concurrent.atomic.AtomicInteger();
        var physicalReads = new java.util.concurrent.atomic.AtomicInteger();
        var original = new ConnectorSplitSource() {
            @Override public List<org.pangrova.connector.api.metadata.ConnectorSplit> getNextBatch(int size) {
                assertThat(permitCloses.get()).isZero();
                physicalReads.incrementAndGet();
                return List.of();
            }
            @Override public boolean isFinished() { return false; }
            @Override public void close() { physicalCloses.incrementAndGet(); }
        };
        var selected = IcebergAcceptedReads.selectedSplits(original, permitCloses::incrementAndGet, () -> {
            entered.countDown();
            try {
                if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw new AssertionError("Selected original authority was not released");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            }
            assertThat(permitCloses.get()).isZero();
        });
        var executor = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            var read = executor.submit(() -> selected.getNextBatch(4));
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var firstClose = executor.submit(() -> {
                closeStarted.countDown();
                selected.close();
            });
            var secondClose = executor.submit(() -> {
                closeStarted.countDown();
                selected.close();
            });
            assertThat(closeStarted.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(permitCloses.get()).isZero();
            assertThat(physicalCloses.get()).isZero();
            assertThat(firstClose.isDone()).isFalse();
            assertThat(secondClose.isDone()).isFalse();
            release.countDown();
            assertThat(read.get(5, java.util.concurrent.TimeUnit.SECONDS)).isEmpty();
            firstClose.get(5, java.util.concurrent.TimeUnit.SECONDS);
            secondClose.get(5, java.util.concurrent.TimeUnit.SECONDS);
            selected.close();
            assertThat(physicalReads.get()).isEqualTo(1);
            assertThat(physicalCloses.get()).isEqualTo(1);
            assertThat(permitCloses.get()).isEqualTo(1);
            assertThat(selected.isFinished()).isTrue();
            assertThatThrownBy(() -> selected.getNextBatch(4)).isInstanceOf(IllegalStateException.class);
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
    }

    private static ConnectorSession selectedSession(
            Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> query, String tenant, String principal) {
        return new ConnectorSession() {
            @Override public String getUser() { return principal; }
            @Override public Optional<String> getCatalog() { return Optional.of("bound"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() {
                // Deliberately identical text query ID even without a real query authority.
                return Map.of("queryId", "read", "tenant_id", tenant);
            }
            @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return query;
            }
        };
    }

    private static final class TestSelectedQuery implements org.pangrova.connector.api.query.ConnectorQueryAuthority {
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();
        private final java.util.concurrent.atomic.AtomicInteger operations = new java.util.concurrent.atomic.AtomicInteger();

        @Override public String queryId() { return "read"; }
        @Override public boolean isClosed() { return closed.get(); }
        @Override public void requireDrained() {
            if (operations.get() != 0) throw new IllegalStateException("Selected query not drained");
        }
        @Override public org.pangrova.connector.api.query.ConnectorQueryOperation enterOperation() {
            if (closed.get()) throw new IllegalStateException("Selected query closed");
            operations.incrementAndGet();
            return operations::decrementAndGet;
        }
    }

    private static IcebergInitialWriteSeed originalSeed(SchemaTableName name, String endpoint,
            javax.net.ssl.SSLContext tls) throws Exception {
        String warehouseUri = "oss://fixture-bucket/warehouse";
        String root = warehouseUri + "/seed";
        String relative = "metadata/00000.metadata.json";
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("bound", "original", 1),
                "iceberg", Map.of("type", "jdbc", "warehouse", warehouseUri,
                        "native.storage.oss.endpoint", endpoint, "native.storage.oss.region", "cn-hangzhou",
                        "native.storage.oss.path-style-access", "true"), Set.of("tenant"));
        var location = IcebergReservedWritePlan.location(declaration, root);
        var table = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), root,
                Map.of("format-version", "2"));
        byte[] bytes = TableMetadataParser.toJson(table).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try (var store = IcebergRetainedFileIOTest.provider(tls)) {
            var revision = store.accessor(location.profile()).putReservedRevision(location, relative,
                    new java.io.ByteArrayInputStream(bytes), bytes.length, "application/json");
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root);
            var exact = new CatalogObjectMembership.ExactReceipt(root + "/" + relative, revision,
                    Sha256Digests.sha256Hex(bytes));
            var membership = CatalogObjectMembership.retained(scope,
                    List.of(exact.toMembershipReceipt(scope)).iterator());
            return new IcebergInitialWriteSeed(declaration, new SourceTableKey("tenant", name),
                    UUID.fromString(table.uuid()), root, exact.uri(), new RetainedIcebergSnapshot.Member(revision,
                    exact.sha256()), membership.digest(scope));
        }
    }

    @Test
    void identityPartitionUsesItsSelectedFieldIdAcrossRenameAndNameReuse() throws Exception {
        try (var catalog = catalog()) {
            var schema = new Schema(Types.NestedField.optional(1, "area", Types.StringType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("area", "area_key").build();
            var name = new SchemaTableName("db", "areas");
            var table = catalog.createTable(TableIdentifier.of(name.schema(), name.table()), schema, spec,
                    Map.of("format-version", "2"));
            var append = table.newAppend();
            for (String value : new String[]{"west", "null", null}) {
                var row = GenericRecord.create(table.schema());
                row.setField("area", value);
                var partition = new org.apache.iceberg.PartitionKey(table.spec(), table.schema());
                partition.partition(row);
                var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
                var writer = Parquet.writeData(output).schema(table.schema())
                        .createWriterFunc(GenericParquetWriter::create)
                        .withSpec(table.spec()).withPartition(partition).build();
                try (writer) {
                    writer.write(row);
                }
                append.appendFile(writer.toDataFile());
            }
            append.commit();
            String original = Long.toString(table.currentSnapshot().snapshotId());
            table.updateSchema().renameColumn("area", "region").commit();
            table.updateSchema().addColumn("area", Types.StringType.get()).commit();

            var metadata = new IcebergMetadata(catalog, "bound");
            var handle = metadata.getTableHandle(SESSION, name);
            var manager = new IcebergSplitManager("bound", catalog, new IcebergExpressionToSubstrait());
            for (boolean history : new boolean[]{false, true}) {
                var binding = metadata.bindRead(SESSION, history ? handle.withTimeTravelSnapshot(original) : handle);
                var planned = drainSplits(manager.getBoundSplits(ConnectorTransactionHandle.empty(), SESSION,
                        metadata, binding, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()));
                String column = history ? "area" : "region";
                assertThat(planned.stream().map(DataSplitProtoCodec::stringPartitionValues).toList())
                        .containsExactlyInAnyOrder(Map.of(column, "west"), Map.of(column, "null"), Map.of());
            }
        }
    }

    @Test
    void schemaIdentityKeepsAFieldAcrossRenameAndDoesNotReuseItAfterReplacement() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "field_identity");
            var metadata = new IcebergMetadata(catalog, "bound");
            var original = bind(metadata, "field_identity").schemaIdentity().orElseThrow();
            int originalId = original.fields().get(0).fieldId().orElseThrow();
            table.updateSchema().renameColumn("id", "renamed").commit();
            var renamed = bind(metadata, "field_identity").schemaIdentity().orElseThrow();
            assertThat(renamed.fields().get(0).name()).isEqualTo("renamed");
            assertThat(renamed.fields().get(0).fieldId().orElseThrow()).isEqualTo(originalId);
            table.updateSchema().deleteColumn("renamed").addColumn("id", Types.LongType.get()).commit();
            var replacement = bind(metadata, "field_identity").schemaIdentity().orElseThrow();
            assertThat(replacement.fields().get(0).fieldId().orElseThrow()).isNotEqualTo(originalId);
            assertThat(replacement.tableIdentity().formatTableUuid()).isEqualTo(original.tableIdentity().formatTableUuid());
            assertThat(replacement.stability()).isEqualTo(
                    org.pangrova.connector.api.enums.FieldIdStability
                            .NON_REUSABLE_NAMESPACE);
        }
    }

    @Test
    void statisticsAndWireSplitsRetainTheSelectedCommitAfterAnotherAppend() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "rows");
            write(table, 3);
            var metadata = new IcebergMetadata(catalog, "bound");
            var binding = bind(metadata, "rows");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "rows"));
            var version = metadata.observeVersion(SESSION, handle).orElseThrow();
            assertThat(binding.statisticsVersion()).contains(version);
            long selected = table.currentSnapshot().snapshotId();
            String selectedToken = new org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata(
                    catalog, "db", "rows").currentSnapshotId().orElseThrow();
            assertThat(selectedToken).isEqualTo(Long.toString(selected));
            write(table, 5);
            metadata.validateReadBinding(SESSION, binding);
            assertThat(binding.statistics().rowCount()).isEqualTo(3);
            assertThat(binding.statistics().dataSize()).isPositive();
            assertThat(binding.statistics().sourceWorkUnits()).isEqualTo(1);
            assertThat(binding.statistics().columnStats()).containsKey("id");
            assertThat(binding.statistics().columnStats().get("id").avgSize()).isEqualTo(-1.0);
            assertThat(binding.snapshotId().orElseThrow()).isEqualTo(selected);
            var splits = splits(catalog, binding);
            assertThat(splits).hasSize(1);
            assertThat(splits).allSatisfy(split -> assertThat(split.getSourceSnapshot()).isEqualTo(selectedToken));
            var current = bind(metadata, "rows");
            assertThat(current.statistics().rowCount()).isEqualTo(8);
            assertThat(current.statistics().sourceWorkUnits()).isEqualTo(2);
            assertThat(current.statisticsVersion())
                    .hasValueSatisfying(currentVersion -> assertThat(currentVersion).isNotEqualTo(version));
            assertThat(metadata.bindRead(SESSION, handle.withTimeTravelSnapshot(selectedToken))
                    .statisticsVersion()).isEmpty();
        }
    }

    @Test
    void readBindingUsesExactEmbeddedNdvAndLeavesFileAggregationToStatisticsCollection() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "metadata_statistics");
            write(table, 3);
            var snapshot = table.currentSnapshot();
            long id = snapshot.snapshotId();
            long sequence = snapshot.sequenceNumber();
            String theta = org.apache.iceberg.puffin.StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1;
            var exact = new org.apache.iceberg.GenericBlobMetadata(theta, id, sequence, List.of(1), Map.of("ndv", "3"));
            var stale = new org.apache.iceberg.GenericBlobMetadata(
                    theta, id, sequence + 1, List.of(1), Map.of("ndv", "40"));
            var composite = new org.apache.iceberg.GenericBlobMetadata(
                    theta, id, sequence, List.of(1, 2), Map.of("ndv", "80"));
            table.updateStatistics().setStatistics(new org.apache.iceberg.GenericStatisticsFile(id,
                    table.location() + "/metadata/statistics.puffin", 128, 32, List.of(exact, stale, composite))).commit();

            var metadata = new IcebergMetadata(catalog, "bound");
            var planning = bind(metadata, "metadata_statistics").statistics();
            assertThat(planning.rowCount()).isEqualTo(3);
            assertThat(planning.columnStats().get("id").ndv()).isEqualTo(3);
            assertThat(planning.columnStats().get("id").min()).isNull();
            assertThat(planning.columnStats().get("id").max()).isNull();
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "metadata_statistics"));
            var detailed = metadata.getTableStatistics(SESSION, handle).columnStats().get("id");
            assertThat(detailed.ndv()).isEqualTo(3);
            assertThat(detailed.min()).isEqualTo(0L);
            assertThat(detailed.max()).isEqualTo(2L);

            table.refresh();
            write(table, 1);
            assertThat(bind(metadata, "metadata_statistics").statistics().columnStats().get("id").ndv()).isEqualTo(-1);
        }
    }

    @Test
    void ordinaryReadKeepsCurrentSchemaWhereasExplicitVersionUsesHistoricalSchema() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "schema");
            write(table, 2);
            long selected = table.currentSnapshot().snapshotId();
            String selectedToken = new org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata(
                    catalog, "db", "schema").currentSnapshotId().orElseThrow();
            assertThat(selectedToken).isEqualTo(Long.toString(selected));
            table.updateSchema().addColumn("added", Types.StringType.get()).commit();
            var metadata = new IcebergMetadata(catalog, "bound");
            var liveHandle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "schema"));
            var liveIdentity = metadata.getTableIdentity(SESSION, liveHandle);
            var current = metadata.bindReadWithIdentityCheck(SESSION, liveHandle, liveHandle,
                    actual -> assertThat(actual).isEqualTo(liveIdentity));
            assertThat(current.snapshotId().orElseThrow()).isEqualTo(selected);
            assertThat(current.declaration().metadata().columns()).containsExactly("id", "added");
            var selectedHandle = (org.pangrova.connector.iceberg.handle.IcebergTableHandle) current.handle();
            assertThat(current.schemaIdentity().orElseThrow().tableIdentity().schemaFingerprint())
                    .isEqualTo(Sha256Digests.sha256Hex(selectedHandle.schemaJson()));
            String identityKey = org.pangrova.connector.iceberg.handle.IcebergTableHandle.SOURCE_IDENTITY_PROPERTY;
            assertThat(selectedHandle.withLimit(1).properties()).containsKey(identityKey);
            assertThat(selectedHandle.withSnapshotId(selected).properties()).doesNotContainKey(identityKey);
            assertThat(selectedHandle.withoutSnapshotId().properties()).doesNotContainKey(identityKey);
            assertThat(selectedHandle.withIncrementalRead(selected, selected).properties()).doesNotContainKey(identityKey);
            var oldHandle = liveHandle.withTimeTravelSnapshot(selectedToken);
            var historical = metadata.bindReadWithIdentityCheck(SESSION, liveHandle, oldHandle,
                    actual -> assertThat(actual).isEqualTo(liveIdentity));
            assertThat(historical.declaration().requireExactDeclaration().columns()).containsExactly("id");
            assertThat(current.schemaIdentity().orElseThrow().tableIdentity().schemaFingerprint())
                    .isNotEqualTo(historical.schemaIdentity().orElseThrow().tableIdentity().schemaFingerprint());
            var historicalHandle = (org.pangrova.connector.iceberg.handle.IcebergTableHandle) historical.handle();
            assertThat(historical.schemaIdentity().orElseThrow().tableIdentity().schemaFingerprint())
                    .isEqualTo(Sha256Digests.sha256Hex(historicalHandle.schemaJson()));
            assertThat(historical.schemaIdentity().orElseThrow().fields()).hasSize(1);
            assertThat(org.pangrova.connector.api.metadata.table.ColumnSchemaEncoding.encode(
                    current.schemaIdentity().orElseThrow().fields().get(0)))
                    .isEqualTo(org.pangrova.connector.api.metadata.table.ColumnSchemaEncoding.encode(
                            historical.schemaIdentity().orElseThrow().fields().get(0)));
            assertThat(splits(catalog, current)).hasSize(1);
            assertThat(splits(catalog, historical)).hasSize(1);
        }
    }

    @Test
    void boundHistoricalSplitDoesNotReopenDeclarationHistory() throws Exception {
        try (var catalog = new HadoopCatalog()) {
            catalog.setConf(new Configuration());
            catalog.initialize("bound", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString(),
                    CatalogProperties.FILE_IO_IMPL, CountingFileIO.class.getName()));
            catalog.createNamespace(Namespace.of("db"));
            Table table = create(catalog, "historical");
            write(table, 2);
            long snapshotId = table.currentSnapshot().snapshotId();
            String snapshotToken = new org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata(
                    catalog, "db", "historical").currentSnapshotId().orElseThrow();
            assertThat(snapshotToken).isEqualTo(Long.toString(snapshotId));
            table.updateSchema().renameColumn("id", "current_id").commit();
            for (int i = 0; i < 3; i++) {
                table.updateProperties().set("test.revision", Integer.toString(i)).commit();
            }
            table.refresh();
            Set<String> predecessors = ((HasTableOperations) table).operations().current().previousFiles().stream()
                    .map(entry -> entry.file()).collect(Collectors.toUnmodifiableSet());
            var io = (CountingFileIO) table.io();
            var metadata = new IcebergMetadata(catalog, "bound");
            var live = metadata.getTableHandle(SESSION, new SchemaTableName("db", "historical"));
            long beforeBinding = io.reads(predecessors);
            var binding = metadata.bindRead(SESSION, live.withTimeTravelSnapshot(snapshotToken));
            assertThat(binding.declaration().requireExactDeclaration().columns()).containsExactly("id");
            long afterBinding = io.reads(predecessors);
            assertThat(afterBinding - beforeBinding).isEqualTo(5L);

            var manager = new IcebergSplitManager("bound", catalog, new IcebergExpressionToSubstrait());
            var planned = drainSplits(manager.getBoundSplits(ConnectorTransactionHandle.empty(), SESSION,
                    metadata, binding, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()));
            assertThat(planned).singleElement()
                    .satisfies(split -> assertThat(split.getSourceSnapshot()).isEqualTo(snapshotToken));
            assertThat(io.reads(predecessors) - afterBinding).isZero();
        }
    }

    @Test
    void incrementalRangeDoesNotBorrowEndSnapshotTableStatistics() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "incremental");
            write(table, 3);
            long first = table.currentSnapshot().snapshotId();
            write(table, 5);
            long second = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "bound");
            var selector = (org.pangrova.connector.iceberg.handle.IcebergTableHandle)
                    metadata.getTableHandle(SESSION, new SchemaTableName("db", "incremental"));
            var interval = selector.withIncrementalRead(first, second);
            var binding = metadata.bindRead(SESSION, interval);

            assertThat(binding.statistics().rowCount()).isEqualTo(-1);
            assertThat(binding.statistics().dataSize()).isEqualTo(-1);
            assertThat(binding.statistics().sourceWorkUnits()).isEqualTo(-1);
            assertThat(metadata.getTableStatistics(SESSION, interval)).isSameAs(
                    org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN);
            assertThat(splits(catalog, binding)).hasSize(1);
            assertThat(bind(metadata, "incremental").statistics().sourceWorkUnits()).isEqualTo(2);
        }
    }

    @Test
    void emptyBindingStaysEmptyAcrossTheFirstCommitAndRejectsReplacement() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "empty");
            var metadata = new IcebergMetadata(catalog, "bound");
            var empty = bind(metadata, "empty");
            assertThat(empty.state()).isEqualTo(ReadSnapshotState.EMPTY);
            assertThat(empty.snapshotId()).isEmpty();
            assertThat(empty.statistics().rowCount()).isZero();
            assertThat(empty.statistics().sourceWorkUnits()).isZero();
            write(table, 2);
            metadata.validateReadBinding(SESSION, empty);
            // EMPTY is consumed without invoking a live SDK scan by SplitFetcher.
            assertThat(empty.statistics().rowCount()).isZero();
            catalog.dropTable(TableIdentifier.of("db", "empty"), false);
            create(catalog, "empty");
            assertThatThrownBy(() -> metadata.validateReadBinding(SESSION, empty))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("identity changed");
        }
    }

    @Test
    void expiredSelectedSnapshotFailsInsteadOfReadingTheLatest() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "expired");
            write(table, 2);
            var metadata = new IcebergMetadata(catalog, "bound");
            var selected = bind(metadata, "expired");
            write(table, 4);
            table.expireSnapshots().expireSnapshotId(selected.snapshotId().orElseThrow()).commit();
            assertThatThrownBy(() -> metadata.validateReadBinding(SESSION, selected))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("unavailable");
            assertThatThrownBy(() -> splits(catalog, selected))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("unavailable");
        }
    }

    @Test
    void aCatalogWrapperCannotServeAnExpiredBoundSnapshotFromItsCache() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "cached_expired");
            write(table, 2);
            var cached = org.apache.iceberg.CachingCatalog.wrap(catalog);
            var metadata = new IcebergMetadata(cached, "bound");
            var selected = bind(metadata, "cached_expired");
            write(table, 4);
            table.expireSnapshots().expireSnapshotId(selected.snapshotId().orElseThrow()).commit();
            var manager = new IcebergSplitManager("bound", cached, new IcebergExpressionToSubstrait());

            assertThatThrownBy(() -> manager.getBoundSplits(ConnectorTransactionHandle.empty(),
                    SESSION, metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("unavailable");
        }
    }

    @Test
    void retiringAnOriginalGenerationCannotPurgeALaterSnapshotAfterRollback() throws Exception {
        try (var catalog = catalog()) {
            String name = "retained_after_rollback";
            var table = create(catalog, name);
            write(table, 2);
            long original = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "bound");
            var key = new SchemaTableName("db", name);
            var allocation = metadata.getTableIdentity(SESSION, metadata.getTableHandle(SESSION, key)).orElseThrow();
            write(table, 3);
            long later = table.currentSnapshot().snapshotId();
            table.manageSnapshots().rollbackTo(original).commit();
            var current = metadata.getTableHandle(SESSION, key);
            assertThat(metadata.getTableIdentity(SESSION, current)).contains(allocation);
            assertThat(bind(metadata, name).snapshotId()).hasValue(original);
            assertThatThrownBy(() -> metadata.retireMaterializationOutput(
                    SESSION, current, allocation, java.util.OptionalLong.of(original)))
                    .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                    .hasMessageContaining("changed before retirement");
            var retained = catalog.loadTable(TableIdentifier.of("db", name));
            assertThat(retained.refs().keySet()).containsExactly("main");
            assertThat(retained.currentSnapshot().snapshotId()).isEqualTo(original);
            assertThat(retained.snapshot(later)).isNotNull();
            try (var files = retained.newScan().useSnapshot(later).planFiles()) {
                assertThat(files).hasSize(2);
            }
        }
    }

    @Test
    void refsBindingPinsMetadataObjectAcrossReferenceChanges() throws Exception {
        try (var catalog = catalog()) {
            Table table = create(catalog, "reference_rows");
            write(table, 2);
            long snapshot = table.currentSnapshot().snapshotId();
            table.manageSnapshots().createTag("release", snapshot).commit();
            var metadata = new IcebergMetadata(catalog, "bound");
            var selected = bind(metadata, "reference_rows$refs");
            assertThat(selected.state()).isEqualTo(ReadSnapshotState.METADATA);
            assertThat(selected.declaration().requireExactDeclaration().columns()).containsExactly(
                    "name", "type", "snapshot_id", "max_reference_age_in_ms",
                    "min_snapshots_to_keep", "max_snapshot_age_in_ms");
            var original = splits(catalog, selected).get(0);
            var detail = original.getFileDetail();
            assertThat(detail.getSystemTable().getKind())
                    .isEqualTo(org.pangrova.protocol.v2.SystemTableSplitDetail.Kind.ICEBERG_REFS);
            assertThat(original.getSourceId()).endsWith("reference_rows$refs");
            assertThat(original.getSourceSnapshot()).isEqualTo(selected.sourceIdentity());
            table.manageSnapshots().removeTag("release").createBranch("audit", snapshot).commit();
            metadata.validateReadBinding(SESSION, selected);
            assertThat(splits(catalog, selected).get(0)).isEqualTo(original);
            assertThat(bind(metadata, "reference_rows$refs").sourceIdentity())
                    .isNotEqualTo(selected.sourceIdentity());
        }
    }

    @Test
    void nativeListingsMapReferenceKindsWithoutInventingNewSchemas() throws Exception {
        try (var catalog = catalog()) {
            var metadata = new IcebergMetadata(catalog, "bound");
            var tags = metadata.getMetadataListing(SESSION,
                    org.pangrova.connector.api.enums.MetadataTableKind.TAGS).orElseThrow();
            var branches = metadata.getMetadataListing(SESSION,
                    org.pangrova.connector.api.enums.MetadataTableKind.BRANCHES).orElseThrow();
            assertThat(tags.source()).isEqualTo(org.pangrova.connector.api.enums.MetadataTableKind.REFS);
            assertThat(tags.equalityFilters()).containsExactlyEntriesOf(Map.of("type", "TAG"));
            assertThat(branches.source()).isEqualTo(org.pangrova.connector.api.enums.MetadataTableKind.REFS);
            assertThat(branches.equalityFilters()).containsExactlyEntriesOf(Map.of("type", "BRANCH"));
            assertThat(metadata.getMetadataListing(SESSION,
                    org.pangrova.connector.api.enums.MetadataTableKind.OPTIONS)).isEmpty();
        }
    }

    @Test
    void branchCreationPublishesHistoricalSourceAndRetentionTogether() throws Exception {
        try (var catalog = catalog()) {
            var table = create(catalog, "branch_options");
            write(table, 1);
            long historical = table.currentSnapshot().snapshotId();
            write(table, 2);
            long main = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "iceberg");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "branch_options"));
            metadata.createBranch(SESSION, handle, "retained",
                    new org.pangrova.connector.api.metadata.BranchCreationOptions(
                            java.util.OptionalLong.of(historical), Optional.empty(),
                            java.util.OptionalLong.of(604_800_000)));
            table.refresh();
            assertThat(table.refs().get("retained").snapshotId()).isEqualTo(historical);
            assertThat(table.refs().get("retained").maxRefAgeMs()).isEqualTo(604_800_000L);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(main);
        }
    }

    @Test
    void branchSourceTagIsExactAndMissingTagCannotCreateAReference() throws Exception {
        try (var catalog = catalog()) {
            var table = create(catalog, "branch_tag_source");
            write(table, 1);
            long historical = table.currentSnapshot().snapshotId();
            table.manageSnapshots().createTag("release", historical).commit();
            write(table, 2);
            var metadata = new IcebergMetadata(catalog, "iceberg");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "branch_tag_source"));
            metadata.createBranch(SESSION, handle, "from_release",
                    new org.pangrova.connector.api.metadata.BranchCreationOptions(
                            java.util.OptionalLong.empty(), Optional.of("release"), java.util.OptionalLong.empty()));
            assertThatThrownBy(() -> metadata.createBranch(SESSION, handle, "must_not_exist",
                    new org.pangrova.connector.api.metadata.BranchCreationOptions(
                            java.util.OptionalLong.empty(), Optional.of("missing"), java.util.OptionalLong.empty())))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source tag not found");
            table.refresh();
            assertThat(table.refs().get("from_release").snapshotId()).isEqualTo(historical);
            assertThat(table.refs()).doesNotContainKey("must_not_exist");
        }
    }

    private HadoopCatalog catalog() {
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table create(HadoopCatalog catalog, String name) {
        return catalog.createTable(TableIdentifier.of("db", name), SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2", "write.metadata.metrics.default", "full"));
    }

    private static ConnectorReadSelection bind(IcebergMetadata metadata, String name) {
        return metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, new SchemaTableName("db", name)));
    }

    private static void write(Table table, int rows) throws Exception {
        var writer = Parquet.<Record>writeData(table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            for (int row = 0; row < rows; row++) {
                var record = GenericRecord.create(table.schema());
                record.setField("id", (long) row);
                writer.write(record);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
    }

    private static List<org.pangrova.protocol.v2.DataSplit> splits(HadoopCatalog catalog,
            ConnectorReadSelection binding) throws Exception {
        var manager = new IcebergSplitManager("bound", catalog, new IcebergExpressionToSubstrait());
        return drainSplits(manager.getSplits(ConnectorTransactionHandle.empty(), SESSION, binding.handle(),
                DynamicFilter.ALL, Constraint.EMPTY));
    }

    private static List<org.pangrova.protocol.v2.DataSplit> drainSplits(ConnectorSplitSource source) throws Exception {
        List<org.pangrova.protocol.v2.DataSplit> result = new ArrayList<>();
        try {
            while (!source.isFinished()) {
                for (var split : source.getNextBatch(100)) {
                    result.add(org.pangrova.protocol.v2.DataSplit.parseFrom(CanonicalConnectorSplit.from(split).toByteArray()));
                }
            }
        } finally {
            source.close();
        }
        return result;
    }

    public static final class CountingFileIO extends HadoopFileIO {
        private final ConcurrentLinkedQueue<String> reads = new ConcurrentLinkedQueue<>();

        @Override
        public InputFile newInputFile(String path) {
            reads.add(path);
            return super.newInputFile(path);
        }

        long reads(Set<String> locations) {
            return reads.stream().filter(locations::contains).count();
        }
    }
}
