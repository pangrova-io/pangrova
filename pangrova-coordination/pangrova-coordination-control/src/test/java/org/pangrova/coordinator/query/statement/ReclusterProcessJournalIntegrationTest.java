package org.pangrova.coordinator.query.statement;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.parser.api.ast.statement.ReclusterTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.protocol.rest.maintenance.ReclusterStageRequest;
import org.pangrova.protocol.rest.maintenance.ReclusterStageResult;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Process-local SDK staging/publication/recovery with a real shared PostgreSQL
 * journal and lease. Separate JVMs use the existing request/result DTOs on
 * fixture-local files; this does not exercise the production Worker HTTP route.
 */
@Tag("integration")
class ReclusterProcessJournalIntegrationTest extends ContainerTestBase {

    private static final String TABLE_NAME = "events";
    private static final TableIdentifier TABLE = TableIdentifier.of("db", TABLE_NAME);
    private static final SchemaTableName NAME = new SchemaTableName("db", TABLE_NAME);
    private static final String VALUE = "partition_value";
    private static final String REVISION = "clustering_revision";
    private static final String TENANT = "recluster-process-tenant";
    private static final String PRINCIPAL = "recluster-process-user";
    private static final Duration TTL = Duration.ofMinutes(3);
    private static final Duration PROCESS_LIMIT = Duration.ofMinutes(3);

    @TempDir Path workspace;

    @Test
    void rangePublicationAndFencedRecoveryAcrossIndependentJvms() throws Exception {
        verify((PGSimpleDataSource) MigratedPostgres.create(), workspace);
    }

    static void verify(PGSimpleDataSource db, Path root) throws Exception {
        for (Scope scope : Scope.values()) {
            verifyScope(db, Files.createDirectories(root.resolve(scope.name())), scope);
        }
    }

    private static void verifyScope(PGSimpleDataSource db, Path root, Scope scope) throws Exception {
        var fixture = new Fixture(db, root, scope);
        try (var physical = fixture.open()) {
            var table = fixture.create(physical.catalog());
            var expected = rows(table, table.currentSnapshot().snapshotId());
            var outside = paths(table, "outside-");
            assertThat(expected).hasSize(7);
            assertThat(outside).hasSize(3);
            long initial = table.currentSnapshot().snapshotId();

            var published = fixture.run(Role.PUBLISH);
            assertThat(published.snapshot()).isNotEqualTo(initial);
            assertThat(published.revision()).startsWith(scope.name().toLowerCase(Locale.ROOT) + ":");
            assertThat(published.stagedFiles()).isEqualTo(2);
            assertThat(fixture.latest().state()).isEqualTo(MaintenanceRunState.RUNNING);
            assertThat(fixture.latest().details()).containsEntry(REVISION, published.revision());
            assertThat(paths(table, "outside-")).containsExactlyInAnyOrderElementsOf(outside);
            assertThat(paths(table, "inside-")).isEmpty();
            assertThat(paths(table, "recluster-")).hasSize(2);
            assertThat(rows(table, published.snapshot())).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(rows(table, initial)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published.snapshot());

            var confirmed = fixture.run(Role.RECOVER);
            assertRecovered(published, confirmed);
            assertThat(confirmed.snapshot()).isEqualTo(published.snapshot());
            assertThat(confirmed.aborted()).isFalse();
            assertThat(fixture.latest().state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
            assertThat(fixture.latest().versionAfter()).isEqualTo(Long.toString(published.snapshot()));

            var staged = fixture.run(Role.STAGE_ONLY);
            assertThat(staged.stagedFiles()).isEqualTo(2);
            assertThat(staged.snapshot()).isEqualTo(published.snapshot());
            assertThat(fixture.latest().state()).isEqualTo(MaintenanceRunState.RUNNING);
            var fenced = fixture.run(Role.RECOVER);
            assertRecovered(staged, fenced);
            assertThat(fenced.aborted()).isTrue();
            assertThat(fixture.latest().state()).isEqualTo(MaintenanceRunState.FAILED);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published.snapshot());
            assertThat(paths(table, "outside-")).containsExactlyInAnyOrderElementsOf(outside);
            assertThat(rows(table, published.snapshot())).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private static void assertRecovered(Outcome prior, Outcome recovered) {
        assertThat(prior.pid()).isNotEqualTo(ProcessHandle.current().pid());
        assertThat(prior.workerPid()).isPositive().isNotEqualTo(prior.pid());
        assertThat(recovered.pid()).isNotEqualTo(prior.pid()).isNotEqualTo(prior.workerPid());
        assertThat(recovered.runId()).isEqualTo(prior.runId());
        assertThat(recovered.revision()).isEqualTo(prior.revision());
        assertThat(recovered.leaseEpoch()).isGreaterThan(prior.leaseEpoch());
    }

    enum Role { PUBLISH, STAGE_ONLY, RECOVER, WORKER }

    enum Scope {
        P2(Types.LongType.get(), "partition_value >= 0 AND partition_value < 10",
                List.of("-1", "0", "0", "5", "5", "10")),
        P3(Types.DateType.get(), "partition_value >= DATE '2024-02-01' AND partition_value < DATE '2024-04-01'",
                List.of("2024-01-31", "2024-02-01", "2024-02-29", "2024-03-01", "2024-03-31", "2024-04-01")),
        P4(Types.TimestampType.withoutZone(),
                "partition_value >= TIMESTAMP '2024-02-01 00:00:00' "
                        + "AND partition_value < TIMESTAMP '2024-04-01 00:00:00'",
                List.of("2024-01-31T23:59:59.999999", "2024-02-01T00:00:00", "2024-02-29T23:59:59.999999",
                        "2024-03-01T00:00:00", "2024-03-31T23:59:59.999999", "2024-04-01T00:00:00")),
        P5(Types.TimestampType.withoutZone(),
                "partition_value >= TIMESTAMP '1969-12-31 23:59:59.999999' "
                        + "AND partition_value <= TIMESTAMP '1970-01-01 00:00:00.000001'",
                List.of("1969-12-31T23:59:59.999998", "1969-12-31T23:59:59.999999", "1969-12-31T23:59:59.999999",
                        "1970-01-01T00:00:00.000001", "1970-01-01T00:00:00.000001", "1970-01-01T00:00:00.000002"));

        private final Type type;
        private final String predicate;
        private final List<String> values;

        Scope(Type type, String predicate, List<String> values) {
            this.type = type;
            this.predicate = predicate;
            this.values = values;
        }

        Object value(String text) {
            return switch (this) {
                case P2 -> Long.valueOf(text);
                case P3 -> LocalDate.parse(text);
                case P4, P5 -> LocalDateTime.parse(text);
            };
        }

        Object partition(Object value) {
            if (value == null) return null;
            return switch (this) {
                case P2 -> value;
                case P3 -> Transforms.<Integer>month().bind(type)
                        .apply(Math.toIntExact(((LocalDate) value).toEpochDay()));
                case P4 -> Transforms.<Long>month().bind(type)
                        .apply(DateTimeUtil.microsFromTimestamp((LocalDateTime) value));
                case P5 -> DateTimeUtil.microsFromTimestamp((LocalDateTime) value);
            };
        }

        List<ClusteringMaintenance.PartitionTerm> terms() {
            var statement = (ReclusterTableStatement) new AntlrSqlParser()
                    .parse("RECLUSTER TABLE db.events WHERE " + predicate);
            return ReclusterPartitionTerms.from(statement.whereCondition().orElseThrow());
        }
    }

    private record Outcome(long pid, long workerPid, long leaseEpoch, UUID runId,
            String revision, long snapshot, boolean aborted, int stagedFiles) {}

    private record Physical(Catalog catalog) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private record Fixture(PGSimpleDataSource db, Path root, Scope scope) {

        String catalogName() {
            return "process_" + scope.name().toLowerCase(Locale.ROOT);
        }

        Physical open() {
            return new Physical(CatalogUtil.buildIcebergCatalog(catalogName(),
                    Map.of("type", "hadoop", "warehouse", root.resolve("warehouse").toString()),
                    new org.apache.hadoop.conf.Configuration()));
        }

        Table create(Catalog catalog) throws IOException {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var schema = new Schema(Types.NestedField.optional(1, VALUE, scope.type),
                    Types.NestedField.required(2, "payload", Types.StringType.get()));
            var builder = PartitionSpec.builderFor(schema);
            var spec = (scope == Scope.P2 || scope == Scope.P5 ? builder.identity(VALUE) : builder.month(VALUE)).build();
            var table = catalog.createTable(TABLE, schema, spec, Map.of("format-version", "2"));
            for (int i = 0; i < scope.values.size(); i++) {
                var prefix = i == 0 || i == 5 ? "outside-" : "inside-";
                write(table, scope, scope.value(scope.values.get(i)), prefix + i);
            }
            write(table, scope, null, "outside-null");
            var descriptor = new CatalogDescriptor(catalogName(), CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, Map.of("warehouse", root.resolve("warehouse").toString()),
                    "", Set.of(TENANT));
            repository().saveCatalogDescriptor(descriptor);
            var identity = metadata(catalog).getTableIdentity(session(), handle(catalog)).orElseThrow();
            var now = Instant.now();
            new JdbcTableControlStore(db).save(TableControlRecord.builder().tableId(UUID.randomUUID())
                    .name(catalogName(), "db", TABLE_NAME).format(identity.format())
                    .formatTableUuid(identity.formatTableUuid()).formatLocation(identity.location())
                    .catalogIncarnationId(descriptor.incarnationId()).catalogRevision(descriptor.revision())
                    .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                    .provenance(TableControlProvenance.CREATED).metadataRevision(1).createdAt(now).updatedAt(now)
                    .build());
            return table;
        }

        PostgresCatalogDeploymentRepository repository() {
            return new PostgresCatalogDeploymentRepository(db);
        }

        TableControlService control() {
            return new TableControlService(new JdbcTableControlStore(db), name -> {
                var descriptor = repository().getCatalogDescriptor(name).orElseThrow();
                return new CatalogDeploymentIdentity(descriptor.incarnationId(), descriptor.revision());
            });
        }

        TableControlRecord record() {
            return control().find(catalogName(), "db", TABLE_NAME).orElseThrow();
        }

        TableControlMaintenanceService history() {
            return new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        }

        org.pangrova.table.api.maintenance.TableMaintenanceRun latest() {
            return history().findLatestRun(record().tableId(), MaintenanceOperation.RECLUSTER).orElseThrow();
        }

        ConnectorSession session() {
            return new ConnectorSession() {
                @Override public String getUser() { return PRINCIPAL; }
                @Override public Optional<String> getCatalog() { return Optional.of(catalogName()); }
                @Override public Optional<String> getSchema() { return Optional.of("db"); }
                @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
                @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                    return Optional.empty();
                }
            };
        }

        IcebergMetadata metadata(Catalog catalog) {
            return new IcebergMetadata(catalog, catalogName());
        }

        org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle(Catalog catalog) {
            return metadata(catalog).getPhysicalTableHandle(session(), NAME);
        }

        ClusteringMaintenance maintenance(Catalog catalog) {
            return metadata(catalog).clusteringMaintenance(session(), handle(catalog)).orElseThrow();
        }

        void requireOwner(Catalog catalog, TableControlRecord record) {
            control().requireActiveIdentity(record, metadata(catalog).getTableIdentity(session(), handle(catalog)),
                    "CLUSTERING");
            assertThat(history().policyFor(record).allows(MaintenanceOperation.RECLUSTER)).isTrue();
        }

        Outcome run(Role role) throws Exception {
            var output = root.resolve(role.name() + "-" + UUID.randomUUID() + ".json");
            var pid = launch(role, output);
            var outcome = JsonMapperFactory.reader().forType(Outcome.class).<Outcome>readValue(output.toFile());
            assertThat(outcome.pid()).isEqualTo(pid);
            return outcome;
        }

        long launch(Role role, Path output, String... arguments) throws Exception {
            var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "--add-opens=java.base/java.nio=ALL-UNNAMED", "-XX:-UsePerfData", "-XX:ActiveProcessorCount=2",
                    "-Xmx512m", "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    Child.class.getName(), root.toString(), scope.name(), role.name(), output.toString()));
            command.addAll(List.of(arguments));
            var log = output.resolveSibling(output.getFileName() + ".log");
            var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
            builder.environment().put("RECLUSTER_FIXTURE_JDBC", db.getURL());
            builder.environment().put("RECLUSTER_FIXTURE_USER", db.getUser());
            builder.environment().put("RECLUSTER_FIXTURE_PASSWORD", db.getPassword());
            var process = builder.start();
            try {
                if (!process.waitFor(PROCESS_LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new AssertionError("RECLUSTER child timed out: " + role + " (" + log + ")");
                }
                assertThat(process.exitValue()).as("RECLUSTER child %s (log: %s)", role, log).isZero();
                return process.pid();
            } finally {
                if (process.isAlive()) {
                    process.descendants().forEach(ProcessHandle::destroyForcibly);
                    process.destroyForcibly();
                    process.waitFor(10, TimeUnit.SECONDS);
                }
            }
        }
    }

    public static final class Child {
        private Child() {}

        public static void main(String[] args) throws Exception {
            var db = new PGSimpleDataSource();
            db.setURL(System.getenv("RECLUSTER_FIXTURE_JDBC"));
            db.setUser(System.getenv("RECLUSTER_FIXTURE_USER"));
            db.setPassword(System.getenv("RECLUSTER_FIXTURE_PASSWORD"));
            var fixture = new Fixture(db, Path.of(args[0]), Scope.valueOf(args[1]));
            var role = Role.valueOf(args[2]);
            var output = Path.of(args[3]);
            try (var physical = fixture.open()) {
                if (role == Role.WORKER) {
                    worker(fixture, physical.catalog(), Path.of(args[4]), output);
                } else {
                    var outcome = coordinator(fixture, physical.catalog(), role);
                    JsonMapperFactory.writer().writeValue(output.toFile(), outcome);
                }
            }
        }
    }

    private static Outcome coordinator(Fixture fixture, Catalog catalog, Role role) throws Exception {
        var record = fixture.record();
        var leases = new JdbcDistributedLease(fixture.db());
        var held = leases.tryAcquire("table-maintenance:" + record.tableId(), UUID.randomUUID().toString(), TTL)
                .orElseThrow();
        try (var guard = new MaintenanceLeaseGuard(leases, held, TTL)) {
            Runnable authority = () -> {
                fixture.requireOwner(catalog, record);
                guard.requireHeld();
            };
            authority.run();
            var connector = fixture.maintenance(catalog);
            if (role == Role.RECOVER) return recover(fixture, catalog, connector, authority, held.epoch());
            if (role == Role.PUBLISH) connector.setOrder(List.of("payload"), ClusteringMode.LINEAR, authority);
            String revision = connector.partitionRevision(fixture.scope().terms());
            long before = catalog.loadTable(TABLE).currentSnapshot().snapshotId();
            var run = fixture.history().beginRun(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(before), PRINCIPAL, Map.of(REVISION, revision));
            var attempt = UUID.randomUUID();
            var stage = new ReclusterStageRequest(deployment(fixture), TENANT, PRINCIPAL, "db", TABLE_NAME,
                    revision, run.runId(), attempt, System.currentTimeMillis() + ReclusterStageRequest.TIMEOUT_MS);
            var input = fixture.root().resolve(attempt + ".request.json");
            var output = fixture.root().resolve(attempt + ".result.json");
            JsonMapperFactory.writer().writeValue(input.toFile(), stage);
            long pid = fixture.launch(Role.WORKER, output, input.toString());
            var result = JsonMapperFactory.reader().forType(ReclusterStageResult.class)
                    .<ReclusterStageResult>readValue(output.toFile());
            assertThat(result.attemptId()).isEqualTo(attempt);
            authority.run();
            long snapshot = role == Role.PUBLISH ? connector.rewrite(run.runId(), revision, (expected, check) -> {
                assertThat(expected).isEqualTo(revision);
                check.run();
                return new ClusteringMaintenance.StagedRewrite(result.attemptId(), result.files());
            }, authority).orElseThrow() : before;
            // A normal independent-process exit leaves the journal RUNNING at the chosen gap.
            return new Outcome(ProcessHandle.current().pid(), pid, held.epoch(), run.runId(), revision,
                    snapshot, false, result.files().size());
        } finally {
            assertThat(leases.release(held.leaseKey(), held.holderId(), held.epoch())).isTrue();
        }
    }

    private static Outcome recover(Fixture fixture, Catalog catalog, ClusteringMaintenance connector,
            Runnable authority, long epoch) {
        var run = fixture.latest();
        assertThat(run.state()).isEqualTo(MaintenanceRunState.RUNNING);
        var revision = run.details().get(REVISION);
        var evidence = connector.reconcile(run.runId(), revision, authority);
        authority.run();
        OptionalLong snapshot = evidence.snapshot();
        if (evidence.aborted()) {
            assertThat(snapshot).isEmpty();
            fixture.history().finishRun(run, MaintenanceRunState.FAILED, "", Map.of("reason", "fenced"));
            assertThatThrownBy(() -> fixture.maintenance(catalog).stage(revision, UUID.randomUUID(), authority))
                    .hasMessageContaining("metadata changed");
            assertThat(connector.reconcile(run.runId(), revision, authority).aborted()).isTrue();
        } else {
            assertThat(snapshot).isPresent();
            fixture.history().finishRun(run, MaintenanceRunState.SUCCEEDED, Long.toString(snapshot.orElseThrow()),
                    Map.of("published", "true"));
        }
        return new Outcome(ProcessHandle.current().pid(), 0L, epoch, run.runId(), revision,
                snapshot.orElse(-1L), evidence.aborted(), 0);
    }

    private static void worker(Fixture fixture, Catalog catalog, Path input, Path output) throws IOException {
        var request = JsonMapperFactory.reader().forType(ReclusterStageRequest.class)
                .<ReclusterStageRequest>readValue(input.toFile());
        var record = fixture.record();
        var leases = new JdbcDistributedLease(fixture.db());
        var held = leases.currentHolder("table-maintenance:" + record.tableId()).orElseThrow();
        Runnable active = () -> {
            fixture.requireOwner(catalog, record);
            assertThat(deployment(fixture)).isEqualTo(request.catalogBinding());
            assertThat(fixture.latest().runId()).isEqualTo(request.runId());
            assertThat(fixture.latest().state()).isEqualTo(MaintenanceRunState.RUNNING);
            assertThat(fixture.latest().details()).containsEntry(REVISION, request.revision());
            var current = leases.currentHolder(held.leaseKey()).orElseThrow();
            assertThat(current.epoch()).isEqualTo(held.epoch());
            assertThat(current.holderId()).isEqualTo(held.holderId());
            assertThat(request.deadlineEpochMs()).isGreaterThan(System.currentTimeMillis());
        };
        assertThat(request.tenant()).isEqualTo(TENANT);
        assertThat(request.principal()).isEqualTo(PRINCIPAL);
        assertThat(request.schema()).isEqualTo("db");
        assertThat(request.table()).isEqualTo(TABLE_NAME);
        var files = fixture.maintenance(catalog).stage(request.revision(), request.attemptId(), active);
        active.run();
        JsonMapperFactory.writer().writeValue(output.toFile(), new ReclusterStageResult(request.attemptId(), files));
    }

    private static String deployment(Fixture fixture) {
        return Base64.getEncoder().encodeToString(CatalogExecutionBindingFactory.from(
                fixture.repository().getCatalogDescriptor(fixture.catalogName()).orElseThrow()).toByteArray());
    }

    private static void write(Table table, Scope scope, Object value, String payload) throws IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, scope.partition(value));
        var row = GenericRecord.create(table.schema());
        row.setField(VALUE, value);
        row.setField("payload", payload);
        var output = table.io().newOutputFile(table.location() + "/data/" + payload + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> paths(Table table, String prefix) throws IOException {
        table.refresh();
        var paths = new ArrayList<String>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                var path = task.file().path().toString();
                if (path.contains("/" + prefix)) paths.add(path);
            }
        }
        return paths;
    }

    private static List<List<Object>> rows(Table table, long snapshot) throws IOException {
        table.refresh();
        var rows = new ArrayList<List<Object>>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (var reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(file -> GenericParquetReaders.buildReader(
                                table.schema(), file)).<Record>build()) {
                    for (var row : reader) {
                        rows.add(Arrays.asList(row.getField(VALUE), row.getField("payload").toString()));
                    }
                }
            }
        }
        return rows;
    }
}
