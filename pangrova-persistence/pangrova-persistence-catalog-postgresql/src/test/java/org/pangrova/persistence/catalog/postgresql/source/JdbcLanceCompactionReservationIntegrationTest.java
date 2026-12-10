package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary real durable page settlement; no qualified Native or provider transfer. */
@Isolated
class JdbcLanceCompactionReservationIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
    private static final byte[] SHA = HexFormat.of().parseHex("ab".repeat(32));
    private static final int REFERENCE_BUDGET = 4096;
    private static final long BYTE_BUDGET = 1048576;
    private static final long WORKING_BYTES = 4096;
    private static final long SECOND_INPUT_BYTES = 1536;

    @Test
    void settledLanceMaintenanceReservesOneVersionUnderOriginalRun() throws Exception {
        verifySettledLanceReservation(MigratedPostgres.create());
    }

    /** Ordinary durable page/receipt fixture; no qualified Native transfer or provider confirmation. */
    static void verifySettledLanceReservation(DataSource source) throws Exception {
        UUID table = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        String principal = "compaction-user";
        String holder = "compaction-lease";
        var version = LanceCompactionAuthority.version("table-id", 2, 3);
        var run = new ConnectorMaintenanceRun(table, runId, holder, 1, version.token());
        var budget = new CompactionPlan.Budget(2, REFERENCE_BUDGET, 4, BYTE_BUDGET, BYTE_BUDGET, 4, BYTE_BUDGET);
        var plan = new CompactionPlan(run, new TableIdentity("LANCE", "table-id", ROOT,
                HexFormat.of().formatHex(SHA)), version, Sha256Digests.sha256Hex("fixture ordinary plan"), budget);
        var original = createOrdinarySource(source);
        var owner = new JdbcExecutionAnchorStore(source)
                .tryAcquire(runId.toString(), "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
        admitCompaction(source, plan, owner, principal);
        var settlement = settleOriginalPages(source, plan);
        var catalog = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot>
                            observe(Connection c, String actor, Set<String> names) {
                        throw new AssertionError("Ordinary query authority is not the original maintenance run");
                    }
                    @Override public void requireCurrent(Connection c, String actor,
                            List<ModelSnapshot> models) {
                        throw new AssertionError("Unexpected ordinary query authority");
                    }
                }, (connection, actor, writeScope) -> {
                    throw new AssertionError("Unexpected ordinary write authority");
                });
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        assertThat(base.reference().membershipId()).isEqualTo(original.membershipId());
        var admission = new LanceCompactionAuthority.Admission(principal, plan, base);
        var reservation = catalog.reservePublication(admission, settlement);
        assertThat(reservation.executionId()).isEqualTo(runId.toString());
        assertThat(reservation.base().version()).isEqualTo(2);
        assertThat(reservation.baseSnapshot().orElseThrow().membershipId()).isEqualTo(original.membershipId());
        var replay = catalog.reservePublication(admission, settlement);
        assertThat(replay.fingerprint()).isEqualTo(reservation.fingerprint());
        assertThat(replay.manifestRelativePath()).isEqualTo(reservation.manifestRelativePath());
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);
        verifyReservation(source, original, owner, reservation);
    }

    private static AcceptedSourceSnapshot createOrdinarySource(DataSource source) throws Exception {
        AcceptedSourceSnapshot original;
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.execute("""
                        INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                        VALUES('scope','CONNECTOR','lance','ACTIVE',
                        '{"warehouse":"s3://bucket/warehouse",
                          "native.storage.s3.endpoint":"https://fixture.invalid",
                          "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                          "native.storage.s3.tls-enabled":"true"}','instance',1)
                        """);
                statement.execute("INSERT INTO managed_source_schemas VALUES ('scope','instance','tenant','db')");
                statement.execute("""
                        INSERT INTO managed_source_heads VALUES('scope','instance','tenant','db','records',
                        'table-id','s3://bucket/warehouse/table.lance',1,3,2,4,
                        decode(repeat('ab',32),'hex'),decode('01','hex'))
                        """);
                statement.execute("""
                        INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)
                        VALUES('tenant','fixture tenant','ACTIVE',clock_timestamp(),clock_timestamp())
                        """);
                statement.execute("INSERT INTO tenant_user_memberships VALUES ('compaction-user','tenant','MEMBER')");
            }
            original = JdbcSourceExactClosuresIntegrationTest.createOrdinaryAcceptedAppend(connection,
                    JdbcSourceNamespace.exactRevisionScope(connection, DEPLOYMENT, ROOT));
            connection.commit();
        }
        return original;
    }

    private static CompactionMaintenance.SettlementSource settleOriginalPages(DataSource source, CompactionPlan plan) {
        var pages = new JdbcCompactionPageAuthority(source);
        var start = CompactionPlanPage.Cursor.start(plan);
        var second = new CompactionPlanPage.Cursor(plan, 1, Optional.of("next"));
        var scope = new CompactionPlan.Scope(Sha256Digests.sha256Hex("layout"),
                Sha256Digests.sha256Hex("unpartitioned"), OptionalInt.empty());
        var firstGroup = new CompactionPlan.Group(0, scope, Sha256Digests.sha256Hex("first inputs"),
                "fixture-input-0", 2, 1024, WORKING_BYTES);
        var secondGroup = new CompactionPlan.Group(1, scope, Sha256Digests.sha256Hex("second inputs"),
                "fixture-input-1", 2, SECOND_INPUT_BYTES, WORKING_BYTES);
        var firstPage = new CompactionPlanPage(start, List.of(firstGroup), Optional.of(second));
        var secondPage = new CompactionPlanPage(second, List.of(secondGroup), Optional.empty());
        var prepared = pages.planPreparation(plan).orElseThrow();
        prepared.append(firstPage);
        prepared.append(secondPage);
        assertThat(prepared.sealed()).isTrue();
        for (var page : List.of(firstPage, secondPage)) {
            var issued = pages.issue(page).issued();
            var attempt = issued.attempts().get(0);
            var receipt = new CompactionStage.Receipt(attempt.identity(),
                    Sha256Digests.sha256Hex("fixture output " + page.cursor().ordinal()),
                    "immutable/stage-" + page.cursor().ordinal(), 1, 512);
            assertThat(pages.settleAfterDrains(issued, List.of(receipt)).settled()).contains(List.of(receipt));
        }
        return visitor -> {
            for (var state : pages.loadWindow(start, 2)) {
                visitor.accept(new CompactionMaintenance.Settlement(state.issued().page(),
                        state.settled().orElseThrow()));
            }
        };
    }

    private static void verifyReservation(DataSource source, AcceptedSourceSnapshot original, ExecutionAnchor owner,
            SourcePublicationReservation reservation) throws SQLException {
        try (var connection = source.getConnection();
                var query = connection.prepareStatement("""
                        SELECT p.state,p.base_version,p.published_version,p.inherited_membership,
                            p.intent_owner_id,p.intent_owner_incarnation,p.intent_owner_token,i.base_membership
                        FROM managed_source_publications p
                        JOIN managed_source_exact_closure_intents i ON p.fingerprint=i.fingerprint
                        WHERE p.execution_id=?
                        """)) {
            query.setString(1, reservation.executionId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PREPARING");
                assertThat(rows.getLong(2)).isEqualTo(2);
                assertThat(rows.getLong(3)).isEqualTo(3);
                assertThat(rows.getString(4)).isEqualTo(original.membershipId());
                assertThat(rows.getString(5)).isEqualTo(owner.ownerId());
                assertThat(rows.getString(6)).isEqualTo(owner.ownerIncarnation());
                assertThat(rows.getLong(7)).isEqualTo(owner.fencingToken());
                assertThat(rows.getString(8)).isEqualTo(original.membershipId());
                assertThat(rows.next()).isFalse();
            }
            assertThat(count(connection, "SELECT count(*) FROM compaction_pages")).isEqualTo(2);
            assertThat(count(connection, "SELECT count(*) FROM compaction_group_attempts")).isEqualTo(2);
            assertThat(count(connection, "SELECT count(*) FROM compaction_prepared_plan_pages")).isZero();
            assertThat(count(connection, "SELECT count(*) FROM managed_source_exact_closure_receipts")).isEqualTo(4);
        }
    }

    private static long count(Connection connection, String query) throws SQLException {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(query)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private static void admitCompaction(DataSource source, CompactionPlan plan, ExecutionAnchor owner,
            String principal) throws Exception {
        var run = plan.run();
        var details = new TreeMap<>(ConnectorMaintenanceRun.admission(KEY.tenant(), run.holder(), run.epoch()));
        var budget = plan.budget();
        details.put("compaction_execution", "WORKER");
        details.put("compaction_owner_id", owner.ownerId());
        details.put("compaction_owner_incarnation", owner.ownerIncarnation());
        details.put("compaction_execution_fence", Long.toString(owner.fencingToken()));
        details.put("compaction_deadline_ms", Long.toString(owner.expiresAt().toEpochMilli()));
        details.put("compaction_groups", Integer.toString(budget.maxGroupsPerPage()));
        details.put("compaction_references", Integer.toString(budget.maxReferenceBytesPerPage()));
        details.put("compaction_input_files", Integer.toString(budget.maxInputFilesPerGroup()));
        details.put("compaction_input_bytes", Long.toString(budget.maxInputBytesPerGroup()));
        details.put("compaction_working_bytes", Long.toString(budget.maxWorkingSetBytesPerGroup()));
        details.put("compaction_output_files", Integer.toString(budget.maxOutputFilesPerGroup()));
        details.put("compaction_output_bytes", Long.toString(budget.maxOutputBytesPerGroup()));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var registry = connection.prepareStatement("""
                    INSERT INTO table_control_registry(table_id,catalog_name,schema_name,table_name,format,
                        format_table_uuid,format_location,ownership_mode,state,provenance,catalog_incarnation_id,
                        catalog_revision,metadata_revision,version_token,owner_principal)
                    VALUES(?,'scope','db','records','LANCE','table-id',?,'MANAGED','ACTIVE','CREATED',
                        'instance',1,1,?,?)
                    """);
                    var name = connection.prepareStatement("""
                            INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                            VALUES('scope','db','records',?)
                            """);
                    var lease = connection.prepareStatement("""
                            INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at,version)
                            VALUES(?,?,?,clock_timestamp(),clock_timestamp()+interval '5 minutes',1)
                            """);
                    var maintenance = connection.prepareStatement("""
                            INSERT INTO table_control_maintenance_run(run_id,table_id,operation,mode,state,
                                version_before,actor,started_at,details)
                            VALUES(?,?,'COMPACT','MANUAL','RUNNING',?,?,clock_timestamp(),?::jsonb)
                            """)) {
                registry.setObject(1, run.tableId());
                registry.setString(2, ROOT);
                registry.setString(3, run.versionBefore());
                registry.setString(4, principal);
                registry.executeUpdate();
                name.setObject(1, run.tableId());
                name.executeUpdate();
                lease.setString(1, "table-maintenance:" + run.tableId());
                lease.setString(2, run.holder());
                lease.setLong(3, run.epoch());
                lease.executeUpdate();
                maintenance.setObject(1, run.runId());
                maintenance.setObject(2, run.tableId());
                maintenance.setString(3, run.versionBefore());
                maintenance.setString(4, principal);
                maintenance.setString(5, CanonicalJsonMapper.writeValueAsStringUnchecked(details));
                maintenance.executeUpdate();
            }
            connection.commit();
        }
    }

}
