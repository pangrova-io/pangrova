package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.task.file.VolumeTasks;
import org.pangrova.coordinator.query.execution.dispatch.task.file.StageTasks;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.audit.FileSpaceAuditEmitter;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.enums.FileSpaceType;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Meta registry, RBAC checks, audit events, and task dispatch together. */
class FileSpaceTaskIntegrationTest {

    private static final UserIdentity ALICE =
            new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    private static final String ROLE = "file-admin";

    private final List<AuditEvent> events = new CopyOnWriteArrayList<>();
    private MetaFileFixture meta;
    private HttpServer endpoint;
    private FileSpaceRegistry registry;
    private MetadataExecutionFactory factory;
    private AuditEventEmitter auditBackend;

    @BeforeEach
    void setUp(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.start();
        meta = MetaFileFixture.spaces(directory);
        meta.startControlPlane(endpoint.getAddress().getPort());
        var grants = new MutableGrantStore();
        grants.addGrant(grant(Privilege.CREATE_VOLUME, FileSpaceType.VOLUME, "media", "raw", null));
        grants.addGrant(grant(Privilege.CREATE_EXTERNAL_VOLUME,
                FileSpaceType.VOLUME, "media", "raw", null));
        grants.addGrant(grant(Privilege.READ_VOLUME,
                FileSpaceType.VOLUME, "media", "raw", "landing"));
        grants.addGrant(grant(Privilege.MANAGE_VOLUME,
                FileSpaceType.VOLUME, "media", "raw", "landing"));
        grants.addGrant(grant(Privilege.CREATE_STAGE, FileSpaceType.STAGE, "media", "raw", null));
        grants.addGrant(grant(Privilege.USAGE_STAGE, FileSpaceType.STAGE, "media", "raw", null));
        grants.addGrant(grant(Privilege.OWNER,
                FileSpaceType.STAGE, "media", "raw", "stage_landing"));

        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(ALICE.principal(), ROLE));
        var accessControl = new DynamicRbacAccessControl(new StaticGrantStore(
                grants.listGrantsForRoles(Set.of(ROLE))), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));

        registry = meta.spaces();
        auditBackend = new AuditEventEmitter(events::add);
        factory = new MetadataExecutionFactory(Map.of());
        VolumeTasks.register(factory, registry, accessControl,
                new FileSpaceAuditEmitter(auditBackend::emit));
        StageTasks.register(factory, registry, accessControl,
                new FileSpaceAuditEmitter(auditBackend::emit));
    }

    @AfterEach
    void tearDown() throws Exception {
        try (var service = meta) {
            if (auditBackend != null) auditBackend.close();
        } finally {
            if (endpoint != null) endpoint.stop(0);
        }
    }

    @Test
    void nativeFileSpaceArrowSchemasAreStableForEmptyAndPopulatedListings() throws Exception {
        var stageColumns = List.of("name", "type", "url", "storage_profile", "directory_enabled", "comment", "owner");
        var volumeColumns = List.of("name", "type", "storage_profile", "location", "comment", "owner");
        var stageTypes = Map.<String, org.apache.arrow.vector.types.pojo.ArrowType>of(
                "directory_enabled", org.apache.arrow.vector.types.pojo.ArrowType.Bool.INSTANCE);
        assertArrowSchema(execute("SHOW STAGES IN media.raw"), stageColumns, stageTypes, 0);
        assertArrowSchema(execute("SHOW VOLUMES FROM media.raw"), volumeColumns, Map.of(), 0);
        execute("CREATE STAGE media.raw.stage_landing DIRECTORY = (ENABLE = TRUE)");
        execute("CREATE VOLUME media.raw.landing");
        assertArrowSchema(execute("SHOW STAGES IN media.raw"), stageColumns, stageTypes, 1);
        assertArrowSchema(execute("SHOW VOLUMES FROM media.raw"), volumeColumns, Map.of(), 1);
        var describedStage = new java.util.ArrayList<>(stageColumns);
        describedStage.addAll(List.of("created_at", "updated_at"));
        var describedVolume = new java.util.ArrayList<>(volumeColumns);
        describedVolume.addAll(List.of("created_at", "updated_at"));
        assertArrowSchema(execute("DESCRIBE STAGE media.raw.stage_landing"), describedStage, stageTypes, 1);
        assertArrowSchema(execute("DESCRIBE VOLUME media.raw.landing"), describedVolume, Map.of(), 1);
    }

    private static void assertArrowSchema(StatementResult result, List<String> columns,
            Map<String, org.apache.arrow.vector.types.pojo.ArrowType> typedColumns, int expectedRows) throws Exception {
        var scheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        var buffer = new org.pangrova.coordinator.result.CoordinatorResultBuffer(scheduler, 60_000L);
        try (var allocator = new org.apache.arrow.memory.RootAllocator();
                var service = new org.pangrova.coordinator.result.CoordinatorResultService(buffer,
                        new org.pangrova.coordinator.result.CoordinatorResultWriter(allocator),
                        new org.pangrova.common.client.result.ResultEndpoint("localhost", 9091, "fixture", "grpc"),
                        ignored -> () -> {})) {
            String query = java.util.UUID.randomUUID().toString();
            service.dispatchControlPlaneRows(query, result.rows(), result.columnNames(), result.columnTypes());
            try (var reader = buffer.claim(query)) {
                var root = org.pangrova.coordinator.result.CoordinatorResultTestAccess.streamedRoot(reader::streamTo);
                assertThat(root.getSchema().getFields()).extracting(field -> field.getName())
                        .containsExactlyElementsOf(columns);
                assertThat(root.getSchema().getFields()).allSatisfy(field ->
                        assertThat(field.getType()).as("Arrow type of %s", field.getName())
                                .isEqualTo(typedColumns.getOrDefault(field.getName(),
                                        org.apache.arrow.vector.types.pojo.ArrowType.Utf8.INSTANCE)));
                assertThat(root.getRowCount()).isEqualTo(expectedRows);
            }
        } finally {
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void volumeLifecycleRenamesAndDropsGrantsWithAuditTrail() throws Exception {
        execute("CREATE VOLUME media.raw.landing COMMENT 'landing zone'");
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "landing").orElseThrow().owner())
                .isEqualTo("alice");

        StatementResult repeated = execute("CREATE VOLUME IF NOT EXISTS media.raw.landing");
        assertThat(repeated.mutatedTable()).contains("already exists");
        assertThatThrownBy(() -> execute("CREATE VOLUME media.raw.landing"))
                .isInstanceOf(FileStorageException.class);

        meta.change(true, "VOLUME", "landing", "reader", "READ_VOLUME", "MANAGE_VOLUME");
        meta.authorization().checkCanReadVolume(ALICE, "media", "raw", "landing");
        createHiddenVolume();
        StatementResult show = execute("SHOW VOLUMES FROM media.raw");
        assertThat(show.rows()).extracting(row -> row.getRaw("name")).containsExactly("landing");
        assertThat(show.rows()).extracting(row -> row.getRaw("type")).containsExactly("MANAGED");
        StatementResult describe = execute("DESCRIBE VOLUME media.raw.landing");
        assertThat(describe.columnNames()).contains("created_at", "updated_at");
        assertThat(describe.rows()).singleElement()
                .satisfies(row -> assertThat(row.getRaw("owner")).isEqualTo("alice"));

        execute("ALTER VOLUME media.raw.landing SET OWNER TO bob");
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "landing").orElseThrow().owner())
                .isEqualTo("bob");

        execute("ALTER VOLUME media.raw.landing RENAME TO media.raw.landing_v2");
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "landing")).isEmpty();
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "landing_v2")).isPresent();
        meta.authorization().checkCanReadVolume(ALICE, "media", "raw", "landing_v2");
        assertThatThrownBy(() -> meta.authorization().checkCanReadVolume(ALICE, "media", "raw", "landing"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);

        assertThatThrownBy(() -> execute(
                "ALTER VOLUME media.raw.landing_v2 RENAME TO media.other.landing_v2"))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("cannot move a volume between schemas");

        execute("DROP VOLUME media.raw.landing_v2");
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "landing_v2")).isEmpty();
        assertThatThrownBy(() -> meta.authorization().checkCanManageVolume(ALICE, "media", "raw", "landing_v2"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertThat(execute("DROP VOLUME IF EXISTS media.raw.landing_v2").mutatedTable())
                .contains("does not exist");

        await().atMost(3, TimeUnit.SECONDS).untilAsserted(() -> assertThat(events)
                .extracting(AuditEvent::eventType)
                .containsExactly(AuditEventType.VOLUME_CREATED, AuditEventType.VOLUME_ALTERED,
                        AuditEventType.VOLUME_ALTERED, AuditEventType.VOLUME_DROPPED));
        assertThat(events).allSatisfy(event -> {
            assertThat(event.queryId()).isEqualTo("file-space-query");
            assertThat(event.principal()).isEqualTo("alice");
            assertThat(event.properties()).containsEntry("tenant_id", "tenant-a").containsKey("space_id");
            assertThat(event.sql()).isNull();
            assertThat(event.toString()).doesNotContain("credential-that-must-not-be-audited");
        });
        assertThat(events.get(2).properties()).containsEntry("previous_name", "landing");
        assertThat(events.get(1).properties()).containsEntry("previous_owner", "alice");
    }

    @Test
    void stageLifecycleKeepsItsOwnSurfaceAndDefersRefreshToTheFileIndex() throws Exception {
        meta.profiles().createIfAbsent(new org.pangrova.filesystem.api.profile.StorageProfile("prod-s3",
                org.pangrova.common.enums.StorageType.S3, "acme", "", "", "", Map.of(), Map.of()));
        execute("CREATE EXTERNAL STAGE IF NOT EXISTS media.raw.stage_landing "
                + "URL = 's3://acme/stage/' STORAGE_PROFILE = 'prod-s3' "
                + "DIRECTORY = (ENABLE = TRUE) COMMENT = 'landing'");
        var created = registry.find(FileSpaceType.STAGE, "media", "raw", "stage_landing")
                .orElseThrow();
        assertThat(created.external()).isTrue();
        assertThat(created.directoryEnabled()).isTrue();
        assertThat(created.location()).isEqualTo("s3://acme/stage");
        assertThat(registry.find(FileSpaceType.VOLUME, "media", "raw", "stage_landing")).isEmpty();

        assertThat(execute("SHOW VOLUMES FROM media.raw").rows()).isEmpty();
        StatementResult show = execute("SHOW STAGES IN media.raw");
        assertThat(show.rows()).extracting(row -> row.getRaw("name"))
                .containsExactly("stage_landing");
        assertThat(show.rows()).extracting(row -> row.getRaw("type"))
                .containsExactly("EXTERNAL");
        assertThat(show.rows()).extracting(row -> row.getRaw("url"))
                .containsExactly("s3://acme/stage");

        execute("ALTER STAGE media.raw.stage_landing SET DIRECTORY = (ENABLE = FALSE)");
        assertThat(registry.find(FileSpaceType.STAGE, "media", "raw", "stage_landing")
                .orElseThrow().directoryEnabled()).isFalse();
        assertThatThrownBy(() -> execute("ALTER STAGE media.raw.stage_landing REFRESH"))
                .isInstanceOf(PangrovaException.class)
                .satisfies(failure -> assertThat(((PangrovaException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED))
                .hasMessageContaining("directory index");

        meta.change(true, "STAGE", "stage_landing", "reader", "USAGE_STAGE");
        meta.authorization().checkCanUseStage(ALICE, "media", "raw", "stage_landing");
        execute("DROP STAGE media.raw.stage_landing");
        assertThat(registry.find(FileSpaceType.STAGE, "media", "raw", "stage_landing")).isEmpty();
        assertThatThrownBy(() -> meta.authorization().checkCanUseStage(ALICE, "media", "raw", "stage_landing"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        await().atMost(3, TimeUnit.SECONDS).untilAsserted(() -> assertThat(events)
                .extracting(AuditEvent::eventType)
                .containsExactly(AuditEventType.STAGE_CREATED, AuditEventType.STAGE_ALTERED,
                        AuditEventType.STAGE_DROPPED));
    }

    private void createHiddenVolume() {
        registry.create(new FileSpaceDefinition(FileSpaceType.VOLUME, "media", "raw", "hidden",
                false, "", "", false, "", "someone-else"), false);
    }

    private StatementResult execute(String sql) {
        Statement statement = new AntlrSqlParser().parse(sql);
        return factory.execute(statement, context());
    }

    private static StatementExecutionContext context() {
        QuerySession session = new QuerySession("file-space-query",
                Map.of("catalog", "media", "schema", "raw",
                        "credential", "credential-that-must-not-be-audited"), ALICE, "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return new StatementExecutionContext(null, session.queryId(), session);
    }

    private static PrivilegeGrant grant(Privilege privilege, FileSpaceType type,
            String catalog, String schema, String name) {
        return PrivilegeGrant.of(ROLE, privilege, type.name(), catalog, schema, name, null);
    }
}
