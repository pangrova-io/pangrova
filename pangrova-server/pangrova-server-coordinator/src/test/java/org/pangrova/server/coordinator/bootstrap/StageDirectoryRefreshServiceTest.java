package org.pangrova.server.coordinator.bootstrap;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.coordinator.query.audit.FileSpaceAuditEmitter;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.task.file.StageTasks;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.directory.StageDirectoryRefreshService;
import org.pangrova.file.access.FileSpaceAccessService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageDirectoryRefreshServiceTest {
    private static final UserIdentity USER = new UserIdentity("lake-owner", Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    private final AtomicBoolean readable = new AtomicBoolean(true);
    private final FileSpaceAccessControl authorization = new FileSpaceAccessControl() {
        @Override
        public void checkCanManageStage(UserIdentity user, String catalog, String schema, String name) {}
        @Override
        public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {}
        @Override
        public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {
            if (!readable.get()) {
                throw new AccessDeniedException("READ_STAGE revoked");
            }
        }
    };
    private FileDirectoryIndex index;
    private FileSpaceRegistry spaces;
    private StorageProfileRegistry profiles;
    private FileSpaceAuthority authority;
    private FileSpaceAccessService access;
    private FileSpace stage;

    private MetaFileFixture meta;
    private HttpServer endpoint;

    @AfterEach
    void close() throws Exception {
        try {
            if (meta != null) meta.close();
        } finally {
            if (endpoint != null) endpoint.stop(0);
        }
    }

    @BeforeEach
    void setUp(@TempDir Path directory) throws Exception {
        endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.start();
        meta = MetaFileFixture.spaces(directory);
        meta.startControlPlane(endpoint.getAddress().getPort());
        spaces = meta.spaces();
        profiles = meta.profiles();
        authority = meta.subjects();
        profiles.createIfAbsent(new StorageProfile("files", StorageType.S3,
                "test-bucket", "", "", "", Map.of(), Map.of()));
        stage = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing",
                false, "files", "", true, "", "lake-owner"), false);
        index = meta.directory(USER);
        access = new FileSpaceAccessService(spaces, profiles, authorization,
                FileSpaceAccessService.FileSpaceAccessContext.of("",
                        () -> List.of("http://worker.invalid"), new FileGrantAudit(event -> {}), "test-secret", authority));
        var initial = index.begin(stage, "");
        index.append(initial, null, new FileListing(List.of(file("old.txt")), null));
        index.publish(initial);
    }

    @Test
    void workerFailureAfterAPagePreservesPublishedIndex() {
        var original = index.reference(stage);
        var calls = new AtomicInteger();
        var service = service((grant, token) -> {
            if (calls.getAndIncrement() == 0) {
                return new FileListing(List.of(file("new.txt")), "page-2");
            }
            throw new IllegalStateException("Worker unavailable");
        });
        assertThatThrownBy(() -> service.refresh(USER, stage, ""))
                .hasMessageContaining("Worker unavailable");
        assertThat(index.page(stage, null, 10)).containsExactly(file("old.txt"));
        assertThat(calls.get()).isEqualTo(2);
        assertThat(index.reference(stage)).isEqualTo(original);
    }

    @Test
    void cyclicAndOverlappingPagesNeverReplaceThePublishedGeneration() {
        var original = index.reference(stage);
        for (boolean cycle : List.of(true, false)) {
            var calls = new AtomicInteger();
            var service = service((grant, token) -> {
                int call = calls.incrementAndGet();
                if (call > 3) throw new AssertionError("Repeated cursor was used");
                if (call == 1) return new FileListing(List.of(file("new.txt")), "a");
                if (!cycle) return new FileListing(List.of(file("new.txt")), null);
                return new FileListing(List.of(), call == 2 ? "b" : "a");
            });
            assertThatThrownBy(() -> service.refresh(USER, stage, "")).hasMessageContaining("repeated");
            assertThat(calls.get()).isEqualTo(cycle ? 3 : 2);
            assertThat(index.page(stage, null, 10)).containsExactly(file("old.txt"));
            assertThat(index.reference(stage)).isEqualTo(original);
        }
    }

    @Test
    void revocationBetweenPagesPreventsFurtherReadsAndPublication() {
        var original = index.reference(stage);
        var calls = new AtomicInteger();
        var service = service((grant, token) -> {
            calls.incrementAndGet();
            readable.set(false);
            return new FileListing(List.of(file("new.txt")), "page-2");
        });
        assertThatThrownBy(() -> service.refresh(USER, stage, ""))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(calls.get()).isEqualTo(1);
        assertThat(index.page(stage, null, 10)).containsExactly(file("old.txt"));
        assertThat(index.reference(stage)).isEqualTo(original);
    }

    @Test
    void emptyIntermediatePageContinuesWithTheExactWorkerCheckpoint() {
        var calls = new AtomicInteger();
        var service = service((grant, token) -> {
            assertThat(grant.operation()).isEqualTo("list");
            if (calls.getAndIncrement() == 0) {
                assertThat(token).isNull();
                return new FileListing(List.of(), "opaque-token");
            }
            assertThat(token).isEqualTo("opaque-token");
            return new FileListing(List.of(file("new.txt")), null);
        });
        assertThat(service.refresh(USER, stage, "")).isEqualTo(1);
        assertThat(index.page(stage, null, 10)).containsExactly(file("new.txt"));
    }

    @Test
    void actualSqlRefreshPublishesExactGenerationForFullAndScopedObservations() {
        var roles = new InMemoryRoleStore();
        String role = "directory-manager";
        roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of(USER.principal(), role));
        var grants = List.of(Privilege.OWNER, Privilege.USAGE_STAGE, Privilege.READ_STAGE).stream()
                .map(privilege -> PrivilegeGrant.of(role, privilege, "STAGE", "media", "raw", "landing", null))
                .toList();
        var control = new DynamicRbacAccessControl(new StaticGrantStore(grants), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
        var issuer = new FileSpaceAccessService(spaces, profiles, control,
                FileSpaceAccessService.FileSpaceAccessContext.of("", () -> List.of("http://worker.invalid"),
                        new FileGrantAudit(event -> {}), "test-secret", authority));
        // The existing listing seam returns finite ordinary observed pages. SQL dispatch,
        // RBAC, grant generation, publication and generation persistence are all actual.
        var refresh = new StageDirectoryRefreshService(index, issuer, (grant, token) -> {
            assertThat(token).isNull();
            return switch (grant.path()) {
                case "" -> new FileListing(List.of(file("images/old.txt"), file("root.txt")), null);
                case "images" -> new FileListing(List.of(file("images/new.txt")), null);
                default -> throw new AssertionError("Unexpected refresh scope: " + grant.path());
            };
        }, control);
        var factory = new MetadataExecutionFactory(Map.of());
        StageTasks.register(factory, spaces, control, new FileSpaceAuditEmitter(event -> {}), refresh);
        var session = new QuerySession("directory-refresh-sql", Map.of("catalog", "media", "schema", "raw"),
                USER, "tenant-a", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var context = new StatementExecutionContext(null, session.queryId(), session);
        var parser = new AntlrSqlParser();
        var previous = index.reference(stage);
        var full = factory.execute(parser.parse("ALTER STAGE media.raw.landing REFRESH"), context);
        assertThat(full.mutatedTable()).isEqualTo("Stage directory refreshed: 2 files");
        var fullGeneration = index.reference(stage);
        assertThat(fullGeneration.generationId()).isNotEqualTo(previous.generationId());
        assertThat(fullGeneration.definitionRevision()).isEqualTo(previous.definitionRevision());
        assertThat(index.page(stage, null, 10)).containsExactly(file("images/old.txt"), file("root.txt"));

        var scoped = factory.execute(parser.parse("ALTER STAGE media.raw.landing REFRESH SUBPATH = 'images'"), context);
        assertThat(scoped.mutatedTable()).isEqualTo("Stage directory refreshed: 1 files");
        var scopedGeneration = index.reference(stage);
        assertThat(scopedGeneration.generationId()).isNotEqualTo(fullGeneration.generationId());
        assertThat(scopedGeneration.definitionRevision()).isEqualTo(fullGeneration.definitionRevision());
        assertThat(index.page(stage, null, 10)).containsExactly(file("images/new.txt"), file("root.txt"));
    }

    private StageDirectoryRefreshService service(FileListingClient listings) {
        return new StageDirectoryRefreshService(index, access, listings, authorization);
    }

    private static FileStat file(String path) {
        return new FileStat(path, 1, Instant.EPOCH, "etag", null, "version", null);
    }
}
