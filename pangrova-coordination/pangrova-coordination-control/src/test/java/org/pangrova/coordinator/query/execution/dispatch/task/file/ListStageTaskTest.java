package org.pangrova.coordinator.query.execution.dispatch.task.file;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.parser.api.ast.statement.ListStageStatement;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.space.FileSpaceMutation;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.FileStat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ListStageTaskTest {

    private static final String SECRET = "list-stage-test-secret";
    private static final long NOW = 1_000_000L;
    private static final UserIdentity USER =
            new UserIdentity("alice", Set.of("analysts"), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);

    private final List<FileAccessGrant> grants = new ArrayList<>();

    @Test
    void checksAnExactObjectBeforeAnImplicitDirectoryButNeverAfterFiltering() {
        var statement = (ListStageStatement) new AntlrSqlParser().parse(
                "LIST @media.raw.stage_landing/images PATTERN = '.*[.]jpg'");
        var task = new ListStageTask(service(), (grant, token) -> {
            grants.add(grant);
            if ("head".equals(grant.operation())) return new FileListing(List.of(), null);
            return new FileListing(List.of(stat("images/a.jpg", 1, "md5")), null);
        });
        assertThat(task.execute(statement, context()).rows()).hasSize(1);
        assertThat(grants).extracting(FileAccessGrant::operation).containsExactly("head", "list");
        var exact = new ListStageTask(service(), (grant, token) -> {
            assertThat(grant.operation()).isEqualTo("head");
            return new FileListing(List.of(stat("images", 1, "md5")), null);
        });
        assertThat(exact.execute(statement, context()).rows()).isEmpty();
    }

    @Test
    void listsEveryPageAndFiltersWithThePattern() {
        ListStageStatement statement = (ListStageStatement) new AntlrSqlParser().parse(
                "LIST @media.raw.stage_landing/images/ PATTERN = '.*[.]jpg'");
        FileListingClient client = (grant, token) -> {
            grants.add(grant);
            if ("next".equals(token)) {
                return new FileListing(List.of(stat("images/c.jpg", 30, "md5-c")), null);
            }
            return new FileListing(List.of(stat("images/a.jpg", 10, "md5-a"),
                    stat("images/b.png", 20, null)), "next");
        };

        StatementResult result = new ListStageTask(service(), client).execute(statement, context());

        assertThat(result.columnNames())
                .containsExactly("name", "size", "md5", "last_modified");
        assertThat(result.rows()).hasSize(2);
        assertThat(result.rows()).extracting(row -> row.getRaw("name"))
                .containsExactly("@media.raw.stage_landing/images/a.jpg",
                        "@media.raw.stage_landing/images/c.jpg");
        assertThat(result.rows()).extracting(row -> row.getRaw("size"))
                .containsExactly(10L, 30L);
        assertThat(result.rows()).extracting(row -> row.getRaw("md5"))
                .containsExactly("md5-a", "md5-c");
        assertThat(grants).hasSize(2);
        assertThat(grants.get(0).operation()).isEqualTo("list");
        assertThat(grants.get(0).path()).isEqualTo("images");
    }

    @Test
    void invalidPatternIsRejectedBeforeContactingAWorker() {
        ListStageStatement statement = (ListStageStatement) new AntlrSqlParser().parse(
                "LIST @media.raw.stage_landing PATTERN = '['");
        FileListingClient client = (grant, token) -> {
            throw new AssertionError("worker must not be called");
        };

        assertThatThrownBy(() -> new ListStageTask(service(), client)
                .execute(statement, context()))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT));
    }

    @Test
    void missingTicketIssuerFailsClosed() {
        ListStageStatement statement =
                (ListStageStatement) new AntlrSqlParser().parse("LIST @media.raw.stage_landing");

        assertThatThrownBy(() -> new ListStageTask(null, null).execute(statement, context()))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED));
    }

    private FileSpaceAccessService service() {
        Map<String, FileSpace> spaces = new HashMap<>();
        FileSpace stage = new FileSpace(UUID.randomUUID(), FileSpaceType.STAGE, "media", "raw", "stage_landing",
                true, "media", "s3://acme/stage/landing", "", false, "", "alice",
                Instant.EPOCH, Instant.EPOCH);
        spaces.put("media.raw.stage_landing", stage);
        StorageProfile profile = new StorageProfile("media", StorageType.S3, "acme", "",
                "http://localhost:9000", "us-east-1", Map.of(),
                Map.of("path-style-access", "true"));
        var context = new FileSpaceAccessService.FileSpaceAccessContext("media",
                Duration.ofMinutes(5), () -> NOW, () -> List.of("http://w1:8080"),
                new FileGrantAudit(event -> {}), SECRET,
                new org.pangrova.coordinator.file.FileIssuerSubject());
        var profiles = new org.pangrova.testing.testkit.file.InMemoryStorageProfileRegistry();
        assertThat(profiles.createIfAbsent(profile)).isTrue();
        return new FileSpaceAccessService(new Spaces(spaces), profiles,
                new AllowAll(), context);
    }

    private static StatementExecutionContext context() {
        QuerySession session = new QuerySession("list-stage",
                Map.of("catalog", "media", "schema", "raw"), USER, "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return new StatementExecutionContext(null, session.queryId(), session);
    }

    private static FileStat stat(String path, long size, String md5) {
        return new FileStat(path, size, Instant.parse("2026-10-25T00:00:00Z"), "etag-" + size,
                null, "v" + size, md5);
    }

    private static final class AllowAll implements FileSpaceAccessControl {

        @Override
        public void checkCanReadVolume(UserIdentity user, String catalog, String schema,
                String name) {
        }

        @Override
        public void checkCanUseStage(UserIdentity user, String catalog, String schema,
                String name) {
        }

        @Override
        public void checkCanReadStage(UserIdentity user, String catalog, String schema,
                String name) {
        }
    }

    private record Spaces(Map<String, FileSpace> byName) implements FileSpaceRegistry {

        @Override
        public FileSpace create(FileSpaceDefinition definition, boolean ifNotExists) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileSpace mutate(FileSpaceType type, String catalog, String schema, String name,
                FileSpaceMutation mutation) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileSpace rename(FileSpaceType type, String catalog, String schema, String name,
                String newName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<FileSpace> find(java.util.UUID id) {
            return byName.values().stream().filter(space -> space.id().equals(id)).findFirst();
        }

        @Override
        public Optional<FileSpace> find(FileSpaceType type, String catalog, String schema,
                String name) {
            return Optional.ofNullable(byName.get(String.join(".",
                    List.of(catalog, schema, name))));
        }

        @Override
        public List<FileSpace> list(FileSpaceType type, String catalog, String schema) {
            return List.copyOf(byName.values());
        }

        @Override
        public boolean drop(FileSpaceType type, String catalog, String schema, String name,
                boolean ifExists) {
            throw new UnsupportedOperationException();
        }
    }


}
