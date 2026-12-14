package org.pangrova.persistence.file.postgresql.directory;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.space.FileSpaceMutation;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.FileStat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcFileDirectoryIndexTest {
    private DataSource source;
    private JdbcFileSpaceRegistry spaces;
    private JdbcFileDirectoryIndex index;
    private FileSpace stage;

    @BeforeEach
    void setUp() throws Exception {
        source = MigratedPostgres.create();
        spaces = new JdbcFileSpaceRegistry(source);
        index = new JdbcFileDirectoryIndex(source);
        stage = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing",
                false, "local", "", true, "", "alice"), false);
    }

    @Test
    void overlappingPagesCannotCompleteOrPartiallyAppendTheTerminalPage() {
        publish("old.txt");
        var token = index.begin(stage, "");
        index.append(token, null, new FileListing(List.of(file("first.txt")), "next"));
        var overlap = new FileListing(List.of(file("uncommitted.txt"), file("first.txt")), null);
        assertThatThrownBy(() -> index.append(token, "next", overlap)).hasMessageContaining("repeated");
        assertThatThrownBy(() -> index.publish(token)).hasMessageContaining("incomplete");
        assertPaths("old.txt");
        index.append(token, "next", new FileListing(List.of(file("last.txt")), null));
        assertThat(index.publish(token)).isEqualTo(2);
        assertPaths("first.txt", "last.txt");
    }

    @Test
    void incompleteAndAbandonedScansDoNotReplacePublishedFacts() {
        publish("old.txt");
        var generation = index.reference(stage);
        var token = index.begin(stage, "");
        index.append(token, null, new FileListing(List.of(file("new.txt")), "next"));
        assertPaths("old.txt");
        assertThatThrownBy(() -> index.publish(token)).hasMessageContaining("incomplete");
        assertPaths("old.txt");
        index.abort(token);
        assertPaths("old.txt");
        assertThat(index.reference(stage)).isEqualTo(generation);
    }

    @Test
    void emptyIntermediatePageIsNotProofOfDeletionAndTerminalPagePublishesExactMetadata() {
        publish("old.txt");
        var token = index.begin(stage, "");
        index.append(token, null, new FileListing(List.of(), "next"));
        assertPaths("old.txt");
        index.append(token, "next", new FileListing(List.of(file("new.txt")), null));
        assertPaths("old.txt");
        assertThat(index.publish(token)).isEqualTo(1);
        assertThat(index.page(stage, null, 10)).containsExactly(file("new.txt"));
        assertThatThrownBy(() -> index.publish(token)).hasMessageContaining("finished");
    }

    @Test
    void completeRefreshKeepsIdenticalPhysicalEntriesButPublishesEveryObservation() throws Exception {
        var steady = file("a-steady.txt");
        var original = file("b-changed.txt");
        var removed = file("c-removed.txt");
        var initial = index.begin(stage, "");
        index.append(initial, null, new FileListing(List.of(steady, original, removed), null));
        assertThat(index.publish(initial)).isEqualTo(3);
        var before = physicalTuples();
        var changed = new FileStat(original.path(), 456, original.lastModified(), null,
                "text/plain", "version-2", "abc");
        var added = file("d-added.txt");

        var next = index.begin(stage, "");
        index.append(next, null, new FileListing(List.of(steady, changed, added), null));
        assertThat(index.page(stage, null, 100)).containsExactly(steady, original, removed);
        assertThat(index.publish(next)).isEqualTo(3);
        assertThat(index.reference(stage).generationId()).isEqualTo(next.refreshId());
        assertThat(index.page(stage, null, 100)).containsExactly(steady, changed, added);
        var after = physicalTuples();
        assertThat(after).containsOnlyKeys(steady.path(), changed.path(), added.path());
        assertThat(after.get(steady.path())).isEqualTo(before.get(steady.path()));
        assertThat(after.get(changed.path())).isNotEqualTo(before.get(changed.path()));

        var replay = index.begin(stage, "");
        index.append(replay, null, new FileListing(List.of(steady, changed, added), null));
        assertThat(index.publish(replay)).isEqualTo(3);
        assertThat(index.reference(stage).generationId()).isEqualTo(replay.refreshId());
        assertThat(physicalTuples()).isEqualTo(after);
        assertThat(index.page(stage, null, 100)).containsExactly(steady, changed, added);
    }

    private Map<String, String> physicalTuples() throws Exception {
        Map<String, String> result = new LinkedHashMap<>();
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT relative_path, ctid::text || ':' || xmin::text
                FROM file_directory_index WHERE file_space_id=? ORDER BY relative_path
                """)) {
            query.setObject(1, stage.id());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    result.put(rows.getString(1), rows.getString(2));
                }
            }
        }
        return result;
    }

    @Test
    void subpathRefreshPreservesAdjacentDirectoriesAndTreatsSqlWildcardsLiterally() {
        publish("a_/old.txt", "aX/keep.txt", "a_extra/keep.txt", "root.txt");
        var token = index.begin(stage, "a_/");
        index.append(token, null, new FileListing(List.of(), null));
        index.publish(token);
        assertPaths("aX/keep.txt", "a_extra/keep.txt", "root.txt");
    }

    @Test
    void subpathRefreshReplacesOnlyItsDirectoryBoundary() {
        publish("images/old.txt", "images-extra/keep.txt", "root.txt");
        var original = index.reference(stage);
        var token = index.begin(stage, "images/");
        index.append(token, null, new FileListing(List.of(file("images/new.txt")), null));
        index.publish(token);
        assertPaths("images-extra/keep.txt", "images/new.txt", "root.txt");
        assertThat(index.reference(stage).generationId()).isEqualTo(token.refreshId())
                .isNotEqualTo(original.generationId());
        token = index.begin(stage, "images");
        index.append(token, null, new FileListing(List.of(), null));
        index.publish(token);
        assertPaths("images-extra/keep.txt", "root.txt");
        assertThat(index.reference(stage).generationId()).isEqualTo(token.refreshId());
    }

    @Test
    void staleAttemptCannotAppendPublishOrAbortItsReplacement() {
        var first = index.begin(stage, "");
        index.append(first, null, new FileListing(List.of(file("first.txt")), null));
        var second = index.begin(stage, "");
        assertThatThrownBy(() -> index.append(first, null, new FileListing(List.of(), null)))
                .hasMessageContaining("superseded");
        assertThatThrownBy(() -> index.publish(first)).hasMessageContaining("superseded");
        index.abort(first);
        index.append(second, null, new FileListing(List.of(file("second.txt")), null));
        index.publish(second);
        assertPaths("second.txt");
    }

    @Test
    void wrongCheckpointAndOutOfScopePageAreRolledBack() {
        var token = index.begin(stage, "images");
        assertThatThrownBy(() -> index.append(token, "stale", new FileListing(List.of(), null)))
                .hasMessageContaining("stale");
        assertThatThrownBy(() -> index.append(token, null, new FileListing(
                List.of(file("images/good.txt"), file("other.txt")), null)))
                .hasMessageContaining("outside");
        index.append(token, null, new FileListing(List.of(), null));
        index.publish(token);
        assertPaths();
    }

    @Test
    void locationChangesInvalidateBothPublishedAndUnfinishedObservations() {
        publish("old.txt");
        var token = index.begin(stage, "");
        index.append(token, null, new FileListing(List.of(file("unpublished.txt")), null));
        stage = spaces.mutate(FileSpaceType.STAGE, "media", "raw", "landing",
                new FileSpaceMutation.SetStorageProfile("other"));
        assertPaths();
        assertThatThrownBy(() -> index.reference(stage)).hasMessageContaining("no qualified");
        assertThatThrownBy(() -> index.publish(token)).isInstanceOf(FileStorageException.class);
    }

    @Test
    void renamePreservesPublishedMetadataButDropAndRecreateDoNot() {
        publish("old.txt");
        var original = index.reference(stage);
        stage = spaces.rename(FileSpaceType.STAGE, "media", "raw", "landing", "renamed");
        assertPaths("old.txt");
        assertThat(index.reference(stage).generationId()).isEqualTo(original.generationId());
        assertThat(index.reference(stage).definitionRevision()).isNotEqualTo(original.definitionRevision());
        spaces.drop(FileSpaceType.STAGE, "media", "raw", "renamed", false);
        stage = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "renamed",
                false, "local", "", true, "", "alice"), false);
        assertPaths();
        assertThatThrownBy(() -> index.reference(stage)).hasMessageContaining("no qualified");
    }

    @Test
    void capturedDefinitionCannotReadASameNameReplacement() {
        FileSpace previous = stage;
        publish("previous.txt");
        spaces.drop(FileSpaceType.STAGE, "media", "raw", "landing", false);
        stage = spaces.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing",
                false, "local", "", true, "", "bob"), false);
        publish("replacement.txt");
        assertThatThrownBy(() -> index.page(previous, null, 100)).hasMessageContaining("definition changed");
        assertThatThrownBy(() -> index.reference(previous)).hasMessageContaining("definition changed");
        assertPaths("replacement.txt");
    }

    @Test
    void capturedDefinitionCannotReadAfterItsRevisionChanges() {
        FileSpace previous = stage;
        stage = spaces.mutate(FileSpaceType.STAGE, "media", "raw", "landing",
                new FileSpaceMutation.SetStorageProfile("other"));
        publish("new-root.txt");
        assertThatThrownBy(() -> index.page(previous, null, 100)).hasMessageContaining("definition changed");
        assertThat(index.reference(stage).spaceId()).isEqualTo(stage.id());
        assertPaths("new-root.txt");
    }

    @Test
    void firstScopedRefreshCannotQualifyUnknownWholeDirectoryAndFullEmptyRefreshCan() {
        assertThatThrownBy(() -> index.reference(stage)).hasMessageContaining("no qualified");
        var partial = index.begin(stage, "images");
        index.append(partial, null, new FileListing(List.of(file("images/one.txt")), null));
        assertThat(index.publish(partial)).isOne();
        assertPaths("images/one.txt");
        assertThatThrownBy(() -> index.reference(stage)).hasMessageContaining("no qualified");

        var full = index.begin(stage, "");
        index.append(full, null, new FileListing(List.of(), null));
        assertThat(index.publish(full)).isZero();
        assertPaths();
        assertThat(index.reference(stage).generationId()).isEqualTo(full.refreshId());
    }

    @Test
    void migrationPreservesHistoricalObservationsWithoutQualifyingTheirGeneration() throws Exception {
        var dataSource = SharedPostgres.isolatedDataSource();
        var previous = Flyway.configure().dataSource(dataSource).locations("classpath:db/migration")
                .target("237").load();
        assertThat(previous.migrate().migrationsExecuted).isEqualTo(223);
        var registry = new JdbcFileSpaceRegistry(dataSource);
        var old = registry.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "historical",
                false, "local", "", true, "", "alice"), false);
        var observed = file("historical.txt");
        // This metadata was recorded by the original V95 projection, before any generation existed.
        try (var connection = dataSource.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO file_directory_index(file_space_id, relative_path, size_bytes,
                    last_modified, etag, content_type, provider_version, md5)
                VALUES(?,?,?,?,?,?,?,?)
                """)) {
            insert.setObject(1, old.id());
            insert.setString(2, observed.path());
            insert.setLong(3, observed.size());
            insert.setTimestamp(4, Timestamp.from(observed.lastModified()));
            insert.setString(5, observed.etag());
            insert.setString(6, observed.contentType());
            insert.setString(7, observed.providerVersion());
            insert.setString(8, observed.md5());
            assertThat(insert.executeUpdate()).isOne();
        }
        var current = Flyway.configure().dataSource(dataSource).locations("classpath:db/migration")
                .target("238").load();
        assertThat(current.migrate().migrationsExecuted).isOne();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        var observedIndex = new JdbcFileDirectoryIndex(dataSource);
        assertThat(observedIndex.page(old, null, 100)).containsExactly(observed);
        assertThatThrownBy(() -> observedIndex.reference(old)).hasMessageContaining("no qualified");

        var partial = observedIndex.begin(old, "images");
        observedIndex.append(partial, null, new FileListing(List.of(file("images/new.txt")), null));
        observedIndex.publish(partial);
        assertThat(observedIndex.page(old, null, 100)).containsExactly(observed, file("images/new.txt"));
        assertThatThrownBy(() -> observedIndex.reference(old)).hasMessageContaining("no qualified");

        var full = observedIndex.begin(old, "");
        observedIndex.append(full, null, new FileListing(List.of(observed, file("images/new.txt")), null));
        observedIndex.publish(full);
        assertThat(observedIndex.reference(old).generationId()).isEqualTo(full.refreshId());
        assertThat(observedIndex.page(old, null, 100)).containsExactly(observed, file("images/new.txt"));
    }

    private void publish(String... paths) {
        var token = index.begin(stage, "");
        index.append(token, null, new FileListing(java.util.Arrays.stream(paths)
                .map(JdbcFileDirectoryIndexTest::file).toList(), null));
        index.publish(token);
    }

    private void assertPaths(String... paths) {
        assertThat(index.page(stage, null, 100)).extracting(FileStat::path).containsExactly(paths);
    }

    private static FileStat file(String path) {
        return new FileStat(path, 123, Instant.parse("2026-10-25T00:00:00Z"),
                "provider-etag", "application/octet-stream", "version-1", null);
    }
}
