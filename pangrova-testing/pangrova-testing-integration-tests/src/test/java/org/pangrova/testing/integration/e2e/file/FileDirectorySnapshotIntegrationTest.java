package org.pangrova.testing.integration.e2e.file;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.directory.FileDirectoryReference;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.space.FileSpaceMutation;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.testing.testkit.E2ETest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** A real Meta directory generation observed by an independent subject. */
@E2ETest
class FileDirectorySnapshotIntegrationTest {
    @TempDir Path directory;
    private final Server server = new Server(0);
    private MetaFileFixture meta;
    private FileSpaceRegistry spaces;
    private FileDirectoryIndex index;
    private FileDirectoryIndex readerSource;
    private FileSpace stage;
    private MetaDirectorySnapshot latest;
    private final ReentrantLock delivery = new ReentrantLock();
    private static final Instant MODIFIED = Instant.parse("2001-02-03T04:05:06.123456Z");

    private static UserIdentity user(String name) {
        return new UserIdentity(name, Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    }

    @BeforeEach
    void setup() throws Exception {
        server.start();
        meta = MetaFileFixture.spaces(directory);
        meta.startControlPlane(EmbeddedHttpServerFactory.getPort(server));
        spaces = meta.spaces();
        index = meta.directory(user("lake-owner"));
        readerSource = meta.directory(user("alice"));
        stage = spaces.create(definition(), false);
        grant(true);
    }

    private void grant(boolean grant) throws Exception {
        meta.change(grant, "STAGE", "landing", "reader", "READ_STAGE", "USAGE_STAGE");
    }

    @AfterEach
    void stop() throws Exception {
        try {
            if (meta != null) meta.close();
        } finally {
            server.stop();
        }
    }

    @Test
    void boundedPagesPreserveActualValuesAndReleaseSnapshotAtEof() throws Exception {
        var files = new ArrayList<FileStat>();
        for (int i = 0; i < 2305; i++) {
            files.add(file(String.format(java.util.Locale.ROOT, "file-%04d", i), i));
        }
        publish(files);
        var observed = new ArrayList<FileStat>();
        try (var reader = open(index.reference(stage), 97)) {
            assertThat(reader.released()).isFalse();
            while (true) {
                var page = reader.nextPage();
                assertThat(page).hasSizeLessThanOrEqualTo(97);
                if (page.isEmpty()) break;
                observed.addAll(page);
            }
            assertThat(observed).containsExactlyElementsOf(files);
            assertThat(reader.nextPage()).isEmpty();
            assertReleased();
        }
    }

    @Test
    void readerWithoutManagementCanOnlyReadAndCannotReopenAfterRevocation() throws Exception {
        publish(List.of(file("a", 1)));
        var ref = index.reference(stage);
        try (var reader = open(ref, 10)) {
            assertThat(reader.nextPage()).containsExactly(file("a", 1));
        }
        assertThatThrownBy(() -> readerSource.begin(stage, "")).isInstanceOf(PangrovaException.class);
        assertThat(index.snapshot(ref)).containsExactly(file("a", 1));
        grant(false);
        assertThatThrownBy(() -> open(ref, 10)).isInstanceOf(PangrovaException.class);
        assertReleased();
    }

    @Test
    void refreshCannotSpliceNewRowsIntoAnEnteredSnapshot() throws Exception {
        publish(List.of(file("a", 1), file("b", 2), file("c", 3)));
        var reference = index.reference(stage);
        try (var reader = open(reference, 1)) {
            assertThat(reader.nextPage()).containsExactly(file("a", 1));
            publish(List.of(file("a", 10), file("bb", 20), file("d", 40)));
            assertThat(reader.nextPage()).containsExactly(file("b", 2));
            assertThat(reader.nextPage()).containsExactly(file("c", 3));
            assertThat(reader.nextPage()).isEmpty();
        }
        assertThatThrownBy(() -> open(reference, 10)).isInstanceOf(PangrovaException.class);
        var freshReference = index.reference(stage);
        assertThat(freshReference.definitionRevision()).isEqualTo(reference.definitionRevision());
        assertThat(freshReference.generationId()).isNotEqualTo(reference.generationId());
        try (var fresh = open(freshReference, 10)) {
            assertThat(fresh.nextPage()).containsExactly(file("a", 10), file("bb", 20), file("d", 40));
        }
        assertReleased();
    }

    @Test
    void scopedRefreshKeepsEnteredGenerationAndRejectsReopenWithOldReference() throws Exception {
        publish(List.of(file("images/old", 1), file("other", 2)));
        var original = index.reference(stage);
        try (var reader = open(original, 1)) {
            assertThat(reader.nextPage()).containsExactly(file("images/old", 1));
            var token = index.begin(stage, "images");
            index.append(token, null, new FileListing(List.of(file("images/new", 3)), null));
            assertThat(index.publish(token)).isOne();
            assertThat(reader.nextPage()).containsExactly(file("other", 2));
            assertThat(reader.nextPage()).isEmpty();
            assertThat(index.reference(stage).generationId()).isEqualTo(token.refreshId());
        }
        assertThatThrownBy(() -> open(original, 10)).isInstanceOf(PangrovaException.class);
        try (var fresh = open(index.reference(stage), 10)) {
            assertThat(fresh.nextPage()).containsExactly(file("images/new", 3), file("other", 2));
        }
        assertReleased();
    }

    @Test
    void dropAndNameReuseCannotRebindAnEnteredSnapshotOrAnOldReference() throws Exception {
        publish(List.of(file("a", 1), file("b", 2)));
        var old = index.reference(stage);
        try (var reader = open(old, 1)) {
            assertThat(reader.nextPage()).containsExactly(file("a", 1));
            spaces.drop(FileSpaceType.STAGE, "media", "raw", "landing", false);
            stage = spaces.create(definition(), false);
            publish(List.of(file("replacement", 99)));
            assertThatThrownBy(() -> readerSource.snapshot(index.reference(stage)))
                    .isInstanceOf(PangrovaException.class);
            grant(true);
            assertThat(reader.nextPage()).containsExactly(file("b", 2));
            assertThat(reader.nextPage()).isEmpty();
        }
        assertThat(index.reference(stage).spaceId()).isNotEqualTo(old.spaceId());
        assertThatThrownBy(() -> open(old, 10)).isInstanceOf(PangrovaException.class);
        try (var fresh = open(index.reference(stage), 10)) {
            assertThat(fresh.nextPage()).containsExactly(file("replacement", 99));
        }
        assertReleased();
    }

    @Test
    void changedOrDisabledDefinitionRejectsNewReadersAndReleasesRows() throws Exception {
        publish(List.of());
        var original = stage;
        var old = index.reference(stage);
        stage = spaces.rename(FileSpaceType.STAGE, "media", "raw", "landing", "renamed");
        assertThatThrownBy(() -> index.reference(original)).hasMessageContaining("changed");
        assertThatThrownBy(() -> open(old, 10)).isInstanceOf(PangrovaException.class);
        stage = spaces.mutate(FileSpaceType.STAGE, "media", "raw", "renamed",
                new FileSpaceMutation.SetComment("updated definition"));
        var renamed = index.reference(stage);
        assertThat(renamed.definitionRevision()).isEqualTo(spaces.find(FileSpaceType.STAGE,
                "media", "raw", "renamed").orElseThrow().updatedAt());
        assertThat(renamed.generationId()).isEqualTo(old.generationId());
        try (var current = open(renamed, 10)) {
            assertThat(current.nextPage()).isEmpty();
        }
        stage = spaces.mutate(FileSpaceType.STAGE, "media", "raw", "renamed",
                new FileSpaceMutation.SetDirectoryEnabled(false));
        assertThatThrownBy(() -> open(renamed, 10)).isInstanceOf(PangrovaException.class);
        assertThatThrownBy(() -> index.reference(stage)).hasMessageContaining("not enabled");
        assertReleased();
    }

    @Test
    void cancelInterruptsBlockedDeliveryAndReleasesSnapshot() throws Exception {
        publish(List.of(file("a", 1)));
        var executor = Executors.newSingleThreadExecutor();
        delivery.lock();
        try (var reader = open(index.reference(stage), 10)) {
            var read = executor.submit(reader::nextPage);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(delivery.hasQueuedThreads()).isTrue());
            reader.cancel();
            assertThatThrownBy(() -> read.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(PangrovaException.class);
            reader.close();
            assertReleased();
        } finally {
            delivery.unlock();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void queryDeadlineCancelsBlockedDeliveryWithoutPublishingEof() throws Exception {
        publish(List.of());
        var executor = Executors.newSingleThreadExecutor();
        delivery.lock();
        latest = MetaDirectorySnapshot.open(readerSource, index.reference(stage), 10,
                Instant.now().plusSeconds(3), delivery);
        try (var reader = latest) {
            var read = executor.submit(reader::nextPage);
            assertThatThrownBy(() -> read.get(8, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(PangrovaException.class);
            assertReleased();
        } finally {
            delivery.unlock();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void invalidBoundsAndExpiredAdmissionFailBeforeReadingTheGeneration() throws Exception {
        publish(List.of());
        var reference = index.reference(stage);
        for (int size : List.of(0, 1001)) {
            assertThatThrownBy(() -> open(reference, size)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> MetaDirectorySnapshot.open(readerSource, reference, 10, Instant.EPOCH))
                .isInstanceOf(PangrovaException.class);
        var reader = open(reference, 10);
        reader.close();
        reader.close();
        assertThatThrownBy(reader::nextPage).isInstanceOf(IllegalStateException.class);
        assertReleased();
    }

    private MetaDirectorySnapshot open(FileDirectoryReference reference, int pageSize) {
        latest = MetaDirectorySnapshot.open(readerSource, reference, pageSize, Instant.now().plusSeconds(30), delivery);
        return latest;
    }

    private void publish(List<FileStat> files) {
        var token = index.begin(stage, "");
        for (int start = 0; start < files.size(); start += 1000) {
            int end = Math.min(files.size(), start + 1000);
            index.append(token, start == 0 ? null : Integer.toString(start),
                    new FileListing(files.subList(start, end), end == files.size() ? null : Integer.toString(end)));
        }
        if (files.isEmpty()) index.append(token, null, new FileListing(List.of(), null));
        index.publish(token);
    }

    private void assertReleased() {
        assertThat(latest.released()).isTrue();
        assertThat(delivery.hasQueuedThreads()).isFalse();
    }

    private static FileStat file(String path, long size) {
        return new FileStat(path, size, MODIFIED, "etag-" + size, "text/plain", "v-" + size, null);
    }

    private static FileSpaceDefinition definition() {
        return new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing", false,
                "", "", true, "", "lake-owner");
    }

}
