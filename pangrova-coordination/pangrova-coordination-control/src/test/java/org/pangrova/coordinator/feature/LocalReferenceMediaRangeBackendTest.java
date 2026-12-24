package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LocalReferenceMediaRangeBackendTest {
    @Test
    void replacementWithSameBytesIsNotTheOwnedHandle(@TempDir Path parent) throws Exception {
        var backend = new LocalReferenceMediaRangeBackend(parent);
        var stored = backend.store(proof());
        var committed = replica(parent);
        var original = Files.move(committed, committed.resolveSibling("original-fixture.bytes"));
        Files.write(committed, proof().bytes());
        assertThatThrownBy(stored::read).isInstanceOf(IOException.class);
        assertThatThrownBy(stored::discard).isInstanceOf(IOException.class);
        assertThatThrownBy(backend::close).isInstanceOf(IOException.class);
        assertThat(Files.readAllBytes(committed)).containsExactly(proof().bytes());
        assertThat(Files.readAllBytes(original)).containsExactly(proof().bytes());
        assertThatThrownBy(() -> backend.store(proof())).isInstanceOf(IOException.class);
    }

    @Test
    void discardCannotUnlinkAReplacementOrdinaryFile(@TempDir Path parent) throws Exception {
        var backend = new LocalReferenceMediaRangeBackend(parent);
        var stored = backend.store(proof());
        var committed = replica(parent);
        var original = Files.move(committed, committed.resolveSibling("original-fixture.bytes"));
        byte[] unrelated = {42};
        Files.write(committed, unrelated);
        assertThatThrownBy(stored::discard).isInstanceOf(IOException.class);
        assertThatThrownBy(backend::close).isInstanceOf(IOException.class);
        assertThat(Files.readAllBytes(committed)).containsExactly(unrelated);
        assertThat(Files.readAllBytes(original)).containsExactly(proof().bytes());
    }

    @Test
    void missingOwnedPathIsUncertainAndCannotReopenCache(@TempDir Path parent) throws Exception {
        var backend = new LocalReferenceMediaRangeBackend(parent);
        var stored = backend.store(proof());
        var committed = replica(parent);
        var original = Files.move(committed, committed.resolveSibling("original-fixture.bytes"));
        assertThatThrownBy(stored::discard).isInstanceOf(IOException.class);
        assertThatThrownBy(backend::close).isInstanceOf(IOException.class);
        assertThat(Files.readAllBytes(original)).containsExactly(proof().bytes());
        assertThatThrownBy(() -> backend.store(proof())).isInstanceOf(IOException.class);
    }

    @Test
    void ordinaryCommitReadDiscardAndRepeatedCloseAreExact(@TempDir Path parent) throws Exception {
        var backend = new LocalReferenceMediaRangeBackend(parent);
        var stored = backend.store(proof());
        assertThat(stored.read().bytes()).containsExactly(proof().bytes());
        var committed = replica(parent);
        stored.discard();
        assertThat(Files.exists(committed)).isFalse();
        stored.discard();
        backend.close();
        backend.close();
        try (var children = Files.list(parent)) {
            assertThat(children.count()).isZero();
        }
    }

    private static Path replica(Path parent) throws IOException {
        try (var files = Files.walk(parent)) {
            return files.filter(item -> item.getFileName().toString().endsWith(".bytes")).findFirst().orElseThrow();
        }
    }

    private static JoinedWindow proof() {
        var profile = new StorageProfile("test", StorageType.S3, "bucket", "", "http://localhost:9000", "us-east-1",
                Map.of(), Map.of());
        var object = new ObjectLocation(profile, "stage").exactRevision("object", "version", 3);
        var challenge = new Challenge(object, "e".repeat(64), 1_000_000L);
        byte[] payload = {1};
        return new JoinedWindow(challenge, new Window(2, 1), payload, Sha256Digests.sha256Hex(payload));
    }
}
