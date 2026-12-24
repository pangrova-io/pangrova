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
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReadOnlyReplicaMediaRangeBackendTest {
    @Test
    void verifiedReplicaCanBeReadAndDiscardedWithoutMutatingStorage(@TempDir Path parent) throws Exception {
        var root = privateDirectory(parent);
        var exact = proof();
        var replica = seed(root, exact, exact.bytes());
        var backend = local(root);
        var handle = backend.store(exact);
        assertThat(handle).isNotNull();
        assertThat(handle.read().require(exact.challenge(), exact.window()).bytes()).containsExactly(exact.bytes());
        handle.discard();
        handle.discard();
        assertThatThrownBy(handle::read).isInstanceOf(IOException.class);
        assertThat(Files.readAllBytes(replica)).containsExactly(exact.bytes());
    }

    @Test
    void ordinaryMountIsNotAQualifiedJuiceFs(@TempDir Path parent) throws Exception {
        assertThatThrownBy(() -> new ReadOnlyReplicaMediaRangeBackend(privateDirectory(parent),
                ReadOnlyReplicaMediaRangeBackend.Profile.JUICEFS)).isInstanceOf(IOException.class);
    }

    @Test
    void ordinaryMountIsNotAQualifiedAlluxio(@TempDir Path parent) throws Exception {
        assertThatThrownBy(() -> new ReadOnlyReplicaMediaRangeBackend(privateDirectory(parent),
                ReadOnlyReplicaMediaRangeBackend.Profile.ALLUXIO)).isInstanceOf(IOException.class);
    }

    @Test
    void absentOrDifferentReplicaNeverEntersCache(@TempDir Path parent) throws Exception {
        var root = privateDirectory(parent);
        var exact = proof();
        var backend = local(root);
        assertThat(backend.store(exact)).isNull();
        var replica = seed(root, exact, new byte[] {9, 2, 3});
        assertThat(backend.store(exact)).isNull();
        Files.write(replica, new byte[] {1, 2});
        assertThat(backend.store(exact)).isNull();
        Files.write(replica, new byte[] {1, 2, 3, 4});
        assertThat(backend.store(exact)).isNull();
    }

    @Test
    void sameLengthChangedReplicaFailsAnExistingHandle(@TempDir Path parent) throws Exception {
        var root = privateDirectory(parent);
        var exact = proof();
        var replica = seed(root, exact, exact.bytes());
        var handle = local(root).store(exact);
        assertThat(handle).isNotNull();
        Files.write(replica, new byte[] {9, 2, 3});
        assertThatThrownBy(handle::read).isInstanceOf(IOException.class);
        handle.discard();
        assertThat(Files.readAllBytes(replica)).containsExactly(9, 2, 3);
    }

    @Test
    void replacementAndNonprivateReplicaDoNotBecomeCurrent(@TempDir Path parent) throws Exception {
        var root = privateDirectory(parent);
        var exact = proof();
        var replica = seed(root, exact, exact.bytes());
        var backend = local(root);
        var handle = backend.store(exact);
        assertThat(handle).isNotNull();
        Files.move(replica, root.resolve("previous.bytes"));
        seed(root, exact, exact.bytes());
        assertThatThrownBy(handle::read).isInstanceOf(IOException.class);
        Files.setPosixFilePermissions(replica, PosixFilePermissions.fromString("rw-r--r--"));
        assertThat(backend.store(exact)).isNull();
        handle.discard();
        assertThat(Files.readAllBytes(replica)).containsExactly(exact.bytes());
    }

    @Test
    void deploymentProfilesDoNotIncludeALocalException() {
        assertThat(ReadOnlyReplicaMediaRangeBackend.Profile.values()).containsExactly(
                ReadOnlyReplicaMediaRangeBackend.Profile.JUICEFS, ReadOnlyReplicaMediaRangeBackend.Profile.ALLUXIO);
    }

    private static VerifiedReplicaRangeReader local(Path root) throws IOException {
        return new VerifiedReplicaRangeReader(root);
    }

    private static Path privateDirectory(Path parent) throws IOException {
        return Files.createDirectory(parent.resolve("replica"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    }

    private static Path seed(Path root, JoinedWindow exact, byte[] bytes) throws IOException {
        var file = Files.createFile(root.resolve(exact.windowSha256() + ".bytes"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        Files.write(file, bytes);
        return file;
    }

    private static JoinedWindow proof() {
        var profile = new StorageProfile("test", StorageType.S3, "bucket", "", "http://localhost:9000", "us-east-1",
                Map.of(), Map.of());
        var object = new ObjectLocation(profile, "stage").exactRevision("object", "version", 5);
        var challenge = new Challenge(object, "e".repeat(64), 1_000_000L);
        byte[] payload = {1, 2, 3};
        return new JoinedWindow(challenge, new Window(2, 3), payload, Sha256Digests.sha256Hex(payload));
    }
}
