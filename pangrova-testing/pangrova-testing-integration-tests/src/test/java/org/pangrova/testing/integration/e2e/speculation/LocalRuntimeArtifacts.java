package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.testing.testkit.runtime.PackagedRuntimeArtifacts;

import java.nio.file.Path;
import java.util.Optional;

/** Existing integration-suite view of the shared, source-verified packaged runtime. */
record LocalRuntimeArtifacts(PackagedRuntimeArtifacts verified) {
    static LocalRuntimeArtifacts fromRequiredProperties() throws Exception {
        return new LocalRuntimeArtifacts(PackagedRuntimeArtifacts.fromRequiredProperties());
    }

    String coordinatorClasspath() { return verified.coordinatorClasspath(); }
    String workerClasspath() { return verified.workerClasspath(); }
    Path cliJar() { return verified.cliJar(); }
    Optional<Path> shuffleExecutable() { return verified.shuffleExecutable(); }
    Path manifestPath() { return verified.manifestPath(); }
    Optional<Path> coordinatorPlugins() { return verified.coordinatorPlugins(); }
    Optional<Path> workerPlugins() { return verified.workerPlugins(); }
    String manifestSha256() { return verified.manifestSha256(); }
    String nativeSha256() { return verified.nativeSha256(); }
    Path roleArtifact(String role) throws Exception { return verified.roleArtifact(role); }

    static String fixtureReleaseSourceCommit() {
        return PackagedRuntimeArtifacts.fixtureReleaseSourceCommit();
    }

    static String fixtureReleaseSourceCommit(boolean isolated, String packaged, String linked) {
        return PackagedRuntimeArtifacts.fixtureReleaseSourceCommit(isolated, packaged, linked);
    }

    static Optional<String> optionalFixtureReleaseSourceCommit() {
        return PackagedRuntimeArtifacts.optionalFixtureReleaseSourceCommit();
    }

    static String nativeEntry() {
        return PackagedRuntimeArtifacts.nativeEntry();
    }

    static String classifier() {
        return PackagedRuntimeArtifacts.classifier();
    }

    static String hash(Path file) throws Exception {
        return PackagedRuntimeArtifacts.hash(file);
    }
}
