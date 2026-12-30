package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.testing.testkit.runtime.PackagedRuntimeArtifacts;

import java.nio.file.Path;
import java.util.Optional;

/** Existing integration-suite view of the shared, source-verified packaged runtime. */
record LocalRuntimeArtifacts(
        String coordinatorClasspath,
        String workerClasspath,
        Path cliJar,
        Optional<Path> shuffleExecutable,
        Path manifestPath,
        Optional<Path> coordinatorPlugins,
        Optional<Path> workerPlugins,
        String manifestSha256,
        String nativeSha256) {
    static LocalRuntimeArtifacts fromRequiredProperties() throws Exception {
        var verified = PackagedRuntimeArtifacts.fromRequiredProperties();
        return new LocalRuntimeArtifacts(
                verified.coordinatorClasspath(),
                verified.workerClasspath(),
                verified.cliJar(),
                verified.shuffleExecutable(),
                verified.manifestPath(),
                verified.coordinatorPlugins(),
                verified.workerPlugins(),
                verified.manifestSha256(),
                verified.nativeSha256());
    }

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
