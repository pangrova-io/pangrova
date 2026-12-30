package org.pangrova.testing.testkit;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Starts one interop process against the selected client classes and Rust server binary. */
public final class MetaFixtureProcess {
    private MetaFixtureProcess() {}

    public static Process start(Path directory, String main, String... args) throws IOException {
        if (!main.startsWith("org.pangrova.metastore.client.Live") || !main.endsWith("Authority")) {
            throw new IllegalArgumentException("Expected a metastore test authority");
        }
        Path work = directory.toRealPath();
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-ea", "-XX:ActiveProcessorCount=2"));
        String binary = System.getProperty("pangrova.meta.server.bin");
        if (binary != null) command.add("-Dpangrova.meta.server.bin=" + binary);
        String classpath = System.getProperty("pangrova.meta.fixture.classpath");
        if (classpath == null) {
            command.add("-cp");
            command.add(reactorClasspath(main));
        } else {
            command.add("@" + Path.of(classpath).toAbsolutePath());
        }
        command.add(main);
        command.add(work.toString());
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectError(work.resolve("authority.log").toFile()).start();
    }

    private static String reactorClasspath(String main) throws IOException {
        var target = TestProjectPaths.findProjectRoot()
                .resolve("pangrova-metastore/pangrova-metastore-client/target");
        var tests = target.resolve("test-classes");
        var classes = target.resolve("classes");
        var dependencies = target.resolve("shuffle-fixture.classpath");
        if (!Files.isRegularFile(dependencies) || !Files.isDirectory(classes)
                || !Files.isRegularFile(tests.resolve(main.replace('.', '/') + ".class"))) {
            throw new IOException("Prepare the same revision before starting a MetaServer fixture. Run "
                    + "mvn -pl pangrova-metastore/pangrova-metastore-client -am process-test-classes "
                    + "or set -Dpangrova.meta.fixture.classpath to a frozen Java classpath argument file");
        }
        return tests + File.pathSeparator + classes + File.pathSeparator + Files.readString(dependencies).strip();
    }
}
