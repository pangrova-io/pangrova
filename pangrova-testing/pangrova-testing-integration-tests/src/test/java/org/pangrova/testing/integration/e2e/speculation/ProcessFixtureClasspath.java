package org.pangrova.testing.integration.e2e.speculation;

import java.io.File;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;

/** Reuse each actual test fixture's compiled artifact after the packaged production role classpath. */
final class ProcessFixtureClasspath {
    private ProcessFixtureClasspath() {}

    static String append(String roleClasspath, List<Class<?>> fixtures) throws URISyntaxException {
        var paths = new LinkedHashSet<Path>();
        for (Class<?> fixture : fixtures) {
            var source = fixture.getProtectionDomain().getCodeSource();
            if (source == null) throw new IllegalStateException("Expected a compiled process fixture");
            var path = Path.of(source.getLocation().toURI());
            if (!Files.isDirectory(path) && !(Files.isRegularFile(path) && path.toString().endsWith(".jar"))) {
                throw new IllegalStateException("Expected actual compiled classes or a process fixture JAR: " + path);
            }
            paths.add(path);
        }
        var result = new StringBuilder(roleClasspath);
        for (Path path : paths) result.append(File.pathSeparator).append(path);
        return result.toString();
    }
}
