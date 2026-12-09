package org.pangrova.testing.property;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.testing.testkit.TestProjectPaths;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins that every failure code a client library originates resolves against a published catalog.
 *
 * <p>{@code PangrovaClientException.failureCode()} and the JDBC SQLSTATE mapping both start from a resolved
 * code. A literal that matches no catalog entry is silently unclassifiable: the caller gets a general error
 * for a contract defect, cannot branch on a constant, and retries a request that could never succeed. A
 * synthesized code such as {@code "HTTP_" + status} can never resolve, so the HTTP status belongs on the
 * exception instead.</p>
 */
class ClientFailureCodeCoveragePropertyTest {

    /** The first argument of a client exception constructor, when it is a bare literal. */
    private static final Pattern LITERAL_CODE = Pattern.compile(
            "new\\s+(?:Pangrova(?:Client|Connection|Protocol|Server)Exception)\\(\\s*\"([A-Z][A-Z0-9_]*)\"\\s*[,)]");

    /** A literal that continues into an expression, so its value depends on runtime data. */
    private static final Pattern SYNTHESIZED_CODE = Pattern.compile(
            "new\\s+(?:Pangrova(?:Client|Connection|Protocol|Server)Exception)\\(\\s*\"[A-Z][A-Z0-9_]*\"\\s*\\+");

    private static final List<String> CLIENT_SOURCE_ROOTS = List.of(
            "pangrova-client/pangrova-client-http/src/main/java",
            "pangrova-client/pangrova-client-jdbc/src/main/java",
            "pangrova-client/pangrova-client-cli/src/main/java",
            "pangrova-common/src/main/java/org/pangrova/common/client");

    @Test
    void everyLiteralClientCodeResolvesAgainstAPublishedCatalog() throws IOException {
        List<String> unresolved = clientSources().stream().flatMap(file -> literals(file).stream())
                .filter(code -> ClientFailureCode.find(code).isEmpty() && PangrovaErrorCode.find(code).isEmpty())
                .distinct().collect(Collectors.toList());

        assertThat(unresolved).as("codes no caller can resolve to a failure family").isEmpty();
    }

    @Test
    void noClientCodeIsSynthesizedFromRuntimeData() throws IOException {
        List<String> offenders = clientSources().stream()
                .filter(file -> SYNTHESIZED_CODE.matcher(read(file)).find())
                .map(Path::toString).collect(Collectors.toList());

        assertThat(offenders).as("status-derived codes can never be catalog members").isEmpty();
    }

    /** The catalog is the wire contract, so a member must be reachable by its own name. */
    @Test
    void everyClientFailureCodeResolvesThroughItsOwnLookup() {
        for (ClientFailureCode code : ClientFailureCode.values()) {
            assertThat(ClientFailureCode.find(code.code())).contains(code);
        }
    }

    private static List<Path> clientSources() throws IOException {
        Path root = TestProjectPaths.findProjectRoot().toAbsolutePath();
        List<Path> files = new ArrayList<>();
        for (String relativeRoot : CLIENT_SOURCE_ROOTS) {
            Path sourceRoot = root.resolve(relativeRoot);
            try (Stream<Path> walk = Files.walk(sourceRoot)) {
                walk.filter(path -> path.toString().endsWith(".java")).forEach(files::add);
            }
        }
        return files;
    }

    private static List<String> literals(Path file) {
        Matcher matcher = LITERAL_CODE.matcher(read(file));
        List<String> codes = new ArrayList<>();
        while (matcher.find()) {
            codes.add(matcher.group(1));
        }
        return codes;
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (IOException failure) {
            throw new IllegalStateException("Could not read " + file, failure);
        }
    }
}
