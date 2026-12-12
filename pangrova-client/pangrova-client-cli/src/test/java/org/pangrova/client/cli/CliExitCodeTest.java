package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/** Automation must be able to distinguish an invalid invocation from a runtime failure. */
class CliExitCodeTest {

    private static int execute(String[] args, ByteArrayOutputStream out, ByteArrayOutputStream err) {
        return PangrovaCli.execute(args,
                new BufferedReader(new StringReader("")),
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    @Test
    void helpExitsSuccessfully() {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        assertThat(execute(new String[] {"--help"}, out, err)).isZero();
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("Usage:");
        assertThat(err.toString(StandardCharsets.UTF_8)).isEmpty();
    }

    @Test
    void invalidInvocationExitsWithTwoAndOneErrorLine() {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        assertThat(execute(new String[] {"--unknown-option", "value"}, out, err)).isEqualTo(2);
        assertThat(err.toString(StandardCharsets.UTF_8))
                .startsWith("error: ")
                .doesNotContain("Exception");
    }

    @Test
    void missingOptionValueExitsWithTwo() {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        assertThat(execute(new String[] {"--host"}, out, err)).isEqualTo(2);
        assertThat(err.toString(StandardCharsets.UTF_8)).contains("Missing value for CLI option --host");
    }
}
