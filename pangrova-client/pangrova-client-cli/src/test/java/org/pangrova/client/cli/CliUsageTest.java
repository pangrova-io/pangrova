package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/** Usage must be reachable from the executable, not only from the launcher script. */
class CliUsageTest {

    @Test
    void helpPrintsUsageWithoutRequiringAConnection() {
        var buffer = new ByteArrayOutputStream();
        var out = new PrintStream(buffer, true, StandardCharsets.UTF_8);
        PangrovaCli.run(new String[] {"--help"},
                new BufferedReader(new StringReader("")), out);
        assertThat(buffer.toString(StandardCharsets.UTF_8))
                .contains("Usage:")
                .contains("--user with --password");
    }

    @Test
    void shortHelpFlagIsAccepted() {
        assertThat(PangrovaCli.wantsHelp(new String[] {"-h"})).isTrue();
        assertThat(PangrovaCli.wantsHelp(new String[] {"--host", "localhost"})).isFalse();
    }
}
