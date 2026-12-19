package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CliLineageArgsTest {

    @Test
    void lineageQueryAcceptsItsActionAndConnectionTimeouts() {
        var parsed = PangrovaCli.parseArgs(new String[]{
                "--lineage-action", "query", "--query-id", "query-1", "--token", "token",
                "--connect-timeout", "5s", "--request-timeout", "1m"});

        assertThat(parsed.execution).isInstanceOf(PangrovaCli.LineageRun.class);
        assertThat(parsed.connectTimeout).isNotNull();
        assertThat(parsed.requestTimeout).isNotNull();
    }

    @Test
    void lineageSourceRequiresADataset() {
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                "--lineage-action", "source", "--token", "token"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--lineage-dataset");
    }

    @Test
    void lineageAcceptsPasswordEnvironmentAndTimeoutOptions() {
        // The lineage command must pass the shared connection options through its allowlist.
        var lineage = (PangrovaCli.LineageRun) PangrovaCli.parseArgs(new String[]{
                "--lineage-action", "query", "--query-id", "query-1",
                "--token", "token", "--connect-timeout", "3s"}).execution;
        assertThat(lineage).isNotNull();
        assertThat(LineageCommand.parse(java.util.Map.of(
                LineageCommand.ACTION, "query", LineageCommand.QUERY_ID, "query-1",
                "--password-env", "PANGROVA_PASSWORD")))
                .isNotNull();
    }

    @Test
    void lineageRejectsAnUnknownAction() {
        assertThatThrownBy(() -> PangrovaCli.parseArgs(new String[]{
                "--lineage-action", "upstream", "--token", "token"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown lineage action");
    }
}
