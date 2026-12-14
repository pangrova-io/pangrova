package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Match each client to the accepted manifest and the original bytes selected by BLOB_SLICE. */
final class ClientMediaWindows {
    private ClientMediaWindows() {}

    static void verify(IndependentLocalProcesses processes, DataSource db, String catalog, Path directory,
            byte[] original, String jdbcManifest) throws Exception {
        var expected = Arrays.copyOfRange(original, 17, original.length - 12);
        String manifest = acceptedManifest(db, catalog);
        assertThat(jdbcManifest).isEqualTo(manifest);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var timeout = Duration.ofSeconds(45);
            assertThat(client.mediaRef(catalog, "default", "records", "payload", 3, 2, Map.of(), timeout))
                    .isEmpty();
            var empty = client.mediaRef(catalog, "default", "records", "payload", 2, 1, Map.of(), timeout);
            assertThat(empty.orElseThrow().size()).isZero();
            var media = client.mediaRef(catalog, "default", "records", "payload", 5, 4, Map.of(), timeout)
                    .orElseThrow();
            assertThat(media.manifestSha256()).isEqualTo(manifest);
            assertThat(media.size()).isEqualTo(expected.length);
            assertThat(media.readAt(65529, 47)).containsExactly(Arrays.copyOfRange(expected, 65529, 65576));
        }

        verifyCli(processes, directory, catalog, "records", 5, 4, manifest, expected);
        processes.verifyInstalledMediaClient(manifest, Sha256Digests.sha256Hex(expected));
    }

    static void verifyCli(IndependentLocalProcesses processes, Path directory, String catalog, String table,
            long version, long row, String manifest, byte[] expected) throws Exception {
        var cell = List.of("--media-catalog", catalog, "--media-schema", "default", "--media-table", table,
                "--media-column", "payload", "--media-version", Long.toString(version),
                "--media-row-id", Long.toString(row));
        var describe = new ArrayList<>(cell);
        describe.addAll(List.of("--media-action", "describe"));
        var descriptor = processes.cliReceipt(describe, true);
        assertThat(descriptor.path("absent").asBoolean(true)).isFalse();
        assertThat(descriptor.path("sizeBytes").asLong()).isEqualTo(expected.length);
        assertThat(descriptor.path("manifestSha256").asText()).isEqualTo(manifest);

        var path = directory.resolve("selected.bin");
        var read = new ArrayList<>(cell);
        read.addAll(List.of("--media-action", "read", "--media-offset", "0", "--media-length",
                Integer.toString(expected.length), "--media-output", path.toString(), "--media-manifest",
                "0".repeat(64)));
        assertThatThrownBy(() -> processes.cliReceipt(read, true))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("published descriptor");
        assertThat(path).doesNotExist();
        read.set(read.size() - 1, manifest);
        var receipt = processes.cliReceipt(read, true);
        assertThat(receipt.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(receipt.path("bytes").asLong()).isEqualTo(expected.length);
        assertThat(receipt.path("sha256").asText()).isEqualTo(Sha256Digests.sha256Hex(expected));
        assertThat(Files.readAllBytes(path)).containsExactly(expected);
    }

    private static String acceptedManifest(DataSource db, String catalog) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT encode(manifest_sha256, 'hex') FROM managed_source_publications
                WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                  AND published_version=5 AND state='ACCEPTED'
                """)) {
            statement.setString(1, catalog);
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                String manifest = row.getString(1);
                assertThat(row.next()).isFalse();
                return manifest;
            }
        }
    }
}
