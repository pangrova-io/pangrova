package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pinned SDK v14 message and immutable draft bytes. Only the issued file name may change. */
class PaimonIssuedMessageTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void preservesExactSdkCheckSnapshotWhenRelocatingAnActualParquetFile() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(catalog);
            try (var writer = table.newBatchWriteBuilder().newWrite()) {
                writer.write(GenericRow.of(101L));
                var messages = writer.prepareCommit();
                assertThat(messages).hasSize(1);
                var original = (CommitMessageImpl) messages.get(0);
                var file = original.newFilesIncrement().newFiles().get(0);
                java.nio.file.Path local;
                try (var paths = Files.walk(directory)) {
                    local = paths.filter(p -> p.getFileName().toString().equals(file.fileName()))
                            .findFirst().orElseThrow();
                }
                byte[] bytes = Files.readAllBytes(local);
                assertThat(bytes.length).isEqualTo(file.fileSize());
                var draft = new PaimonIssuedDraft.Completed(file.fileName(), bytes.length,
                        Sha256Digests.sha256Hex(bytes), local);
                // The official SDK models an explicit row-id check snapshot. Its field must survive
                // the physical-name relocation, but cannot change the original selected parent.
                var checked = original.withCheckFromSnapshot(1);
                byte[] wire = PaimonIssuedMessage.rename(List.of(checked), draft, "issued.parquet", 1,
                        table.schema().id(), 1);
                var input = ByteBuffer.wrap(wire);
                var codec = new CommitMessageSerializer();
                assertThat(codec.getVersion()).isEqualTo(14);
                assertThat(input.getInt()).isEqualTo(codec.getVersion());
                byte[] payload = new byte[input.remaining()];
                input.get(payload);
                var renamed = (CommitMessageImpl) codec.deserialize(14, payload);
                assertThat(renamed.checkFromSnapshot()).isEqualTo(1L);
                var data = renamed.newFilesIncrement().newFiles().get(0);
                assertThat(data.fileName()).isEqualTo("issued.parquet");
                assertThat(data.rename(file.fileName())).isEqualTo(file);
                assertThatThrownBy(() -> PaimonIssuedMessage.rename(List.of(checked), draft, "issued.parquet", 1,
                        table.schema().id(), 2)).hasMessageContaining("original parent snapshot");
            }
        }
    }
}
