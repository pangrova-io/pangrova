package org.pangrova.connector.iceberg.fs;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergLocalScalarOutputTest {
    @TempDir Path root;

    @Test
    void originalLocalProviderNeverOverwritesTheReservedArtifact() throws IOException {
        var conf = new Configuration();
        conf.set("fs.defaultFS", "file:///");
        try (var io = new HadoopFileIO(conf)) {
            var local = new IcebergFileSystemAccessor(io).createOnlyLocal(root.toString()).orElseThrow();
            String file = root.resolve("original.idx").toString();
            local.writeArtifact(file, 1, stream -> stream.write(11));
            assertThatThrownBy(() -> local.writeArtifact(file, 1, stream -> stream.write(12))).isInstanceOf(Exception.class);
            assertThat(Files.readAllBytes(Path.of(file))).containsExactly(11);
            assertThatThrownBy(() -> local.writeArtifact(root.resolve("../wrong").toString(), 1, s -> s.write(1)))
                    .isInstanceOf(IOException.class);
            Files.createSymbolicLink(root.resolve("alias"), root);
            assertThatThrownBy(() -> local.writeArtifact(root.resolve("alias/other").toString(), 1, s -> s.write(1)))
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void anAbsolutePathDoesNotQualifyAnHdfsDefault() {
        var conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://elsewhere.invalid/");
        try (var io = new HadoopFileIO(conf)) {
            assertThat(new IcebergFileSystemAccessor(io).createOnlyLocal(root.toString())).isEmpty();
        }
    }
}
