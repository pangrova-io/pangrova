package org.pangrova.connector.iceberg;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergPublicationMetadataTest {
    @TempDir Path directory;

    @Test
    void readsOfficialCanonicalMetadataForEachCodec() {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        for (String codec : new String[]{"none", "gzip"}) {
            var original = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(), directory.toUri().toString(),
                    Map.of(TableProperties.FORMAT_VERSION, "2", TableProperties.METADATA_COMPRESSION, codec,
                            "description", "压缩元数据"));
            String suffix = TableMetadataParser.getFileExtension(codec);
            assertThat(IcebergPublicationMetadata.extension(original)).isEqualTo(suffix);
            var file = directory.resolve("00000-" + codec + suffix).toFile();
            var output = org.apache.iceberg.Files.localOutput(file);
            IcebergPublicationMetadata.requireWritable(original, output.location());
            String other = "gzip".equals(codec) ? "none" : "gzip";
            assertThatThrownBy(() -> IcebergPublicationMetadata.requireWritable(original,
                    "wrong" + TableMetadataParser.getFileExtension(other)))
                    .hasMessageContaining("codec differs");
            TableMetadataParser.write(original, output);
            var restored = IcebergPublicationMetadata.read(org.apache.iceberg.Files.localInput(file));
            assertThat(restored.metadataFileLocation()).isEqualTo(output.location());
            assertThat(TableMetadataParser.toJson(restored)).isEqualTo(TableMetadataParser.toJson(original));
        }
    }

    @Test
    void physicalLimitIsCheckedBeforeAcquiringInput() {
        InputFile large = new InputFile() {
            @Override public long getLength() { return 64L * 1024 * 1024 + 1; }
            @Override public SeekableInputStream newStream() { throw new AssertionError("Over-limit input was opened"); }
            @Override public String location() { return "test.gz.metadata.json"; }
            @Override public boolean exists() { return true; }
        };
        assertThatThrownBy(() -> IcebergPublicationMetadata.read(large)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bounded cohort");
    }

    @Test
    void logicalByteBoundCountsUtf8AndAllowsRealEof() throws IOException {
        byte[] metadata = "元数据".getBytes(StandardCharsets.UTF_8);
        try (var input = new IcebergPublicationMetadata.MetadataJsonInput(new ByteArrayInputStream(metadata),
                metadata.length)) {
            assertThat(input.readAllBytes()).isEqualTo(metadata);
            assertThat(input.read()).isEqualTo(-1);
            assertThat(input.read(new byte[1], 0, 0)).isZero();
        }
        try (var input = new IcebergPublicationMetadata.MetadataJsonInput(new ByteArrayInputStream(metadata),
                metadata.length - 1)) {
            assertThat(input.readNBytes(metadata.length - 1)).hasSize(metadata.length - 1);
            assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessageContaining("byte bound");
        }
        try (var output = new IcebergPublicationMetadata.MetadataSizeCheck(metadata.length)) {
            output.write(metadata, 0, metadata.length - 1);
            output.write(metadata[metadata.length - 1]);
            output.write(new byte[0]);
            assertThatThrownBy(() -> output.write(0)).isInstanceOf(IOException.class).hasMessageContaining("byte bound");
        }
        // Ordinary gzip adds a header and trailer. Count the actual encoded bytes separately
        // from the logical input, even when the encoded representation is larger.
        var reference = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(reference)) {
            gzip.write(metadata);
        }
        try (var output = new IcebergPublicationMetadata.MetadataSizeCheck(new GZIPOutputStream(
                new IcebergPublicationMetadata.MetadataSizeCheck(reference.size())), metadata.length)) {
            output.write(metadata);
        }
        assertThatThrownBy(() -> {
            try (var output = new IcebergPublicationMetadata.MetadataSizeCheck(new GZIPOutputStream(
                    new IcebergPublicationMetadata.MetadataSizeCheck(reference.size() - 1)), metadata.length)) {
                output.write(metadata);
            }
        }).isInstanceOf(IOException.class).hasMessageContaining("byte bound");
    }
}
