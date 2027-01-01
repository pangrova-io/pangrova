package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableMetadataParser.Codec;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.util.JsonUtil;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** One bounded SDK metadata decoder for private publication and retained-closure traversal. */
final class IcebergPublicationMetadata {
    static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;

    private IcebergPublicationMetadata() {}

    static TableMetadata read(FileIO io, String uri) {
        return read(io.newInputFile(uri));
    }

    static TableMetadata read(InputFile file) {
        long length = file.getLength();
        if (length <= 0 || length > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Iceberg publication metadata exceeds its bounded cohort");
        }
        var actualCodec = Codec.fromFileName(file.location());
        try (var input = new MetadataJsonInput(openDecoded(file, actualCodec), MAX_METADATA_BYTES)) {
            // Use the exact SDK JSON mapper and metadata parser, with an independently bounded
            // decoded stream. A complete document must reach EOF (including the gzip trailer).
            JsonNode tree = JsonUtil.mapper().readerFor(JsonNode.class)
                    .without(JsonParser.Feature.AUTO_CLOSE_SOURCE)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(input);
            var metadata = TableMetadataParser.fromJson(file, tree);
            requireCodec(actualCodec, metadata);
            return metadata;
        } catch (IOException failure) {
            throw new RuntimeIOException(failure, "Failed to read bounded Iceberg metadata: %s", file.location());
        }
    }

    private static InputStream openDecoded(InputFile file, Codec codec) throws IOException {
        var source = file.newStream();
        try {
            return switch (codec) {
                case NONE -> source;
                case GZIP -> new GZIPInputStream(source);
            };
        } catch (IOException | RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, source);
            throw failure;
        }
    }

    static void requireInitial(TableMetadata metadata) {
        if (metadata.currentSnapshot() != null || metadata.lastSequenceNumber() != 0
                || !metadata.snapshots().isEmpty() || !metadata.refs().isEmpty()
                || !metadata.snapshotLog().isEmpty() || !metadata.previousFiles().isEmpty()) {
            throw new IllegalArgumentException("Expected original empty Iceberg metadata");
        }
    }

    /** Encode the first official metadata file without publishing a catalog entry or writing an object. */
    static Initial initial(TableMetadata empty) {
        requireInitial(empty);
        String uri = empty.location() + "/metadata/00000-" + empty.uuid() + extension(empty);
        requireWritable(empty, uri);
        var output = new InMemoryOutputFile(uri);
        TableMetadataParser.write(empty, output);
        return new Initial(uri, output.toByteArray());
    }

    record Initial(String uri, byte[] bytes) {}

    static String extension(TableMetadata metadata) {
        return TableMetadataParser.getFileExtension(declaredCodec(metadata));
    }

    /** Bound SDK logical JSON and its physical encoding before creating the candidate output. */
    static void requireWritable(TableMetadata metadata, String uri) {
        var codec = Codec.fromFileName(uri);
        requireCodec(codec, metadata);
        // Same SDK writer, UTF-8 and gzip encoding used by TableMetadataParser.write; discard the
        // counted bytes without materializing the document or entering the provider.
        try (var writer = new OutputStreamWriter(checkedOutput(codec), StandardCharsets.UTF_8);
                var generator = JsonUtil.factory().createGenerator(writer)) {
            TableMetadataParser.toJson(metadata, generator);
            generator.flush();
        } catch (IOException failure) {
            throw new RuntimeIOException(failure, "Iceberg candidate metadata exceeds its byte bounds");
        }
    }

    private static OutputStream checkedOutput(Codec codec) throws IOException {
        var physical = new MetadataSizeCheck(MAX_METADATA_BYTES);
        return switch (codec) {
            case NONE -> physical;
            case GZIP -> new MetadataSizeCheck(new GZIPOutputStream(physical), MAX_METADATA_BYTES);
        };
    }

    private static Codec declaredCodec(TableMetadata metadata) {
        return Codec.fromName(metadata.property(TableProperties.METADATA_COMPRESSION,
                TableProperties.METADATA_COMPRESSION_DEFAULT));
    }

    private static void requireCodec(Codec actual, TableMetadata metadata) {
        if (actual != declaredCodec(metadata)) {
            throw new IllegalArgumentException("Iceberg metadata file codec differs from its declaration");
        }
    }

    /** Does not treat reaching the limit as EOF. Normal exact-length input remains readable. */
    static final class MetadataJsonInput extends InputStream {
        private final InputStream input;
        private long remaining;

        MetadataJsonInput(InputStream input, long limit) {
            this.input = Objects.requireNonNull(input);
            if (limit < 0) throw new IllegalArgumentException("Negative Iceberg metadata bound");
            remaining = limit;
        }

        @Override
        public int read() throws IOException {
            int count = input.read();
            if (count >= 0) requireBytes(1);
            return count;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) return 0;
            if (remaining == 0) return read(); // confirms real EOF, otherwise throws
            int count = input.read(bytes, offset, (int) Math.min(length, remaining));
            if (count > 0) requireBytes(count);
            return count;
        }

        private void requireBytes(int count) throws IOException {
            if (count > remaining) throw new IOException("Iceberg decoded metadata exceeds its byte bound");
            remaining -= count;
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }

    /** Streaming metadata sizing pass before the SDK's physical output. */
    static final class MetadataSizeCheck extends OutputStream {
        private final OutputStream output;
        private long remaining;

        MetadataSizeCheck(long limit) {
            this(OutputStream.nullOutputStream(), limit);
        }

        MetadataSizeCheck(OutputStream output, long limit) {
            this.output = Objects.requireNonNull(output);
            if (limit < 0) throw new IllegalArgumentException("Negative Iceberg metadata bound");
            remaining = limit;
        }

        @Override
        public void write(int value) throws IOException {
            requireBytes(1);
            output.write(value);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            requireBytes(length);
            output.write(bytes, offset, length);
        }

        @Override public void flush() throws IOException { output.flush(); }
        @Override public void close() throws IOException { output.close(); }

        private void requireBytes(int count) throws IOException {
            if (count > remaining) throw new IOException("Iceberg metadata exceeds its byte bound");
            remaining -= count;
        }
    }
}
