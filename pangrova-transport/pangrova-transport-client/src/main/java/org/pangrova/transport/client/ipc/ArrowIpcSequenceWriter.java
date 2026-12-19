package org.pangrova.transport.client.ipc;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compare.VectorEqualsVisitor;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.io.IOException;
import java.nio.channels.WritableByteChannel;
import java.util.LinkedHashMap;
import java.util.Map;

/** One bounded native Arrow stream writer whose buffers outlive individual Flight pages. */
public final class ArrowIpcSequenceWriter implements AutoCloseable {
    private final BufferAllocator allocator;
    private final WritableByteChannel output;
    private final DictionaryProvider.MapDictionaryProvider dictionaries =
            new DictionaryProvider.MapDictionaryProvider();
    private VectorSchemaRoot root;
    private VectorLoader loader;
    private ArrowStreamWriter writer;

    /** The caller owns the destination; this sequence owns the Arrow writer and buffers. */
    public ArrowIpcSequenceWriter(BufferAllocator owner, WritableByteChannel output) {
        this.output = ArrowIpcOutput.borrow(output);
        allocator = owner.newChildAllocator("flight-ipc-sequence", 0, owner.getLimit());
    }

    /** Starts or validates the schema, including a Flight stage with no record batches. */
    public void acceptSchema(VectorSchemaRoot source, DictionaryProvider sourceDictionaries) throws IOException {
        if (root == null) {
            root = VectorSchemaRoot.create(source.getSchema(), allocator);
            loader = new VectorLoader(root);
            var identifiers = new LinkedHashMap<Long, Long>();
            sourceDictionaries.getDictionaryIds().forEach(id -> identifiers.put(id, id));
            refreshDictionaries(sourceDictionaries, identifiers);
            writer = new ArrowStreamWriter(root, dictionaries, output);
            writer.start();
        } else {
            var identifiers = ArrowDictionaryAlignment.between(root.getSchema(), dictionaries,
                    source.getSchema(), sourceDictionaries);
            refreshDictionaries(sourceDictionaries, identifiers);
        }
    }

    /** Writes a borrowed Arrow batch and its dictionaries using the sequence-owned allocator. */
    public void write(VectorSchemaRoot source, DictionaryProvider sourceDictionaries) throws IOException {
        acceptSchema(source, sourceDictionaries);
        // Arrow-native buffers enter one reusable root, never decoded Java rows.
        // Release their retained references before asking the previous stream for another batch.
        try (var batch = new VectorUnloader(source).getRecordBatch()) {
            loader.load(batch);
            writer.writeBatch();
        } catch (IOException | RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, root::clear);
            throw failure;
        }
        root.clear();
    }

    private void refreshDictionaries(DictionaryProvider source, Map<Long, Long> identifiers) {
        for (var entry : identifiers.entrySet()) {
            var value = source.lookup(entry.getValue());
            var previous = dictionaries.lookup(entry.getKey());
            if (previous != null && VectorEqualsVisitor.vectorEquals(previous.getVector(), value.getVector())) {
                continue;
            }
            // The official IPC writer caches dictionary copies using the dictionary's
            // allocator. Copy only changes into this sequence owner, not a Flight client
            // that may be released between pages.
            var vector = value.getVector();
            // Keep the first stream's field declaration and encoding, even if
            // a later page gives its same logical dictionary a different ID.
            var field = previous == null ? vector.getField() : previous.getVector().getField();
            var encoding = previous == null ? value.getEncoding() : previous.getEncoding();
            var copy = field.createVector(allocator);
            try {
                copy.setInitialCapacity(vector.getValueCount());
                copy.allocateNew();
                for (int i = 0; i < vector.getValueCount(); i++) {
                    copy.copyFromSafe(i, i, vector);
                }
                copy.setValueCount(vector.getValueCount());
                dictionaries.put(new Dictionary(copy, encoding));
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, copy);
                throw failure;
            }
            if (previous != null) {
                previous.getVector().close();
            }
        }
    }

    /** Completes the one IPC stream without assuming ownership of its output channel. */
    public void finish() throws IOException {
        if (writer == null) {
            throw new IllegalStateException("Arrow IPC sequence did not receive a schema");
        }
        writer.end();
    }

    @Override
    public void close() {
        ResourceCloser.closeAll(null, ResourceCloser.present(writer, ArrowStreamWriter::close),
                ResourceCloser.present(root, VectorSchemaRoot::close), dictionaries::close, allocator::close);
    }
}
