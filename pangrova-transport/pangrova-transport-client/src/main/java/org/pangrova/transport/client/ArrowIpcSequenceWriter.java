package org.pangrova.transport.client;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compare.VectorEqualsVisitor;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.transport.client.exception.TransportServerException;

import java.io.IOException;
import java.nio.channels.WritableByteChannel;

/** One bounded native Arrow stream writer whose buffers outlive individual Flight pages. */
final class ArrowIpcSequenceWriter implements AutoCloseable {
    private final BufferAllocator allocator;
    private final WritableByteChannel output;
    private final DictionaryProvider.MapDictionaryProvider dictionaries =
            new DictionaryProvider.MapDictionaryProvider();
    private VectorSchemaRoot root;
    private VectorLoader loader;
    private ArrowStreamWriter writer;

    ArrowIpcSequenceWriter(BufferAllocator owner, WritableByteChannel output) {
        allocator = owner.newChildAllocator("flight-ipc-sequence", 0, owner.getLimit());
        this.output = output;
    }

    void write(VectorSchemaRoot source, DictionaryProvider sourceDictionaries) throws IOException {
        if (root == null) {
            root = VectorSchemaRoot.create(source.getSchema(), allocator);
            loader = new VectorLoader(root);
            refreshDictionaries(sourceDictionaries);
            writer = new ArrowStreamWriter(root, dictionaries, output);
            writer.start();
        } else {
            if (!root.getSchema().equals(source.getSchema())
                    || !dictionaries.getDictionaryIds().equals(sourceDictionaries.getDictionaryIds())) {
                throw schemaMismatch();
            }
            refreshDictionaries(sourceDictionaries);
        }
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

    private void refreshDictionaries(DictionaryProvider source) {
        for (long id : source.getDictionaryIds()) {
            var value = source.lookup(id);
            var previous = dictionaries.lookup(id);
            if (previous != null) {
                if (!previous.getEncoding().equals(value.getEncoding())
                        || !previous.getVector().getField().equals(value.getVector().getField())) {
                    throw schemaMismatch();
                }
                if (VectorEqualsVisitor.vectorEquals(previous.getVector(), value.getVector())) {
                    continue;
                }
            }
            // The official IPC writer caches dictionary copies using the dictionary's
            // allocator. Copy only changes into this sequence owner, not a Flight client
            // that may be released between pages.
            var vector = value.getVector();
            var copy = vector.getField().createVector(allocator);
            try {
                copy.setInitialCapacity(vector.getValueCount());
                copy.allocateNew();
                for (int i = 0; i < vector.getValueCount(); i++) {
                    copy.copyFromSafe(i, i, vector);
                }
                copy.setValueCount(vector.getValueCount());
                dictionaries.put(new Dictionary(copy, value.getEncoding()));
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, copy);
                throw failure;
            }
            if (previous != null) {
                previous.getVector().close();
            }
        }
    }

    void finish() throws IOException {
        if (writer == null) {
            throw new IllegalStateException("Arrow IPC sequence did not receive a nonempty page");
        }
        writer.end();
    }

    private static TransportServerException schemaMismatch() {
        return new TransportServerException("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                "Arrow IPC sequence differs from the original schema or dictionary encoding", -1, null);
    }

    @Override
    public void close() {
        ResourceCloser.closeAll(null, ResourceCloser.present(writer, ArrowStreamWriter::close),
                ResourceCloser.present(root, VectorSchemaRoot::close), dictionaries::close, allocator::close);
    }
}
