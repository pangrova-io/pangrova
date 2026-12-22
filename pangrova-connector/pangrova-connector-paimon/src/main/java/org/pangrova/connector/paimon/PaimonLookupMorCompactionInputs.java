package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DeletionFile;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** One complete LOOKUP bucket and only its exact DATA and DV read dependencies. */
final class PaimonLookupMorCompactionInputs {
    private PaimonLookupMorCompactionInputs() {}

    record Group(int bucket, List<DataFileMeta> files, Map<String, DeletionFile> vectors,
            List<CatalogObjectMembership.Required> inputs, long bytes) {
        Group {
            files = List.copyOf(files);
            vectors = Map.copyOf(vectors);
            inputs = List.copyOf(inputs);
        }
    }

    static PaimonLookupMorCompactionReference seal(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.LookupMorSelection original, PaimonRetainedPublication publication,
            PaimonRetainedObjects retained, int bucket, int maxObjects, long maxBytes, Runnable active)
            throws IOException {
        var scope = publication.root().scope();
        if (!scope.tableRoot().equals(table.location().toString()) || publication.snapshot() != parent.id()
                || publication.root().schemaId() != parent.schemaId()) {
            throw new IOException("LOOKUP MOR group seal differs from its original publication");
        }
        var group = group(table, parent, original, bucket, maxObjects, maxBytes, active);
        var sdk = PaimonMowCompactionGroupCodec.sdkDigest(table, parent, bucket, group.files(),
                original.data().indexes().get(bucket), "pangrova-paimon-lookup-mor-sdk-group-v1", active);
        var members = PaimonMowCompactionGroupCodec.exactMembers(group.inputs(), retained, scope, active);
        active.run();
        return new PaimonLookupMorCompactionReference(parent.id(), publication.revision(), bucket, group.files().size(),
                group.inputs().size(), group.bytes(), sdk, members);
    }

    static Group group(FileStoreTable table, Snapshot parent, PaimonManifestClosure.LookupMorSelection original,
            int bucket, int maxObjects, long maxBytes, Runnable active) throws IOException {
        original.requireOriginal(table, parent);
        if (bucket < 0 || bucket >= table.coreOptions().bucket() || maxObjects <= 0 || maxBytes <= 0) {
            throw new IOException("Lookup MOR group lacks its original bucket or physical limits");
        }
        var accepted = original.data();
        var files = new ArrayList<DataFileMeta>();
        var inputs = new TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        var vectors = new HashMap<String, DeletionFile>();
        for (var file : accepted.bucketFiles(bucket)) {
            active.run();
            var sdk = accepted.sdkFiles().get(file.uri());
            if (sdk == null || !BinaryRow.EMPTY_ROW.equals(file.partition()) || file.alignedObjects().size() != 1) {
                throw new IOException("Lookup MOR complete bucket is missing an original SDK file");
            }
            files.add(sdk);
            inputs.put(file.uri(), file.alignedObjects().get(0));
            var vector = accepted.vectors().get(file.uri());
            if (vector != null) {
                var index = accepted.objectsByUri().get(vector.path());
                if (index == null || index.expectedBytes() <= 0) {
                    throw new IOException("Lookup MOR bucket is missing an original immutable DV");
                }
                inputs.putIfAbsent(vector.path(), index);
                vectors.put(file.uri(), vector);
            }
            if (inputs.size() > maxObjects) {
                throw new IOException("Lookup MOR complete bucket exceeds its original object bound");
            }
        }
        if (files.size() < 2) throw new IOException("Lookup MOR requires one genuine nonempty rewrite group");
        long bytes = 0;
        for (var member : inputs.values()) {
            active.run();
            if (member.expectedBytes() <= 0 || member.expectedBytes() > maxBytes - bytes) {
                throw new IOException("Lookup MOR complete bucket exceeds its original byte bound");
            }
            bytes += member.expectedBytes();
        }
        files.sort(Comparator.comparingInt(DataFileMeta::level).reversed()
                .thenComparingLong(DataFileMeta::minSequenceNumber)
                .thenComparingLong(DataFileMeta::maxSequenceNumber).thenComparing(DataFileMeta::fileName));
        active.run();
        return new Group(bucket, files, vectors, new ArrayList<>(inputs.values()), bytes);
    }
}
