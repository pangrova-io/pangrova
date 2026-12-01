package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Construct the physical decoder from the captured schema object, never a caller's current table or name cache. */
final class PaimonRetainedSchema {
    private static final int MAX_SCHEMA_BYTES = 4 * 1024 * 1024;

    private PaimonRetainedSchema() {}

    record Bound(FileStoreTable table, TableSchema schema, PaimonAppendManifestClosure.Budget remaining) {}

    static Bound open(PaimonSnapshotCommitPolicy.Head head, String expectedFingerprint, Snapshot snapshot,
            PaimonSharedObjectFileIO io, PaimonAppendManifestClosure.Budget budget) throws IOException {
        if (!"main".equals(head.branch()) || snapshot.schemaId() < 0 || snapshot.version() != 3) {
            throw new IllegalArgumentException("Unsupported Paimon retained schema identity");
        }
        var root = new Path(head.tableRoot());
        var path = new FileSystemSchemaManager(io, root, head.branch()).toSchemaPath(snapshot.schemaId());
        var member = io.admittedMember(path.toString());
        long length = member.revision().sizeBytes();
        if (length == 0 || length > MAX_SCHEMA_BYTES || length >= budget.metadataBytes()
                || budget.metadataOpens() <= 1) {
            throw new IOException("Retained Paimon schema exceeds its decoding budget");
        }
        byte[] bytes;
        try (var input = io.newInputStream(path)) {
            bytes = input.readNBytes((int) length + 1);
        }
        if (bytes.length != length || !Sha256Digests.equalSha256(member.sha256(), Sha256Digests.sha256Hex(bytes))) {
            throw new IOException("Retained Paimon schema content differs from its acknowledged digest");
        }
        PaimonMetadataJson.requireObject(bytes);
        String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        var schema = TableSchema.fromJson(text);
        if (schema.id() != snapshot.schemaId()
                || !Sha256Digests.equalSha256(PaimonTableIdentity.schemaFingerprint(schema), expectedFingerprint)) {
            throw new IOException("Retained Paimon declaration differs from its catalog authority");
        }
        var remaining = new PaimonAppendManifestClosure.Budget(budget.metadataBytes() - length,
                budget.metadataOpens() - 1, budget.records(), budget.uniqueObjects(), budget.pathBytes());
        return new Bound(FileStoreTableFactory.create(io, root, schema), schema, remaining);
    }
}
