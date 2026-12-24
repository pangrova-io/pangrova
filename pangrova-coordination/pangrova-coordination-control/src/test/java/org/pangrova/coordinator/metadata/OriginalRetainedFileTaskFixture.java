package org.pangrova.coordinator.metadata;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Synthetic, exact original held FILE witness for coordinator tests; no provider access is claimed. */
public final class OriginalRetainedFileTaskFixture {
    private OriginalRetainedFileTaskFixture() {}

    public static LanceWriteBinding attach(LanceWriteBinding base, String execution) {
        var catalog = base.getCatalog();
        var digest = base.getSchemaFenceSha256().getDigest().toByteArray();
        String intent = "d".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment(catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision()), "tenant", "files", 1,
                "s3://bucket/db/files", 1, "_pangrova/prepared/" + intent + ".manifest",
                digest, digest, 64, "V2", intent, catalog.getCatalogRevision(), "b".repeat(64));
        var owner = new ExecutionAnchor(execution, "owner", "incarnation", 1, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(5));
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "files"));
        var publication = UUID.fromString("11111111-1111-1111-1111-111111111111");
        var sha = Sha256Digests.sha256Hex("retained bytes");
        String locator = "pangrova-blob://exact/" + Sha256Digests.sha256Hex("tenant") + "/" + publication
                + "/22222222-2222-2222-2222-222222222222/" + "e".repeat(64) + "/" + sha;
        var row = new StageFileSnapshotAuthority.Selection(key, source, owner, "content", publication,
                Sha256Digests.sha256Hex(locator), sha, 24, "image/png");
        var revision = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "files/original",
                "immutable", row.bytes());
        var file = new StageFileSnapshotAuthority.Publication(key, source, owner, "content", publication,
                catalog, "payload").freeze(row, revision, locator);
        var allocation = new NativeWriteAllocation(base.getDatasetUri(), NativeWriteOperation.APPEND,
                base.getExpectedReadVersion(), digest, base.getWriteId(), base.getAllocationStagingPrefix(),
                base.getGeneration(), List.of("payload"));
        var schema = new Schema(List.of(new Field("payload",
                new FieldType(true, new ArrowType.Struct(), null, Map.of("ARROW:extension:name", "lance.blob.v2")),
                List.of(new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                        new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))));
        var input = OriginalArrowInputAllocationCodec.encode(OriginalArrowInputAllocationCodec.freeze(
                allocation, schema, 1, 4096, 8192, 2));
        var binding = base.toBuilder().clearWriteColumnNames().addWriteColumnNames("payload")
                .setOutputHandle(base.getOutputHandle().toBuilder().clearWriteColumnNames()
                        .addWriteColumnNames("payload")).setOriginalInputAllocation(input).build();
        return OriginalArrowInputAllocationCodec.attachRetainedFile(
                WriteOutputBinding.newBuilder().setLance(binding).build(), file).getLance();
    }
}
