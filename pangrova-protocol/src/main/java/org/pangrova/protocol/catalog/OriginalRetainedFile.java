package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OriginalArrowRetainedFileInput;

import java.util.HexFormat;
import java.util.UUID;

/** Canonical original FILE row evidence. No locator supplies provider routing or read authority. */
@Internal
public final class OriginalRetainedFile {
    public static final long MAX_BYTES = 8L * 1024 * 1024;
    private static final int MAX_FIELD = 1024;
    private static final int MAX_LOCATOR = 512;
    private static final int MAX_MIME = 255;
    private final OriginalArrowRetainedFileInput wire;
    private final AcceptedSourceSnapshot snapshot;
    private final ExactObjectRevision revision;

    private OriginalRetainedFile(OriginalArrowRetainedFileInput input) {
        wire = input;
        snapshot = SourceSnapshotCodec.decode(input.getSourceSnapshot(), input.getSourceSnapshot().getCatalog());
        revision = ObjectRevisionCodec.decode(input.getRevision());
    }

    /** Freeze an exact positive catalog root after the original caller's SELECT was admitted. */
    public static OriginalRetainedFile freeze(StageFileSnapshotAuthority.Selection selected,
            CatalogExecutionBinding catalog, ExactObjectRevision revision, String locator, String destination) {
        if (!selected.locatorSha256().equals(Sha256Digests.sha256Hex(locator))
                || revision.sizeBytes() != selected.bytes()) {
            throw new IllegalArgumentException("Retained FILE differs from the selected opaque value");
        }
        var input = OriginalArrowRetainedFileInput.newBuilder()
                .setSourceSnapshot(SourceSnapshotCodec.encode(selected.snapshot(), catalog))
                .setSourceSchema(selected.key().table().schema()).setSourceTable(selected.key().table().table())
                .setSourceColumn(selected.field()).setDestinationColumn(destination)
                .setExactLocator(locator).setMimeType(selected.mimeType())
                .setRevision(ObjectRevisionCodec.encode(revision)).setContentSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(selected.contentSha256()))))
                .setSourceHoldId(selected.pin().indexId()).setExecutionId(selected.owner().executionId())
                .setFilePublicationId(selected.publicationId().toString()).build();
        return require(input, selected.owner().executionId(), selected.key().tenant());
    }

    /** Reconstruct only the selected witness. The Worker checks the signature with its installed keyring. */
    public static OriginalRetainedFile require(OriginalArrowRetainedFileInput input, String execution, String tenant) {
        var file = new OriginalRetainedFile(input);
        if (!input.getUnknownFields().asMap().isEmpty() || execution.isBlank()
                || !execution.equals(input.getExecutionId()) || !tenant.equals(file.snapshot.tenant())
                || !("stage-file-read:" + execution).equals(input.getSourceHoldId())
                || !file.snapshot.datasetUri().startsWith("s3://") || file.snapshot.exactRevisionScopeSha256().isEmpty()
                || file.revision.provider() != StorageType.S3 || file.revision.sizeBytes() <= 0
                || file.revision.sizeBytes() > MAX_BYTES || !field(input.getSourceSchema())
                || !field(input.getSourceTable()) || !field(input.getSourceColumn())
                || !field(input.getDestinationColumn())) {
            throw new IllegalArgumentException("Retained FILE differs from the original owner or source");
        }
        file.requireOpaqueValue(tenant);
        return file;
    }

    private static boolean field(String name) {
        return !name.isBlank() && name.length() <= MAX_FIELD && !name.equals("*");
    }

    private void requireOpaqueValue(String tenant) {
        String prefix = "pangrova-blob://exact/" + Sha256Digests.sha256Hex(tenant) + "/" + publicationId() + "/";
        String locator = wire.getExactLocator();
        if (!wire.getFilePublicationId().equals(publicationId().toString()) || !locator.startsWith(prefix)
                || locator.length() > MAX_LOCATOR || wire.getMimeType().isBlank()
                || wire.getMimeType().length() > MAX_MIME
                || !wire.getContentSha256().getUnknownFields().asMap().isEmpty()
                || wire.getContentSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || !Sha256Digests.isSha256Hex(contentSha256())) {
            throw new IllegalArgumentException("Retained FILE requires its exact opaque publication");
        }
        var fields = locator.substring(prefix.length()).split("/", -1);
        if (fields.length != 3 || !fields[0].matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || !Sha256Digests.isSha256Hex(fields[1]) || !fields[2].equals(contentSha256())) {
            throw new IllegalArgumentException("Retained FILE requires a canonical signed locator");
        }
    }

    public AcceptedSourceSnapshot snapshot() { return snapshot; }
    public ExactObjectRevision revision() { return revision; }
    public String executionId() { return wire.getExecutionId(); }
    /** Bind the full selected witness to the task owner without exporting the signed locator. */
    public String inputSha256() { return Sha256Digests.sha256Hex(wire.toByteArray()); }
    public String holdId() { return wire.getSourceHoldId(); }
    public String column() { return wire.getSourceColumn(); }
    public String destination() { return wire.getDestinationColumn(); }
    public String mimeType() { return wire.getMimeType(); }
    public UUID publicationId() { return UUID.fromString(wire.getFilePublicationId()); }
    public String locatorSha256() { return Sha256Digests.sha256Hex(wire.getExactLocator()); }
    public String contentSha256() {
        return HexFormat.of().formatHex(wire.getContentSha256().getDigest().toByteArray());
    }
    public QualifiedTableName source() {
        return new QualifiedTableName(snapshot.deployment().catalog(), wire.getSourceSchema(), wire.getSourceTable());
    }
    OriginalArrowRetainedFileInput wire() { return wire; }

    @Override public String toString() { return "OriginalRetainedFile[identity=REDACTED]"; }
}
