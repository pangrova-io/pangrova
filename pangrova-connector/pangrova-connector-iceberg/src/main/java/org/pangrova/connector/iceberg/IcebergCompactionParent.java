package org.pangrova.connector.iceberg;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;

import java.io.IOException;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * The original exact SDK metadata and closure can be verified without opening a
 * physical write authority. Both read-only planning and private staging use the
 * same version, snapshot, sequence and retained membership checks.
 */
final class IcebergCompactionParent {
    private IcebergCompactionParent() {}

    record Verified(TableMetadata metadata, TableIdentity identity) {}

    /** Same exact accepted SDK metadata header, without materializing or scanning the retained member set. */
    static TableMetadata readHeader(IcebergCompactionAdmission.Reference original, TableIdentity expected,
            IcebergOriginalFileIO io) {
        var parent = original.parent();
        var metadata = IcebergPublicationMetadata.read(io, parent.metadataUri());
        if (metadata.formatVersion() != 2 || !IcebergTableIdentity.of(metadata).equals(expected)
                || !metadata.metadataFileLocation().equals(parent.metadataUri())
                || metadata.currentSnapshot() == null || metadata.currentSnapshot().snapshotId() != parent.snapshot()
                || metadata.currentSnapshot().sequenceNumber() != parent.sequence()
                || !IcebergTableIdentity.currentVersion(metadata).token().equals(original.run().versionBefore())) {
            throw new IllegalStateException("Iceberg SDK metadata differs from its original accepted parent");
        }
        return metadata;
    }

    static Verified verifyReadOnly(IcebergCompactionAdmission admission, IcebergRetainedFileIO io,
            Consumer<ContentFile<?>> content) throws IOException {
        io.requireRetainedMembers(admission.plan(), admission.parent().members());
        var base = verify(admission, io, content);
        // Derive the actual current rewrite schema identity from the authenticated
        // retained SDK metadata, not a separately resolved live table.
        return new Verified(base, IcebergReadSchema.identity(base, SchemaParser.toJson(base.schema())));
    }

    static TableMetadata verifyStage(IcebergCompactionAdmission admission, IcebergReservedFileIO io,
            Consumer<ContentFile<?>> content) throws IOException {
        if (!io.belongsTo(admission.plan())) {
            throw new IllegalArgumentException("Iceberg compaction FileIO belongs to a different maintenance run");
        }
        io.requireRetainedMembers(admission.parent().members());
        return verify(admission, io, content);
    }

    private static TableMetadata verify(IcebergCompactionAdmission admission, IcebergOriginalFileIO io,
            Consumer<ContentFile<?>> content) throws IOException {
        var plan = admission.plan();
        var run = admission.run();
        var parent = admission.parent();
        String parentUri = parent.metadataUri();
        var base = IcebergPublicationMetadata.read(io, parentUri);
        if (base.formatVersion() != 2 || !base.uuid().equals(plan.tableUuid().toString())
                || !base.location().equals(plan.scope().tableRoot()) || !parentUri.equals(base.metadataFileLocation())
                || base.currentSnapshot() == null || base.currentSnapshot().snapshotId() != plan.baseSnapshot()
                || base.currentSnapshot().sequenceNumber() != parent.sequence()
                || !IcebergReadBinder.currentVersion(base).token().equals(run.versionBefore())) {
            throw new IllegalArgumentException("Iceberg compaction requires its observed exact version-2 parent");
        }
        var original = new TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        IcebergPublicationProof.verifyClosure(base, io,
                row -> IcebergPublicationProof.add(original, row), content);
        var evidence = IcebergPublicationProof.evidence(plan, base, original, parent.members());
        if (original.size() != parent.members().size()
                || !Sha256Digests.equalSha256(evidence.membershipDigest(), parent.digest())) {
            throw new IllegalStateException("Iceberg compaction parent differs from the accepted membership");
        }
        return base;
    }
}
