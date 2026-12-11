package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.io.DataFileMeta;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Logical fixed-bucket PK serving splits from the original immutable SDK manifest and membership. */
final class PaimonRetainedMergeScan {
    private PaimonRetainedMergeScan() {}

    static ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        // Same existing qualified ordinary Native reader cohort. OSS and protected physical
        // locators remain closed until their own full qualification.
        if (location.profile().type() != StorageType.S3) {
            throw new IllegalArgumentException("Paimon merge requires the original qualified S3 reader");
        }
        var publication = accepted.accepted();
        PaimonCatalogAppendSession.requireRetainedRoute(publication.root().scope(), location);
        owner.accept(publication);
        try (var input = PaimonCatalogAppendSession.openAccepted(
                accepted, originalMembers, location, stores, checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var expectedKind = switch (accepted.kind()) {
                case APPEND -> Snapshot.CommitKind.APPEND;
                case COMPACT -> Snapshot.CommitKind.COMPACT;
            };
            if (snapshot.id() != publication.snapshot() || snapshot.commitKind() != expectedKind) {
                throw new IOException("Original Paimon merge snapshot differs from its accepted publication");
            }
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var verified = PaimonSnapshotCommitPolicy.fixedPrimaryKeyReadMembership(
                    input.head(), snapshot, bound, input.io(), checkpoint);
            var scope = publication.root().scope();
            String actual = CatalogObjectMembership.retained(scope,
                    PaimonCatalogAppendSession.checkpointed(verified.sealed().receipts().iterator(), checkpoint))
                    .digest(scope);
            if (!Sha256Digests.equalSha256(actual, publication.membershipSha256())) {
                throw new IOException("Paimon merge differs from its original accepted manifest closure");
            }
            var groups = groups(verified, input, checkpoint);
            int files = verified.inventory().physical().dataFiles().size();
            for (var entry : groups.entrySet()) {
                checkpoint.run();
                owner.accept(publication);
                visitor.accept(List.of(candidate(publication, verified, declaration, entry.getKey(),
                        entry.getValue())));
            }
            owner.accept(publication);
            checkpoint.run();
            return PaimonRetainedReadSelection.from(publication, verified.table(), files);
        }
    }

    private record Member(long ordinal, String uri, DataFileMeta file, ExactObjectRevision revision) {}

    private static Map<Integer, List<Member>> groups(PaimonSnapshotCommitPolicy.FixedKeyVerified verified,
            PaimonCatalogAppendSession.AcceptedInput input, Runnable checkpoint) throws IOException {
        var sdk = verified.inventory().sdkFiles();
        var groups = new TreeMap<Integer, List<Member>>();
        long ordinal = 0;
        for (var receipt : verified.sealed().receipts()) {
            checkpoint.run();
            var meta = sdk.get(receipt.uri());
            if (meta != null) {
                var physical = verified.inventory().physical().dataFiles().get(receipt.uri());
                // The retained maintenance closure can contain SDK-aligned sidecars.
                // Ordinary Native MOR qualifies only whole Parquet without dependent inputs.
                if (!meta.extraFiles().isEmpty() || physical.alignedObjects().size() != 1
                        || !physical.alignedObjects().get(0).uri().equals(receipt.uri())) {
                    throw new IOException("Paimon Native merge has dependent SDK sidecars outside its original cohort");
                }
                int bucket = physical.bucket();
                var group = groups.computeIfAbsent(bucket, key -> new ArrayList<>());
                if (group.size() >= PaimonRetainedFileRead.MAX_BATCH) {
                    throw new IOException("Paimon logical bucket exceeds its original membership batch limit");
                }
                group.add(new Member(ordinal, receipt.uri(), meta,
                        input.io().admittedMember(receipt.uri()).revision()));
            }
            ordinal++;
        }
        if (groups.values().stream().mapToLong(List::size).sum() != sdk.size()
                || !groups.keySet().equals(verified.inventory().bucketIds())) {
            throw new IOException("Paimon merge does not contain every original bucket member");
        }
        groups.replaceAll((bucket, files) -> files.stream().sorted(Comparator
                .comparingInt((Member member) -> member.file().level()).reversed()
                .thenComparingLong(member -> member.file().minSequenceNumber())
                .thenComparingLong(member -> member.file().maxSequenceNumber())
                .thenComparing(Member::uri, Utf8Order::compareUnsigned)).toList());
        return groups;
    }

    private static PaimonRetainedFileRead.Candidate candidate(PaimonRetainedPublication publication,
            PaimonSnapshotCommitPolicy.FixedKeyVerified verified, SourceCatalogDeclaration declaration,
            int bucket, List<Member> members) {
        var first = members.get(0);
        var root = publication.root();
        var group = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                .setBucketId(bucket).setSnapshotId(publication.snapshot()).setNeedsMerge(true)
                .addAllPrimaryKeys(verified.table().primaryKeys())
                .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance());
        var levels = new TreeMap<Integer, LsmLevelDetail.Builder>(Comparator.reverseOrder());
        for (var member : members) {
            var ref = file(member);
            var level = levels.computeIfAbsent(member.file().level(), id ->
                    LsmLevelDetail.newBuilder().setLevel(id));
            level.setTotalRecordCount(Math.addExact(level.getTotalRecordCount(), ref.getScan().getPhysicalRows()));
            level.addFiles(ref);
        }
        levels.values().forEach(group::addLsmLevels);
        var detail = FileSplitDetail.newBuilder().setPaimon(group).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(file(first).getScan()).build();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table()).toString();
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon", source,
                Long.toString(publication.snapshot()), first.uri(), first.uri(), 0, first.file().fileSize(),
                Map.of(), detail)).toBuilder().setCatalog(PaimonRetainedNativeSplit.catalog(root, declaration)).build();
        return new PaimonRetainedFileRead.Candidate(members.stream().map(Member::ordinal).toList(),
                ExactSourceReadContract.attach(split, first.revision()));
    }

    private static PhysicalFileReference file(Member member) {
        var file = member.file();
        return PhysicalFileReference.newBuilder().setOpaqueLocation(member.uri())
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setFileSize(file.fileSize())
                .setMinSequenceNumber(file.minSequenceNumber()).setMaxSequenceNumber(file.maxSequenceNumber())
                .setScan(PhysicalFileScanDetail.newBuilder().setFileSchemaId(file.schemaId())
                        .setPhysicalRows(file.rowCount()).setRowEnd(file.rowCount())
                        .setSchemaEvolution(SchemaEvolution.getDefaultInstance()))
                .setExactRevision(ObjectRevisionCodec.encode(member.revision())).build();
    }
}
