package org.pangrova.connector.paimon;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.paimon.Snapshot;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.PaimonFilesReadContext;
import org.pangrova.protocol.v2.PinnedMetadataObject;
import org.pangrova.protocol.v2.SystemTableSplitDetail;

/** Reopen the accepted SDK closure and issue only exact version references to its physical manifests. */
final class PaimonAcceptedManifestSource implements ConnectorSplitSource {
    private final ConnectorSession session;
    private final PaimonServingCatalog host;
    private final PaimonAcceptedManifestReads.Input selection;
    private final SnapshotPinOwner owner;
    private final ConnectorQueryAuthority authority;
    private final SplitPlanningBudget budget;
    private final List<ConnectorSplit> splits = new ArrayList<>();
    private int wireBytes;
    private int next;
    private boolean closed;

    private PaimonAcceptedManifestSource(ConnectorSession session, PaimonServingCatalog host,
            PaimonAcceptedManifestReads.Input selection, SnapshotPinOwner owner,
            ConnectorQueryAuthority authority, SplitPlanningBudget budget) {
        this.session = java.util.Objects.requireNonNull(session);
        this.host = host;
        this.selection = selection;
        this.owner = owner;
        this.authority = authority;
        this.budget = budget;
    }

    static ConnectorSplitSource plan(ConnectorSession session, PaimonServingCatalog host,
            PaimonAcceptedManifestReads.Input selection, SnapshotPinOwner owner,
            ConnectorQueryAuthority authority, Map<String, String> config,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers, SplitPlanningBudget budget) {
        var source = new PaimonAcceptedManifestSource(session, host, selection, owner, authority, budget);
        source.requireOwner();
        var publication = selection.boundary().publication();
        var accepted = host.acceptedRequest(session, publication, owner);
        if (!publication.equals(accepted.accepted())) throw new IllegalStateException("Paimon metadata owner changed");
        var location = PaimonObjectStoreCatalog.retainedRoute(config, publication.root().scope().tableRoot());
        var members = publication.sdkMembers(
                start -> host.members(session, publication, owner, start, PaimonRetainedFileRead.MAX_BATCH), source::checkpoint);
        try (var input = PaimonCatalogAppendSession.openManifestMetadata(accepted, members, location,
                () -> providers.apply(location.profile()), source::reserve, source::checkpoint)) {
            if (members.hasNext()) throw new IOException("Incomplete Paimon metadata membership");
            var snapshot = PaimonAcceptedSnapshot.require(accepted);
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var files = source.verify(accepted, input, snapshot, bound);
            source.requireOwner();
            source.enumerate(input.io(), snapshot, bound, files,
                    PaimonAcceptedSnapshot.metadataSplit(accepted, selection.boundary().declaration()));
            source.requireOwner();
            return source;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot reopen original accepted Paimon manifests", failure);
        }
    }

    private Map<String, PaimonManifestClosure.DataFile> verify(PaimonAcceptedRequest accepted,
            PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound) throws IOException {
        var publication = accepted.accepted();
        if (bound.schema().primaryKeys().isEmpty()) {
            return PaimonCatalogAppendSession.requireAcceptedClosure(accepted, input, snapshot, bound,
                    this::checkpoint).dataFiles();
        } else if (PaimonRetainedMowScan.supports(bound.schema())) {
            var verified = PaimonSnapshotCommitPolicy.mowReadMembership(input.head(), snapshot, bound, input.io(),
                    this::checkpoint);
            if (!verified.sealed().membership().matches(publication)) {
                throw new IOException("Paimon metadata differs from the original MOW publication");
            }
            return verified.sealed().dataFiles();
        } else if (PaimonManifestClosure.supportsLookupMor(bound.schema())) {
            return PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(input.head(), snapshot, bound, input.io(),
                    publication, this::checkpoint).selected().data().physical().dataFiles();
        } else if (PaimonManifestClosure.supportsDynamicHash(bound.schema())) {
            return PaimonSnapshotCommitPolicy.dynamicHashPlanningSelection(input.head(), snapshot, bound, input.io(),
                    publication, this::checkpoint).selected().physical().dataFiles();
        }
        return PaimonCatalogAppendSession.requireAcceptedFixedClosure(accepted, input, snapshot, bound,
                this::checkpoint).sealed().dataFiles();
    }

    private void enumerate(PaimonSharedObjectFileIO io, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            Map<String, PaimonManifestClosure.DataFile> files, DataSplit receipt) throws IOException {
        var table = bound.table();
        boolean partitions = selection.kind() == MetadataTableKind.PARTITIONS;
        if (partitions) PaimonPartitionReadBinder.requirePartitionTypes(table);
        var original = receipt.getFileDetail().getSystemTable();
        var common = PaimonFilesReadContext.newBuilder().setReadSchemaId(snapshot.schemaId())
                .setSnapshot(PinnedMetadataObject.newBuilder().setUri(receipt.getOpaqueLocation())
                        .setLength(receipt.getLength()).setSha256(original.getObjectSha256()))
                .addSchemas(PaimonFilesReadContext.Schema.newBuilder().setSchemaId(snapshot.schemaId())
                        .setSchemaJson(PaimonFilesReadBinder.schemaDeclaration(bound.schema(),
                                partitions ? table.coreOptions().partitionDefaultName() : null))).build();
        var manifests = new ArrayList<ManifestFileMeta>();
        if (snapshot.baseManifestList() != null) {
            manifests.addAll(table.manifestListReader().read(snapshot.baseManifestList()));
        }
        manifests.addAll(table.manifestListReader().read(snapshot.deltaManifestList()));
        var active = FileEntry.mergeEntries(PaimonFilesReadBinder.entries(table, manifests));
        var groups = groupFiles(table, active, files, partitions, this::checkpoint);
        budget.check(groups.size());
        PaimonFilesReadContext.Schema earlier = null;
        for (var group : groups.entrySet()) {
            var context = common.toBuilder();
            if (group.getValue().stream().anyMatch(file -> file.schemaId() != snapshot.schemaId())) {
                if (earlier == null) {
                    var prior = table.schemaManager().schema(0);
                    PaimonPublishedAddition.require(table.location().toString(), prior, bound.schema());
                    earlier = PaimonFilesReadContext.Schema.newBuilder().setSchemaId(0)
                            .setSchemaJson(PaimonFilesReadBinder.schemaDeclaration(prior,
                                    partitions ? table.coreOptions().partitionDefaultName() : null)).build();
                }
                context.addSchemas(earlier);
            }
            for (var file : group.getValue()) {
                checkpoint();
                context.addFiles(PaimonFilesReadContext.FileSelection.newBuilder().setFileUri(file.uri())
                        .setIdentifierSha256(ByteString.copyFrom(HexFormat.of().parseHex(file.physicalFingerprint()))));
            }
            add(io, receipt, table.store().pathFactory().toManifestFilePath(group.getKey()).toString(),
                    context.build());
        }
        if (partitions && snapshot.indexManifest() != null && table.coreOptions().deletionVectorsEnabled()) {
            var index = PaimonPartitionDeletionIndex.accepted(bound, snapshot, active, authority);
            add(io, receipt, index.getManifest().getUri(), common.toBuilder().setPartitionIndex(index).build());
        }
    }

    // The SDK replay retains the source manifest for each ADD. Bind that second view bijectively to
    // the verified primary files before issuing any task. Tombstones, sidecars and changelogs are not DATA.
    static Map<String, List<PaimonManifestClosure.DataFile>> groupFiles(FileStoreTable table,
            Iterable<PaimonManifestSourceEntry> active, Map<String, PaimonManifestClosure.DataFile> files,
            boolean partitions, Runnable checkpoint) throws IOException {
        var remaining = new HashMap<>(files);
        var groups = new LinkedHashMap<String, List<PaimonManifestClosure.DataFile>>();
        var buckets = new HashMap<org.apache.paimon.data.BinaryRow, Integer>();
        for (var file : active) {
            checkpoint.run();
            if (file.kind() != FileKind.ADD) continue;
            boolean prior = table.schema().id() == 1 && file.entry().file().schemaId() == 0
                    && PaimonFixedPrimaryKeyCompaction.supports(table)
                    && table.location().toString().startsWith("s3://");
            if ((!prior && file.entry().file().schemaId() != table.schema().id())
                    || file.entry().file().externalPath().isPresent()) {
                throw new IOException("Paimon metadata requires the exact retained root and original schema");
            }
            var metadata = file.entry().file();
            String uri = table.store().pathFactory().createDataFilePathFactory(file.partition(), file.bucket())
                    .toPath(metadata).toString();
            var original = remaining.remove(uri);
            if (original == null || !original.uri().equals(uri)
                    || original.bytes() != metadata.fileSize() || original.rows() != metadata.rowCount()
                    || original.schemaId() != metadata.schemaId() || original.totalBuckets() != file.totalBuckets()
                    || !original.physicalFingerprint().equals(
                            PaimonManifestClosure.physicalFingerprint(file.entry()))) {
                throw new IOException("Paimon manifest ADD differs from the verified DATA membership");
            }
            if (partitions) {
                var previous = buckets.putIfAbsent(file.partition(), file.totalBuckets());
                if (previous != null && previous != file.totalBuckets()) {
                    throw new IOException("Paimon partition spans different bucket counts");
                }
            }
            groups.computeIfAbsent(file.manifestName(), ignored -> new ArrayList<>()).add(original);
        }
        if (!remaining.isEmpty()) throw new IOException("Paimon manifest replay omitted verified DATA files");
        return groups;
    }

    private void add(PaimonSharedObjectFileIO io, DataSplit receipt, String uri, PaimonFilesReadContext context)
            throws IOException {
        budget.check(splits.size() + 1L);
        var member = io.admittedMember(uri);
        var original = receipt.getFileDetail().getSystemTable();
        var metadata = original.getPaimonAcceptedSnapshot().toBuilder()
                .setManifestRevision(ObjectRevisionCodec.encode(member.revision()));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_METADATA_AVRO)
                .setSystemTable(original.toBuilder().setKind(SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_FILES)
                        .setObjectSha256(ByteString.copyFrom(HexFormat.of().parseHex(member.sha256())))
                        .setPaimonAcceptedSnapshot(metadata).setPaimonFiles(context)).build();
        var scope = PaimonSnapshotHistoryQualification.source(selection.boundary(), selection.kind());
        String identity = PaimonAcceptedSnapshotReadContract.manifestIdentity(detail.getSystemTable());
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "paimon", scope.relation(), receipt.getSourceSnapshot(), identity, uri, 0,
                member.revision().sizeBytes(),
                Map.of(), detail)).toBuilder().setCatalog(scope.catalog()).build();
        int size = split.getSerializedSize();
        if (size > PaimonCatalogProposal.MAX_WIRE_BYTES - wireBytes) {
            throw new IOException("Accepted Paimon metadata exceeds its bounded task inventory");
        }
        reserve(size);
        wireBytes += size;
        PaimonAcceptedSnapshotReadContract.requireRoot(split, scope.tenant());
        splits.add((CanonicalConnectorSplit) () -> split);
    }

    private void reserve(long size) {
        checkpoint();
        int requested = Math.toIntExact(size);
        int granted = budget.encodedMetadata().reserve(requested);
        if (granted != requested) {
            budget.encodedMetadata().refund(granted);
            throw new IllegalStateException("Paimon manifest exceeds the original stage byte grant");
        }
    }

    private void requireOwner() {
        checkpoint();
        host.validate(session, selection.boundary().publication(), owner);
        if (!host.supportsManifestMetadata(selection.boundary(), selection.kind())) {
            throw new SecurityException("Paimon metadata placement is no longer admitted");
        }
        checkpoint();
    }

    private void checkpoint() {
        budget.check(splits.size());
        if (authority.isClosed() || Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("Paimon manifest query closed");
        }
    }

    @Override public synchronized List<ConnectorSplit> getNextBatch(int maxSize) {
        if (maxSize <= 0) throw new IllegalArgumentException("Invalid Paimon manifest batch size");
        if (isFinished()) return List.of();
        try (var permit = authority.enterOperation()) {
            requireOwner();
            int end = next + Math.min(maxSize, splits.size() - next);
            var result = List.copyOf(splits.subList(next, end));
            next = end;
            return result;
        }
    }

    @Override public synchronized boolean isFinished() { return closed || next == splits.size(); }

    @Override public synchronized void close() {
        closed = true;
        splits.clear();
    }
}
