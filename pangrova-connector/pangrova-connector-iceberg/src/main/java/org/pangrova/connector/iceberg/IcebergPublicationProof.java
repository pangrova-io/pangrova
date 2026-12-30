package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** SDK-derived write closure over only durably admitted exact versions. No SDK catalog commit or current read. */
@Internal
public final class IcebergPublicationProof {
    private static final int RANGE_BYTES = 8 * 1024 * 1024;
    private static final int STREAMS = 4;

    private IcebergPublicationProof() {}

    /**
     * Transfers a dedicated provider to the bounded read view. The host supplies only verified V192 slots
     * (including inherited members of an already accepted parent).
     */
    public static IcebergCatalogPublication.Evidence verify(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request request, Map<String, Receipt> admitted,
            ObjectStoreAccessorProvider owner) throws IOException {
        return verify(intent,declaration,plan,request,admitted,owner,false);
    }

    static IcebergCatalogPublication.Evidence verify(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Plan plan,IcebergCatalogPublication.Request request,
            Map<String,Receipt> admitted,ObjectStoreAccessorProvider owner,boolean privateRefresh) throws IOException {
        Objects.requireNonNull(owner);
        IcebergOutputTableHandle handle;
        IcebergPublicationOperation operation;
        ObjectLocation location;
        Map<String, ExactObjectRevision> members;
        try {
            IcebergReservedWritePlan.verify(intent, declaration, plan, request.baseMetadataUri());
            IcebergReservedWritePlan.verify(intent, declaration, plan, request.metadataUri());
            IcebergWriteFiles.requireOriginalAppendReceipts(intent, plan, admitted);
            handle = IcebergReservedWritePlan.verifiedHandle(intent, declaration, plan);
            if(privateRefresh)IcebergSdkOriginalWriteFormat.requirePrivateHandle(intent,declaration,plan,request.metadataUri());
            operation = intent.cdcSource() == null
                    ? IcebergPublicationOperation.require(handle.writeMode(), plan.baseSnapshot()) : null;
            location = IcebergReservedWritePlan.location(declaration, plan.scope().tableRoot());
            members = revisions(plan, admitted);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
        try (var io = IcebergRetainedFileIO.open(plan.scope().tableRoot(), location,
                owner, members, RANGE_BYTES, STREAMS)) {
            return inspect(intent, handle, plan, request, admitted, io, operation,privateRefresh);
        }
    }

    static Map<String, ExactObjectRevision> revisions(CatalogWriteObjectReservation.Plan plan,
            Map<String, Receipt> admitted) {
        if (admitted.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Iceberg publication exceeds retained inventory bounds");
        }
        var revisions = new HashMap<String, ExactObjectRevision>();
        for (var entry : admitted.entrySet()) {
            var row = entry.getValue();
            var original = new ExactObjectRevision(plan.provider(), row.namespaceId(),
                    java.net.URI.create(row.uri()).getRawPath().substring(1), row.version(), row.bytes());
            new CatalogObjectMembership.ExactReceipt(row.uri(), original, row.sha256())
                    .toMembershipReceipt(plan.scope());
            if (!row.uri().equals(entry.getKey())) throw new IllegalArgumentException("Exact receipt key differs");
            revisions.put(entry.getKey(), original);
        }
        return revisions;
    }

    private static IcebergCatalogPublication.Evidence inspect(IcebergOriginalWriteIntent intent,
            IcebergOutputTableHandle handle, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request request, Map<String, Receipt> admitted, IcebergRetainedFileIO io,
            IcebergPublicationOperation operation,boolean privateRefresh) throws IOException {
        var base = IcebergPublicationMetadata.read(io, request.baseMetadataUri());
        var next = IcebergPublicationMetadata.read(io, request.metadataUri());
        var original = new BaseTable(new StaticTableOperations(base, io), plan.qualifiedTable());
        var cdc = operation == null ? IcebergCdcWriteFiles.original(intent, handle, original) : null;
        String expectedOperation = cdc == null ? (operation == IcebergPublicationOperation.APPEND
                ? DataOperations.APPEND : DataOperations.OVERWRITE) : cdc.operation();
        requireTransition(handle, plan, request, base, next, expectedOperation);
        var expected = cdc == null
                ? IcebergWriteFiles.original(intent, handle, original, operation,privateRefresh) : List.<DataFile>of();
        requireMarker(intent, handle, plan, next, io);

        var inherited = new HashMap<String, String>();
        if (base.currentSnapshot() != null) {
            verifyClosure(base, io, ignored -> {}, file -> {
                if (operation == IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE
                        && (file.content() != FileContent.DATA || file.specId() != base.spec().specId())) {
                    throw new IllegalArgumentException(
                            "Exact Iceberg overwrite parent requires plain current-spec Parquet data");
                }
                addDescriptor(base, inherited, file);
            });
        }
        var selected = new TreeMap<String, Required>((a, b) -> Arrays.compareUnsigned(
                a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8)));
        var live = new HashMap<String, String>();
        verifyClosure(next, io, member -> add(selected, member), file -> addDescriptor(next, live, file));
        if (cdc == null) requireExactWinners(base, expected, inherited, live, operation);
        else requireCdcWinners(base, cdc, inherited, live);

        return evidence(plan, next, selected, admitted);
    }

    static IcebergCatalogPublication.Evidence evidence(CatalogWriteObjectReservation.Plan plan, TableMetadata next,
            Map<String, Required> selected, Map<String, CatalogObjectMembership.Receipt> admitted) {
        var required = java.util.List.copyOf(selected.values());
        var membership = CatalogObjectMembership.verify(plan.scope(), required.iterator(),
                required.stream().map(row -> Objects.requireNonNull(admitted.get(row.uri()))).iterator());
        return new IcebergCatalogPublication.Evidence(next.currentSnapshot().snapshotId(),
                next.currentSnapshot().sequenceNumber(), membership.digest(plan.scope()), required);
    }

    private static void requireMarker(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle,
            CatalogWriteObjectReservation.Plan plan, TableMetadata next, IcebergRetainedFileIO io) {
        var candidate = new BaseTable(new StaticTableOperations(next, io), plan.qualifiedTable());
        var marker = IcebergDistributedCommitMarker.publishedSnapshot(candidate, intent.commitContext());
        if (marker == null || marker.snapshotId() != next.currentSnapshot().snapshotId()
                || !handle.declarationProperties().equals(IcebergSnapshotDeclarations.properties(marker.summary()))) {
            throw new IllegalArgumentException("Iceberg candidate does not carry the exact original commit marker");
        }
    }

    private static void requireExactWinners(TableMetadata base, java.util.List<org.apache.iceberg.DataFile> expected,
            Map<String, String> inherited, Map<String, String> live, IcebergPublicationOperation operation) {
        int oldFiles = operation == IcebergPublicationOperation.APPEND ? inherited.size() : 0;
        if (operation == IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE && inherited.isEmpty()) {
            throw new IllegalArgumentException("Exact Iceberg overwrite requires a nonempty original parent");
        }
        if (live.size() != Math.addExact(oldFiles, expected.size())) {
            throw new IllegalArgumentException("Iceberg write live closure differs from original winners");
        }
        if (operation == IcebergPublicationOperation.APPEND) {
            inherited.forEach((uri, digest) -> requireDescriptor(live, uri, digest));
        }
        for (var file : expected) {
            if (inherited.containsKey(file.location())) {
                throw new IllegalArgumentException("Iceberg write repeats an original parent file");
            }
            requireDescriptor(live, file.location(), IcebergWriteFiles.descriptor(file, base.spec()));
        }
    }

    private static void requireCdcWinners(TableMetadata base, IcebergCdcWriteFiles.Mutation expected,
            Map<String, String> inherited, Map<String, String> live) {
        if (live.size() != Math.addExact(inherited.size(), expected.files().size())) {
            throw new IllegalArgumentException("Original CDC live closure differs from parent and winners");
        }
        inherited.forEach((uri, digest) -> requireDescriptor(live, uri, digest));
        for (var file : expected.files()) {
            if (inherited.containsKey(file.location())) {
                throw new IllegalArgumentException("Original CDC winner repeats a retained parent file");
            }
            requireDescriptor(live, file.location(), IcebergWriteFiles.descriptor(file, base.spec()));
        }
    }

    private static void requireDescriptor(Map<String, String> live, String uri, String digest) {
        if (!Sha256Digests.equalSha256(digest, live.get(uri))) {
            throw new IllegalArgumentException(
                    "Iceberg live data descriptor differs from the original winner or parent");
        }
    }

    static void verifyClosure(TableMetadata m, IcebergOriginalFileIO io,
            java.util.function.Consumer<Required> selected, java.util.function.Consumer<ContentFile<?>> content)
            throws IOException {
        var snapshot = m.currentSnapshot();
        IcebergRetainedSnapshotClosure.verify(new IcebergRetainedSnapshotClosure.Selection(
                m.uuid(), m.location(), m.metadataFileLocation(), snapshot.snapshotId(), snapshot.sequenceNumber()),
                io, selected, ignored -> {}, content);
    }

    private static void addDescriptor(TableMetadata metadata, Map<String, String> map, ContentFile<?> file) {
        String descriptor = IcebergWriteFiles.descriptor(file, metadata.spec(file.specId()));
        if (map.putIfAbsent(file.location(), descriptor) != null) {
            throw new IllegalArgumentException("Iceberg snapshot repeats a live object");
        }
    }

    static void add(Map<String, Required> map, Required row) {
        var old = map.putIfAbsent(row.uri(), row);
        if (old != null && !old.equals(row)) throw new IllegalArgumentException("Conflicting live object size");
    }

    private static void requireTransition(IcebergOutputTableHandle handle, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request r, TableMetadata base, TableMetadata next, String expectedOperation) {
        requireDeclaration(handle, base);
        requireDeclaration(handle, next);
        requireSnapshotParent(plan, r, base, next, expectedOperation);
        requireUnchangedHistory(base, next);
    }

    static void requireUnchangedHistory(TableMetadata base, TableMetadata next) {
        if (!sameHistoricalMetadata(base, next) || !sameMainBranch(base, next)) {
            throw new IllegalArgumentException("Iceberg write changed its original metadata history");
        }
    }

    private static void requireSnapshotParent(CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request r, TableMetadata base, TableMetadata next, String expected) {
        var parent = base.currentSnapshot();
        var snapshot = next.currentSnapshot();
        var prior = next.previousFiles();
        if (!base.metadataFileLocation().equals(r.baseMetadataUri())
                || !next.metadataFileLocation().equals(r.metadataUri())
                || (parent == null ? -1 : parent.snapshotId()) != plan.baseSnapshot()
                || snapshot == null || !expected.equals(snapshot.operation())
                || !Objects.equals(parent == null ? null : parent.snapshotId(), snapshot.parentId())
                || snapshot.sequenceNumber() != Math.addExact(base.lastSequenceNumber(), 1)
                || snapshot.sequenceNumber() != next.lastSequenceNumber()
                || prior.isEmpty() || !prior.get(prior.size() - 1).file().equals(r.baseMetadataUri())
                || prior.get(prior.size() - 1).timestampMillis() != base.lastUpdatedMillis()) {
            throw new IllegalArgumentException("Iceberg SDK write is not based on the exact original metadata");
        }
    }

    private static boolean sameMainBranch(TableMetadata base, TableMetadata next) {
        var parent = base.currentSnapshot();
        var snapshot = next.currentSnapshot();
        boolean originalMain = parent == null ? base.refs().isEmpty()
                : base.refs().size() == 1 && base.ref(SnapshotRef.MAIN_BRANCH) != null
                    && base.ref(SnapshotRef.MAIN_BRANCH).snapshotId() == parent.snapshotId();
        return originalMain && next.refs().size() == 1 && next.ref(SnapshotRef.MAIN_BRANCH) != null
                && next.ref(SnapshotRef.MAIN_BRANCH).snapshotId() == snapshot.snapshotId();
    }

    private static boolean sameHistoricalMetadata(TableMetadata base, TableMetadata next) {
        if (!sameDeclarationHistory(base, next) || !noAuxiliaryFiles(base) || !noAuxiliaryFiles(next)
                || next.snapshots().size() != base.snapshots().size() + 1
                || next.snapshotLog().size() != base.snapshotLog().size() + 1
                || !next.snapshotLog().subList(0, base.snapshotLog().size()).equals(base.snapshotLog())) {
            return false;
        }
        for (var old : base.snapshots()) {
            var same = next.snapshot(old.snapshotId());
            if (same == null || !SnapshotParser.toJson(old).equals(SnapshotParser.toJson(same))) return false;
        }
        return true;
    }

    private static boolean sameDeclarationHistory(TableMetadata base, TableMetadata next) {
        return base.properties().equals(next.properties())
                && base.schemas().stream().map(SchemaParser::toJson).toList()
                        .equals(next.schemas().stream().map(SchemaParser::toJson).toList())
                && base.specs().stream().map(PartitionSpecParser::toJson).toList()
                        .equals(next.specs().stream().map(PartitionSpecParser::toJson).toList())
                && base.sortOrders().stream().map(SortOrderParser::toJson).toList()
                        .equals(next.sortOrders().stream().map(SortOrderParser::toJson).toList())
                && base.defaultSortOrderId() == next.defaultSortOrderId();
    }

    private static boolean noAuxiliaryFiles(TableMetadata metadata) {
        return metadata.statisticsFiles().isEmpty() && metadata.partitionStatisticsFiles().isEmpty()
                && metadata.encryptionKeys().isEmpty();
    }

    private static void requireDeclaration(IcebergOutputTableHandle handle, TableMetadata metadata) {
        if (metadata.formatVersion() != handle.formatVersion()
                || !handle.tableUuid().equals(metadata.uuid()) || !handle.tableLocation().equals(metadata.location())
                || !handle.schemaJson().equals(SchemaParser.toJson(metadata.schema()))
                || !handle.partitionSpecJson().equals(PartitionSpecParser.toJson(metadata.spec()))
                || !handle.declarationProperties()
                        .equals(IcebergDeclarationProperties.capture(metadata.properties()))) {
            throw new IllegalArgumentException("Iceberg metadata differs from its original write declaration");
        }
    }
}
