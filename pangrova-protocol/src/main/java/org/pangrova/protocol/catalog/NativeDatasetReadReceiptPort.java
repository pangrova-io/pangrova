package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import io.substrait.proto.Plan;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.PhysicalProjection;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Private catalog-side hydration of format-selected Lance partition requirements.
 * It returns original immutable receipts, not an execution admission, provider
 * client, public SQL capability, or catalog publication authority.
 */
public interface NativeDatasetReadReceiptPort {
    long MAX_PARTITION_ROWS = 1_048_576;
    long MAX_INITIAL_INDEX_ROWS = 4096;
    /** Both Native index control handlers admit at most 8 MiB, below the general partition limit. */
    long MAX_INDEX_METADATA_BYTES = 8L * 1024 * 1024;
    long PARTITION_ID_LIMIT = Integer.toUnsignedLong(-1);

    /** A format-derived exact root-relative requirement; -1 means no recorded size. */
    record ObjectRequirement(String relativePath, long expectedBytes) {
        public ObjectRequirement {
            AcceptedSourceSnapshot.requireRelativePath(relativePath);
            if (expectedBytes < -1) {
                throw new IllegalArgumentException("Invalid required object size");
            }
        }
    }

    /**
     * One selected partition from an already resolved immutable manifest.
     * This cohort has the managed dataset root only; external base routes and
     * semantic schema identity admission are separate capabilities.
     */
    record Requirements(SourceRetentionIdentity publication, long partitionId, long physicalRows,
            List<ObjectRequirement> objects) {
        public Requirements {
            Objects.requireNonNull(publication);
            if (partitionId < 0 || partitionId >= PARTITION_ID_LIMIT || physicalRows < 0
                    || physicalRows > MAX_PARTITION_ROWS
                    || objects.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                throw new IllegalArgumentException("Invalid bounded Native partition receipt requirements");
            }
            objects = List.copyOf(objects).stream()
                    .sorted(Comparator.comparing(ObjectRequirement::relativePath)).toList();
            int bytes = 0;
            String previous = null;
            for (var object : objects) {
                // Canonical relative path is ASCII, so its length is its byte count.
                bytes = Math.addExact(bytes, object.relativePath().length());
                if (bytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES
                        || object.relativePath().equals(previous)) {
                    throw new IllegalArgumentException(
                            "Partition receipt requirements repeat or exceed their path bound");
                }
                previous = object.relativePath();
            }
        }

        /** The original durable membership, not a newly observed storage version, supplies the route. */
        public List<Required> required(AcceptedSourceSnapshot snapshot) {
            if (!publication.equals(SourceRetentionIdentity.from(snapshot))
                    || snapshot.exactRevisionScopeSha256().isEmpty()) {
                throw new IllegalArgumentException(
                        "Partition requirements differ from the original accepted publication");
            }
            var required = new ArrayList<Required>(objects.size());
            for (var object : objects) {
                required.add(new Required(snapshot.datasetUri() + "/" + object.relativePath(), object.expectedBytes()));
            }
            return List.copyOf(required);
        }
    }

    /**
     * Evidence from the original authority, echoed against this exact selection.
     * The complete original membership seal is retained separately from the subset digest.
     */
    record Hydrated(AcceptedSourceSnapshot snapshot, Requirements requirements, SelectedMembers selected) {
        public Hydrated {
            Objects.requireNonNull(selected);
            var required = requirements.required(snapshot);
            var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
            var closure = selected.closure();
            var manifest = closure.manifest().toMembershipReceipt(scope);
            if (!closure.publication().equals(requirements.publication())
                    || !manifest.uri().equals(snapshot.datasetUri() + "/" + snapshot.manifestRelativePath())
                    || manifest.bytes() != snapshot.manifestSize()
                    || !Sha256Digests.equalSha256(manifest.sha256(), requirements.publication().manifestSha256())) {
                throw new IllegalArgumentException("Hydrated manifest differs from its accepted original seal");
            }
            var subset = CatalogObjectMembership.verifyExact(
                    scope, required.iterator(), selected.receipts().iterator());
            if (!Sha256Digests.equalSha256(subset.digest(scope), selected.selectedMembershipSha256())) {
                throw new IllegalArgumentException("Hydrated subset differs from the selected receipt digest");
            }
        }
    }

    /** Resolve the exact canonical partition through the same original authority. */
    default ScanPartitionDetail hydratePartitionReadReceipts(ConnectorSession session,
            ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot, Requirements requirements) {
        NativeDatasetReadReceiptCodec.requirePartition(partition, snapshot, requirements);
        return NativeDatasetReadReceiptCodec.bind(partition, hydrateReadReceipts(session, snapshot, requirements));
    }

    /** Caller deadline and reserved metadata grant; neither extends the ordinary Native limit. */
    record ReadPlanningLimits(long deadlineEpochMs, long metadataBytes) {
        private static final long DEFAULT_TIMEOUT_MS = 60_000;

        public ReadPlanningLimits {
            if (deadlineEpochMs <= 0 || metadataBytes <= 0
                    || metadataBytes > NativeDatasetReadPlanCodec.MAX_METADATA_BYTES) {
                throw new IllegalArgumentException("Invalid Native read planning limits");
            }
        }

        public static ReadPlanningLimits standard() {
            return new ReadPlanningLimits(Math.addExact(System.currentTimeMillis(), DEFAULT_TIMEOUT_MS),
                    NativeDatasetReadPlanCodec.MAX_METADATA_BYTES);
        }

        public void requireCurrent() {
            if (System.currentTimeMillis() >= deadlineEpochMs) {
                throw new IllegalStateException("Retained partition planning deadline expired");
            }
        }
    }

    /** Both selectors bind a single cell of the exact current APPEND parent. */
    sealed interface MediaSelection permits BlobSlice, RetainedMediaCell {
        String column();
        long stableRowId();
    }

    /** User intent. The ordinal belongs to the destination INSERT, never a physical field ID. */
    record BlobSlice(String column, long version, long stableRowId, long rangeOffset, OptionalLong requestedLength,
            int ordinal, boolean externalReference) implements MediaSelection {
        public BlobSlice(String column, long version, long stableRowId, int ordinal) {
            this(column, version, stableRowId, 0, OptionalLong.empty(), ordinal, false);
        }

        public BlobSlice(String column, long version, long stableRowId, long offset, long length, int ordinal) {
            this(column, version, stableRowId, offset, OptionalLong.of(length), ordinal, false);
        }

        public BlobSlice {
            if (column == null || column.isBlank() || version <= 0 || stableRowId < 0 || ordinal < 0
                    || rangeOffset < 0 || (requestedLength.isEmpty() && (rangeOffset != 0 || externalReference))) {
                throw new IllegalArgumentException("Invalid BLOB_SLICE coordinates");
            }
            if (requestedLength.isPresent()) {
                long length = requestedLength.getAsLong();
                if (length <= 0 || length > NativeLanceBlobCodec.MAX_RETAINED_INPUT_BYTES
                        || rangeOffset > Long.MAX_VALUE - length) {
                    throw new IllegalArgumentException("Invalid BLOB_SLICE range");
                }
            }
        }

        /** Resolve the logical value's extent from its joined plan, even when several values share a carrier. */
        public Optional<RetainedMediaCell> resolve(LanceBlobSelection selected, LanceBlobPlanResult plan) {
            NativeLanceBlobCodec.requirePlan(selected, plan);
            var descriptor = plan.getBlobDescriptor();
            long size = descriptor.getLength();
            long length = requestedLength.orElse(size);
            if (version != selected.getAcceptedSnapshot().getVersion() || stableRowId != selected.getStableRowId()
                    || !column.equals(selected.getFieldName()) || plan.getIsNull()
                    || !NativeLanceBlobCodec.isRetainedCopySource(selected, descriptor)
                    || (externalReference && !NativeLanceBlobCodec.isRetainedReferenceSource(selected, descriptor))
                    || length <= 0 || length > NativeLanceBlobCodec.MAX_RETAINED_INPUT_BYTES
                    || rangeOffset > size || length > size - rangeOffset) {
                return Optional.empty();
            }
            return Optional.of(new RetainedMediaCell(column, selected.getPartitionId(), selected.getPhysicalOffset(),
                    stableRowId, selected.getFieldId(), rangeOffset, length));
        }
    }

    /** Exact physical coordinates supplied by a trusted host, verified again by Native. */
    record RetainedMediaCell(String column, long partitionId, int physicalOffset, long stableRowId,
            int fieldId, long rangeOffset, long rangeLength) implements MediaSelection {
        public RetainedMediaCell {
            if (column == null || column.isBlank() || partitionId < 0 || partitionId >= PARTITION_ID_LIMIT
                    || physicalOffset < 0 || physicalOffset >= MAX_PARTITION_ROWS || fieldId < 0
                    || rangeOffset < 0 || rangeLength <= 0
                    || rangeLength > NativeLanceBlobCodec.MAX_RETAINED_INPUT_BYTES) {
                throw new IllegalArgumentException("Original retained-media cell exceeds its typed selection");
            }
        }
    }

    /** Logical selection only. The caller never chooses a storage path, field ID or fragment. */
    record BlobWindow(String column, long rowId, long offset, int length) {
        public static final int MAX_BYTES = org.pangrova.common.client.dataset.DatasetBlobWindow.MAX_BYTES;

        public BlobWindow {
            if (column == null || column.isBlank() || rowId < 0 || offset < 0
                    || length < 0 || length > MAX_BYTES || offset > Long.MAX_VALUE - length) {
                throw new IllegalArgumentException("Invalid bounded Blob window");
            }
        }
        /** Test the range without performing a payload read or conflating zero-byte with NULL. */
        public boolean fits(long size) {
            return size >= 0 && offset <= size && length <= size - offset;
        }

        /** Shape one joined result after read drain, before converting it to SQL, JSON or Arrow. */
        public JoinedBlobWindow response(String sourceManifestSha256, Optional<BlobPage> result) {
            requireJoined(result);
            return new JoinedBlobWindow(sourceManifestSha256, result);
        }

        /** Validate the joined result only after the original read owner's hold can be released. */
        public void requireJoined(Optional<BlobPage> result) {
            boolean valid = result.map(page -> fits(page.size()) && page.bytes().size() == length)
                    .orElse(offset == 0 && length == 0);
            if (!valid) {
                throw new IllegalArgumentException("Requested range exceeds the selected Blob");
            }
        }
    }

    /**
     * A checked window for response transports. A missing row is a selection failure before this point;
     * a NULL cell has neither extent nor bytes, and an empty cell has an extent of zero.
     */
    final class JoinedBlobWindow {
        private final String sourceManifestSha256;
        private final Optional<BlobPage> page;

        private JoinedBlobWindow(String sourceManifestSha256, Optional<BlobPage> page) {
            if (!Sha256Digests.isSha256Hex(sourceManifestSha256)) {
                throw new IllegalArgumentException("Blob window requires the exact source manifest");
            }
            this.sourceManifestSha256 = sourceManifestSha256;
            this.page = page;
        }

        public String sourceManifestSha256() { return sourceManifestSha256; }
        public boolean isNull() { return page.isEmpty(); }
        public Optional<Long> sizeBytes() { return page.map(BlobPage::size); }
        public Optional<com.google.protobuf.ByteString> bytes() { return page.map(BlobPage::bytes); }
    }

    /** Empty optional denotes SQL NULL. A present zero-byte object has size zero. */
    record BlobPage(long size, com.google.protobuf.ByteString bytes) {
        public BlobPage {
            if (size < 0 || bytes.size() > size || bytes.size() > BlobWindow.MAX_BYTES) {
                throw new IllegalArgumentException("Invalid joined Blob window");
            }
        }
    }

    /** Classify only the already authorized, exact held Dataset source under its original current query owner. */
    default AcceptedSourceClosure.Profile retainedBlobProfile(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity,
            SnapshotPinOwner heldSourceOwner) {
        throw new UnsupportedOperationException("No exact retained Blob profile owner");
    }

    /** Exact direct SQL Query source profile, without a Dataset owner or provider read. */
    default AcceptedSourceClosure.Profile originalRetainedBlobProfile(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("No exact original direct Blob profile owner");
    }

    /** Same original authorized Query uses one typed retained pin and its current signed Worker. */
    default Optional<BlobPage> readOriginalExtentBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("No qualified original typed direct Blob reader");
    }

    /** Same original signed typed Worker, intersected with an independently selected provider Worker. */
    default Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker>
            retainedExtentDeclarationWorker(ConnectorSession session, SourceTableKey key,
                    AcceptedSourceSnapshot snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity,
                    Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker>
                            desired) {
        throw new UnsupportedOperationException("No original typed extent declaration Worker");
    }

    /** Current exact signed typed result role, rechecked on both sides of the existing entered task proof. */
    default void requireCurrentRetainedExtentBlobResult(AcceptedSourceSnapshot snapshot,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker,
            com.google.protobuf.ByteString expectedAcceptanceSha256) {
        throw new UnsupportedOperationException("No current original typed Blob result qualification");
    }

    /** Freeze a typed selected extent under the original signed Worker and same existing Dataset hold. */
    default org.pangrova.protocol.v2.RetainedBlobReadDetail planRetainedExtentBlobResult(ConnectorSession session,
            SourceTableKey key, AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target,
            com.google.protobuf.ByteString datasetManifest, SnapshotPinOwner heldSourceOwner) {
        throw new UnsupportedOperationException("No qualified typed retained Blob result planner");
    }

    /** Read a typed selected extent through the original independently qualified Worker and original query pin. */
    default Optional<BlobPage> readRetainedExtentBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target,
            SnapshotPinOwner heldSourceOwner) {
        throw new UnsupportedOperationException("No qualified typed retained Blob window reader");
    }

    /** Read one authorized window under the active query pin. An absent page means SQL NULL. */
    default Optional<BlobPage> readBlobWindow(ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, BlobWindow window,
            Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker> target) {
        throw new UnsupportedOperationException("No retained Blob reader");
    }

    /** Freeze the same selected S3 cell for direct Worker output without fetching its result payload. */
    default org.pangrova.protocol.v2.RetainedBlobReadDetail planBlobResult(ConnectorSession session,
            SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target,
            com.google.protobuf.ByteString datasetManifest) {
        throw new UnsupportedOperationException("No retained Blob result planner");
    }

    /** Freeze the exact held OSS cell on the independently selected public Flight Worker. */
    default org.pangrova.protocol.v2.RetainedBlobReadDetail planRetainedOssBlobResult(ConnectorSession session,
            SourceTableKey key, AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target,
            com.google.protobuf.ByteString datasetManifest, SnapshotPinOwner heldSourceOwner) {
        throw new UnsupportedOperationException("No qualified retained OSS Blob result planner");
    }

    /** Pin and read the explicitly selected sealed publication through its independently enrolled Worker. */
    default Optional<BlobPage> readOriginalBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("No qualified original Blob window reader");
    }

    /** The authorized public REST caller also pins the independently enrolled execution Worker. */
    default Optional<BlobPage> readPublicOssBlobWindow(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target) {
        throw new UnsupportedOperationException("No qualified public OSS Blob window reader");
    }

    /** Only an already-authorized raw read owner and its original live pin can supply this private input. */
    default OriginalArrowRetainedMediaInput originalRetainedMedia(ConnectorSession session,
            SourceTableKey table, SnapshotPinOwner owner, AcceptedSourceSnapshot source, MediaSelection cell) {
        throw new UnsupportedOperationException("Connector has no qualified retained media input");
    }

    /** Typed same-parent retained media, under the original held source and exact selected payload proof. */
    default OriginalArrowRetainedMediaInput originalRetainedExtentMedia(ConnectorSession session,
            SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot, MediaSelection requested,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("Connector has no qualified original extent retained media owner");
    }

    /** Private current original source, with the independent actual retained read owner. */
    @org.pangrova.common.api.annotation.Internal
    default OriginalArrowRetainedMediaInput originalPinnedOssRetainedMedia(ConnectorSession session,
            SourceTableKey table, SnapshotPinOwner owner, AcceptedSourceSnapshot source, RetainedMediaCell cell,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("Connector has no qualified original OSS held media owner");
    }

    /** The existing authenticated metadata control plans exact SDK requirements, then the same
     * original catalog authority hydrates those selected members. Not a public scan admission. */
    ScanPartitionDetail planPartitionReadReceipts(ConnectorSession session,
            ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot, List<String> physicalProjection,
            ReadPlanningLimits limits);

    /** Worker eligibility only, checked against the exact current signed source and immutable selected role. */
    default boolean supportsOriginalExtentPartitionWorker(DataSplit split,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker desired) {
        return false;
    }

    /** Plan one actual physical split from the already bound ordinary stage.
     * This is the private exact receipt path; it does not select a Worker or
     * activate unqualified production admission. */
    default DataSplit planReadSplit(ConnectorSession session, DataSplit split, PhysicalProjection finalProjection) {
        return planReadSplit(session, split, finalProjection, ReadPlanningLimits.standard());
    }

    /** Hydrates the same original physical scan within a caller-owned metadata reservation. */
    default DataSplit planReadSplit(ConnectorSession session, DataSplit split, PhysicalProjection finalProjection,
            ReadPlanningLimits limits) {
        limits.requireCurrent();
        var projection = finalProjection.requireSplit(split);
        DataSplitProtoCodec.requireStableSplitId(split);
        var partition = split.getFileDetail().getScanPartition();
        var snapshot = SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(), split.getCatalog());
        if (snapshot.manifestSize() > limits.metadataBytes()) {
            throw new IllegalArgumentException("Accepted manifest exceeds its reserved read planning grant");
        }
        var selected = planPartitionReadReceipts(session, partition, snapshot, projection, limits);
        limits.requireCurrent();
        if (!selected.getExactReadReceipts().getPhysicalProjectionList().equals(projection)
                || !selected.toBuilder().clearExactReadReceipts().build().equals(partition)) {
            throw new IllegalArgumentException("Selected receipts differ from the final physical scan");
        }
        return split.toBuilder().setFileDetail(split.getFileDetail().toBuilder().setScanPartition(selected)).build();
    }

    /** The descriptor cursor's exact Worker must also plan the original selected OSS data receipts. */
    default DataSplit planHeldOssReadSplit(ConnectorSession session, SourceTableKey key, SnapshotPinOwner owner,
            DataSplit split, PhysicalProjection projection, ReadPlanningLimits limits,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker) {
        throw new UnsupportedOperationException("The original selected OSS Dataset receipt owner is unavailable");
    }

    /** The private qualification is fixed to one real current Worker incarnation and inventory. */
    /** Same original authenticated process identity for each independently qualified index role. */
    sealed interface QualifiedIndexReadTarget permits ScalarReadTarget, OfficialReadTarget {
        String workerId();
        WorkerExecutionIdentity identity();
        CapabilityInventory inventory();
    }

    record ScalarReadTarget(String workerId, WorkerExecutionIdentity identity, CapabilityInventory inventory,
            NativeScalarIndexReadProfile profile) implements QualifiedIndexReadTarget {
        /** Bind the original, independently qualified single-segment reader. */
        public ScalarReadTarget(String workerId, WorkerExecutionIdentity identity, CapabilityInventory inventory) {
            this(workerId, identity, inventory, NativeScalarIndexReadProfile.SINGLE);
        }

        public ScalarReadTarget {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing scalar Worker");
            Objects.requireNonNull(identity);
            Objects.requireNonNull(inventory);
            Objects.requireNonNull(profile);
            if (identity.getAdmissionDomainId().isBlank() || identity.getIncarnationId().isBlank()
                    || !org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()
                            .equals(inventory.getProtocol())) {
                throw new IllegalArgumentException("Original scalar Worker identity/protocol differs");
            }
        }
    }

    /** The actual previously acquired hold and whole ordinary scan, not a new source selector. */
    record ScalarReadRequest(SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            List<DataSplit> originalSplits, Plan originalPlan, int fieldId,
            NativeScalarIndexReadCodec.OriginalEquality equality, ReadPlanningLimits limits,
            ScalarReadTarget worker) {
        public ScalarReadRequest {
            Objects.requireNonNull(key);
            Objects.requireNonNull(pin);
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(originalPlan);
            Objects.requireNonNull(equality);
            Objects.requireNonNull(limits);
            Objects.requireNonNull(worker);
            originalSplits = List.copyOf(originalSplits);
            if (originalSplits.isEmpty() || originalSplits.size() > NativeScalarIndexReadCodec.MAX_SELECTED_OBJECTS
                    || !worker.profile().accepts(snapshot.datasetUri()) || fieldId < 0) {
                throw new IllegalArgumentException("Original scalar scan lacks its bound source or field");
            }
        }
    }

    /** Optional private optimization only. An absent independent qualified implementation keeps the full scan. */
    default Optional<DataSplit> planScalarRead(ConnectorSession session, ScalarReadRequest original) {
        return Optional.empty();
    }

    record OfficialReadTarget(String workerId, WorkerExecutionIdentity identity, CapabilityInventory inventory)
            implements QualifiedIndexReadTarget {
        public OfficialReadTarget {
            if (workerId == null || workerId.isBlank() || identity == null || inventory == null
                    || identity.getAdmissionDomainId().isBlank() || identity.getIncarnationId().isBlank()
                    || !org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()
                            .equals(inventory.getProtocol())) {
                throw new IllegalArgumentException("Original official ranked Worker identity/protocol differs");
            }
        }
    }

    record OfficialReadRequest(SourceTableKey key, SnapshotPinOwner pin, AcceptedSourceSnapshot snapshot,
            List<DataSplit> originalSplits, Plan originalPlan, ReadPlanningLimits limits,
            OfficialReadTarget worker) {
        public OfficialReadRequest {
            Objects.requireNonNull(key);
            Objects.requireNonNull(pin);
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(originalPlan);
            Objects.requireNonNull(limits);
            Objects.requireNonNull(worker);
            originalSplits = List.copyOf(originalSplits);
            if (originalSplits.isEmpty() || originalSplits.size() > NativeOfficialIndexReadCodec.MAX_SELECTED_OBJECTS) {
                throw new IllegalArgumentException("Original official ranked read lacks its complete bound source");
            }
            NativeOfficialIndexReadCodec.inspect(originalPlan);
        }
    }

    /** A semantic ranked query is not an optional ordinary scan optimization. */
    default DataSplit planOfficialRead(ConnectorSession session, OfficialReadRequest original) {
        throw new UnsupportedOperationException("Original official ranked read is not qualified");
    }

    Hydrated hydrateReadReceipts(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            Requirements requirements);
}
