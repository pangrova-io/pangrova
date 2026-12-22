package org.pangrova.connector.paimon;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.types.RowKind;
import org.pangrova.batch.api.page.NativePage;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.write.PaimonRowConverter;
import org.pangrova.batch.codec.ConnectorBinaryPageCodec;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Private original-inventory Worker SDK PageSink. No mutable Paimon catalog, data rename or public route. */
@Internal
public final class PaimonIssuedPageSink implements ColumnarPageSink,
        org.pangrova.connector.api.data.MutationPageSink {
    @Internal
    public static final class Permit {
        private final PaimonIssuedWrite allocation;
        private final AtomicBoolean opened = new AtomicBoolean();

        public Permit(PaimonIssuedWrite allocation) { this.allocation = Objects.requireNonNull(allocation); }

        private PaimonIssuedWrite claim() {
            if (!opened.compareAndSet(false, true)) {
                throw new IllegalStateException("Original issued Paimon sink already opened");
            }
            return allocation;
        }
    }

    private record FixedOutput(OriginalSdkWriteAdmission.PaimonFixed admission, PaimonTaskReadAccess authority,
            PaimonAppendOutputSlots slots) {
        FixedOutput {
            Objects.requireNonNull(authority);
            if (!admission.allocation().equals(slots.fixedOutputs())) {
                throw new IllegalArgumentException("Paimon fixed sink targets differ from original task");
            }
        }
    }

    private record FixedSession(FixedOutput output, PaimonFixedAppendDraftSession draft) {}

    private final FixedSession fixed;
    private final PaimonIssuedWrite allocation;
    private final ObjectLocation location;
    private final ObjectStoreAccessorProvider owner;
    private final PaimonIssuedDraft draft;
    private final BatchTableWrite writer;
    private final PaimonRowConverter converter;
    private final List<String> columns;
    private long rows;
    private byte[] finished;
    private boolean stopped;
    private boolean writerClosed;
    private boolean draftClosed;
    private boolean closed;

    /** Pure original NETWORK issuance, using its exact authorized root, parent and serialized handle. */
    public static PaimonIssuedWrite allocate(TaskRequest request, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication.Root root, UUID parentRevision, PaimonOutputTableHandle handle) {
        var write = request.getExecutionOptions().getWrite();
        requireHandle(root, handle);
        var selected = handle.authoritativeAppend().orElseThrow();
        if (!selected.root().equals(root) || !selected.revision().equals(parentRevision)) {
            throw new IllegalArgumentException("Paimon original Worker allocation differs from selected parent");
        }
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !write.getOutputBinding().hasConnector()
                || !handle.writeMode().equals(write.getWriteMode())
                || write.getFileFormat() != FileFormat.FILE_FORMAT_PARQUET
                || write.getPartitionSpecCount() != 0 || request.hasCopySourceStagingCommandSha256()
                || !write.getTargetTable().equals(
                        root.deployment().catalog() + "." + root.schema() + "." + root.table())
                || !root.tenant().equals(request.getSecurity().getTenantId())
                || !root.deployment().equals(declaration.deployment()) || !"paimon".equals(declaration.provider())) {
            throw new IllegalArgumentException("Expected original ordinary unpartitioned Paimon NETWORK append");
        }
        var encoded = requireNetworkHandle(write.getOutputBinding().getConnector(), declaration, root, handle);
        return new PaimonIssuedWrite(CanonicalTaskAdmissionSeals.create(request), root, parentRevision,
                handle.baseSnapshotId(),
                HexFormat.of().formatHex(encoded.getPayloadChecksum().getDigest().toByteArray()),
                handle.stagedFileNames().dataPrefix());
    }

    private static org.pangrova.protocol.v2.SerializedConnectorOutputHandle requireNetworkHandle(
            org.pangrova.protocol.v2.ConnectorWriteBinding connector, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication.Root root, PaimonOutputTableHandle handle) {
        var catalog = connector.getCatalog();
        if (!root.deployment().catalog().equals(catalog.getCatalogName())
                || !root.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                || root.deployment().revision() != catalog.getCatalogRevision()
                || !"paimon".equals(catalog.getConnectorProvider())
                || !CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), declaration)) {
            throw new IllegalArgumentException("Paimon original NETWORK deployment differs");
        }
        var encoded = connector.getOutputHandle();
        var codec = new PaimonOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        if (!codec.typeUrl().equals(encoded.getTypeUrl()) || codec.codecVersion() != encoded.getCodecVersion()
                || !Arrays.equals(payload, encoded.getPayload().toByteArray())
                || !ProtocolChecksums.sha256(payload).equals(encoded.getPayloadChecksum())
                || !codec.writeColumnNames(handle).equals(encoded.getWriteColumnNamesList())) {
            throw new IllegalArgumentException("Paimon original NETWORK handle differs");
        }
        return encoded;
    }

    private static void requireHandle(PaimonRetainedPublication.Root root, PaimonOutputTableHandle handle) {
        var schema = TableSchema.fromJson(handle.authoritativeAppend().orElseThrow().seed().json());
        if (!List.of("INSERT", "DELETE", "MERGE").contains(handle.writeMode())
                || (!"INSERT".equals(handle.writeMode()) && (handle.primaryKeys().isEmpty()
                        || handle.baseSnapshotId() <= 0 || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(schema)))
                || !schema.primaryKeys().equals(handle.primaryKeys())
                || (!handle.primaryKeys().isEmpty() && !PaimonFixedPrimaryKeyWriteEffect.supportsIssuedInsert(schema))
                || !handle.partitionKeys().isEmpty()
                || handle.nativePhysicalWriteAllocation().isPresent() || !handle.overwritePartition().isEmpty()
                || !root.schema().equals(handle.schemaName()) || !root.table().equals(handle.tableName())
                || !root.tableUuid().toString().equals(handle.tableUuid())
                || !root.scope().tableRoot().equals(handle.tableLocation())
                || !Sha256Digests.equalSha256(root.schemaFingerprint(), handle.schemaFingerprint())) {
            throw new IllegalArgumentException("Paimon original Worker handle differs from its exact table");
        }
    }

    /**
     * Host supplies the original immutable SDK schema and accepted parent under a retained authority,
     * not a current mutable SDK table. Each supplied provider is a dedicated owner.
     */
    public static PaimonIssuedPageSink open(Permit permit, PaimonOutputTableHandle handle, PaimonInitialSchema seed,
            Optional<PaimonAcceptedRequest> parent, Iterator<CatalogObjectMembership.Receipt> parentMembers,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, Path spool, long limit)
            throws Exception {
        return openOriginal(permit.claim(), null, handle, seed, parent, parentMembers, location, stores, spool, limit);
    }

    static PaimonIssuedPageSink openFixed(Permit permit, OriginalSdkWriteAdmission.PaimonFixed admission,
            PaimonTaskReadAccess authority, PaimonOutputTableHandle handle, Optional<PaimonAcceptedRequest> parent,
            Iterator<CatalogObjectMembership.Receipt> parentMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, long limit) throws Exception {
        var original = permit.claim();
        var seed = admission.selection().seed();
        var slots = PaimonAppendOutputSlots.fixed(original, seed, admission.allocation().slotsPerBucket(),
                handle.writeMode());
        var fixed = new FixedOutput(admission, authority, slots);
        admission.requireOriginal(authority);
        return openOriginal(original, fixed, handle, seed, parent, parentMembers, location, stores, spool, limit);
    }

    private static PaimonIssuedPageSink openOriginal(PaimonIssuedWrite allocation, FixedOutput fixed,
            PaimonOutputTableHandle handle, PaimonInitialSchema seed, Optional<PaimonAcceptedRequest> parent,
            Iterator<CatalogObjectMembership.Receipt> parentMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, long limit) throws Exception {
        requireHandle(allocation.root(), handle);
        if (!Sha256Digests.equalSha256(allocation.outputHandleSha256(),
                Sha256Digests.sha256Hex(new PaimonOutputHandleCodec().serialize(handle)))
                || allocation.baseSnapshot() != handle.baseSnapshotId()
                || !allocation.dataPrefix().equals(handle.stagedFileNames().dataPrefix())) {
            throw new IllegalArgumentException("Paimon original Worker output handle differs from issuance");
        }
        requireOriginalInput(allocation, handle, seed, parent);
        PaimonCatalogAppendSession.requireRetainedRoute(allocation.scope(), location);
        var schema = requireSeed(allocation, handle, seed, fixed != null);
        var converter = new PaimonRowConverter(schema.logicalRowType());
        var columns = List.copyOf(schema.fieldNames());
        long snapshot = allocation.baseSnapshot() < 0 ? 0 : allocation.baseSnapshot();
        var head = PaimonCatalogAppendSession.head(allocation.root(), allocation.parentRevision(), snapshot);
        var selected = PaimonOriginalAppendParent.from(head, allocation.root(), seed.fingerprint(), parent);
        var owner = Objects.requireNonNull(stores.get());
        PaimonSharedObjectFileIO historical = null;
        PaimonIssuedDraft draft = null;
        Optional<PaimonFixedAppendDraftSession.VerifiedParent> verifiedParent = Optional.empty();
        java.util.Set<String> admitted = java.util.Set.of();
        try {
            requireProvider(allocation, location, owner,
                    fixed == null ? allocation.uri() : fixed.slots().requireSlot(0, 0).uri());
            if (snapshot > 0) {
                var inventory = PaimonCatalogAppendSession.retained(allocation.scope(), location, parentMembers);
                admitted = inventory.members().keySet();
                var reader = Objects.requireNonNull(stores.get());
                if (reader == owner) {
                    throw new IllegalArgumentException("Paimon Worker parent and output require independent owners");
                }
                try {
                    historical = PaimonSharedObjectFileIO.published(allocation.scope().tableRoot(), location,
                            reader, inventory, selected);
                } catch (IOException | RuntimeException | Error failure) {
                    ResourceCloser.closeOnFailure(failure, reader);
                    throw failure;
                }
                var original = parent.orElseThrow().accepted().root();
                var proven = PaimonRetainedSchema.open(head, original.schemaFingerprint(),
                        selected.load().orElseThrow(), historical, PaimonManifestClosure.Budget.maximum());
                if (allocation.root().followsOriginal(original)) {
                    if (fixed == null || fixed.slots().primaryKeyDelete() || fixed.slots().primaryKeyMerge()) {
                        throw new IllegalArgumentException("Expected original fixed INSERT after ADD COLUMN");
                    }
                    PaimonPublishedAddition.require(head.tableRoot(), proven.schema(), schema);
                } else if (!seed.json().equals(org.apache.paimon.utils.JsonSerdeUtil.toJson(proven.schema()))) {
                    throw new IllegalArgumentException(
                            "Paimon Worker original parent schema differs from enrolled seed");
                }
                verifiedParent = verifyParentClosure(parent.orElseThrow(),
                        new PaimonCatalogAppendSession.AcceptedInput(head, selected, historical), proven, schema);
            } else if (parentMembers.hasNext()) {
                throw new IllegalArgumentException("Paimon empty original parent has unexpected members");
            }
            var slots = fixed == null ? PaimonAppendOutputSlots.single(allocation) : fixed.slots();
            draft = new PaimonIssuedDraft(slots, seed, historical, admitted, spool,
                    Math.min(limit, PaimonSharedObjectFileIO.MAX_METADATA_BYTES), limit);
            historical = null; // draft owns the dedicated read provider.
            if (fixed != null) {
                var session = PaimonFixedAppendDraftSession.open(slots, seed, draft, selected, verifiedParent);
                return new PaimonIssuedPageSink(allocation, location, owner, draft, session.writer(),
                        converter, columns, new FixedSession(fixed, session));
            }
            var table = FileStoreTableFactory.create(draft,
                    new org.apache.paimon.fs.Path(allocation.scope().tableRoot()), schema,
                    PaimonCatalogAppendSession.environment(selected, null));
            var writer = table.newBatchWriteBuilder().newWrite();
            return new PaimonIssuedPageSink(allocation, location, owner, draft, writer, converter, columns, null);
        } catch (Exception | Error failure) {
            if (draft != null) ResourceCloser.closeOnFailure(failure, draft);
            if (historical != null) ResourceCloser.closeOnFailure(failure, historical);
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    private static Optional<PaimonFixedAppendDraftSession.VerifiedParent> verifyParentClosure(
            PaimonAcceptedRequest parent, PaimonCatalogAppendSession.AcceptedInput input,
            PaimonRetainedSchema.Bound proven, TableSchema schema) throws IOException {
        var original = input.loader().load().orElseThrow();
        if (schema.primaryKeys().isEmpty()) {
            PaimonCatalogAppendSession.requireAcceptedClosure(parent, input, original, proven);
            return Optional.empty();
        }
        return Optional.of(PaimonFixedAppendDraftSession.verifyParent(parent, input, original, proven));
    }

    private static void requireProvider(PaimonIssuedWrite allocation, ObjectLocation location,
            ObjectStoreAccessorProvider owner, String firstIssuedUri) {
        var storage = owner.accessor(location.profile());
        String relative = firstIssuedUri.substring(allocation.scope().tableRoot().length() + 1);
        if (owner.storageType() != allocation.provider() || storage.storageType() != allocation.provider()
                || !storage.supportsExactVersionReads()
                || !storage.supportsReservedPut(location)
                || !location.exactTarget(relative, 0).equals(
                        storage.requireReservedPutTarget(location, relative, 0))) {
            throw new IllegalArgumentException("Paimon Worker requires its qualified exact provider route");
        }
    }

    private static void requireOriginalInput(PaimonIssuedWrite allocation, PaimonOutputTableHandle handle,
            PaimonInitialSchema seed, Optional<PaimonAcceptedRequest> parent) {
        var original = handle.authoritativeAppend().orElseThrow();
        if (!original.root().equals(allocation.root()) || !original.revision().equals(allocation.parentRevision())
                || !original.seed().equals(seed)
                || !original.parent().equals(parent.map(PaimonAcceptedRequest::accepted))) {
            throw new IllegalArgumentException("Paimon Worker input differs from its original sealed selection");
        }
    }

    private static TableSchema requireSeed(PaimonIssuedWrite allocation, PaimonOutputTableHandle handle,
            PaimonInitialSchema seed, boolean fixed) {
        var schema = TableSchema.fromJson(seed.json());
        PaimonCatalogAppendSession.requireSchema(schema, allocation.root());
        var expectedSchemaPath = new org.apache.paimon.schema.FileSystemSchemaManager(null,
                new org.apache.paimon.fs.Path(allocation.scope().tableRoot()), "main").toSchemaPath(schema.id());
        if (!seed.objectUri().equals(expectedSchemaPath.toString())
                || !schema.primaryKeys().equals(handle.primaryKeys())
                || (!schema.primaryKeys().isEmpty()
                        && (!fixed || !PaimonFixedPrimaryKeyWriteEffect.supportsIssuedInsert(schema)))
                || !schema.partitionKeys().isEmpty()
                || (!fixed && !"-1".equals(schema.options().get("bucket")))
                || !"parquet".equals(schema.options().get("file.format"))
                || !seed.json().equals(org.apache.paimon.utils.JsonSerdeUtil.toJson(schema))
                || !handle.rowTypeJson().equals(
                        org.apache.paimon.utils.JsonSerdeUtil.toFlatJson(schema.logicalRowType()))) {
            throw new IllegalArgumentException("Paimon Worker draft requires exact ordinary SDK schema");
        }
        return schema;
    }

    private PaimonIssuedPageSink(PaimonIssuedWrite allocation, ObjectLocation location,
            ObjectStoreAccessorProvider owner, PaimonIssuedDraft draft, BatchTableWrite writer,
            PaimonRowConverter converter, List<String> columns, FixedSession fixed) {
        this.fixed = fixed;
        this.allocation = allocation;
        this.location = location;
        this.owner = owner;
        this.draft = draft;
        this.writer = writer;
        this.converter = converter;
        this.columns = columns;
    }

    private void requireOpen() {
        if (stopped || closed) throw new IllegalStateException("Paimon original Worker writer has stopped");
    }

    private RowKind inputKind() {
        return fixed != null && fixed.output().slots().primaryKeyDelete() ? RowKind.DELETE : RowKind.INSERT;
    }

    private void write(InternalRow row) throws Exception {
        if (fixed == null) writer.write(row);
        else fixed.draft().write(writer, row);
        rows = Math.addExact(rows, 1);
    }

    @Override public synchronized void appendPage(Page page) {
        requireOpen();
        requireOrdinaryRows();
        try {
            for (var row : page.rows()) {
                if (!java.util.Set.copyOf(columns).equals(row.columnNames())) {
                    throw new IllegalArgumentException("Paimon Worker input differs from the original declaration");
                }
                var converted = converter.convert(row);
                converted.setRowKind(inputKind());
                write(converted);
            }
        } catch (Exception failure) {
            stopped = true;
            throw new IllegalStateException("Paimon original Worker row append failed", failure);
        }
    }

    @Override public synchronized void appendNativePage(NativePage page) {
        appendPage(ConnectorBinaryPageCodec.toPage(page));
    }

    @Override public synchronized void appendColumnarBatch(ReadableBatch batch) {
        requireOpen();
        requireOrdinaryRows();
        if (!columns.equals(batch.columns())) {
            stopped = true;
            throw new IllegalArgumentException("Paimon Worker columnar schema differs");
        }
        try {
            int[] ordinals = converter.columnOrdinals(batch.columns());
            for (int row = 0; row < batch.rowCount(); row++) {
                write(converter.convertColumnarRow(batch, row, ordinals, inputKind()));
            }
        } catch (Exception failure) {
            stopped = true;
            throw new IllegalStateException("Paimon original Worker columnar append failed", failure);
        }
    }

    private void requireOrdinaryRows() {
        if (fixed != null && fixed.output().slots().primaryKeyMerge()) {
            throw new IllegalArgumentException("Original Paimon MERGE requires distinct typed actions");
        }
    }

    @Override public synchronized void appendMutationBatch(ReadableBatch batch,
            java.util.function.IntFunction<org.pangrova.connector.api.enums.RowMutationAction> actions) {
        requireOpen();
        if (fixed == null || !fixed.output().slots().primaryKeyMerge() || !columns.equals(batch.columns())) {
            stopped = true;
            throw new IllegalArgumentException("Original Paimon mutation batch differs from its exact task");
        }
        int[] ordinals = java.util.stream.IntStream.range(0, columns.size()).toArray();
        try {
            for (int row = 0; row < batch.rowCount(); row++) {
                RowKind kind = switch (actions.apply(row)) {
                    case INSERT -> RowKind.INSERT;
                    case UPDATE_AFTER -> RowKind.UPDATE_AFTER;
                    case DELETE -> RowKind.DELETE;
                };
                write(converter.convertColumnarRow(batch, row, ordinals, kind));
            }
        } catch (Exception failure) {
            stopped = true;
            throw new IllegalStateException("Paimon original SQL mutation batch failed", failure);
        }
    }

    @Override public synchronized byte[] finishWithMetadata() {
        if (finished != null) return finished.clone();
        requireOpen();
        stopped = true;
        try {
            if (rows == 0) {
                closeWriter();
                if (!draft.completedSlots().isEmpty()) {
                    throw new IOException("Zero-row original Paimon write authored unexpected physical output");
                }
                if (fixed != null) {
                    var output = fixed.output();
                    output.admission().requireOriginal(output.authority());
                    if (output.slots().primaryKeyDelete() || output.slots().primaryKeyMerge()) {
                        finished = PaimonFixedWorkerWriteReceipt.issued(output.admission().allocation(),
                                List.of()).encode();
                    } else {
                        finished = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.issued(
                                output.admission().allocation()).encode();
                    }
                } else {
                    finished = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.issued(allocation).encode();
                }
                return finished.clone();
            }
            var messages = writer.prepareCommit();
            closeWriter();
            if (fixed != null) {
                var output = fixed.output();
                finished = new PaimonFixedAppendSubmission(output.admission(), fixed.draft().reconcile(messages))
                        .submit(output.authority(), location, owner);
                return finished.clone();
            }
            var local = draft.completed();
            String relative = allocation.uri().substring(allocation.scope().tableRoot().length() + 1);
            byte[] message = PaimonIssuedMessage.rename(messages, local, new org.apache.paimon.fs.Path(
                    allocation.uri()).getName(), rows, allocation.root().schemaId(),
                    Math.max(0, allocation.baseSnapshot()));
            var storage = owner.accessor(location.profile());
            if (!location.exactTarget(relative, local.bytes()).equals(
                    storage.requireReservedPutTarget(location, relative, local.bytes()))) {
                throw new IOException("Paimon Worker target differs from its exact reserved provider route");
            }
            try (var input = local.open()) {
                var revision = storage.putReservedRevision(location, relative, input, local.bytes(),
                        "application/octet-stream");
                if (!relative.equals(location.requireRevisionPath(allocation.provider(), revision))
                        || revision.sizeBytes() != local.bytes()) {
                    throw new IOException("Paimon Worker originating acknowledgement differs from authored bytes");
                }
                var receipt = PaimonWorkerWriteReceipt.issued(allocation,
                        new CatalogObjectMembership.ExactReceipt(allocation.uri(), revision, local.sha256()), message);
                finished = receipt.encode();
            }
            return finished.clone();
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon original Worker submission is unconfirmed", failure);
        } catch (Exception failure) {
            throw new IllegalStateException("Paimon original Worker finish failed", failure);
        }
    }

    private void closeWriter() throws Exception {
        if (!writerClosed) {
            writer.close();
            writerClosed = true;
        }
    }

    @Override public synchronized void abort() { close(); }

    @Override public synchronized void close() {
        stopped = true;
        if (closed) return;
        try {
            closeWriter();
            if (!draftClosed) {
                draft.close();
                draftClosed = true;
            }
            owner.close();
            closed = true;
        } catch (Exception failure) {
            throw new IllegalStateException("Paimon original Worker cannot retire before its writer drains", failure);
        }
    }
}
