package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.apache.paimon.Snapshot;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotLoader;
import org.apache.paimon.utils.SnapshotManager;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.io.NotSerializableException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.net.URI;
import java.util.Objects;
import java.util.Iterator;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import org.pangrova.connector.paimon.enums.IssuedMode;

/**
 * Private coordinator assembly for the qualified append subset; not a client route or a general SDK table.
 * All supplied authority callbacks must already be bound to the authenticated execution or retained reader.
 */
@Internal
public final class PaimonCatalogAppendSession {
    private static final int RETAINED_MEMBER_CACHE_OBJECTS = 512;
    private static final long RETAINED_MEMBER_CACHE_BYTES = 512L * 1024;

    private PaimonCatalogAppendSession() {}

    /** Separate per-file, aggregate disk, manifest byte, record and identity budgets. */
    public record Limits(long fileBytes, long spoolBytes, long metadataBytes, int metadataOpens, int records,
            int uniqueObjects, long identityBytes) {
        public Limits {
            if (fileBytes <= 0 || fileBytes > PaimonSharedObjectFileIO.MAX_METADATA_BYTES
                    || spoolBytes < fileBytes || spoolBytes > PaimonWriteStage.MAX_SPOOL_BYTES) {
                throw new IllegalArgumentException("Invalid Paimon SDK draft limits");
            }
        }

        PaimonManifestClosure.Budget closure() {
            return new PaimonManifestClosure.Budget(metadataBytes, metadataOpens, records, uniqueObjects,
                    identityBytes);
        }
    }

    /** Create new physical SDK objects only for the original pending plan; consume the supplied rows incrementally. */
    public static void append(PaimonStagedObject.Plan plan, TableSchema schema, Iterator<InternalRow> rows,
            PaimonAppendAuthority authority, ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
            java.nio.file.Path drafts, Limits limits, Supplier<SnapshotCommit> endpoint) throws Exception {
        Objects.requireNonNull(rows);
        execute(plan, schema, authority, location, stores, drafts, limits, endpoint, IssuedMode.ROWS,
                (table, publish, issued) -> {
                    try (var writer = PaimonFixedAppendDraftSession.writer(
                            table, plan.fingerprint(), plan.parentSnapshot())) {
                        while (rows.hasNext()) writer.write(rows.next());
                        publish.commit(writer.prepareCommit());
                    }
                });
    }

    /** Adopt elected original ACKs and commit the SDK-authored messages; never re-encode Worker rows. */
    public static void appendIssued(PaimonStagedObject.Plan plan, TableSchema schema, PaimonAppendAuthority authority,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, java.nio.file.Path drafts,
            Limits limits, Supplier<SnapshotCommit> endpoint) throws Exception {
        execute(plan, schema, authority, location, stores, drafts, limits, endpoint, IssuedMode.SINGLE,
                (table, publish, messages) -> publish.commit(messages));
    }

    /** Private candidate for the exact original fixed-output set; no public capability is installed. */
    static void appendIssuedFixed(PaimonStagedObject.Plan plan, TableSchema schema, PaimonAppendAuthority authority,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, java.nio.file.Path drafts,
            Limits limits, Supplier<SnapshotCommit> endpoint) throws Exception {
        execute(plan, schema, authority, location, stores, drafts, limits, endpoint, IssuedMode.FIXED,
                (table, publish, messages) -> publish.commit(messages));
    }

    @FunctionalInterface
    private interface AppendOperation {
        void run(org.apache.paimon.table.FileStoreTable table,
                org.apache.paimon.table.sink.BatchTableCommit publish,
                java.util.List<org.apache.paimon.table.sink.CommitMessage> issued) throws Exception;
    }

    private static void execute(PaimonStagedObject.Plan plan, TableSchema schema, PaimonAppendAuthority authority,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, java.nio.file.Path drafts,
            Limits limits, Supplier<SnapshotCommit> endpoint, IssuedMode issued, AppendOperation operation)
            throws Exception {
        Objects.requireNonNull(authority);
        Objects.requireNonNull(stores);
        Objects.requireNonNull(drafts);
        Objects.requireNonNull(endpoint);
        requireRetainedRoute(plan.root().scope(), location);
        var closureBudget = limits.closure();
        var head = head(plan.root(), plan.parentRevision(), plan.parentSnapshot());
        requireSchema(schema, plan.root());
        if (authority.preparations().restore().isPresent()) {
            throw new IllegalStateException("Paimon already has a sealed prepare; replay it instead of writing again");
        }
        if (issued == IssuedMode.ROWS) authority.reservations().requireUnissuedRows(plan);
        // Original physical ACKs are retained under the same durable owner before opening any provider.
        // A later read or verification failure leaves these observations held, not falsely published.
        java.util.List<PaimonAppendAuthority.IssuedObject> original = issued
                == IssuedMode.SINGLE ? authority.reservations().adoptOriginalWorkers(plan) : java.util.List.of();
        var fixed = issued == IssuedMode.FIXED ? authority.reservations().adoptOriginalFixedWorkers(plan)
                : java.util.List.<PaimonAppendAuthority.IssuedFixedBatch>of();
        var accepted = authority.parent().load(plan);
        var parent = PaimonOriginalAppendParent.from(head, plan.root(), plan.root().schemaFingerprint(), accepted);
        var prior = accepted.map(proof -> retained(plan.root().scope(), location,
                authority.parent().members(plan, proof.accepted()).iterator()));
        // A field-identical caller schema can still carry different runtime options. For a nonempty parent
        // the authenticated original schema object is authoritative for both decoding and new writes.
        var source = accepted.map(value -> value.accepted().root()).orElse(plan.root());
        TableSchema existing = prior.isEmpty() ? schema : originalSchema(head, source, parent,
                prior.orElseThrow(), location, stores, closureBudget);
        boolean adding = plan.root().followsOriginal(source);
        if (adding) {
            if (issued != IssuedMode.FIXED) throw new IllegalArgumentException("Expected fixed Paimon INSERT");
            PaimonPublishedAddition.require(head.tableRoot(), existing, schema);
        }
        TableSchema decoder = adding ? schema : existing;
        var commitPlan = new PaimonPreparedAppendCommit.Plan(head, parent.snapshotUuid(),
                plan.root().schemaFingerprint(), plan.fingerprint(), closureBudget, parent.compactionHistory());
        try (var io = owned(stores, owner -> PaimonSharedObjectFileIO.staging(plan, parent, prior,
                authority.reservations(), location, owner, drafts, limits.fileBytes(), limits.spoolBytes()))) {
            try (var commit = new PaimonPreparedAppendCommit(commitPlan,
                    sdk -> owned(stores, provider -> PaimonSharedObjectFileIO.retained(head.tableRoot(), location,
                            provider, io.freezeStagedMembers())), authority.preparations(), endpoint.get())) {
                var messages = new java.util.ArrayList<org.apache.paimon.table.sink.CommitMessage>();
                if (issued == IssuedMode.SINGLE) {
                    for (var worker : original) {
                        messages.add(PaimonIssuedMessage.decode(worker.receipt(), plan.root().schemaId(),
                                plan.parentSnapshot()));
                    }
                    for (var worker : original) io.admitVerified(worker.slot(), worker.receipt().object());
                } else if (issued == IssuedMode.FIXED) {
                    if (adding) seedOriginalSchema(io, decoder, head);
                    admitFixed(plan, decoder, fixed, io, messages, parent, limits.fileBytes());
                }
                if (head.snapshotId() == 0 && issued != IssuedMode.FIXED) {
                    seedOriginalSchema(io, decoder, head);
                }
                // The official SDK may retry both false CAS and callback exceptions. The original
                // journal alone owns replay; an SDK rebase would create another candidate.
                // The runtime copy never changes the retained schema bytes or ordinary connector options.
                var table = FileStoreTableFactory.create(io, new Path(head.tableRoot()), decoder,
                        environment(parent, commit)).copyWithoutTimeTravel(
                                java.util.Map.of(CoreOptions.COMMIT_MAX_RETRIES.key(), "0"));
                if (table.coreOptions().commitMaxRetries() != 0) {
                    throw new IllegalStateException("Paimon SDK exact-parent writer must not retry commits");
                }
                try (var publish = table.newCommit(plan.fingerprint())) {
                    publish.withOperation(Snapshot.Operation.WRITE);
                    operation.run(table, publish, java.util.List.copyOf(messages));
                }
            }
        }
    }

    /** A lost commit response retries the exact sealed wire only, with no physical storage input or new SDK write. */
    public static boolean retry(PaimonStagedObject.Plan plan, Optional<PaimonAcceptedRequest> accepted,
            PaimonAppendAuthority.Preparations authority, Limits limits, Supplier<SnapshotCommit> endpoint)
            throws Exception {
        var head = head(plan.root(), plan.parentRevision(), plan.parentSnapshot());
        var original = PaimonOriginalAppendParent.from(head, plan.root(), plan.root().schemaFingerprint(), accepted);
        var frozen = new PaimonPreparedAppendCommit.Plan(head, original.snapshotUuid(),
                plan.root().schemaFingerprint(), plan.fingerprint(), limits.closure(), original.compactionHistory());
        try (var commit = new PaimonPreparedAppendCommit(frozen, sdk -> {
            throw new IOException("Paimon replay has no new staging permission");
        }, authority, endpoint.get())) {
            return commit.retryPrepared();
        }
    }

    /**
     * Read an already authorized accepted snapshot incrementally. The host must retain its read owner until
     * completion and consumers must copy values they retain. A failed read may have delivered a prefix; only
     * successful return proves the complete row count, not physical expiry permission or public read admission.
     */
    public static void read(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            TableSchema schema, ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
            Consumer<InternalRow> consumer) throws Exception {
        Objects.requireNonNull(members);
        Objects.requireNonNull(consumer);
        var proof = accepted.accepted();
        var root = proof.root();
        requireSchema(schema, root);
        try (var selected = openAccepted(accepted, members, location, stores)) {
            Snapshot snapshot = selected.loader().load().orElseThrow();
            var raw = PaimonRetainedSchema.open(selected.head(), root.schemaFingerprint(),
                    snapshot, selected.io(), PaimonManifestClosure.Budget.maximum());
            // Before exposing a row, prove the complete accepted closure, including each exact data revision.
            requireAcceptedClosure(accepted, selected, snapshot, raw);
            long expected = snapshot.totalRecordCount();
            if (expected < 0) throw new IOException("Invalid accepted Paimon snapshot row count");
            var table = FileStoreTableFactory.create(selected.io(), new Path(root.scope().tableRoot()), raw.schema(),
                    environment(selected.loader(), null));
            var builder = table.newReadBuilder();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                readExactRows(rows, expected, consumer);
            }
        }
    }

    static PaimonSnapshotCommitPolicy.FixedKeyVerified requireAcceptedFixedClosure(PaimonAcceptedRequest accepted,
            AcceptedInput selected, Snapshot snapshot, PaimonRetainedSchema.Bound bound, Runnable checkpoint)
            throws IOException {
        var verified = PaimonSnapshotCommitPolicy.fixedPrimaryKeyReadMembership(
                selected.head(), snapshot, bound, selected.io(), checkpoint);
        checkpoint.run();
        if (!verified.sealed().membership().matches(accepted.accepted())) {
            throw new IOException("Paimon fixed primary-key read differs from its accepted manifest closure");
        }
        return verified;
    }

    /** Reuse the same admitted closure for ordinary rows and manifest-derived metadata. */
    static PaimonSnapshotCommitPolicy.VerifiedSelection requireAcceptedClosure(PaimonAcceptedRequest accepted,
            AcceptedInput selected, Snapshot snapshot, PaimonRetainedSchema.Bound bound) throws IOException {
        return requireAcceptedClosure(accepted, selected, snapshot, bound, () -> {});
    }

    static PaimonSnapshotCommitPolicy.VerifiedSelection requireAcceptedClosure(PaimonAcceptedRequest accepted,
            AcceptedInput selected, Snapshot snapshot, PaimonRetainedSchema.Bound bound, Runnable checkpoint)
            throws IOException {
        var verified = switch (accepted.kind()) {
            case APPEND -> PaimonSnapshotCommitPolicy.appendSelection(
                    selected.head(), snapshot, bound, selected.io(), selected.loader().compactionHistory(), checkpoint);
            case COMPACT -> PaimonSnapshotCommitPolicy.compactionSelection(
                    selected.head(), snapshot, bound, selected.io(), checkpoint);
        };
        checkpoint.run();
        if (!verified.membership().matches(accepted.accepted())) {
            throw new IOException("Paimon read differs from the accepted manifest closure");
        }
        return verified;
    }

    /** Exact complete consumption without buffering rows or delivering any unexpected extra row. */
    static void readExactRows(Iterator<InternalRow> rows, long expected, Consumer<InternalRow> consumer)
            throws IOException {
        if (expected < 0) throw new IOException("Invalid accepted Paimon snapshot row count");
        long remaining = expected;
        while (rows.hasNext()) {
            if (remaining == 0) throw new IOException("Paimon row stream exceeds accepted snapshot count");
            consumer.accept(rows.next());
            remaining--;
        }
        if (remaining != 0) throw new IOException("Paimon row stream ended before accepted snapshot count");
    }

    private static void admitFixed(PaimonStagedObject.Plan plan, TableSchema decoder,
            java.util.List<PaimonAppendAuthority.IssuedFixedBatch> fixed, PaimonSharedObjectFileIO io,
            java.util.List<org.apache.paimon.table.sink.CommitMessage> messages,
            PaimonOriginalAppendParent parent, long logicalRowLimit) throws IOException {
        var options = new CoreOptions(org.apache.paimon.options.Options.fromMap(decoder.options()));
        String seed = Sha256Digests.sha256Hex(JsonSerdeUtil.toJson(decoder));
        boolean primaryKey = !decoder.primaryKeys().isEmpty();
        requireFixedSchema(decoder, options, primaryKey, fixed.size());
        var mode = fixed.get(0).receipt().mode();
        if (primaryKey == (mode == PaimonFixedWriteMode.APPEND)
                || ((mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                        || mode == PaimonFixedWriteMode.PRIMARY_KEY_MERGE)
                        && (plan.parentSnapshot() <= 0 || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(decoder)))) {
            throw new IllegalArgumentException("Fixed Paimon mutation mode differs from original SDK schema");
        }
        for (var worker : fixed) {
            if (!seed.equals(worker.receipt().seedSha256()) || worker.receipt().mode() != mode) {
                throw new IllegalArgumentException("Fixed Paimon publication differs from original SDK seed");
            }
            for (var bucket : worker.receipt().results()) {
                messages.add(PaimonFixedAppendMessages.decode(bucket, options.bucket(),
                        plan.root().schemaId(), plan.parentSnapshot(), plan.root().scope().tableRoot(),
                        mode));
            }
        }
        for (var worker : fixed) {
            var receipts = worker.receipt().results().stream().flatMap(bucket -> bucket.outputs().stream()).toList();
            for (int i = 0; i < receipts.size(); i++) {
                io.admitVerified(worker.objects().get(i), receipts.get(i).object());
            }
        }
        if (plan.parentSnapshot() == 0) {
            seedOriginalSchema(io, decoder, head(plan.root(), plan.parentRevision(), 0));
        }
        if (primaryKey) verifyPrimaryKeyEffects(plan, decoder, fixed.get(0), io, messages, parent, logicalRowLimit);
    }

    private static void requireFixedSchema(TableSchema decoder, CoreOptions options, boolean primaryKey,
            int workerCount) {
        if (options.bucket() <= 0 || !decoder.partitionKeys().isEmpty()
                || (primaryKey && (!PaimonFixedPrimaryKeyWriteEffect.supportsIssuedInsert(decoder) || workerCount != 1))
                || (PaimonFixedSequenceCompaction.managed(decoder) && workerCount != 1)
                || (!primaryKey && !PaimonManifestClosure.ordinaryCompaction(options))
                || !PaimonManifestClosure.ordinaryStorage(options)) {
            throw new IllegalArgumentException("Fixed Paimon append requires its exact ordinary SDK schema");
        }
    }

    private static void verifyPrimaryKeyEffects(PaimonStagedObject.Plan plan, TableSchema decoder,
            PaimonAppendAuthority.IssuedFixedBatch worker, PaimonSharedObjectFileIO io,
            java.util.List<org.apache.paimon.table.sink.CommitMessage> messages,
            PaimonOriginalAppendParent parent, long logicalRowLimit) throws IOException {
        var table = FileStoreTableFactory.create(io, new Path(plan.root().scope().tableRoot()), decoder,
                environment(parent, null));
        var original = parent.load();
        var source = table;
        if (original.isPresent() && original.orElseThrow().schemaId() != decoder.id()) {
            var before = table.schemaManager().schema(original.orElseThrow().schemaId());
            PaimonPublishedAddition.require(plan.root().scope().tableRoot(), before, decoder);
            source = FileStoreTableFactory.create(io, new Path(plan.root().scope().tableRoot()), before,
                    environment(parent, null));
        }
        var sequences = PaimonFixedPrimaryKeyWriteEffect.parentSequences(source, original, io, () -> {});
        var effects = worker.receipt().results();
        for (int i = 0; i < messages.size(); i++) {
            var expected = effects.get(i).primaryKeyEffect();
            var message = (org.apache.paimon.table.sink.CommitMessageImpl) messages.get(i);
            var actual = PaimonFixedPrimaryKeyWriteEffect.inspect(table, message, plan.parentSnapshot(),
                    sequences.getOrDefault(message.bucket(), -1L), expected.inputRows(), logicalRowLimit,
                    worker.receipt().mode());
            if (!actual.equals(expected)) {
                throw new IOException("Paimon primary-key original SDK logical output differs after readback");
            }
        }
    }

    private static TableSchema originalSchema(PaimonSnapshotCommitPolicy.Head head, PaimonRetainedPublication.Root root,
            PaimonOriginalAppendParent parent, PaimonRetainedObjects prior, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonManifestClosure.Budget budget)
            throws IOException {
        try (var io = owned(stores, owner -> PaimonSharedObjectFileIO.published(head.tableRoot(), location,
                owner, prior, parent))) {
            return PaimonRetainedSchema.open(head, root.schemaFingerprint(), parent.load().orElseThrow(),
                    io, budget).schema();
        }
    }

    /** Same accepted selection and dedicated exact filesystem input for row and metadata readers. */
    record AcceptedInput(PaimonSnapshotCommitPolicy.Head head, PaimonOriginalAppendParent loader,
            PaimonSharedObjectFileIO io) implements AutoCloseable {
        @Override public void close() throws IOException { io.close(); }
    }

    static AcceptedInput openAccepted(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores) throws IOException {
        return openAccepted(accepted, members, location, stores, () -> {});
    }

    static AcceptedInput openAccepted(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, Runnable checkpoint)
            throws IOException {
        return openAccepted(accepted, location, stores, checkpoint,
                () -> retained(accepted.accepted().root().scope(), location, checkpointed(members, checkpoint)));
    }

    /** The selected inventory supplies every SDK metadata read under the issuing stage's byte budget. */
    static AcceptedInput openManifestMetadata(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, LongConsumer reserveRead, Runnable checkpoint)
            throws IOException {
        return openAccepted(accepted, location, reserveRead, checkpoint,
                () -> captureOrdered(accepted, members, location, checkpoint), factory -> owned(stores, factory));
    }

    /** A catalog receipt cursor already in canonical ordinal order needs no second inventory sort. */
    static AcceptedInput openOrderedAccepted(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Runnable checkpoint) throws IOException {
        return openAccepted(accepted, location, stores, checkpoint,
                () -> captureOrdered(accepted, members, location, checkpoint));
    }

    /**
     * The durable original COMPACT ordinal cursor supplies canonical ordering.
     * Its explicit opening retains the provider until the accepted FileIO is successfully constructed.
     */
    static AcceptedInput openOriginalCompact(PaimonCompactionAuthority.OriginalSource source,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> openingOwner, LongConsumer reserveRead,
            Runnable checkpoint, Runnable consumeCheckpoint) throws IOException {
        var accepted = source.recorded().admission().source();
        var proof = accepted.accepted();
        var ordinals = PaimonRetainedCompactionPlanning.originalMembers(
                proof.memberCount(), source, checkpoint, consumeCheckpoint);
        Runnable requireOwner = () -> {
            checkpoint.run();
            source.requireActive();
            checkpoint.run();
        };
        return openAccepted(accepted, location, reserveRead, checkpoint,
                () -> PaimonRetainedObjects.captureCompactionPointLookup(proof.root().scope(), proof.memberCount(),
                        proof.membershipSha256(), location, ordinals, requireOwner, source::originalMember,
                        RETAINED_MEMBER_CACHE_OBJECTS, RETAINED_MEMBER_CACHE_BYTES),
                factory -> factory.create(Objects.requireNonNull(openingOwner.get())));
    }

    static AcceptedInput openPointAccepted(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Runnable checkpoint, Runnable owner,
            java.util.function.Function<String, Optional<CatalogObjectMembership.Receipt>> member) throws IOException {
        var proof = accepted.accepted();
        Runnable requireOwner = () -> {
            checkpoint.run();
            owner.run();
            checkpoint.run();
        };
        return openAccepted(accepted, location, stores, checkpoint,
                () -> PaimonRetainedObjects.capturePointLookup(proof.root().scope(), proof.memberCount(),
                        proof.membershipSha256(), location, checkpointed(members, checkpoint), requireOwner, member,
                        RETAINED_MEMBER_CACHE_OBJECTS, RETAINED_MEMBER_CACHE_BYTES));
    }

    private static PaimonRetainedObjects captureOrdered(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location, Runnable checkpoint) {
        var proof = accepted.accepted();
        return PaimonRetainedObjects.captureOrdered(proof.root().scope(), proof.memberCount(),
                proof.membershipSha256(), location, checkpointed(members, checkpoint));
    }

    private static AcceptedInput openAccepted(PaimonAcceptedRequest accepted, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, Runnable checkpoint,
            Supplier<PaimonRetainedObjects> capture) throws IOException {
        return openAccepted(accepted, location, ignored -> {}, checkpoint, capture,
                factory -> owned(stores, factory));
    }

    @FunctionalInterface
    private interface AcceptedFileOpen {
        PaimonSharedObjectFileIO open(Open factory) throws IOException;
    }

    private static AcceptedInput openAccepted(PaimonAcceptedRequest accepted, ObjectLocation location,
            LongConsumer reserveRead, Runnable checkpoint, Supplier<PaimonRetainedObjects> capture,
            AcceptedFileOpen input) throws IOException {
        checkpoint.run();
        var proof = accepted.accepted();
        var root = proof.root();
        requireRetainedRoute(root.scope(), location);
        var head = head(root, proof.revision(), proof.snapshot());
        var loader = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(), Optional.of(accepted));
        var inventory = capture.get();
        checkpoint.run();
        var io = input.open(owner -> PaimonSharedObjectFileIO.published(root.scope().tableRoot(), location,
                owner, inventory, loader, reserveRead, checkpoint));
        return new AcceptedInput(head, loader, io);
    }

    /** Borrow the qualification owner's checkpoint while consuming a private immutable receipt iterator. */
    static <T> Iterator<T> checkpointed(Iterator<T> source, Runnable checkpoint) {
        return new Iterator<>() {
            @Override public boolean hasNext() {
                checkpoint.run();
                return source.hasNext();
            }

            @Override public T next() {
                return source.next();
            }
        };
    }

    static CatalogEnvironment environment(SnapshotLoader parent, PaimonPreparedAppendCommit callback) {
        return environmentWithCommit(parent, callback == null ? null : callback::borrow);
    }

    static CatalogEnvironment environmentWithCommit(SnapshotLoader parent, Supplier<SnapshotCommit> callback) {
        return new ScopedEnvironment(parent, callback);
    }

    /** The SDK environment carries an execution-local callback, not a serializable catalog session or credential. */
    private static final class ScopedEnvironment extends CatalogEnvironment {
        private static final long serialVersionUID = 1L;
        private final transient SnapshotLoader parent;
        private final transient Supplier<SnapshotCommit> commit;

        private ScopedEnvironment(SnapshotLoader parent, Supplier<SnapshotCommit> commit) {
            super(null, null, null, null, null, null, false, false);
            this.parent = parent;
            this.commit = commit;
        }

        @Override public SnapshotLoader snapshotLoader() { return parent; }

        @Override public SnapshotCommit snapshotCommit(SnapshotManager ignored) {
            if (commit == null) throw new IllegalStateException("Retained Paimon reader has no commit authority");
            return commit.get();
        }

        @Serial private void writeObject(ObjectOutputStream ignored) throws IOException {
            throw new NotSerializableException("Paimon catalog authority is bound to the current execution");
        }

        @Serial private void readObject(ObjectInputStream ignored) throws IOException {
            throw new InvalidObjectException("Paimon catalog authority cannot be restored from a serialized stream");
        }

        @Serial private void readObjectNoData() throws java.io.ObjectStreamException {
            throw new InvalidObjectException("Paimon catalog authority cannot be constructed without its owning host");
        }
    }

    static PaimonSnapshotCommitPolicy.Head head(PaimonRetainedPublication.Root root, java.util.UUID revision,
            long snapshot) {
        return new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), root.branch(), root.scope().tableRoot(),
                root.scope().namespaceId(), revision, snapshot);
    }

    static void requireSchema(TableSchema schema, PaimonRetainedPublication.Root root) {
        if (schema.id() != root.schemaId()
                || !Sha256Digests.equalSha256(PaimonTableIdentity.schemaFingerprint(schema),
                        root.schemaFingerprint())) {
            throw new IllegalArgumentException("Paimon supplied schema differs from original catalog authority");
        }
    }

    private static void seedOriginalSchema(PaimonSharedObjectFileIO io, TableSchema schema,
            PaimonSnapshotCommitPolicy.Head head) throws IOException {
        var file = new FileSystemSchemaManager(null, new Path(head.tableRoot()), head.branch())
                .toSchemaPath(schema.id());
        if (!io.tryToWriteAtomic(file, JsonSerdeUtil.toJson(schema))) {
            throw new IOException("Original Paimon schema must be created with its verified reservation");
        }
    }

    /** One canonical retained table-root route, checked before borrowed authority or provider I/O. */
    static void requireRetainedRoute(CatalogObjectMembership.Scope scope, ObjectLocation location) {
        if (!ExactSourceReadContract.PAIMON_REVISION_PROFILE.equals(location.profile().name())) {
            throw new IllegalArgumentException("Expected the canonical Paimon retained publication profile");
        }
        PaimonObjectRoute.require(location, location.profile().type(), URI.create(scope.tableRoot()));
        if (!Sha256Digests.equalSha256(scope.namespaceId(), location.revisionScopeSha256())) {
            throw new SecurityException("Paimon catalog source has another exact filesystem route");
        }
    }

    static PaimonRetainedObjects retained(CatalogObjectMembership.Scope scope, ObjectLocation location,
            Iterator<CatalogObjectMembership.Receipt> rows) {
        return PaimonRetainedObjects.captureReceipts(scope, location, rows);
    }

    @FunctionalInterface private interface Open {
        PaimonSharedObjectFileIO create(ObjectStoreAccessorProvider provider) throws IOException;
    }

    private static PaimonSharedObjectFileIO owned(Supplier<ObjectStoreAccessorProvider> stores, Open factory)
            throws IOException {
        var provider = Objects.requireNonNull(stores.get());
        try {
            return factory.create(provider);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                provider.close();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }
}
