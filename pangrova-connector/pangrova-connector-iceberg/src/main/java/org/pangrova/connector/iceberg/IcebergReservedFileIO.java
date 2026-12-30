package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.pangrova.common.api.annotation.Internal;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.Serial;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Private one-execution Iceberg SDK write stage. Fresh reservation keys only, with no publication,
 * current-key discovery, rename, overwrite or physical cleanup authority.
 */
@Internal
public final class IcebergReservedFileIO implements IcebergOriginalFileIO, IcebergExactInputFile.LeaseSource {
    @Serial
    private static final long serialVersionUID = 1L;
    private static final long MAX_SPOOL = 1024L * 1024 * 1024;
    private static final long MAX_IDENTITY_BYTES = 64L * 1024 * 1024;
    private static final int MAX_OBJECTS = 100_000;
    private static final int MAX_DRAFTS = 16;

    private final transient ObjectLocation location;
    private final transient ObjectStoreAccessorProvider owner;
    private final transient ObjectStoreAccessor accessor;
    private final transient IcebergExactObjectScope objects;
    private final transient IcebergOriginalObjectTransfer.Upload writer;
    private final transient IcebergCompactionDrafts compaction;
    private final transient CatalogObjectMembership.Scope scope;
    private final transient CatalogWriteObjectReservation.Plan boundPlan;
    private final transient Path spool;
    private final transient long fileLimit;
    private final transient long spoolLimit;
    private final transient int windowBytes;
    private final transient int maxReads;
    private final transient Runnable readCheckpoint;
    private final transient Map<String, CatalogObjectMembership.Receipt> members = new HashMap<>();
    private final transient Set<String> drafted = new HashSet<>();
    private final transient Set<DraftOutput> activeDraftOutputs = new HashSet<>();
    private transient long identityBytes;
    private transient long reservedSpool;
    private transient long draftedPathBytes;
    private transient int reads;
    private transient int drafts;
    private transient boolean sealed;
    private transient boolean failed;
    private transient boolean discardDrafts;
    private transient boolean draining;
    private transient boolean transferring;
    private transient boolean retired;
    private transient Throwable closeFailure;

    /** File and aggregate spool bounds are separate from the shared historical read bound. */
    public static final class Limits {
        private final long fileBytes;
        private final long spoolBytes;
        private final int windowBytes;
        private final int readStreams;

        /** Requires explicit bounded disk and shared range-reader limits. */
        public Limits(long fileBytes, long spoolBytes, int windowBytes, int readStreams) {
            if (fileBytes <= 0 || spoolBytes < fileBytes || spoolBytes > MAX_SPOOL) {
                throw new IllegalArgumentException("Iceberg SDK requires bounded local spool capacity");
            }
            IcebergExactInputFile.requireLimits(windowBytes, readStreams);
            this.fileBytes = fileBytes;
            this.spoolBytes = spoolBytes;
            this.windowBytes = windowBytes;
            this.readStreams = readStreams;
        }

        long fileBytes() { return fileBytes; }
        long spoolBytes() { return spoolBytes; }

        /** Deployment options are ceilings, not an instruction to allocate more than this SDK supports. */
        static long boundedSpool(long configuredCeiling, long ownerCeiling) {
            return Math.min(MAX_SPOOL, Math.min(configuredCeiling, ownerCeiling));
        }

        /** Bind the physical SDK writer to this task's finite allocation; never enlarge either local bound. */
        Limits forGrant(long originalSpillBytes) {
            long effective = boundedSpool(spoolBytes, originalSpillBytes);
            return new Limits(Math.min(fileBytes, effective), effective, windowBytes, readStreams);
        }
        int windowBytes() { return windowBytes; }
        int readStreams() { return readStreams; }
    }

    /** Internal host-only construction. A bound physical journal authority is required. */
    public static IcebergReservedFileIO open(CatalogWriteObjectReservation.Authority authority, ObjectLocation location,
            ObjectStoreAccessorProvider owner, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        Objects.requireNonNull(owner);
        return openBound(IcebergReservedObjectWriter.BoundLedger.bind(authority, owner),
                location, owner, spool, limits, admitted);
    }

    static IcebergReservedFileIO openBound(IcebergReservedObjectWriter.BoundLedger ledger,
            ObjectLocation location, ObjectStoreAccessorProvider owner, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        var plan = ledger.plan();
        return open(plan.executionId(), plan.scope(), location, owner, ledger, spool, limits, admitted, plan);
    }

    /** Reverify a durable original ACK after restart; the dedicated provider is always closed. No physical PUT. */
    public static CatalogObjectMembership.Receipt recoverAcknowledged(CatalogWriteObjectReservation.Authority authority,
            CatalogWriteObjectReservation slot, ObjectLocation location, ObjectStoreAccessorProvider owner)
            throws IOException {
        try (owner) {
            var ledger = new IcebergReservedObjectWriter.BoundLedger(authority);
            var plan = ledger.plan();
            if (!plan.equals(slot.plan()) || plan.provider() != location.profile().type()) {
                throw new IllegalArgumentException("SDK recovery differs from its original slot authority");
            }
            var objects = new IcebergExactObjectScope(plan.scope().tableRoot(), location, owner);
            var writer = new IcebergReservedObjectWriter(plan.executionId(), plan.scope(), objects,
                    location, owner.accessor(location.profile()), ledger);
            return writer.recoverAcknowledged(new IcebergReservedObjectWriter.Slot(slot.id(), plan.executionId(),
                    plan.scope(), slot.uri(), slot.bytes(), slot.sha256()));
        }
    }

    static IcebergReservedFileIO open(String execution, CatalogObjectMembership.Scope scope, ObjectLocation location,
            ObjectStoreAccessorProvider owner, IcebergReservedObjectWriter.Ledger ledger, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        return open(execution, scope, location, owner, ledger, spool, limits, admitted, null);
    }

    private static IcebergReservedFileIO open(String execution, CatalogObjectMembership.Scope scope,
            ObjectLocation location, ObjectStoreAccessorProvider owner, IcebergReservedObjectWriter.Ledger ledger,
            Path spool, Limits limits, Map<String, CatalogObjectMembership.Receipt> admitted,
            CatalogWriteObjectReservation.Plan boundPlan) {
        Objects.requireNonNull(owner);
        try {
            if (boundPlan != null && boundPlan.provider() != location.profile().type()) {
                throw new IllegalArgumentException("SDK writer differs from the original provider");
            }
            return new IcebergReservedFileIO(scope, location, owner,
                    (objects, accessor) -> new IcebergReservedObjectWriter(
                            execution, scope, objects, location, accessor, ledger), spool, limits, admitted, boundPlan);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    /** Worker adapter borrows the already-issued unique allocation; no journal fingerprint exists yet. */
    static IcebergReservedFileIO openIssued(IcebergIssuedWrite allocation, ObjectLocation location,
            ObjectStoreAccessorProvider owner, Path spool, Limits limits) {
        Objects.requireNonNull(owner);
        try {
            if (allocation.provider() != location.profile().type()
                    || !Sha256Digests.equalSha256(allocation.scope().namespaceId(), location.revisionScopeSha256())) {
                throw new IllegalArgumentException("Worker issued file differs from its exact storage route");
            }
            return new IcebergReservedFileIO(allocation.scope(), location, owner,
                    (objects, accessor) -> new IcebergIssuedObjectWriter(allocation,
                            new IcebergOriginalObjectTransfer(allocation.scope(), objects, location, accessor),limits.spoolBytes()),
                    spool, limits, Map.of(), null);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    /** Original CDC task has only its server-owned exact roster and its two pre-issued output roles. */
    static IcebergReservedFileIO openIssuedCdc(IcebergCdcIssuedWrite allocation, ObjectLocation location,
            ObjectStoreAccessorProvider owner, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted, IcebergCdcTaskBudget budget) {
        Objects.requireNonNull(owner);
        try {
            if (allocation.provider() != location.profile().type()
                    || !Sha256Digests.equalSha256(allocation.scope().namespaceId(), location.revisionScopeSha256())
                    || admitted.isEmpty() || allocation.uris().stream().anyMatch(admitted::containsKey)) {
                throw new IllegalArgumentException("Original CDC file view differs from its exact storage route");
            }
            return new IcebergReservedFileIO(allocation.scope(), location, owner,
                    (objects, accessor) -> new IcebergIssuedObjectWriter(allocation,
                            new IcebergOriginalObjectTransfer(allocation.scope(), objects, location, accessor), budget),
                    spool, limits, admitted, null, null, null, budget::active);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    /**
     * Private internal Worker stage only. The host already owns the original
     * V249 issuance and bound V306 session; this FileIO cannot create either.
     * The supplied receipts are the exact admitted stage group, not a table listing.
     */
    public static IcebergReservedFileIO openCompactionStage(TaskRequest request,
            MaintenanceStageObjectAuthority.Session session, CatalogObjectMembership.Scope scope,
            ObjectLocation location, ObjectStoreAccessorProvider owner, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted, Runnable readCheckpoint) {
        Objects.requireNonNull(owner);
        try {
            var original = CompactionStageRequest.admitted(request);
            if (limits.spoolBytes > request.getResourceGrant().getSpillBytes()) {
                throw new IllegalArgumentException("Iceberg draft spool exceeds the original Worker grant");
            }
            Objects.requireNonNull(session).requireActive();
            return new IcebergReservedFileIO(scope, location, owner, null, spool, limits, admitted,
                    null, original, session, readCheckpoint);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    @FunctionalInterface
    private interface OutputWriter {
        IcebergOriginalObjectTransfer.Upload create(IcebergExactObjectScope objects, ObjectStoreAccessor accessor);
    }

    private IcebergReservedFileIO(CatalogObjectMembership.Scope scope,
            ObjectLocation location, ObjectStoreAccessorProvider owner, OutputWriter storage, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted, CatalogWriteObjectReservation.Plan boundPlan) {
        this(scope, location, owner, storage, spool, limits, admitted, boundPlan, null, null, () -> {});
    }

    private IcebergReservedFileIO(CatalogObjectMembership.Scope scope,
            ObjectLocation location, ObjectStoreAccessorProvider owner, OutputWriter storage, Path spool, Limits limits,
            Map<String, CatalogObjectMembership.Receipt> admitted, CatalogWriteObjectReservation.Plan boundPlan,
            CompactionStageRequest original, MaintenanceStageObjectAuthority.Session session,
            Runnable readCheckpoint) {
        this.readCheckpoint = Objects.requireNonNull(readCheckpoint);
        this.scope = Objects.requireNonNull(scope);
        this.boundPlan = boundPlan;
        this.location = Objects.requireNonNull(location);
        this.owner = owner;
        objects = new IcebergExactObjectScope(scope.tableRoot(), location, owner);
        if (spool == null || !spool.isAbsolute() || !Files.isDirectory(spool)) {
            throw new IllegalArgumentException("Iceberg SDK requires an existing private local spool directory");
        }
        this.spool = spool;
        fileLimit = limits.fileBytes();
        spoolLimit = limits.spoolBytes;
        windowBytes = limits.windowBytes;
        maxReads = limits.readStreams;
        for (var entry : admitted.entrySet()) addMember(entry.getKey(), entry.getValue());
        accessor = owner.accessor(location.profile());
        writer = storage == null ? null : storage.create(objects, accessor);
        compaction = session == null ? null : new IcebergCompactionDrafts(original, scope, location, objects,
                accessor, session);
        if ((writer == null) == (compaction == null)) {
            throw new IllegalArgumentException("Iceberg SDK requires exactly one original submission owner");
        }
    }

    private ExactObjectRevision revision(String uri, CatalogObjectMembership.Receipt receipt) {
        if (!uri.equals(receipt.uri()) || !Sha256Digests.equalSha256(scope.namespaceId(), receipt.namespaceId())) {
            throw new IllegalArgumentException("Iceberg admitted receipt has another storage namespace or URI");
        }
        return location.exactRevision(objects.relative(uri), receipt.version(), receipt.bytes());
    }

    private synchronized void addMember(String uri, CatalogObjectMembership.Receipt receipt) {
        revision(uri, receipt);
        long size = uri.getBytes(StandardCharsets.UTF_8).length
                + (long) receipt.version().getBytes(StandardCharsets.UTF_8).length;
        if (size > MAX_IDENTITY_BYTES - identityBytes || members.size() >= MAX_OBJECTS
                || members.putIfAbsent(uri, receipt) != null) {
            throw new IllegalStateException("Iceberg SDK exceeded or repeated its immutable object inventory");
        }
        identityBytes += size;
    }

    private void requireOpen() {
        if (draining) throw new IllegalStateException("Iceberg SDK stage is closed or draining");
    }

    private void requireWritable() {
        requireOpen();
        if (sealed || failed) throw new IllegalStateException("Iceberg SDK stage cannot admit new outputs");
    }

    private GroupReadScope groupRead;

    /** One original group, not a grant to any URI outside its already accepted exact memberships. */
    synchronized org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance.ReadScope openGroupRead(
            List<CatalogObjectMembership.Required> selected, long maxBytes, Runnable checkpoint) {
        requireOpen();
        Objects.requireNonNull(checkpoint);
        if (groupRead != null || reads != 0 || maxBytes <= 0 || selected.isEmpty()) {
            throw new IllegalStateException("Iceberg group read requires its original idle exact owner");
        }
        var allowed = new java.util.HashSet<String>();
        for (var required : selected) {
            var receipt = members.get(required.uri());
            if (receipt == null || receipt.bytes() != required.expectedBytes() || !allowed.add(required.uri())) {
                throw new IllegalArgumentException("Iceberg group read differs from original admitted membership");
            }
        }
        groupRead = new GroupReadScope(java.util.Set.copyOf(allowed), maxBytes, checkpoint);
        return groupRead;
    }

    @Override public void chargeRange(String uri, long amount) throws IOException {
        Runnable checkpoint = null;
        synchronized (this) {
            if (groupRead != null) {
                groupRead.charge(uri, amount);
                checkpoint = groupRead.checkpoint;
            }
        }
        // A host lease callback must not run while retaining the FileIO monitor.
        if (checkpoint != null) checkpoint.run();
        if (writer != null) writer.chargeRange(amount);
    }

    private final class GroupReadScope implements
            org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance.ReadScope {
        private final java.util.Set<String> members;
        private final Runnable checkpoint;
        private long remaining;
        private boolean closed;

        GroupReadScope(java.util.Set<String> members, long maximum, Runnable checkpoint) {
            this.members = members;
            this.remaining = maximum;
            this.checkpoint = checkpoint;
        }

        void charge(String uri, long bytes) throws IOException {
            if (closed || !members.contains(uri) || bytes <= 0 || bytes > remaining) {
                throw new IOException("Iceberg exact group range exceeds its original input budget");
            }
            remaining -= bytes;
        }

        @Override public void close() {
            synchronized (IcebergReservedFileIO.this) {
                if (closed) return;
                if (groupRead != this || reads != 0) {
                    throw new IllegalStateException("Iceberg original group reads have not joined");
                }
                closed = true;
                groupRead = null;
            }
        }
    }

    @Override
    public synchronized IcebergExactInputFile.Lease retainRead() {
        requireOpen();
        if (reads >= maxReads) throw new IllegalStateException("Iceberg SDK stage read stream limit reached");
        var lease = new ReadLease();
        reads++;
        return lease;
    }

    private final class ReadLease implements IcebergExactInputFile.Lease {
        private boolean released;

        @Override public void close() {
            synchronized (IcebergReservedFileIO.this) {
                if (!released) {
                    released = true;
                    reads--;
                }
            }
        }
    }

    @Override
    public synchronized InputFile newInputFile(String uri) {
        requireOpen();
        String relative = objects.relative(uri);
        if (groupRead != null && !groupRead.members.contains(uri)) {
            throw new IllegalArgumentException("Iceberg object is outside its original group read");
        }
        var receipt = members.get(uri);
        if (receipt == null) throw new IllegalArgumentException("Iceberg SDK file is outside its admitted object set");
        return new IcebergExactInputFile(uri, relative, revision(uri, receipt), location, accessor, windowBytes,
                this, readCheckpoint);
    }

    @Override
    public InputFile newInputFile(String uri, long length) {
        var file = newInputFile(uri);
        if (file.getLength() != length) throw new IllegalArgumentException("Iceberg admitted object length differs");
        return file;
    }

    @Override
    public synchronized OutputFile newOutputFile(String uri) {
        requireWritable();
        objects.relative(uri);
        return new ReservedOutputFile(uri);
    }

    private final class ReservedOutputFile implements OutputFile {
        private final String uri;

        private ReservedOutputFile(String uri) { this.uri = uri; }
        @Override public String location() { return uri; }
        @Override public InputFile toInputFile() { return newInputFile(uri); }
        @Override public PositionOutputStream create() { return createDraft(uri); }
        // The SDK ManifestListWriter calls this even for a fresh random name.
        // Our authority permits only a globally never-reused reservation, not overwrite.
        @Override public PositionOutputStream createOrOverwrite() { return createDraft(uri); }
    }

    private synchronized DraftLease reserveDraft(String uri) {
        // Parquet lazily opens its already-issued OutputFile while draining the encoder.
        // During discard this may create a bounded local draft, but new OutputFile handles
        // stay sealed and requireSubmission never enters the provider.
        if (discardDrafts) {
            requireOpen();
        } else {
            requireWritable();
        }
        if (members.containsKey(uri) || drafted.contains(uri)) {
            throw new IllegalStateException("Iceberg SDK cannot reuse a physical reservation key");
        }
        location.exactTarget(objects.relative(uri), 0);
        long pathBytes = uri.getBytes(StandardCharsets.UTF_8).length;
        // A COMPACT group retains completed files until its final receipt is sealed. Its next rolling
        // data file or result descriptor can use only the still-unreserved portion of this same task.
        long remaining = spoolLimit - reservedSpool;
        long capacity = compaction == null ? fileLimit : Math.min(fileLimit, remaining);
        if (drafts >= MAX_DRAFTS || capacity <= 0 || capacity > remaining
                || drafted.size() >= MAX_OBJECTS || members.size() >= MAX_OBJECTS
                || pathBytes > MAX_IDENTITY_BYTES - draftedPathBytes) {
            failed = true;
            throw new IllegalStateException("Iceberg SDK aggregate draft capacity exceeded");
        }
        var lease = new DraftLease(capacity);
        drafted.add(uri);
        draftedPathBytes += pathBytes;
        reservedSpool += capacity;
        drafts++;
        return lease;
    }

    private final class DraftLease implements AutoCloseable {
        private final long capacity;
        private long bytes;
        private boolean active = true;
        private boolean released;

        private DraftLease(long capacity) {
            this.capacity = capacity;
            this.bytes = capacity;
        }

        void seal(long actualBytes) {
            synchronized (IcebergReservedFileIO.this) {
                if (released || !active || actualBytes < 0 || actualBytes > bytes) {
                    throw new IllegalStateException("Invalid completed Iceberg SDK draft");
                }
                reservedSpool -= bytes - actualBytes;
                bytes = actualBytes;
                drafts--;
                active = false;
            }
        }

        @Override public void close() {
            synchronized (IcebergReservedFileIO.this) {
                if (!released) {
                    released = true;
                    reservedSpool -= bytes;
                    if (active) drafts--;
                }
            }
        }
    }

    private PositionOutputStream createDraft(String uri) {
        var lease = reserveDraft(uri);
        try {
            var draft = new DraftOutput(uri, lease);
            synchronized (this) {
                activeDraftOutputs.add(draft);
            }
            return draft;
        } catch (IOException failure) {
            fail();
            lease.close();
            throw new UncheckedIOException("Cannot create Iceberg SDK draft", failure);
        } catch (RuntimeException | Error failure) {
            fail();
            lease.close();
            throw failure;
        }
    }

    private synchronized void fail() { failed = true; }

    private synchronized boolean requireSubmission() throws IOException {
        if (discardDrafts) return false;
        if (failed) throw new IOException("Iceberg SDK stage has no remaining write admission");
        return true;
    }

    private synchronized boolean discardUnsubmitted() { return discardDrafts; }

    /** Close existing local encoders without submitting their unfinished or empty Worker drafts. */
    synchronized void discardUnsubmittedDrafts() {
        discardDrafts = true;
        sealed = true;
    }

    /** A failed SDK constructor has no encoder owner to close its acquired local output. */
    void discardAbandonedDrafts() {
        java.util.List<DraftOutput> active;
        synchronized (this) {
            discardUnsubmittedDrafts();
            active = java.util.List.copyOf(activeDraftOutputs);
        }
        Throwable failure = null;
        for (var draft : active) {
            try {
                draft.close();
            } catch (IOException | RuntimeException | Error cleanup) {
                if (failure == null) failure = cleanup;
                else if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure instanceof IOException io) throw new UncheckedIOException(io);
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }

    synchronized boolean belongsTo(CatalogWriteObjectReservation.Plan plan) {
        requireOpen();
        return writer instanceof IcebergReservedObjectWriter reserved && reserved.belongsTo(plan)
                && (boundPlan == null || boundPlan.equals(plan));
    }

    synchronized boolean hasVerified(String uri) {
        requireOpen();
        return members.containsKey(uri);
    }

    /** Reconfirm one original catalog ACK using this exact existing provider; never submit or replace a key. */
    void recoverFinalMetadata(CatalogWriteObjectReservation slot) throws IOException {
        IcebergReservedObjectWriter reserved;
        synchronized (this) {
            requireWritable();
            if (!(writer instanceof IcebergReservedObjectWriter original) || !slot.plan().equals(boundPlan)
                    || slot.bytes() > fileLimit || members.containsKey(slot.uri()) || reads != 0 || drafts != 0
                    || transferring || !activeDraftOutputs.isEmpty()) {
                throw new IllegalStateException("Iceberg final metadata recovery differs from its original owner");
            }
            reserved = original;
            transferring = true;
        }
        try {
            var receipt = reserved.recoverAcknowledged(new IcebergReservedObjectWriter.Slot(slot.id(),
                    slot.plan().executionId(), scope, slot.uri(), slot.bytes(), slot.sha256()));
            addMember(slot.uri(), receipt);
        } catch (IOException | RuntimeException | Error failure) {
            fail();
            throw failure;
        } finally {
            synchronized (this) {
                transferring = false;
            }
        }
    }

    /** Original accepted receipts must be present verbatim; a replay may also contain its own stage receipts. */
    synchronized void requireRetainedMembers(Map<String, CatalogObjectMembership.Receipt> original) {
        requireOpen();
        if (!members.entrySet().containsAll(original.entrySet())) {
            throw new IllegalArgumentException("Iceberg stage differs from the original retained receipts");
        }
    }

    /**
     * Seals the official SDK result and every completed data draft as one original
     * physical stage inventory. No provider submission precedes reserveAll.
     */
    public CompactionStage.Receipt sealCompactionOutputs(CompactionStage.Receipt sdk, PartitionSpec spec,
            Runnable requireActive) throws IOException {
        byte[] result;
        synchronized (this) {
            requireWritable();
            if (compaction == null || groupRead != null || reads != 0 || drafts != 0 || !activeDraftOutputs.isEmpty()) {
                throw new IllegalStateException("Iceberg original SDK stage owners have not joined");
            }
            result = compaction.requireSdkReceipt(sdk, spec);
        }
        requireActive.run();
        try (var output = newOutputFile(compaction.resultUri()).create()) {
            output.write(result);
        }
        synchronized (this) {
            requireWritable();
            if (reads != 0 || drafts != 0 || !activeDraftOutputs.isEmpty()) {
                throw new IllegalStateException("Iceberg original drafts have not joined");
            }
            sealed = true;
            transferring = true;
        }
        try {
            var receipt = compaction.transferAll(requireActive);
            for (var member : compaction.verifiedMembers()) addMember(member.uri(), member);
            return receipt;
        } catch (IOException | RuntimeException | Error failure) {
            fail();
            throw failure;
        } finally {
            synchronized (this) {
                transferring = false;
            }
        }
    }

    /** A verified inventory, not an accepted catalog pointer or format closure. */
    public synchronized Map<String, CatalogObjectMembership.Receipt> freeze() {
        requireOpen();
        if (failed || groupRead != null || reads != 0 || drafts != 0 || transferring || !activeDraftOutputs.isEmpty()
                || compaction != null && !compaction.completed()) {
            throw new IllegalStateException("Iceberg SDK stage cannot freeze until successful owners drain");
        }
        sealed = true;
        return Map.copyOf(members);
    }

    private final class DraftOutput extends PositionOutputStream {
        private final String uri;
        private final DraftLease lease;
        private final Path draft;
        private final OutputStream output;
        private final java.security.MessageDigest sha = Sha256Digests.sha256();
        private long position;
        private boolean closed;
        private boolean broken;
        private Throwable terminalFailure;

        private DraftOutput(String uri, DraftLease lease) throws IOException {
            this.uri = uri;
            this.lease = lease;
            draft = Files.createTempFile(spool, "iceberg-sdk-", ".tmp");
            try {
                output = Files.newOutputStream(draft);
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    Files.deleteIfExists(draft);
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        @Override public synchronized long getPos() { return position; }

        private void requireWrite(long count) throws IOException {
            if (closed || broken || count > lease.capacity - position) {
                broken = true;
                fail();
                throw new IOException("Iceberg SDK draft exceeded its local byte limit or is closed");
            }
        }

        @Override public synchronized void write(int value) throws IOException {
            requireWrite(1);
            try {
                output.write(value);
                sha.update((byte) value);
                position++;
            } catch (IOException | RuntimeException | Error failure) {
                broken = true;
                fail();
                throw failure;
            }
        }

        @Override
        public synchronized void write(byte[] bytes, int offset, int length) throws IOException {
            try {
                Objects.checkFromIndexSize(offset, length, bytes.length);
                requireWrite(length);
                output.write(bytes, offset, length);
                sha.update(bytes, offset, length);
                position += length;
            } catch (IOException | RuntimeException | Error failure) {
                broken = true;
                fail();
                throw failure;
            }
        }

        @Override
        public synchronized void flush() throws IOException {
            requireWrite(0);
            try {
                output.flush();
            } catch (IOException | RuntimeException | Error failure) {
                broken = true;
                fail();
                throw failure;
            }
        }

        @Override
        public synchronized void close() throws IOException {
            if (closed) {
                if (terminalFailure != null) throw new IOException("Iceberg SDK draft failed", terminalFailure);
                return;
            }
            closed = true;
            Throwable primary = null;
            boolean retained = false;
            try {
                output.close();
                if (discardUnsubmitted()) return;
                if (broken || Files.size(draft) != position) throw new IOException("Iceberg SDK draft is incomplete");
                if (!requireSubmission()) return;
                String digest = HexFormat.of().formatHex(sha.digest());
                if (compaction != null) {
                    lease.seal(position);
                    compaction.retain(uri, draft, position, digest, lease::close);
                    retained = true;
                } else {
                    try (var input = Files.newInputStream(draft)) {
                        var receipt = writer.upload(uri, input, position, digest);
                        addMember(uri, receipt);
                    }
                }
            } catch (IOException | RuntimeException | Error failure) {
                primary = failure;
                terminalFailure = failure;
                fail();
                throw failure;
            } finally {
                try {
                    if (!retained) Files.deleteIfExists(draft);
                } catch (IOException cleanup) {
                    fail();
                    if (primary == null) {
                        terminalFailure = cleanup;
                        throw cleanup;
                    }
                    primary.addSuppressed(cleanup);
                } finally {
                    synchronized (IcebergReservedFileIO.this) {
                        activeDraftOutputs.remove(this);
                    }
                    if (!retained) lease.close();
                }
            }
        }
    }

    @Override public void deleteFile(String uri) {
        throw new UnsupportedOperationException("Iceberg SDK stage has no physical retirement authority");
    }
    @Override public void initialize(Map<String, String> ignored) {
        throw new UnsupportedOperationException("Iceberg SDK stage cannot replace its authority");
    }
    @Override public Map<String, String> properties() {
        return Map.of(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "false");
    }

    @Override
    public synchronized void close() {
        draining = true;
        if (reads != 0 || drafts != 0 || transferring || !activeDraftOutputs.isEmpty()) {
            throw new IllegalStateException("Iceberg SDK stage owners have not drained");
        }
        if (groupRead != null) {
            // A failed scope close may have retained outstanding readers. Once every
            // original stream has joined, the retiring FileIO can retire that scope.
            groupRead.close();
        }
        if (compaction != null) {
            try {
                compaction.close();
            } catch (IOException failure) {
                throw new UncheckedIOException("Iceberg stage local drafts have not retired", failure);
            }
        }
        if (!retired) {
            retired = true;
            try {
                owner.close();
            } catch (RuntimeException | Error failure) {
                closeFailure = failure;
                throw failure;
            }
        } else if (closeFailure != null) {
            throw new IllegalStateException("Iceberg SDK stage provider cleanup failed", closeFailure);
        }
    }

    @Serial
    private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("Iceberg SDK stage authority is local only");
    }

    @Serial
    private void readObject(ObjectInputStream ignored) throws IOException {
        throw new InvalidObjectException("Iceberg SDK stage authority is local only");
    }
}
