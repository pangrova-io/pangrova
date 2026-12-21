package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.paimon.enums.PaimonFileIoMode;
import org.pangrova.connector.paimon.enums.PaimonFileIoState;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ExactObjectRangeWindow;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.Serial;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * Provider-neutral Paimon metadata discovery and immutable generation IO. Uses the existing
 * byte store and exact provider versions; it does not install a public catalog or
 * claim filesystem rename, mutable hint, or physical reclamation semantics.
 */
final class PaimonSharedObjectFileIO implements FileIO {
    private static final long serialVersionUID = 1L;
    static final long MAX_METADATA_BYTES = 256L * 1024 * 1024;
    private static final int READ_WINDOW_BYTES = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
    // A dedicated owner admits at most the bounded manifest-planning parallelism.
    // The narrower OSS transport has 64 connections; retain headroom for status,
    // listing and writes. Each stream owns at most one live range, not an 8 MiB heap buffer.
    static final int MAX_READ_STREAMS = 32;
    private static final long MAX_ATOMIC_STRING_BYTES = 4L * 1024 * 1024;
    private static final int LIST_PAGE_SIZE = 1000;
    private static final int MAX_LIST_PAGES = 1024;
    private static final int MAX_DIRECTORY_ENTRIES = 100_000;
    private static final String CONTENT_TYPE = "application/octet-stream";

    private final String warehouse;
    private final String scheme;
    private final transient ObjectLocation location;
    private final transient ObjectStoreAccessorProvider owner;
    private final transient ObjectStoreAccessor accessor;
    private final transient java.nio.file.Path stagingDirectory;
    private final long metadataLimit;
    private final PaimonFileIoMode mode;
    private final transient PaimonRetainedObjects retained;
    private final transient PaimonCatalogSnapshotFile historical;
    private final transient PaimonWriteStage stage;
    private final transient LongConsumer reserveRead;
    private final transient Runnable readCheckpoint;

    private int active;
    private int activeReads;
    private PaimonFileIoState state = PaimonFileIoState.OPEN;
    private IOException closeFailure;

    /** Transfers the dedicated provider's ownership only after successful construction. */
    PaimonSharedObjectFileIO(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            java.nio.file.Path stagingDirectory, long metadataLimit) {
        this(warehouse, location, owner, stagingDirectory, metadataLimit, null, null, null,
                PaimonFileIoMode.CONDITIONAL_CREATE);
    }

    /** Current-version metadata discovery only; no staging or mutable publication capability. */
    static PaimonSharedObjectFileIO discovery(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner) {
        return new PaimonSharedObjectFileIO(warehouse, location, owner, null, MAX_METADATA_BYTES,
                null, null, null, PaimonFileIoMode.DISCOVERY);
    }

    /** A separate, read-only view of an authenticated immutable membership; owns a dedicated provider. */
    static PaimonSharedObjectFileIO retained(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, PaimonRetainedObjects selected) {
        return retained(warehouse, location, owner, selected, () -> {});
    }

    static PaimonSharedObjectFileIO retained(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, PaimonRetainedObjects selected, Runnable checkpoint) {
        return new PaimonSharedObjectFileIO(warehouse, location, owner, null, 0,
                Objects.requireNonNull(selected), null, null, PaimonFileIoMode.RETAINED, ignored -> {}, checkpoint);
    }

    /** A read-only accepted generation, including its catalog-owned snapshot, without any filesystem pointer. */
    static PaimonSharedObjectFileIO published(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, PaimonRetainedObjects inventory, PaimonOriginalAppendParent parent)
            throws IOException {
        return published(warehouse, location, owner, inventory, parent, ignored -> {}, () -> {});
    }

    static PaimonSharedObjectFileIO published(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, PaimonRetainedObjects inventory, PaimonOriginalAppendParent parent,
            LongConsumer reserveRead, Runnable readCheckpoint) throws IOException {
        // The constructor enforces the same warehouse and deployment constraints as all shared SDK reads.
        var clean = StorageObjectScope.canonical(URI.create(warehouse).getScheme(), warehouse)
                .toString().replaceAll("/+$", "");
        var file = parent.history(inventory, location, clean);
        return new PaimonSharedObjectFileIO(clean, location, owner, null, 0, inventory, file, null,
                PaimonFileIoMode.RETAINED, reserveRead, readCheckpoint);
    }

    /** Exclusive private SDK staging view: no provider listing, current-key lookup, mutable snapshot file or rename. */
    static PaimonSharedObjectFileIO staging(PaimonStagedObject.Plan plan,
            PaimonOriginalAppendParent parent, java.util.Optional<PaimonRetainedObjects> previous,
            PaimonObjectReservationAuthority ledger, ObjectLocation location, ObjectStoreAccessorProvider owner,
            java.nio.file.Path drafts, long fileLimit, long spoolLimit) throws IOException {
        return staging(plan, parent, previous, ledger, location, owner, drafts, fileLimit, spoolLimit,
                ignored -> {}, () -> {});
    }

    static PaimonSharedObjectFileIO staging(PaimonStagedObject.Plan plan,
            PaimonOriginalAppendParent parent, java.util.Optional<PaimonRetainedObjects> previous,
            PaimonObjectReservationAuthority ledger, ObjectLocation location, ObjectStoreAccessorProvider owner,
            java.nio.file.Path drafts, long fileLimit, long spoolLimit, LongConsumer reserveRead,
            Runnable readCheckpoint) throws IOException {
        String tableRoot = plan.root().scope().tableRoot();
        boolean hasParent = parent.requirePlan(plan);
        if (previous.isPresent() != hasParent) {
            throw new IllegalArgumentException("Paimon staging parent inventory missing");
        }
        PaimonCatalogSnapshotFile file = hasParent ? parent.history(previous.orElseThrow(), location, tableRoot) : null;
        var config = new StageConfiguration(plan, ledger, previous, spoolLimit);
        return new PaimonSharedObjectFileIO(tableRoot, location, owner, drafts, fileLimit,
                null, file, config, PaimonFileIoMode.STAGED, reserveRead, readCheckpoint);
    }

    void admitVerified(PaimonStagedObject slot, CatalogObjectMembership.ExactReceipt original) throws IOException {
        if (stage == null) throw new IllegalStateException("Not an original Paimon SDK staging view");
        try (Lease ignored = acquire()) {
            stage.admitVerified(slot, original);
        }
    }

    Map<String, PaimonRetainedObjects.Member> freezeStageOutputs(CatalogObjectMembership.Scope scope)
            throws IOException {
        if (stage == null) throw new IllegalStateException("Not an original Paimon SDK staging view");
        try (Lease ignored = acquire()) {
            return stage.freezeOutputs(scope);
        }
    }

    PaimonRetainedObjects freezeStagedMembers() throws IOException {
        if (stage == null) throw new IllegalStateException("Not an original Paimon SDK staging view");
        try (Lease ignored = acquire()) {
            return stage.freeze();
        }
    }

    private PaimonSharedObjectFileIO(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            java.nio.file.Path stagingDirectory, long metadataLimit, PaimonRetainedObjects retained,
            PaimonCatalogSnapshotFile historical, StageConfiguration config, PaimonFileIoMode mode) {
        this(warehouse, location, owner, stagingDirectory, metadataLimit, retained, historical, config, mode,
                ignored -> {}, () -> {});
    }

    private PaimonSharedObjectFileIO(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            java.nio.file.Path stagingDirectory, long metadataLimit, PaimonRetainedObjects retained,
            PaimonCatalogSnapshotFile historical, StageConfiguration config, PaimonFileIoMode mode,
            LongConsumer reserveRead, Runnable readCheckpoint) {
        this.reserveRead = Objects.requireNonNull(reserveRead);
        this.readCheckpoint = Objects.requireNonNull(readCheckpoint);
        this.mode = mode;
        this.location = Objects.requireNonNull(location);
        this.owner = Objects.requireNonNull(owner);
        this.scheme = URI.create(warehouse).getScheme();
        if (!location.profile().matchesScheme(scheme)) {
            throw new IllegalArgumentException("Paimon metadata warehouse differs from the shared storage provider");
        }
        var root = StorageObjectScope.canonical(scheme, warehouse);
        this.warehouse = root.toString().replaceAll("/+$", "");
        PaimonObjectRoute.require(location, owner.storageType(), root);
        this.retained = retained;
        this.historical = historical;
        boolean needsDrafts = mode == PaimonFileIoMode.CONDITIONAL_CREATE || mode == PaimonFileIoMode.STAGED;
        if (needsDrafts && (metadataLimit <= 0 || metadataLimit > MAX_METADATA_BYTES
                || stagingDirectory == null || !stagingDirectory.isAbsolute()
                || !Files.isDirectory(stagingDirectory))) {
            throw new IllegalArgumentException("Invalid bounded Paimon metadata staging configuration");
        }
        this.stagingDirectory = needsDrafts ? stagingDirectory.normalize() : null;
        this.metadataLimit = metadataLimit;
        this.accessor = owner.accessor(location.profile());
        if (accessor.storageType() != owner.storageType()) {
            throw new IllegalArgumentException("Paimon metadata accessor differs from its owned provider");
        }
        // A retained reader has its own provider, even when the writer was already qualified.
        if ((mode == PaimonFileIoMode.DISCOVERY || mode == PaimonFileIoMode.RETAINED)
                && !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Paimon metadata reader requires exact version reads");
        }
        this.stage = config == null ? null : new PaimonWriteStage(config.plan(),
                new PaimonReservedObjectWriter(config.plan(), config.ledger(), accessor, location,
                        reserveRead, readCheckpoint),
                config.admitted(), config.spoolLimit());
    }

    private record StageConfiguration(PaimonStagedObject.Plan plan,
            PaimonObjectReservationAuthority ledger, java.util.Optional<PaimonRetainedObjects> admitted,
            long spoolLimit) {}

    @Override public boolean isObjectStore() { return true; }

    @Override
    public void configure(CatalogContext ignored) {
        // Catalog reload cannot replace the stored provider or credentials.
    }

    @Override
    public void setRuntimeContext(Map<String, String> context) {
        if (!context.isEmpty()) {
            throw new IllegalArgumentException("Paimon metadata cannot replace its owned storage authority");
        }
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        String relative = object(path);
        boolean detached = historical != null && historical.controls(path);
        Lease lease = acquire(!detached);
        try {
            if (detached) {
                var input = historical.open(path);
                lease.close(); // Detached bounded catalog bytes retain no shared provider resources.
                return input;
            }
            var revision = retained == null && stage == null ? headRevision(relative)
                    : verified(path, relative).member().revision();
            if (mode == PaimonFileIoMode.DISCOVERY && revision.sizeBytes() > metadataLimit) {
                throw new IOException("Paimon metadata discovery object exceeds its byte limit");
            }
            return new VersionedInput(revision, lease);
        } catch (IOException | RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    private PaimonRetainedObjects.Verified verified(Path path, String relative) throws IOException {
        if (stage != null) {
            return PaimonRetainedObjects.verifyMember(accessor, location, relative, stage.member(path));
        }
        return retained.verify(accessor, location, path, relative);
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        if (overwrite && stage == null) {
            throw unsupported("Mutable Paimon metadata overwrite requires an authoritative commit contract");
        }
        String relative = object(path);
        Lease lease = acquire();
        try {
            if (stage == null) {
                requireConditionalCreate();
                return new StagedOutput(relative, lease, null);
            }
            var permit = stage.beginFile(path, metadataLimit, overwrite);
            try {
                return new StagedOutput(relative, lease, permit);
            } catch (IOException | RuntimeException | Error failure) {
                stage.fail();
                permit.close();
                throw failure;
            }
        } catch (IOException | RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    @Override
    public boolean tryToWriteAtomic(Path path, String content) throws IOException {
        String relative = object(path);
        try (Lease ignored = acquire()) {
            if (stage == null) requireConditionalCreate();
            long limit = Math.min(metadataLimit, MAX_ATOMIC_STRING_BYTES);
            if (content.length() > limit) throw new IOException("Paimon atomic metadata exceeds its byte limit");
            byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            if (bytes.length > limit) throw new IOException("Paimon atomic metadata exceeds its byte limit");
            if (stage != null) {
                try (var permit = stage.begin(path.toString(), 0)) {
                    stage.put(permit, path.toString(), new java.io.ByteArrayInputStream(bytes), bytes.length,
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
                    return true;
                }
            }
            return create(relative, new java.io.ByteArrayInputStream(bytes), bytes.length);
        }
    }

    private boolean create(String relative, InputStream input, long size) throws IOException {
        var result = accessor.createIfAbsent(location, relative, input, size, CONTENT_TYPE);
        if (result.isEmpty()) return false;
        var receipt = requireVersion(result.orElseThrow());
        if (!receipt.path().equals(relative) || receipt.size() != size) {
            throw new IOException("Paimon metadata conditional write receipt differs from its exact input");
        }
        return true;
    }

    void requireRetainedScope(org.pangrova.protocol.catalog.CatalogObjectMembership.Scope scope) {
        requireRetainedInput();
        retained.requireScope(scope);
    }

    private void requireRetainedInput() {
        if (retained == null) throw unsupported("Historical Paimon input requires frozen version membership");
    }

    /** Borrow the same complete immutable parent inventory for a dedicated Worker staging view. */
    PaimonRetainedObjects retainedInventory() throws IOException {
        requireRetainedInput();
        try (Lease ignored = acquire()) {
            return retained;
        }
    }

    /** A historical declaration must be read from the original parent, even during an issued append. */
    void requireSchemaDigest(Path schema, byte[] bytes) throws IOException {
        if (retained == null && stage == null) throw unsupported("No accepted Paimon schema membership");
        try (Lease ignored = acquire()) {
            var receipt = verified(schema, object(schema)).member();
            if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(receipt.sha256(),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes))) {
                throw new IOException("Paimon historical schema differs from its accepted digest");
            }
        }
    }

    PaimonRetainedObjects.Member admittedMember(String uri) throws IOException {
        requireRetainedInput();
        var path = new Path(uri);
        String relative = object(path);
        try (Lease ignored = acquire()) {
            return retained.verify(accessor, location, path, relative).member();
        }
    }

    private void requireCurrentView() {
        if (retained != null || stage != null) throw unsupported("Paimon generation cannot list current storage");
    }

    private void requireConditionalCreate() {
        requireCurrentView();
        if (mode != PaimonFileIoMode.CONDITIONAL_CREATE) {
            throw unsupported("Paimon metadata discovery is read-only");
        }
        if (!accessor.supportsExactConditionalCreate(location)) {
            throw unsupported("Backend lacks versioned atomic create; use authoritative external commit coordination");
        }
    }

    private FileStat head(String relative) throws IOException {
        try {
            FileStat stat = accessor.head(location, relative);
            if (!relative.equals(stat.path())) {
                throw new IOException("Paimon metadata HEAD escaped its requested object");
            }
            return stat;
        } catch (PangrovaException failure) {
            throw headFailure(relative, failure);
        }
    }

    private ExactObjectRevision headRevision(String relative) throws IOException {
        try {
            var receipt = accessor.headExactVersion(location, relative);
            if (!relative.equals(location.requireRevisionPath(accessor.storageType(), receipt))) {
                throw new IOException("Paimon metadata receipt escaped its requested object");
            }
            return receipt;
        } catch (PangrovaException failure) {
            throw headFailure(relative, failure);
        }
    }

    private static IOException headFailure(String relative, PangrovaException failure) {
        if (failure.getErrorCode() == PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) {
            var missing = new FileNotFoundException(relative);
            missing.initCause(failure);
            return missing;
        }
        return new IOException("Paimon metadata HEAD failed", failure);
    }

    private static FileStat requireVersion(FileStat stat) throws IOException {
        if (stat.immutableVersionId() == null) {
            throw new IOException("Paimon metadata requires an exact immutable provider version");
        }
        return stat;
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        String relative = relative(path);
        try (Lease ignored = acquire()) {
            if (historical != null && historical.controls(path)) {
                return new Status(path, historical.size(path), historical.committedAt(), false);
            }
            if (retained != null || stage != null) {
                if (stage != null && (relative.isEmpty() || stage.isSchemaDirectory(path))) {
                    if (!relative.isEmpty()) stage.member(stage.schemaPath());
                    return new Status(path, 0, -1, true);
                }
                if (relative.isEmpty()) throw new IOException("Retained Paimon metadata has no directory view");
                return status(verified(path, relative).stat());
            }
            if (!relative.isEmpty()) {
                try {
                    return status(requireVersion(head(relative)));
                } catch (FileNotFoundException ignoredMissing) {
                    // Directory existence is derived only from a nonempty scoped listing.
                }
            }
        }
        if (listFilesIterative(path, true).hasNext()) {
            return new Status(path, 0, -1, true);
        }
        throw new FileNotFoundException(path.toString());
    }

    @Override
    public boolean exists(Path path) throws IOException {
        try {
            getFileStatus(path);
            return true;
        } catch (FileNotFoundException missing) {
            return false;
        }
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        if (stage != null && stage.isSchemaDirectory(path)) {
            // SchemaManager.latest() requires a directory projection. Only the exact planned schema is visible,
            // and opening its bytes still validates the admitted provider version.
            return new FileStatus[]{getFileStatus(stage.schemaPath())};
        }
        requireCurrentView();
        FileStatus selected = getFileStatus(path);
        if (!selected.isDir()) return new FileStatus[]{selected};
        String prefix = relative(path);
        String childPrefix = prefix.isEmpty() ? "" : prefix + "/";
        var iterator = listFilesIterative(path, true);
        var children = new LinkedHashMap<String, FileStatus>();
        while (iterator.hasNext()) {
            FileStatus item = iterator.next();
            String suffix = object(item.getPath()).substring(childPrefix.length());
            int separator = suffix.indexOf('/');
            String child = separator < 0 ? suffix : suffix.substring(0, separator);
            var status = separator < 0 ? item
                    : new Status(new Path(warehouse + "/" + childPrefix + child), 0, -1, true);
            var previous = children.putIfAbsent(child, status);
            if (previous != null && previous.isDir() != status.isDir()) {
                throw new IOException("Paimon metadata namespace has ambiguous file/directory membership");
            }
            if (children.size() > MAX_DIRECTORY_ENTRIES) {
                throw new IOException("Paimon metadata directory exceeds its qualification bound");
            }
        }
        return children.values().toArray(FileStatus[]::new);
    }

    @Override
    public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive) throws IOException {
        requireCurrentView();
        synchronized (this) {
            requireOpen();
            return new Listing(relative(path), recursive);
        }
    }

    @Override public boolean mkdirs(Path path) { throw unsupported("Object directory creation is unqualified"); }
    @Override public boolean delete(Path path, boolean recursive) {
        if (stage != null && !recursive) {
            object(path);
            // Official CommitCleaner makes best-effort requests, even after an uncertain commit. A false
            // response preserves the durable reservation and exact bytes; it is never an expiry acknowledgement.
            return false;
        }
        throw unsupported("Paimon metadata deletion requires logical retirement and exact reclaim authority");
    }
    @Override public boolean rename(Path from, Path to) {
        throw unsupported("Object rename cannot prove atomic Paimon metadata publication");
    }
    @Override public TwoPhaseOutputStream newTwoPhaseOutputStream(Path path, boolean overwrite) {
        throw unsupported("Paimon object multipart metadata publication is unqualified");
    }

    private static UnsupportedOperationException unsupported(String message) {
        return new UnsupportedOperationException(message);
    }

    private String relative(Path path) {
        String value = StorageObjectScope.contained(scheme, warehouse, path.toString()).replaceAll("/+$", "");
        return value.equals(warehouse) ? "" : value.substring(warehouse.length() + 1);
    }

    private String object(Path path) {
        StorageObjectScope.object(scheme, warehouse, path.toString());
        String value = relative(path);
        location.key(value);
        return value;
    }

    private FileStatus status(FileStat stat) {
        location.key(stat.path());
        String uri = warehouse + "/" + stat.path();
        StorageObjectScope.object(scheme, warehouse, uri);
        return new Status(new Path(uri), stat.size(), stat.lastModified().toEpochMilli(), false);
    }

    private record Status(Path path, long size, long modified, boolean directory) implements FileStatus {
        @Override public long getLen() { return size; }
        @Override public boolean isDir() { return directory; }
        @Override public Path getPath() { return path; }
        @Override public long getModificationTime() { return modified; }
    }

    private final class Listing implements RemoteIterator<FileStatus> {
        private final String prefix;
        private final boolean recursive;
        private Iterator<FileStat> page = List.<FileStat>of().iterator();
        private String token;
        private boolean done;
        private int pages;
        private FileStatus next;

        private Listing(String prefix, boolean recursive) {
            this.prefix = prefix;
            this.recursive = recursive;
        }

        @Override
        public boolean hasNext() throws IOException {
            try (Lease ignored = acquire()) {
                while (next == null) {
                    if (!page.hasNext()) {
                        if (done) return false;
                        loadPage();
                    } else {
                        FileStat stat = page.next();
                        String directory = prefix.isEmpty() ? "" : prefix + "/";
                        if (!stat.path().startsWith(directory) || stat.path().length() <= directory.length()) {
                            throw new IOException("Paimon metadata listing escaped its requested directory");
                        }
                        if (recursive || !stat.path().substring(directory.length()).contains("/")) {
                            next = status(stat);
                        }
                    }
                }
                return true;
            }
        }

        private void loadPage() throws IOException {
            if (++pages > MAX_LIST_PAGES) throw new IOException("Paimon metadata listing exceeds page bound");
            org.pangrova.filesystem.api.object.FileListing result;
            try {
                result = accessor.list(location, prefix, token, LIST_PAGE_SIZE);
            } catch (PangrovaException failure) {
                throw new IOException("Paimon metadata listing failed", failure);
            }
            if (result.files().size() > LIST_PAGE_SIZE || (result.hasMore() && result.nextPageToken().equals(token))) {
                throw new IOException("Paimon metadata listing returned invalid page progress");
            }
            page = result.files().iterator();
            token = result.nextPageToken();
            done = !result.hasMore();
        }

        @Override
        public FileStatus next() throws IOException {
            if (!hasNext()) throw new java.util.NoSuchElementException();
            FileStatus result = next;
            next = null;
            return result;
        }
    }

    private final class VersionedInput extends SeekableInputStream {
        private final ExactObjectRevision admitted;
        private final Lease lease;
        private final Runnable checkpoint = PaimonCompactionCheckpoint.forStream(readCheckpoint);
        private final Runnable progress = PaimonCompactionCheckpoint.progress(checkpoint);
        private ExactObjectRangeWindow window;
        private long position;
        private boolean streamClosed;
        private boolean released;

        private VersionedInput(ExactObjectRevision admitted, Lease lease) {
            this.admitted = admitted;
            this.lease = lease;
        }

        @Override
        public void seek(long target) throws IOException {
            ensureOpen();
            if (target < 0 || target > admitted.sizeBytes()) {
                throw new IOException("Paimon metadata seek outside object");
            }
            if (target != position) {
                closeWindow();
                position = target;
            }
        }

        @Override public long getPos() { return position; }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            ensureOpen();
            Objects.checkFromIndexSize(offset, length, buffer.length);
            if (length == 0) return 0;
            if (position == admitted.sizeBytes()) return -1;
            try {
                if (window == null) openWindow();
                progress.run();
                int count = window.read(buffer, offset, length);
                if (window.complete()) {
                    closeWindow();
                    checkpoint.run();
                } else {
                    progress.run();
                }
                // The caller must discard the buffer on failure. Never commit a
                // cancelled read or a final chunk whose close did not join.
                position += count;
                return count;
            } catch (IOException | RuntimeException | Error failure) {
                // Terminate this response without replaying the read. A failed
                // close retains both the original handle and the stream lease.
                if (!streamClosed) {
                    streamClosed = true;
                    try {
                        closeWindow();
                    } catch (IOException | RuntimeException | Error cleanup) {
                        if (cleanup != failure) failure.addSuppressed(cleanup);
                    }
                }
                throw failure;
            }
        }

        private void openWindow() throws IOException {
            int size = (int) Math.min(READ_WINDOW_BYTES, admitted.sizeBytes() - position);
            checkpoint.run();
            try {
                reserveRead.accept(size);
            } catch (java.io.UncheckedIOException failure) {
                throw failure.getCause();
            }
            // Cancellation can race budget admission. Keep the original charge
            // even when the provider has not yet been entered.
            checkpoint.run();
            window = ExactObjectRangeWindow.open(accessor, location, admitted, position, size);
        }

        private void ensureOpen() throws IOException {
            if (streamClosed) throw new IOException("Paimon metadata stream is closed");
        }

        private void closeWindow() throws IOException {
            if (window != null) {
                try {
                    window.close();
                } catch (IOException | RuntimeException | Error failure) {
                    // Do not lose the handle or grant retirement after unproven close.
                    streamClosed = true;
                    throw failure;
                }
                window = null;
            }
        }

        @Override
        public void close() throws IOException {
            if (released) return;
            streamClosed = true;
            closeWindow();
            lease.close();
            released = true;
        }
    }

    private final class StagedOutput extends PositionOutputStream {
        private final String relative;
        private final Lease lease;
        private final java.nio.file.Path draft;
        private final OutputStream output;
        private long position;
        private boolean failed;
        private boolean streamClosed;
        private Throwable terminalFailure;

        private final PaimonWriteStage.Draft permit;
        private final java.security.MessageDigest digest = org.pangrova.common.crypto.Sha256Digests.sha256();

        private StagedOutput(String relative, Lease lease, PaimonWriteStage.Draft permit) throws IOException {
            this.relative = relative;
            this.lease = lease;
            this.permit = permit;
            draft = Files.createTempFile(stagingDirectory, "paimon-metadata-", ".tmp");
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

        @Override public long getPos() { return position; }
        @Override public void write(int value) throws IOException { write(new byte[]{(byte) value}, 0, 1); }
        @Override public void write(byte[] data) throws IOException { write(data, 0, data.length); }

        @Override
        public void write(byte[] data, int offset, int length) throws IOException {
            if (streamClosed || failed) throw new IOException("Paimon metadata output is no longer writable");
            try {
                Objects.checkFromIndexSize(offset, length, data.length);
            } catch (RuntimeException failure) {
                failed = true;
                throw failure;
            }
            if (length > metadataLimit - position) {
                failed = true;
                throw new IOException("Paimon metadata staging byte limit exceeded");
            }
            try {
                output.write(data, offset, length);
                if (stage != null) digest.update(data, offset, length);
                position += length;
            } catch (IOException | RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public void flush() throws IOException {
            if (streamClosed || failed) throw new IOException("Paimon metadata output is no longer writable");
            try {
                output.flush();
            } catch (IOException | RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            if (streamClosed) {
                if (terminalFailure != null) {
                    throw new IOException("Paimon metadata output did not close successfully", terminalFailure);
                }
                return;
            }
            streamClosed = true;
            Throwable failure = null;
            try {
                output.close();
                if (failed) throw new IOException("Paimon metadata draft aborted after write failure");
                if (Files.size(draft) != position) throw new IOException("Paimon metadata draft length differs");
                try (var input = Files.newInputStream(draft)) {
                    if (stage != null) {
                        stage.put(permit, warehouse + "/" + relative, input, position,
                                java.util.HexFormat.of().formatHex(digest.digest()));
                    } else if (!create(relative, input, position)) {
                        throw new IOException("Paimon immutable metadata object already exists");
                    }
                }
            } catch (IOException | RuntimeException | Error error) {
                failure = error;
                terminalFailure = error;
                if (stage != null) stage.fail();
                throw error;
            } finally {
                try {
                    Files.deleteIfExists(draft);
                } catch (IOException cleanup) {
                    if (failure != null) failure.addSuppressed(cleanup);
                    else {
                        terminalFailure = cleanup;
                        if (stage != null) stage.fail();
                        throw cleanup;
                    }
                } finally {
                    if (permit != null) permit.close();
                    lease.close();
                }
            }
        }
    }

    private Lease acquire() throws IOException {
        return acquire(false);
    }

    private synchronized Lease acquire(boolean read) throws IOException {
        requireOpen();
        // Fail before opening another provider response; blocking here could
        // deadlock a single SDK operation that needs to open another stream.
        if (read && activeReads >= MAX_READ_STREAMS) {
            throw new IOException("Paimon metadata provider read stream limit reached");
        }
        var lease = new Lease(read);
        active++;
        if (read) activeReads++;
        return lease;
    }

    // The caller holds the same monitor as admission, lease release and shutdown.
    private void requireOpen() throws IOException {
        switch (state) {
            case OPEN -> { }
            case DRAINING -> throw new IOException("Paimon metadata provider is draining");
            case CLOSED -> throw new IOException("Paimon metadata provider is closed");
            case FAILED -> throw new IOException("Paimon metadata provider retirement failed", closeFailure);
            default -> throw new IllegalStateException("Unknown Paimon metadata provider state");
        }
    }

    private final class Lease implements AutoCloseable {
        private final boolean read;
        private boolean released;

        private Lease(boolean read) {
            this.read = read;
        }

        @Override
        public void close() {
            synchronized (PaimonSharedObjectFileIO.this) {
                if (!released) {
                    released = true;
                    active--;
                    if (read) activeReads--;
                }
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (state == PaimonFileIoState.FAILED) throw new IOException("Paimon metadata provider retirement failed",
                closeFailure);
        if (state == PaimonFileIoState.CLOSED) return;
        // Close admission before testing drain. An unsuccessful first close
        // cannot reopen the shared provider to new readers or operations.
        state = PaimonFileIoState.DRAINING;
        if (active != 0) throw new IOException("Paimon metadata provider has active streams or operations");
        try {
            owner.close();
            state = PaimonFileIoState.CLOSED;
        } catch (RuntimeException | Error failure) {
            closeFailure = new IOException("Paimon metadata provider retirement failed", failure);
            state = PaimonFileIoState.FAILED;
            throw closeFailure;
        }
    }

    @Serial
    private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("Paimon metadata provider authority is process-owned");
    }

    @Serial
    private void readObject(ObjectInputStream ignored) throws InvalidObjectException {
        throw new InvalidObjectException("Paimon metadata I/O requires its original provider and live read authority");
    }

    @Serial
    private void readObjectNoData() throws InvalidObjectException {
        throw new InvalidObjectException("Paimon metadata I/O requires its original provider and live read authority");
    }
}
