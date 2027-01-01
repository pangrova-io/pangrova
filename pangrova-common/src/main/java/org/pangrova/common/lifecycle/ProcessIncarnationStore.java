package org.pangrova.common.lifecycle;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.common.concurrency.ThreadSafe;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Durable Process execution incarnations, protected by a process-exclusive local directory lock.
 * Every incarnation is forced before it can admit work. Acquiring the same lock proves every
 * recorded predecessor has relinquished all execution ownership, either through a joined shutdown
 * or JVM termination. The directory must remain on one local filesystem and must never be copied,
 * replaced or shared with another independently running Process.
 */
@ThreadSafe
public final class ProcessIncarnationStore {
    private static final int MAGIC = 0x50474931;
    private static final int UUID_BYTES = 16;
    private static final int HASH_BYTES = 32;
    private static final int HEADER_BYTES = Integer.BYTES + UUID_BYTES + HASH_BYTES;
    private static final int RECORD_BYTES = UUID_BYTES + HASH_BYTES;
    private static final String LEDGER = "incarnations.bin";
    private static final Set<Path> OWNED_DIRECTORIES = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final Path directory;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final Identity identity;
    private final Set<String> retired;
    private final AtomicBoolean closing = new AtomicBoolean();
    private final Set<String> authorities = new HashSet<>();
    private boolean authorityAdmissionSealed;
    private volatile boolean closed;

    private ProcessIncarnationStore(Path directory, FileChannel channel, FileLock lock,
                                            Identity identity, Set<String> retired) {
        this.directory = directory;
        this.lockChannel = channel;
        this.lock = lock;
        this.identity = identity;
        this.retired = Set.copyOf(retired);
    }

    /** Both components are opaque UUIDs; a Process ID or network address is not execution identity. */
    public record Identity(String ownershipDomainId, String incarnationId) {}

    /** Acquires exclusive ownership and durably publishes a fresh execution incarnation. */
    public static ProcessIncarnationStore open(Path directory) {
        FileChannel channel = null;
        FileLock lock = null;
        Path root = null;
        boolean claimed = false;
        try {
            Files.createDirectories(directory);
            root = directory.toRealPath();
            if (!OWNED_DIRECTORIES.add(root)) {
                throw new IllegalStateException("Process admission directory is already owned");
            }
            claimed = true;
            channel = FileChannel.open(root.resolve("ownership.lock"), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            lock = channel.tryLock();
            if (lock == null) throw new IllegalStateException("Process admission directory is already owned");
            syncDirectory(root);
            return initialize(root, channel, lock);
        } catch (IOException | RuntimeException failure) {
            closeFailedStart(lock, channel, failure);
            if (claimed) OWNED_DIRECTORIES.remove(root);
            if (failure instanceof IOException io) {
                throw new UncheckedIOException("Cannot open Process admission state", io);
            }
            throw (RuntimeException) failure;
        }
    }

    private static ProcessIncarnationStore initialize(Path root, FileChannel channel,
                                                              FileLock lock) throws IOException {
        Path ledger = root.resolve(LEDGER);
        // Enrollment observes the published name from another JVM. Never expose a header without
        // the first complete, forced incarnation record at that name.
        boolean first = !Files.exists(ledger, LinkOption.NOFOLLOW_LINKS);
        Path target = first ? prepareLedger(root) : ledger;
        try (FileChannel data = FileChannel.open(target, StandardOpenOption.READ,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            LedgerHistory history = readHistory(data);
            // A torn final startup record was never durably published to an admission caller.
            // Complete records with a bad checksum are corruption, never a recoverable tail.
            if (data.position() != data.size()) data.truncate(data.position());
            UUID incarnation = UUID.randomUUID();
            ByteBuffer record = ByteBuffer.allocate(RECORD_BYTES);
            putUuid(record, incarnation);
            record.put(recordHash(history.lastHash(), incarnation)).flip();
            writeFully(data, record);
            data.force(true);
            if (first) {
                Files.move(target, ledger, StandardCopyOption.ATOMIC_MOVE);
                syncDirectory(root);
            }
            return new ProcessIncarnationStore(root, channel, lock,
                    new Identity(history.domain().toString(), incarnation.toString()), history.incarnations());
        }
    }

    /** Reads the last complete identity from an operator-owned directory without acquiring Process ownership. */
    public static Identity readPublishedIdentity(Path directory) throws IOException {
        try (var data = FileChannel.open(directory.resolve(LEDGER), StandardOpenOption.READ,
                LinkOption.NOFOLLOW_LINKS)) {
            LedgerHistory history = readHistory(data);
            if (history.latest() == null || data.position() != data.size()) {
                throw new IOException("Incomplete Process incarnation publication");
            }
            return new Identity(history.domain().toString(), history.latest().toString());
        }
    }

    private record LedgerHistory(UUID domain, UUID latest, Set<String> incarnations, byte[] lastHash) {}

    private static LedgerHistory readHistory(FileChannel data) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        readFully(data, header);
        byte[] encoded = header.array();
        byte[] previous = Sha256Digests.sha256()
                .digest(java.util.Arrays.copyOf(encoded, Integer.BYTES + UUID_BYTES));
        header.flip();
        if (header.getInt() != MAGIC) throw new IOException("Unknown Process incarnation ledger format");
        UUID domain = readUuid(header);
        byte[] stored = new byte[HASH_BYTES];
        header.get(stored);
        if (!MessageDigest.isEqual(previous, stored)) {
            throw new IOException("Corrupt Process incarnation ledger header");
        }
        Set<String> incarnations = new HashSet<>();
        UUID latest = null;
        while (data.size() - data.position() >= RECORD_BYTES) {
            ByteBuffer record = ByteBuffer.allocate(RECORD_BYTES);
            readFully(data, record);
            record.flip();
            UUID incarnation = readUuid(record);
            record.get(stored);
            previous = recordHash(previous, incarnation);
            if (!MessageDigest.isEqual(previous, stored) || !incarnations.add(incarnation.toString())) {
                throw new IOException("Corrupt Process incarnation ledger record");
            }
            latest = incarnation;
        }
        return new LedgerHistory(domain, latest, incarnations, previous);
    }

    private static Path prepareLedger(Path root) throws IOException {
        Path pending = root.resolve("incarnations.pending");
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        header.putInt(MAGIC);
        putUuid(header, UUID.randomUUID());
        byte[] identity = java.util.Arrays.copyOf(header.array(), Integer.BYTES + UUID_BYTES);
        header.put(Sha256Digests.sha256().digest(identity)).flip();
        try (FileChannel data = FileChannel.open(pending, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            writeFully(data, header);
        }
        return pending;
    }

    public Identity identity() {
        requireOwned();
        return identity;
    }

    /** Prevents rebuilding an in-memory admission authority under an already used incarnation. */
    public void claimAuthority(String authority) {
        synchronized (authorities) {
            requireOwned();
            if (authorityAdmissionSealed) {
                throw new IllegalStateException("Execution authority admission is sealed for shutdown");
            }
            if (authority == null || authority.isBlank() || !authorities.add(authority)) {
                throw new IllegalStateException("Execution authority is already claimed or invalid: " + authority);
            }
        }
    }

    /**
     * Fixed original physical Stage positive-ACK custody directory under this same process-exclusive lock.
     * No general storage capability, additional process identity or distributed authorization.
     */
    public Path claimOriginalStagePositiveAckDirectory() throws IOException {
        claimAuthority("original-stage-positive-ack-custody");
        return privateDirectory("original-stage-positive-ack");
    }

    /** Original operation locators live only under the exclusive coordinator ledger lock. */
    public Path claimCoordinatorReservationDirectory() throws IOException {
        claimAuthority("coordinator-reservation-operations");
        return privateDirectory("coordinator-reservations");
    }

    private Path privateDirectory(String name) throws IOException {
        Path custody = directory.resolve(name);
        try {
            Files.createDirectory(custody, java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                    java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
            syncDirectory(directory);
        } catch (java.nio.file.FileAlreadyExistsException existing) {
            if (!Files.isDirectory(custody, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Invalid process directory " + name, existing);
            }
        }
        if (!Files.isDirectory(custody, LinkOption.NOFOLLOW_LINKS)
                || !directory.equals(custody.toRealPath().getParent())
                || !Files.getPosixFilePermissions(custody, LinkOption.NOFOLLOW_LINKS).equals(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))) {
            throw new IOException("Process directory changed ownership " + name);
        }
        return custody;
    }

    /** Unknown domains/incarnations never establish physical exit. */
    public boolean isRetired(Identity target) {
        requireOwned();
        return identity.ownershipDomainId().equals(target.ownershipDomainId())
                && retired.contains(target.incarnationId());
    }

    /** Returns the immutable history from the currently owned local directory. */
    public Set<String> retiredIncarnations() {
        requireOwned();
        return retired;
    }

    /**
     * Runs the real shutdown join before releasing the exclusive lock. A failed join retains
     * ownership and can be retried. This is intentionally not AutoCloseable: generic resource
     * cleanup must not release physical-exit authority before all execution owners have joined.
     */
    public void closeAfterDrain(Runnable drain) {
        synchronized (authorities) {
            if (closed) return;
            authorityAdmissionSealed = true;
            if (!closing.compareAndSet(false, true)) {
                throw new IllegalStateException("Process incarnation shutdown is already running");
            }
        }
        try {
            drain.run();
            lock.release();
            lockChannel.close();
            closed = true;
            OWNED_DIRECTORIES.remove(directory);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot release Process admission ownership", failure);
        } finally {
            closing.set(false);
        }
    }

    private void requireOwned() {
        if (closed || !lock.isValid()) throw new IllegalStateException("Process admission incarnation is closed");
    }

    private static byte[] recordHash(byte[] previous, UUID incarnation) {
        ByteBuffer value = ByteBuffer.allocate(HASH_BYTES + UUID_BYTES).put(previous);
        putUuid(value, incarnation);
        return Sha256Digests.sha256().digest(value.array());
    }

    private static UUID readUuid(ByteBuffer value) {
        return new UUID(value.getLong(), value.getLong());
    }

    private static void putUuid(ByteBuffer value, UUID uuid) {
        value.putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) throw new IOException("Truncated Process incarnation ledger header");
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) channel.write(buffer);
    }

    private static void syncDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static void closeFailedStart(FileLock lock, FileChannel channel, Throwable failure) {
        try {
            if (lock != null) lock.release();
            if (channel != null) channel.close();
        } catch (IOException cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
        }
    }
}
