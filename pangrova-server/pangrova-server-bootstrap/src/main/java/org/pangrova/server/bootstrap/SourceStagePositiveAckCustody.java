package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/** Local original positive SDK ACK custody under the actual process-exclusive physical owner, never a Meta ledger. */
@Internal
public final class SourceStagePositiveAckCustody {
    private static final int MAGIC = 0x50534131;
    private static final int MAX_RECORD_BYTES = 8192;
    private static final int MAX_RECORDS = 256;
    private static final Pattern RECORD_NAME = Pattern.compile("([0-9a-f]{64})\\.(ack|pending)");
    private static final int MAX_ENDPOINT_BYTES = 300;
    private static final int MAX_TEXT_BYTES = 2048;
    private static final int UUID_TEXT_BYTES = 36;
    private static final int FULL_CUT_BYTES = 3 * Long.BYTES;
    private static final int CLOCK_BYTES = Long.BYTES + Integer.BYTES;
    private final ProcessIncarnationStore process;
    private final Path directory;
    private final PosixFileAttributes claimedDirectory;
    private final Set<String> locallyReserved = new HashSet<>();

    /** Opens the sole bounded original positive ACK custody under the same owned process. */
    public SourceStagePositiveAckCustody(ProcessIncarnationStore process) throws IOException {

        this.process = Objects.requireNonNull(process);
        directory = process.claimOriginalStagePositiveAckDirectory();
        claimedDirectory = Files.readAttributes(directory, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        countRecords();
        // An existing complete record must be internally canonical in this same physical owner.
        try (var files = Files.newDirectoryStream(directory, "*.ack")) {
            for (Path file : files) {
                var positive = readFile(file);
                if (!file.equals(file(name(positive.key())))) {
                    throw new IOException("Original ACK filename differs from canonical key");
                }
            }
        }
    }

    /** Exact immutable reservation owner; no physical START or current authorization from this local value. */
    record Key(String execution, String fingerprint, String invocation, String requestSha256, int purpose,
            RaftLogId reserved, String actorCert, long actorRevision, String physicalEndpoint, ObjectTarget target) {
        Key {
            Objects.requireNonNull(target);
            if (execution == null || execution.isBlank()
                    || execution.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 128
                    || invocation == null || !invocation.matches("[0-9a-f]{32}")
                    || physicalEndpoint == null
                            || physicalEndpoint.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                        > MAX_ENDPOINT_BYTES
                    || purpose < 1 || purpose > 5 || actorRevision <= 0 || !Sha256Digests.isSha256Hex(fingerprint)
                    || !Sha256Digests.isSha256Hex(requestSha256) || !Sha256Digests.isSha256Hex(actorCert)) {
                throw new IllegalArgumentException("Invalid original Stage ACK custody identity");
            }
            reserved = custodyCut(reserved);
            target.requireLimit(maxPurpose(purpose));
        }

        @Override public RaftLogId reserved() { return reserved.toBuilder().build(); }
    }

    record Start(RaftLogId committed, ByteString operation, String digest, String slotSha256) {

        Start {
            committed = custodyCut(committed);
            if (operation.isEmpty() || operation.size() > 128 || !Sha256Digests.isSha256Hex(digest)
                    || !Sha256Digests.isSha256Hex(slotSha256)) {
                throw new IllegalArgumentException("Invalid original Stage START custody");
            }
            operation = MetaWireCodec.snapshot(operation);
        }

        @Override public RaftLogId committed() { return committed.toBuilder().build(); }
        @Override public ByteString operation() { return MetaWireCodec.snapshot(operation); }
    }

    public record Attempt(ByteString operation, Instant deadline, RaftLogId selectedCut, int ordinal,
            Optional<ByteString> previousOperation) {
        public Attempt {
            Objects.requireNonNull(operation);
            Objects.requireNonNull(deadline);
            Objects.requireNonNull(previousOperation);
            selectedCut = custodyCut(selectedCut);
            if (operation.size() != 32 || ordinal < 1 || ordinal > 16 || previousOperation.isPresent() != (ordinal > 1)
                    || previousOperation.filter(id -> id.size() != 32).isPresent()) {
                throw new IllegalArgumentException("Invalid original local custody attempt");
            }
            operation = MetaWireCodec.snapshot(operation);
            previousOperation = previousOperation.map(MetaWireCodec::snapshot);
        }

        @Override public ByteString operation() { return MetaWireCodec.snapshot(operation); }
        @Override public RaftLogId selectedCut() { return selectedCut.toBuilder().build(); }
        @Override public Optional<ByteString> previousOperation() {
            return previousOperation.map(MetaWireCodec::snapshot);
        }
    }

    public record Captured(ObjectRef ref, Attempt attempt) {}

    private record Positive(ProcessIncarnationStore.Identity origin, Key key, Start start, ObjectRef ref,
            Attempt attempt) {}

    /** Local capacity is checked before the original physical START, without creating authority. */
    synchronized Reservation reserve(Key key) throws IOException {
        process.identity();
        String name = name(key);
        // Exact key bytes plus worst legal immutable SDK version and all attempt/cut framing.
        var keyBytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(keyBytes)) {
            writeKey(out, key);
        }
        int maximum = Math.addExact(keyBytes.size(), 4 + 2 * (2 + UUID_TEXT_BYTES) + FULL_CUT_BYTES + (2 + 128)
                + 2 * (2 + 64) + (2 + 1024) + (2 + 32) + CLOCK_BYTES + FULL_CUT_BYTES + 4 + (2 + 32) + 32);
        if (maximum > MAX_RECORD_BYTES) throw new IOException("Original local ACK worst record capacity unavailable");
        if (countRecords() + locallyReserved.size() >= MAX_RECORDS || locallyReserved.contains(name)
                || Files.exists(file(name), LinkOption.NOFOLLOW_LINKS) || Files.exists(pending(name),
                        LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Original local positive ACK custody capacity or identity unavailable");
        }
        locallyReserved.add(name);
        return new Reservation(this, key, name);
    }

    public static final class Reservation implements AutoCloseable {

        private final SourceStagePositiveAckCustody owner;
        private final Key key;
        private final String name;
        private boolean closed;

        private Reservation(SourceStagePositiveAckCustody owner, Key key, String name) {
            this.owner = owner;
            this.key = key;
            this.name = name;
        }
        @Override public void close() {
            owner.release(this);
        }
    }

    private synchronized void release(Reservation reservation) {

        if (!reservation.closed) {
            reservation.closed = true;
            locallyReserved.remove(reservation.name);
        }
    }

    /** Persist only the actual returned SDK version before attempting Meta ACK. */
    synchronized Captured capture(Reservation reservation, Key key, Start start, ObjectRef knownSdkRef,
            RaftLogId selectedCut, Instant ackDeadline) throws IOException {
        if (reservation.owner != this || reservation.closed || !reservation.key.equals(key)
                    || !locallyReserved.contains(reservation.name) || !strictAfter(start.committed(), key.reserved())) {
            throw new IOException("Original local ACK reservation differs");
        }
        key.target().requireMatches(knownSdkRef, maxPurpose(key.purpose()));
        var attempt = attempt(key, start, selectedCut, ackDeadline, 1, Optional.empty());
        var v = new Positive(process.identity(), key, start, knownSdkRef, attempt);
        write(v, reservation.name, false);
        release(reservation);
        return new Captured(knownSdkRef, attempt);
    }

    private void write(Positive positive, String name, boolean replace) throws IOException {

        requireDirectory();
        if (!replace && !Files.notExists(file(name), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Original local ACK already exists");
        }
        var raw = encode(positive);
        if (raw.length > MAX_RECORD_BYTES) throw new IOException("Original local ACK record exceeds bound");
        byte[] digest = Sha256Digests.sha256().digest(raw);
        var complete = ByteBuffer.allocate(raw.length + digest.length).put(raw).put(digest).flip();
        if (complete.remaining() > MAX_RECORD_BYTES) throw new IOException("Original local ACK record exceeds bound");
        Path tmp = pending(name);
        Files.createFile(tmp, PosixFilePermissions.asFileAttribute(
                PosixFilePermissions.fromString("rw-------")));
        try (var channel = FileChannel.open(tmp, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            while (complete.hasRemaining()) channel.write(complete);
            channel.force(true);
        }
        // Existing pending or positive file is never overwritten, adopted or deleted as a guessed success.
        if (replace) {
            if (!Files.exists(file(name), LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Original local ACK disappeared");
            }
            Files.move(tmp, file(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } else {
            if (Files.exists(file(name), LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Original local ACK already exists");
            }
            Files.move(tmp, file(name), StandardCopyOption.ATOMIC_MOVE);
        }
        syncDirectory();
    }

    /** Read only the exact original START and known provider version. */
    synchronized Optional<Captured> known(Key key, Start start) throws IOException {
        var positive = read(key);
        if (positive.isEmpty()) return Optional.empty();
        var v = positive.orElseThrow();
        if (!v.start().equals(start)) throw new IOException("Foreign original START in local ACK custody");
        return Optional.of(new Captured(v.ref(), v.attempt()));
    }

    /** Caller must have validated exact immutable old ACK Resolve-Missing and current original START. */
    synchronized Captured advance(Key key, Start start, Captured previous, RaftLogId selectedCut,
            Instant selectedObserved, Instant newDeadline) throws IOException {
        var v = read(key).orElseThrow(() -> new IOException("Missing original local positive ACK"));
        if (!v.start().equals(start) || !v.ref().equals(previous.ref()) || !v.attempt().equals(previous.attempt())
                || selectedObserved.isBefore(previous.attempt().deadline())
                || !newDeadline.isAfter(selectedObserved) || previous.attempt().ordinal() >= 16
                || !atOrAfter(selectedCut, previous.attempt().selectedCut())) {
            throw new IOException("Original positive ACK custody attempt cannot advance");
        }
        var attempt = attempt(key, start, selectedCut, newDeadline, previous.attempt().ordinal() + 1,
                Optional.of(previous.attempt().operation()));
        discardUncommittedReplacement(v);
        write(new Positive(v.origin(), key, start, v.ref(), attempt), name(key), true);
        return new Captured(v.ref(), attempt);
    }

    // The actual domain Selected owner checks each exact purpose cap before SDK IO.
    // This local custody record has only a conservative physical metadata ceiling.
    private static long maxPurpose(int purpose) {
        if (purpose < 1 || purpose > 5) throw new IllegalArgumentException("Unknown original response purpose");
        return 512L * 1024;
    }

    private static Attempt attempt(Key key, Start start, RaftLogId selected, Instant deadline, int ordinal,
            Optional<ByteString> previous) throws IOException {
        if (!atOrAfter(selected, start.committed())) {
            throw new IOException("Custody attempt predates original START");
        }
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            text(out, "PANGROVA-META-ORIGINAL-STAGE-ACK-ATTEMPT-V17");
            writeKey(out, key);
            writeCut(out, start.committed());
            blob(out, start.operation().toByteArray(), 128);
            text(out, start.digest());
            text(out, start.slotSha256());
            writeCut(out, selected);
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            out.writeInt(ordinal);
            if (previous.isPresent()) blob(out, previous.orElseThrow().toByteArray(), 32);
        }
        return new Attempt(ByteString.copyFrom(Sha256Digests.sha256().digest(bytes.toByteArray())), deadline,
                selected, ordinal, previous);
    }

    /** Caller passes only an actual selected committed terminal proof, not caller data. */
    synchronized void releaseCommitted(Key key, RaftLogId originalStart, ByteString startOperation, String startDigest,
            ObjectRef committedRef) throws IOException {
        var existing = read(key);
        if (existing.isEmpty()) return;
        var actual = existing.orElseThrow();
        if (!actual.start().committed().equals(originalStart) || !actual.start().operation().equals(startOperation)
                || !Sha256Digests.equalSha256(actual.start().digest(), startDigest)
                || !actual.ref().equals(committedRef)) {
            throw new IOException("Original terminal selected response differs from local SDK ACK");
        }
        discardUncommittedReplacement(actual);
        Files.delete(file(name(key)));
        syncDirectory();
    }

    // Only an explicit advance or committed release can retire an interrupted, unsubmitted successor.
    // Never adopt a pending file. A lone pending, a torn write or a different attempt stays quarantined.
    private void discardUncommittedReplacement(Positive original) throws IOException {
        Path path = pending(name(original.key()));
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return;
        var candidate = readFile(path);
        var prior = original.attempt();
        var next = candidate.attempt();
        if (!candidate.origin().equals(original.origin()) || !candidate.key().equals(original.key())
                || !candidate.start().equals(original.start()) || !candidate.ref().equals(original.ref())
                || next.ordinal() != prior.ordinal() + 1
                || !next.previousOperation().equals(Optional.of(prior.operation()))
                || !next.deadline().isAfter(prior.deadline()) || !atOrAfter(next.selectedCut(), prior.selectedCut())) {
            throw new IOException("Unrelated pending local ACK replacement");
        }
        Files.delete(path);
        syncDirectory();
    }

    private Optional<Positive> read(Key key) throws IOException {
        requireDirectory();
        Path path = file(name(key));
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return Optional.empty();
        Positive v = readFile(path);
        if (!v.key().equals(key)) throw new IOException("Foreign original local ACK key");
        return Optional.of(v);
    }

    private Positive readFile(Path path) throws IOException {

        var current = process.identity();
        requireRecord(path);
        byte[] bytes;
        try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            bytes = input.readNBytes(MAX_RECORD_BYTES + 1);
        }
        if (bytes.length <= 32 || bytes.length > MAX_RECORD_BYTES) {
            throw new IOException("Original local ACK record bounds");
        }
        var raw = Arrays.copyOf(bytes, bytes.length - 32);
        if (!MessageDigest.isEqual(Sha256Digests.sha256().digest(raw), Arrays.copyOfRange(bytes, raw.length,
                bytes.length))) {
            throw new IOException("Corrupt original local ACK record");
        }
        Positive v = decode(raw);
        if (!Arrays.equals(raw, encode(v))
                || !v.origin().ownershipDomainId().equals(current.ownershipDomainId())
                || !v.origin().equals(current) && !process.isRetired(v.origin())) {
            throw new IOException("Foreign original local positive ACK record");
        }
        return v;
    }

    private void requireDirectory() throws IOException {
        process.identity();
        var current = Files.readAttributes(directory, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!current.isDirectory() || !directory.toRealPath().equals(directory)
                || current.fileKey() == null || !current.fileKey().equals(claimedDirectory.fileKey())
                || !current.owner().equals(claimedDirectory.owner())
                || !current.permissions().equals(PosixFilePermissions.fromString("rwx------"))) {
            throw new IOException("Original local custody directory changed");
        }
    }

    private void requireRecord(Path path) throws IOException {
        var record = Files.readAttributes(path, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!record.isRegularFile() || !record.owner().equals(claimedDirectory.owner())
                || !record.permissions().equals(PosixFilePermissions.fromString("rw-------"))
                || ((Number) Files.getAttribute(path, "unix:nlink", LinkOption.NOFOLLOW_LINKS)).longValue() != 1
                || record.size() > MAX_RECORD_BYTES) {
            throw new IOException("Unrecognized original local ACK custody object");
        }
    }

    private int countRecords() throws IOException {
        requireDirectory();
        // One logical slot per key, including a pending-only capture. Replacement can leave both
        // filenames for one slot after a crash between the file fsync and atomic rename.
        var keys = new HashSet<String>();
        try (var files = Files.newDirectoryStream(directory)) {
            for (Path path : files) {
                Path fileName = path.getFileName();
                var match = RECORD_NAME.matcher(fileName == null ? "" : fileName.toString());
                if (!match.matches()) throw new IOException("Unrecognized original local ACK custody object");
                requireRecord(path);
                keys.add(match.group(1));
                if (keys.size() > MAX_RECORDS) throw new IOException("Original local ACK custody bound");
            }
        }
        return keys.size();
    }

    private Path file(String name) {

        return directory.resolve(name + ".ack");
    }
    private Path pending(String name) {
        return directory.resolve(name + ".pending");
    }
    private void syncDirectory() throws IOException {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ,
            LinkOption.NOFOLLOW_LINKS)) {
            channel.force(true);
        }
    }
    private static String name(Key key) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            writeKey(out, key);
        }
        return Sha256Digests.sha256Hex(bytes.toByteArray());
    }

    private static byte[] encode(Positive v) throws IOException {

        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            text(out, v.origin().ownershipDomainId());
            text(out, v.origin().incarnationId());
            writeKey(out, v.key());
            writeCut(out, v.start().committed());
            blob(out, v.start().operation().toByteArray(), 128);
            text(out, v.start().digest());
            text(out, v.start().slotSha256());
            text(out, v.ref().revision().versionId());
            var a = v.attempt();
            blob(out, a.operation().toByteArray(), 32);
            out.writeLong(a.deadline().getEpochSecond());
            out.writeInt(a.deadline().getNano());
            writeCut(out, a.selectedCut());
            out.writeInt(a.ordinal());
            if (a.previousOperation().isPresent()) blob(out, a.previousOperation().orElseThrow().toByteArray(), 32);
        }
        return bytes.toByteArray();
    }

    private static Positive decode(byte[] raw) throws IOException {

        try (var in = new DataInputStream(new ByteArrayInputStream(raw))) {
            if (in.readInt() != MAGIC) throw new IOException("Original local ACK format differs");
            var origin = new ProcessIncarnationStore.Identity(text(in), text(in));
            var key = readKey(in);
            var start = new Start(readCut(in), ByteString.copyFrom(blob(in, 128)), text(in), text(in));
            var ref = new ObjectRef(key.target().target().acknowledged(text(in)), key.target().contentSha256());
            var operation = ByteString.copyFrom(blob(in, 32));
            Instant deadline = Instant.ofEpochSecond(in.readLong(), in.readInt());
            RaftLogId selected = readCut(in);
            int ordinal = in.readInt();
            Optional<ByteString> previous = ordinal > 1 ? Optional.of(ByteString.copyFrom(blob(in,
                    32))) : Optional.empty();
            var a = attempt(key, start, selected, deadline, ordinal, previous);
            if (in.read() != -1 || !strictAfter(start.committed(), key.reserved())
                    || !a.operation().equals(operation)) throw new IOException("Original local ACK chronology differs");
            key.target().requireMatches(ref, maxPurpose(key.purpose()));
            return new Positive(origin, key, start, ref, a);
        } catch (RuntimeException invalid) {
            throw new IOException("Malformed original local ACK record", invalid);
        }
    }

    private static void writeKey(DataOutputStream out, Key key) throws IOException {

        text(out, key.execution());
        text(out, key.fingerprint());
        text(out, key.invocation());
        text(out, key.requestSha256());
        out.writeByte(key.purpose());
        writeCut(out, key.reserved());
        text(out, key.actorCert());
        out.writeLong(key.actorRevision());
        text(out, key.physicalEndpoint());
        text(out, key.target().target().provider().name());
        text(out, key.target().target().scopeSha256());
        text(out, key.target().target().objectKey());
        out.writeLong(key.target().target().sizeBytes());
        text(out, key.target().contentSha256());
    }

    private static Key readKey(DataInputStream in) throws IOException {

        String execution = text(in);
        String fingerprint = text(in);
        String invocation = text(in);
        String request = text(in);
        int purpose = in.readUnsignedByte();
        RaftLogId reserved = readCut(in);
        String actor = text(in);
        long revision = in.readLong();
        String endpoint = text(in);
        StorageType provider = StorageType.valueOf(text(in));
        String scope = text(in);
        String key = text(in);
        return new Key(execution, fingerprint, invocation, request, purpose, reserved, actor, revision, endpoint,
                new ObjectTarget(new ExactObjectRevision.Target(provider, scope, key, in.readLong()), text(in)));
    }

    private static RaftLogId custodyCut(RaftLogId cut) {
        requireCut(cut);
        // The durable identity encodes exactly three scalars. Never discard additional identity fields.
        MetaWireCodec.requireKnown(cut);
        return cut.toBuilder().build();
    }

    private static void requireCut(RaftLogId v) {

        if (!v.hasTerm() || !v.hasNodeId() || !v.hasIndex() || v.getIndex() == 0) {
            throw new IllegalArgumentException("Missing original full Raft cut");
        }
    }
    private static boolean atOrAfter(RaftLogId a, RaftLogId b) {
        return a.equals(b) || strictAfter(a, b);
    }
    private static boolean strictAfter(RaftLogId a, RaftLogId b) {
        return Long.compareUnsigned(a.getIndex(), b.getIndex()) > 0 && Long.compareUnsigned(a.getTerm(),
                b.getTerm()) >= 0
                && (a.getTerm() != b.getTerm() || a.getNodeId() == b.getNodeId());
    }
    private static void writeCut(DataOutputStream out, RaftLogId v) throws IOException {
        requireCut(v);
        out.writeLong(v.getTerm());
        out.writeLong(v.getNodeId());
        out.writeLong(v.getIndex());
    }
    private static RaftLogId readCut(DataInputStream in) throws IOException {
        return RaftLogId.newBuilder().setTerm(in.readLong()).setNodeId(in.readLong()).setIndex(in.readLong()).build();
    }
    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] raw = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (value.indexOf('\0') >= 0 || !value.equals(new String(raw, java.nio.charset.StandardCharsets.UTF_8))) {
            throw new IOException("Invalid local ACK text");
        }
        blob(out, raw, MAX_TEXT_BYTES);
    }
    private static String text(DataInputStream in) throws IOException {
        return java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(blob(in,
                MAX_TEXT_BYTES))).toString();
    }
    private static void blob(DataOutputStream out, byte[] value, int max) throws IOException {
        if (value.length == 0 || value.length > max) throw new IOException("Original local ACK field bounds");
        out.writeShort(value.length);
        out.write(value);
    }
    private static byte[] blob(DataInputStream in, int max) throws IOException {
        int n = in.readUnsignedShort();
        if (n == 0 || n > max) throw new IOException("Original local ACK field bounds");
        byte[] raw = in.readNBytes(n);
        if (raw.length != n) throw new IOException("Truncated original local ACK field");
        return raw;
    }
}
