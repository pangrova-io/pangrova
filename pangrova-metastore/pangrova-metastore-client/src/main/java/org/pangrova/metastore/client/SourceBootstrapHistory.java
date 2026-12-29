package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageIssue;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageWorker;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.pangrova.metastore.client.CatalogCellVerifier.exact;
import static org.pangrova.metastore.client.CatalogCellVerifier.text;
import static org.pangrova.metastore.client.ImmutableRootRefCodec.readObject;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/**
 * Before signing an accepted Lance history, select its dependencies by their original
 * physical keys. The Rust importer remains the authority for native and ACL semantics.
 */
final class SourceBootstrapHistory {
    private static final int SOURCE_KIND = 40;
    private static final int ADMISSION_KIND = 47;
    private static final int ACL = 30;
    private static final int HEAD = 31;
    private static final int PUBLICATION = 32;
    private static final int JOURNAL = 33;
    private static final int ADMISSION = 37;
    private static final int TASK_PLAN = 11;
    private static final int TASK = 12;
    private static final int TASK_PARTITION = 13;
    private static final int TASK_FRAME = 14;
    private static final int HASH_BYTES = 32;
    private static final int ENVELOPE_HEADER_BYTES = 24;
    private static final long SOURCE_WITH_FRAME_FEATURES = 0x900L;
    private static final long SOURCE_FEATURES = 0x100L;
    private static final int MAX_ADMISSION_BYTES = 8192;
    private static final int MAX_NAME_BYTES = 4096;
    private static final int NANOS_PER_SECOND = 1_000_000_000;
    private static final HexFormat HEX = HexFormat.of();
    private final Map<ByteString, ByteString> cells = new HashMap<>();
    private final List<ByteString> heads = new ArrayList<>();

    void add(byte[] relative, byte[] raw, int tag, boolean currentCatalog) {
        require(!currentCatalog && relative.length > 2 && raw.length > ENVELOPE_HEADER_BYTES + HASH_BYTES);
        boolean admission = tag == 5;
        int type = Byte.toUnsignedInt(raw[ENVELOPE_HEADER_BYTES]);
        long features = !admission && (type == TASK_PLAN || type == TASK_FRAME)
                ? SOURCE_WITH_FRAME_FEATURES : SOURCE_FEATURES;
        try {
            var envelope = CatalogCellVerifier.readEnvelope(ByteString.copyFrom(raw),
                    admission ? ADMISSION_KIND : SOURCE_KIND, features, admission ? MAX_ADMISSION_BYTES : 64 * 1024);
            require(envelope.revision() == 1 && (relative[0] == ADMISSION) == admission);
            var key = ByteString.copyFrom(relative);
            require(cells.put(key, ByteString.copyFrom(envelope.payload())) == null);
            if (relative[0] == HEAD) heads.add(key);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed source history envelope", malformed);
        }
    }

    void requireComplete(List<Row> rows, List<CatalogCellVerifier.BootstrapCatalog> catalogs, boolean complete) {
        if (cells.isEmpty()) return;
        require(complete && !heads.isEmpty());
        try {
            for (var key : heads) {
                var head = take(key, 1);
                var source = source(head);
                require(key.equals(headKey(source)));
                require(catalogs.stream().anyMatch(c -> c.name().equals(source.catalog())
                        && c.incarnation().equals(source.deploymentIncarnation())
                        && c.revision() == source.deploymentRevision()));
                long revision = positive(head);
                long version = positive(head);
                long headRows = positive(head);
                var schema = digest(head);
                require(head.readUnsignedByte() == 1);
                var candidate = ByteString.readFrom(head);
                String manifest = manifest(source, candidate, version, headRows, schema);
                var fingerprint = candidate.substring(0, HASH_BYTES);
                var accepted = reservation(source, revision, version, candidate, fingerprint);
                var journal = journal(source, accepted, version, manifest);
                requireMembership(rows, journal.actor());
                var admission = admission(journal.actor(), accepted.execution());
                tasks(source, journal, accepted, admission, schema);
                stages(source, accepted, candidate);
            }
            require(cells.isEmpty());
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Truncated source history", malformed);
        }
    }

    private static String manifest(SourceIdentity source, ByteString candidate, long version,
            long rows, String schema) throws IOException {
        var root = input(candidate);
        String membership = digest(root);
        String relative = text(root);
        var manifest = readObject(root);
        var pack = readObject(root);
        String remote = source.datasetUri().substring(source.datasetUri().indexOf("://") + 3);
        int slash = remote.indexOf('/');
        require(slash > 0 && slash < remote.length() - 1);
        String prefix = remote.substring(slash + 1) + "/";
        require(relative.equals("_pangrova/prepared/" + membership + ".manifest")
                && manifest.revision().objectKey().equals(prefix + relative)
                && pack.revision().objectKey().equals(prefix + "_pangrova/blob-extents/" + membership + "/"
                        + pack.contentSha256() + ".bin"));
        for (var object : List.of(manifest, pack)) {
            require(ImmutableRootRefCodec.provider(object.revision().provider())
                    == (source.datasetUri().startsWith("s3://") ? 1 : 2)
                    && object.revision().scopeSha256().equals(source.exactStorageScopeSha256()));
        }
        digest(root);
        digest(root);
        positive(root);
        digest(root);
        positive(root);
        require(root.readInt() >= 0);
        digest(root);
        require(positive(root) < pack.revision().sizeBytes());
        int parent = root.readUnsignedByte();
        require(parent <= 1);
        if (parent == 1) digest(root);
        require(root.readLong() == version && root.readLong() == rows && schema.equals(digest(root)));
        digest(root);
        digest(root);
        end(root);
        return manifest.contentSha256();
    }

    private record Journal(Owner actor, String owner, String incarnation, long fence, String authorization) {}

    private record Publication(String execution, ByteString fingerprint, String allocation, String seal,
            String elected, String preparation, long baseRevision, long baseVersion) {}

    private Publication reservation(SourceIdentity source, long revision, long version, ByteString candidate,
            ByteString fingerprint) throws IOException {
        var in = take(key(PUBLICATION, fingerprint.toByteArray()), 2);
        require(source.equals(source(in)));
        String execution = text(in);
        require(bytes(in, HASH_BYTES).equals(fingerprint));
        long baseRevision = positive(in);
        long baseVersion = positive(in);
        require(revision == baseRevision + 1 && version == baseVersion + 1);
        require(bytes(in, candidate.size()).equals(candidate));
        var reservation = new Publication(execution, fingerprint, digest(in), digest(in), digest(in), digest(in),
                baseRevision, baseVersion);
        require(in.readUnsignedByte() == 0 && in.readUnsignedByte() == 2);
        end(in);
        return reservation;
    }

    private Journal journal(SourceIdentity source, Publication write, long version, String manifest)
            throws IOException {
        var in = take(key(JOURNAL, encode(out -> name(out, write.execution()))), 3);
        require(source.equals(source(in)) && write.execution().equals(text(in)));
        var owner = new Owner(source.tenant(), text(in));
        String coordinator = text(in);
        String incarnation = text(in);
        long fence = positive(in);
        require(write.fingerprint().equals(bytes(in, HASH_BYTES)));
        String authorization = digest(in);
        digest(in);
        digest(in);
        positive(in);
        require(in.readUnsignedByte() == 0 && in.readUnsignedByte() == 0 && in.readUnsignedByte() == 2
                && in.readUnsignedByte() == 1 && in.readLong() == version);
        require(manifest.equals(digest(in)));
        end(in);
        return new Journal(owner, coordinator, incarnation, fence, authorization);
    }

    private static void requireMembership(List<Row> rows, Owner owner) {
        var membership = encode(out -> {
            out.writeByte(ACL);
            out.writeByte(1);
            frame(out, SourceBootstrapCodec.SOURCE_SCOPE.toByteArray());
            out.writeShort(0);
            out.writeByte(2);
            name(out, owner.principal());
            name(out, owner.tenant());
        });
        var tenant = key(ACL, encode(out -> {
            out.writeByte(1);
            name(out, owner.tenant());
        }));
        var roster = SourceBootstrapCodec.sessionTenantRoster(owner.tenant());
        require(rows.stream().anyMatch(row -> java.util.Arrays.equals(row.relativeKey(), membership)));
        require(rows.stream().anyMatch(row -> tenant.equals(ByteString.copyFrom(row.relativeKey()))));
        require(rows.stream().anyMatch(row -> java.util.Arrays.equals(row.relativeKey(), roster.relativeKey())
                && java.util.Arrays.equals(row.value(), roster.value())));
    }

    private String admission(Owner owner, String execution) throws IOException {
        var payload = removeRequired(key(ADMISSION, ByteString.copyFromUtf8(execution).toByteArray()));
        var in = input(payload);
        require(owner.tenant().equals(text(in)) && owner.principal().equals(text(in))
                && execution.equals(text(in)) && in.readUnsignedByte() == 2);
        var from = instant(in);
        var until = instant(in);
        var original = digest(in);
        var origin = new SourceIssuerIntentCodec.Ordinary();
        require(SourceIssuerIntentCodec.scopedRequestCommitment(owner, origin, original).equals(digest(in)));
        require(SourceIssuerIntentCodec.propertiesCommitment(List.of()).equals(digest(in)));
        end(in);
        return SourceIssuerIntentCodec.admissionCommitment(owner, execution, origin, original, List.of(), from, until);
    }

    private void tasks(SourceIdentity source, Journal journal, Publication write, String admission, String schema)
            throws IOException {
        var plan = removeRequired(taskKey(write.execution(), 1, null));
        require(plan.byteAt(0) == TASK_PLAN);
        var in = input(plan.substring(1));
        require(in.readUnsignedByte() == 1 && source.equals(source(in))
                && "system/execution-owner/v1".equals(text(in)) && write.execution().equals(text(in))
                && journal.actor().principal().equals(text(in)) && journal.owner().equals(text(in))
                && journal.incarnation().equals(text(in)) && journal.fence() == in.readLong());
        positive(in);
        require(in.readLong() == write.baseRevision() && in.readLong() == write.baseVersion());
        digest(in);
        require(admission.equals(digest(in)) && journal.authorization().equals(digest(in)));
        require(schema.equals(digest(in)));
        var original = plan.substring(1, plan.size() - in.available());
        digest(in);
        var binding = readObject(in);
        taskFrame(write.execution(), original, 1, null, 0, binding);
        int count = in.readUnsignedShort();
        require(count > 0 && count <= 256);
        var digest = hash(ascii("PANGROVA-META-ORIGINAL-SOURCE-TASK-PLAN-V17\0"), plan.substring(1).toByteArray());
        long previous = -1;
        for (int i = 0; i < count; i++) {
            long partition = in.readLong();
            require(partition > previous && (int) partition >= 0);
            task(write.execution(), original, partition, ByteString.copyFrom(digest));
            previous = partition;
        }
        end(in);
    }

    private void task(String query, ByteString owner, long partition, ByteString plan) throws IOException {
        var index = take(key(JOURNAL, encode(out -> {
            out.writeByte(3);
            name(out, query);
            out.writeLong(partition);
        })), TASK_PARTITION);
        require(query.equals(text(index)));
        var task = text(index);
        require(index.readLong() == partition && plan.equals(bytes(index, HASH_BYTES))
                && index.readUnsignedByte() == 1);
        end(index);
        var in = take(taskKey(query, 2, task), TASK);
        require(query.equals(text(in)) && task.equals(text(in)) && in.readLong() == partition);
        positive(in);
        require(plan.equals(bytes(in, HASH_BYTES)));
        for (int i = 0; i < 4; i++) digest(in);
        worker(in);
        taskFrame(query, owner, 2, task, partition, readObject(in));
        require(in.readUnsignedByte() == 1);
        var winner = new SourceTaskIntentCodec.Terminal(positive(in), digest(in), readObject(in),
                positive(in), positive(in), in.readInt());
        taskFrame(query, owner, 3, task, partition, winner.winner());
        end(in);
    }

    private void taskFrame(String query, ByteString owner, int role, String task, long partition,
            ObjectRef expected) throws IOException {
        var in = take(key(JOURNAL, encode(out -> {
            out.writeByte(4);
            name(out, query);
            out.writeByte(role);
            if (task != null) name(out, task);
        })), TASK_FRAME);
        require(owner.equals(bytes(in, owner.size())) && in.readUnsignedByte() == role);
        if (task != null) require(in.readLong() == partition && task.equals(text(in)));
        target(in, expected);
        verified(in, expected);
    }

    private void stages(SourceIdentity source, Publication write, ByteString candidate) throws IOException {
        var observed = removeRequired(stageKey(write, 1));
        require(observed.byteAt(0) == 5);
        var body = observed.substring(1);
        require(write.seal().equals(HEX.formatHex(hash(ascii("PANGROVA-META-ORIGINAL-QUALIFIED-STAGE-SEAL-V17\0"),
                body.toByteArray()))));
        var in = input(body);
        require(source.equals(source(in)) && write.execution().equals(text(in)));
        String producer = text(in);
        String observer = text(in);
        require(!producer.equals(observer) && write.allocation().equals(digest(in))
                && write.fingerprint().equals(bytes(in, HASH_BYTES)) && write.elected().equals(digest(in))
                && write.preparation().equals(digest(in)));
        String request = digest(in);
        digest(in);
        digest(in);
        long rows = positive(in);
        positive(in);
        positive(in);
        require(bytes(in, candidate.size()).equals(candidate));
        end(in);
        var stage = take(stageKey(write, 2), 6);
        require(write.fingerprint().equals(bytes(stage, HASH_BYTES)));
        var issue = issue(stage);
        require(producer.equals(issue.producer().workerId()) && issue.allocationSha256().equals(write.allocation())
                && issue.requestSha256().equals(request));
        requireObserved(stage, issue, observer, write.seal(), rows);
        var frame = take(stageKey(write, 5), 9);
        require(write.fingerprint().equals(bytes(frame, HASH_BYTES)) && write.allocation().equals(digest(frame)));
        String cohort = digest(frame);
        var object = readObject(frame);
        require(request.equals(object.contentSha256()) && issue.producer().equals(worker(frame))
                && issue.transaction().equals(uuid(frame)) && issue.timestampNanos() == frame.readLong()
                && issue.stageBytes() == frame.readLong() && issue.metadataBytes() == frame.readLong()
                && rows == frame.readLong());
        end(frame);
        var transfer = take(stageKey(write, 6), 10);
        require(write.fingerprint().equals(bytes(transfer, HASH_BYTES))
                && write.allocation().equals(digest(transfer)) && cohort.equals(digest(transfer)));
        target(transfer, object);
        require(issue.equals(issue(transfer)));
        verified(transfer, object);
    }

    private static void requireObserved(DataInputStream in, StageIssue issue, String observer, String seal,
            long rows) throws IOException {
        require(in.readUnsignedByte() == 1);
        String initial = digest(in);
        digest(in);
        String rowRoot = digest(in);
        require(rows == in.readLong());
        long objects = positive(in);
        positive(in);
        positive(in);
        require(objects + 2 == in.readUnsignedShort() && in.readUnsignedByte() == 1);
        digest(in);
        require(initial.equals(digest(in)));
        digest(in);
        digest(in);
        require(rowRoot.equals(digest(in)));
        for (int i = 0; i < 3; i++) digest(in);
        for (int i = 0; i < 4; i++) positive(in);
        require(in.readInt() >= 0 && in.readUnsignedByte() == 6);
        text(in);
        positive(in);
        digest(in);
        require(in.readUnsignedByte() == 1 && issue.producer().equals(worker(in))
                && issue.invocationId().equals(text(in)) && issue.requestSha256().equals(digest(in)));
        digest(in);
        require(in.readUnsignedByte() == 1 && observer.equals(worker(in).workerId())
                && !issue.invocationId().equals(text(in)));
        digest(in);
        digest(in);
        require(in.readUnsignedByte() == 1 && seal.equals(digest(in)));
        end(in);
    }

    private static StageIssue issue(DataInputStream in) throws IOException {
        return new StageIssue(digest(in), digest(in), digest(in), worker(in), text(in), uuid(in),
                positive(in), positive(in), positive(in));
    }

    private static StageWorker worker(DataInputStream in) throws IOException {
        return new StageWorker(text(in), UUID.fromString(text(in)), UUID.fromString(text(in)),
                positive(in), positive(in), digest(in), positive(in), positive(in));
    }

    private static void target(DataInputStream in, ObjectRef expected) throws IOException {
        var revision = expected.revision();
        require(ImmutableRootRefCodec.provider(revision.provider()) == in.readUnsignedByte()
                && revision.scopeSha256().equals(digest(in)) && revision.objectKey().equals(text(in))
                && revision.sizeBytes() == positive(in) && expected.contentSha256().equals(digest(in)));
    }

    private static void verified(DataInputStream in, ObjectRef expected) throws IOException {
        digest(in);
        require(in.readUnsignedByte() == 4);
        digest(in);
        require(expected.equals(readObject(in)));
        end(in);
    }

    private static ByteString stageKey(Publication write, int subtype) {
        return key(PUBLICATION, encode(out -> {
            out.writeByte(subtype);
            out.write(write.fingerprint().toByteArray());
        }));
    }

    private static ByteString taskKey(String execution, int type, String task) {
        return key(JOURNAL, encode(out -> {
            out.writeByte(type);
            name(out, execution);
            if (task != null) name(out, task);
        }));
    }

    private static ByteString headKey(SourceIdentity source) {
        return ByteString.copyFrom(encode(out -> {
            out.writeByte(HEAD);
            out.writeByte(2);
            frame(out, SourceBootstrapCodec.SOURCE_SCOPE.toByteArray());
            for (var field : List.of(source.tenant(), source.catalog(), source.deploymentIncarnation(),
                    source.schema(), source.table())) {
                name(out, field);
            }
        }));
    }

    private static ByteString key(int tag, byte[] identity) {
        return ByteString.copyFrom(encode(out -> {
            out.writeByte(tag);
            out.writeByte(1);
            frame(out, SourceBootstrapCodec.SOURCE_SCOPE.toByteArray());
            frame(out, identity);
        }));
    }

    private ByteString removeRequired(ByteString key) {
        var value = cells.remove(key);
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("Missing accepted Lance history dependency");
        }
        return value;
    }

    private DataInputStream take(ByteString key, int tag) throws IOException {
        var payload = removeRequired(key);
        var in = input(payload);
        require(in.readUnsignedByte() == tag);
        return in;
    }

    private static SourceIdentity source(DataInputStream in) throws IOException {
        return new SourceIdentity(text(in), text(in), text(in), text(in), text(in), text(in), text(in),
                positive(in), positive(in), digest(in));
    }

    private static DataInputStream input(ByteString bytes) { return new DataInputStream(bytes.newInput()); }

    private static void name(DataOutputStream out, String value) throws IOException {
        SourceCatalogIntentCodec.text(out, value, MAX_NAME_BYTES);
    }

    private static Instant instant(DataInputStream in) throws IOException {
        long seconds = in.readLong();
        int nanos = in.readInt();
        require(seconds >= Instant.MIN.getEpochSecond() && seconds <= Instant.MAX.getEpochSecond()
                && nanos >= 0 && nanos < NANOS_PER_SECOND);
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private static UUID uuid(DataInputStream in) throws IOException { return new UUID(in.readLong(), in.readLong()); }

    private static long positive(DataInputStream in) throws IOException {
        long value = in.readLong();
        require(value > 0);
        return value;
    }

    private static String digest(DataInputStream in) throws IOException {
        String hex = HEX.formatHex(exact(in, HASH_BYTES));
        digestBytes(hex);
        return hex;
    }

    private static ByteString bytes(DataInputStream in, int length) throws IOException {
        return ByteString.copyFrom(exact(in, length));
    }

    private static void end(DataInputStream in) throws IOException { require(in.read() == -1); }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalArgumentException("Incomplete or inconsistent accepted Lance bootstrap history");
    }
}
