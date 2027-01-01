package org.pangrova.metastore.client;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Test-process wire for exact Meta index directory observations. Every field is produced by
 * {@link IndexAuthorityClient} on the enrolled Meta credentials; no local store participates.
 */
public final class IndexObservationWire {
    private IndexObservationWire() {}

    public record Mapping(String data, String artifact, long rows, long size, String checksum,
                          String snapshot, long sequence, Optional<ExactObjectRevision> original) {}

    public record Publication(UUID id, int generation, String source, String physical,
                              long snapshotHeadRevision, long snapshotId, String snapshotHeadSha256,
                              int kind, String manifest, List<Mapping> files,
                              long revision, Instant publishedAt, boolean active) {}

    public record Row(UUID id, int generation, String name, int type, List<String> columns,
                      Map<String, String> properties, long snapshotHeadRevision, long snapshotId,
                      String snapshotHeadSha256, Instant created, Instant updated,
                      Optional<Long> activeRevision) {}

    public record Directory(UUID tableUuid, long revision, List<Row> rows,
                            Optional<Publication> publication) {}

    public record Retained(UUID tableUuid, Row declaration, boolean dropped, Publication original,
                           Optional<Instant> sourceProtectedThrough) {}

    public static Directory directory(IndexAuthorityClient.Directory value) {
        return new Directory(value.tableUuid(), value.revision(),
                value.rows().stream().map(IndexObservationWire::row).toList(),
                value.publication().map(IndexObservationWire::publication));
    }

    public static Publication publication(IndexPublication value) {
        var content = value.content();
        var snapshot = content.snapshot();
        var files = content.files().stream().map(file -> new Mapping(file.data(), file.artifact(), file.rows(),
                file.size(), file.checksum(), file.snapshot(), file.sequence(), file.original())).toList();
        return new Publication(content.id(), content.generation(), content.source(), content.physical(),
                snapshot.headRevision(), snapshot.snapshotId(), snapshot.headSha256(), content.kind(),
                content.manifest(), files, value.revision(), value.at(), value.active());
    }

    public static Row row(IndexAuthorityClient.Row value) {
        var definition = value.definition();
        var snapshot = definition.snapshot();
        return new Row(value.id(), value.generation(), definition.name(), definition.type(),
                definition.columns(), definition.properties(), snapshot.headRevision(), snapshot.snapshotId(),
                snapshot.headSha256(), value.created(), value.updated(), value.activeRevision());
    }

    public static void writeDirectory(DataOutputStream out, Directory value) throws IOException {
        uuid(out, value.tableUuid());
        out.writeLong(value.revision());
        out.writeInt(value.rows().size());
        for (var row : value.rows()) writeRow(out, row);
        out.writeBoolean(value.publication().isPresent());
        if (value.publication().isPresent()) writePublication(out, value.publication().orElseThrow());
    }

    public static Directory readDirectory(DataInputStream in) throws IOException {
        var table = uuid(in);
        long revision = in.readLong();
        int count = count(in, 256);
        var rows = new ArrayList<Row>();
        for (int i = 0; i < count; i++) rows.add(readRow(in));
        Optional<Publication> publication = in.readBoolean() ? Optional.of(readPublication(in)) : Optional.empty();
        return new Directory(table, revision, List.copyOf(rows), publication);
    }

    public static void writeRetained(DataOutputStream out, Retained value) throws IOException {
        uuid(out, value.tableUuid());
        writeRow(out, value.declaration());
        out.writeBoolean(value.dropped());
        writePublication(out, value.original());
        out.writeBoolean(value.sourceProtectedThrough().isPresent());
        if (value.sourceProtectedThrough().isPresent()) instant(out, value.sourceProtectedThrough().orElseThrow());
    }

    public static Retained readRetained(DataInputStream in) throws IOException {
        var table = uuid(in);
        var declaration = readRow(in);
        boolean dropped = in.readBoolean();
        var original = readPublication(in);
        Optional<Instant> protectedThrough = in.readBoolean() ? Optional.of(instant(in)) : Optional.empty();
        return new Retained(table, declaration, dropped, original, protectedThrough);
    }

    private static void writeRow(DataOutputStream out, Row value) throws IOException {
        uuid(out, value.id());
        out.writeInt(value.generation());
        out.writeUTF(value.name());
        out.writeInt(value.type());
        out.writeInt(value.columns().size());
        for (String column : value.columns()) out.writeUTF(column);
        out.writeInt(value.properties().size());
        for (var property : new java.util.TreeMap<>(value.properties()).entrySet()) {
            out.writeUTF(property.getKey());
            out.writeUTF(property.getValue());
        }
        out.writeLong(value.snapshotHeadRevision());
        out.writeLong(value.snapshotId());
        out.writeUTF(value.snapshotHeadSha256());
        instant(out, value.created());
        instant(out, value.updated());
        out.writeBoolean(value.activeRevision().isPresent());
        if (value.activeRevision().isPresent()) out.writeLong(value.activeRevision().orElseThrow());
    }

    private static Row readRow(DataInputStream in) throws IOException {
        var id = uuid(in);
        int generation = in.readInt();
        String name = in.readUTF();
        int type = in.readInt();
        int columns = count(in, 32);
        var names = new ArrayList<String>();
        for (int i = 0; i < columns; i++) names.add(in.readUTF());
        int properties = count(in, 32);
        var props = new LinkedHashMap<String, String>();
        for (int i = 0; i < properties; i++) props.put(in.readUTF(), in.readUTF());
        long head = in.readLong();
        long snapshot = in.readLong();
        String sha = in.readUTF();
        var created = instant(in);
        var updated = instant(in);
        Optional<Long> active = in.readBoolean() ? Optional.of(in.readLong()) : Optional.empty();
        return new Row(id, generation, name, type, List.copyOf(names), Map.copyOf(props), head, snapshot, sha,
                created, updated, active);
    }

    private static void writePublication(DataOutputStream out, Publication value) throws IOException {
        uuid(out, value.id());
        out.writeInt(value.generation());
        out.writeUTF(value.source());
        out.writeUTF(value.physical());
        out.writeLong(value.snapshotHeadRevision());
        out.writeLong(value.snapshotId());
        out.writeUTF(value.snapshotHeadSha256());
        out.writeInt(value.kind());
        out.writeUTF(value.manifest());
        out.writeInt(value.files().size());
        for (var file : value.files()) {
            out.writeUTF(file.data());
            out.writeUTF(file.artifact());
            out.writeLong(file.rows());
            out.writeLong(file.size());
            out.writeUTF(file.checksum());
            out.writeUTF(file.snapshot());
            out.writeLong(file.sequence());
            out.writeBoolean(file.original().isPresent());
            if (file.original().isPresent()) revision(out, file.original().orElseThrow());
        }
        out.writeLong(value.revision());
        instant(out, value.publishedAt());
        out.writeBoolean(value.active());
    }

    private static Publication readPublication(DataInputStream in) throws IOException {
        var id = uuid(in);
        int generation = in.readInt();
        String source = in.readUTF();
        String physical = in.readUTF();
        long head = in.readLong();
        long snapshot = in.readLong();
        String sha = in.readUTF();
        int kind = in.readInt();
        String manifest = in.readUTF();
        int count = count(in, 4096);
        var files = new ArrayList<Mapping>();
        for (int i = 0; i < count; i++) {
            String data = in.readUTF(), artifact = in.readUTF();
            long rows = in.readLong(), size = in.readLong();
            String checksum = in.readUTF(), snapshotId = in.readUTF();
            long sequence = in.readLong();
            Optional<ExactObjectRevision> original = in.readBoolean()
                    ? Optional.of(revision(in)) : Optional.empty();
            files.add(new Mapping(data, artifact, rows, size, checksum, snapshotId, sequence, original));
        }
        long revision = in.readLong();
        var published = instant(in);
        boolean active = in.readBoolean();
        return new Publication(id, generation, source, physical, head, snapshot, sha, kind, manifest,
                List.copyOf(files), revision, published, active);
    }

    private static void revision(DataOutputStream out, ExactObjectRevision value) throws IOException {
        out.writeUTF(value.provider().name());
        out.writeUTF(value.scopeSha256());
        out.writeUTF(value.objectKey());
        out.writeUTF(value.versionId());
        out.writeLong(value.sizeBytes());
    }

    private static ExactObjectRevision revision(DataInputStream in) throws IOException {
        return new ExactObjectRevision(StorageType.valueOf(in.readUTF()), in.readUTF(), in.readUTF(),
                in.readUTF(), in.readLong());
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static UUID uuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static void instant(DataOutputStream out, Instant value) throws IOException {
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
    }

    private static Instant instant(DataInputStream in) throws IOException {
        long seconds = in.readLong();
        int nanos = in.readInt();
        if (nanos < 0 || nanos > 999_999_999) throw new IOException("Invalid instant nanoseconds");
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private static int count(DataInputStream in, int maximum) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > maximum) throw new IOException("Invalid bounded index collection count");
        return count;
    }
}
