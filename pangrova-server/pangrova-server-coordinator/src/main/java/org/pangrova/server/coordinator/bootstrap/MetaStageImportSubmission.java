package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.metastore.client.StageImportAuthorityClient;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Destination;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.UUID;

/** V1 original shared with the Meta FILE authority. No credentials or discovered facts. */
final class MetaStageImportSubmission {
    private static final int VERSION = 1;
    private static final int MAX_TEXT_BYTES = 4096;

    private MetaStageImportSubmission() {}

    static ByteString encode(Submission value) {
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            id(out, value.importId());
            var destination = value.destination();
            var target = destination.target();
            text(out, value.principal(), value.tenantId(), target.catalog(), target.schema(), target.table());
            id(out, value.stageId());
            out.writeLong(value.stageRevision().getEpochSecond());
            out.writeInt(value.stageRevision().getNano());
            text(out, value.profileName());
            id(out, value.profileIncarnation());
            out.writeLong(value.profileRevision());
            var table = UUID.fromString(destination.tableId());
            if (!table.toString().equals(destination.tableId())) throw invalid();
            id(out, table);
            text(out, destination.catalogIncarnation());
            out.writeLong(destination.catalogRevision());
            out.writeLong(destination.baseVersion());
            text(out, destination.physicalTableId(), target.fileColumn());
            out.write(HexFormat.of().parseHex(value.backendSha256()));
            out.writeBoolean(value.publicationMode() == StagePublicationMode.EXACT_VERSIONED);
            boolean exact = value.selection().mode() == StageSourceSelectionMode.EXPECTED_EXACT;
            out.writeBoolean(exact);
            out.writeShort(value.selection().sources().size());
            for (var source : value.selection().sources()) {
                text(out, source.relativePath());
                if (exact) {
                    text(out, source.immutableVersionId());
                    out.writeLong(source.sizeBytes());
                }
                if (out.size() > StageImportAuthorityClient.MAX_SUBMISSION) throw invalid();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return bytes.toByteString();
    }

    static Submission decode(ByteString bytes) {
        if (bytes.size() > StageImportAuthorityClient.MAX_SUBMISSION) throw invalid();
        try (var in = new DataInputStream(bytes.newInput())) {
            if (in.readUnsignedByte() != VERSION) throw invalid();
            var id = id(in);
            String principal = text(in);
            String tenant = text(in);
            String catalog = text(in);
            String schema = text(in);
            String table = text(in);
            var stageId = id(in);
            var stageRevision = Instant.ofEpochSecond(in.readLong(), in.readInt());
            String profile = text(in);
            var incarnation = id(in);
            long profileRevision = in.readLong();
            String tableId = id(in).toString();
            String deployment = text(in);
            long revision = in.readLong();
            long base = in.readLong();
            String physical = text(in);
            var target = new StageImportRows.Target(catalog, schema, table, text(in));
            var destination = new Destination(tableId, target, physical, deployment, revision, base);
            String backend = HexFormat.of().formatHex(in.readNBytes(32));
            var mode = in.readBoolean() ? StagePublicationMode.EXACT_VERSIONED : StagePublicationMode.GOVERNED_CONTENT;
            var original = new Submission(id, tenant, principal, stageId, stageRevision, profile, incarnation,
                    profileRevision, destination, backend, mode, selection(in));
            if (in.read() != -1 || !encode(original).equals(bytes)) throw invalid();
            return original;
        } catch (IOException | java.time.DateTimeException malformed) {
            throw new IllegalArgumentException("Malformed Stage original", malformed);
        }
    }

    private static StageSourceSelection selection(DataInputStream in) throws IOException {
        boolean exact = in.readBoolean();
        int count = in.readUnsignedShort();
        if (count < 1 || count > StageSourceSelection.MAX_SOURCES) throw invalid();
        var sources = new ArrayList<StageSourceSelection.Source>(count);
        for (int i = 0; i < count; i++) {
            sources.add(new StageSourceSelection.Source(text(in),
                    exact ? text(in) : null, exact ? in.readLong() : null));
        }
        return new StageSourceSelection(exact ? StageSourceSelectionMode.EXPECTED_EXACT
                : StageSourceSelectionMode.DISCOVER_CURRENT, sources);
    }

    private static void text(DataOutputStream out, String... values) throws IOException {
        for (var value : values) {
            if (value.length() > MAX_TEXT_BYTES
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) throw invalid();
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            if (bytes.length > MAX_TEXT_BYTES) throw invalid();
            out.writeShort(bytes.length);
            out.write(bytes);
        }
    }

    private static String text(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size > MAX_TEXT_BYTES) throw invalid();
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void id(DataOutputStream out, UUID value) throws IOException {
        if (value.equals(new UUID(0, 0))) throw invalid();
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static UUID id(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid or oversized Stage original");
    }
}
