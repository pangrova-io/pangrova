package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One bounded, authenticated Stage generation. Only token digests cross this boundary. */
@Internal
public final class StageDirectoryClient {
    private static final int MAX_PAGE = 1000;
    public static final int MAX_ENTRIES = 8192;
    private static final int MAX_TEXT = 4096;
    private static final String INVALID = "Invalid Stage directory observation";
    private final FileRegistryAuthorityClient registry;
    private final ReadRoute route;

    StageDirectoryClient(FileRegistryAuthorityClient registry, ReadRoute route) {
        this.registry = registry;
        this.route = route;
    }

    public record Reader(String tenant, String principal, UUID stage) {
        private void write(DataOutputStream out) throws IOException {
            text(out, tenant, 1024);
            text(out, principal, 1024);
            uuid(out, stage);
        }
    }

    public record Entry(String path, long size, Instant modified, String tag, String type, String version,
                        String md5, String immutableVersion) {
        private void write(DataOutputStream out) throws IOException {
            text(out, path, MAX_TEXT);
            out.writeLong(size);
            timestamp(out, modified);
            for (var field : new String[]{tag, type, version, md5, immutableVersion}) {
                out.writeBoolean(field != null);
                if (field != null) string(out, field);
            }
        }

        private static Entry read(ByteString bytes) {
            try (var in = new DataInputStream(bytes.newInput())) {
                var path = value(in);
                long size = in.readLong();
                long seconds = in.readLong();
                int nanos = in.readInt();
                if (path.isEmpty() || size < 0 || nanos < 0 || nanos >= 1_000_000_000) throw invalid(INVALID);
                var result = new Entry(path, size, Instant.ofEpochSecond(seconds, nanos), optional(in), optional(in),
                        optional(in), optional(in), optional(in));
                if (in.read() != -1 || !ByteString.copyFrom(encode(result::write)).equals(bytes)) throw invalid(INVALID);
                return result;
            } catch (IOException failure) {
                throw invalid(INVALID);
            }
        }
    }

    public sealed interface Action permits Begin, Append, Publish, Abort {}
    public record Begin(Instant revision, String prefix) implements Action {}
    public record Append(String expected, String next, List<Entry> entries) implements Action {
        public Append {
            if (entries.size() > MAX_PAGE) throw new IllegalArgumentException("Directory page too large");
            entries = List.copyOf(entries);
        }
    }
    public record Publish() implements Action {}
    public record Abort() implements Action {}
    public record Observation(UUID generation, boolean complete, long observed, List<Entry> entries) {}
    public record Lookup(Reader reader, Instant revision, UUID expected, String after, int limit) {}

    private static String value(DataInputStream in) throws IOException {
        int length = in.readUnsignedShort();
        if (length > MAX_TEXT) throw invalid(INVALID);
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    private static String optional(DataInputStream in) throws IOException {
        return in.readBoolean() ? value(in) : null;
    }

    private static void string(DataOutputStream out, String value) throws IOException {
        if (value.isEmpty()) out.writeShort(0);
        else text(out, value, MAX_TEXT);
    }

    private static void uuid(DataOutputStream out, UUID id) throws IOException {
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
    }

    private static void timestamp(DataOutputStream out, Instant at) throws IOException {
        out.writeLong(at.getEpochSecond());
        out.writeInt(at.getNano());
    }

    private static void token(DataOutputStream out, String value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) out.write(Sha256Digests.sha256().digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static void write(DataOutputStream out, Action action) throws IOException {
        if (action instanceof Begin begin) {
            out.writeByte(1);
            timestamp(out, begin.revision());
            string(out, begin.prefix());
        } else if (action instanceof Append page) {
            out.writeByte(2);
            token(out, page.expected());
            token(out, page.next());
            out.writeShort(page.entries().size());
            for (var entry : page.entries()) {
                entry.write(out);
                if (out.size() > 500 * 1024) throw new IllegalArgumentException("Directory command too large");
            }
        } else if (action instanceof Publish) out.writeByte(3);
        else if (action instanceof Abort) out.writeByte(4);
        else throw new IllegalArgumentException("Missing directory action");
    }

    public MutationOutcome<Long> change(SourceCoordinatorActor actor, Reader reader, UUID attempt,
            Action action, Instant deadline, MetaCallDeadline workflow) {
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeLong(-1);
            out.writeShort(2);
            reader.write(out);
            uuid(out, attempt);
            write(out, action);
        });
        var digest = ByteString.copyFrom(hash(ascii("PANGROVA-STAGE-IMPORT-V17\0"), body));
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE,
                SourceFileRegistryIntentCodec.newOperationId(), body, deadline);
        var request = SourceAuthorityChecks.original(route, command.operationId(), command.intentSha256(), deadline)
                .setStageImport(command.envelope()).build();
        return registry.mutate(request, workflow, receipt -> {
            if (!receipt.getStageImportSha256().equals(digest)) throw invalid(INVALID);
            return new Applied<>(receipt.getAppliedRevision(), true);
        });
    }

    public ReadResult<Observation> read(Lookup lookup, Instant deadline, MetaCallDeadline workflow) {
        if (lookup.limit() < 0 || lookup.limit() > MAX_ENTRIES) throw new IllegalArgumentException("Directory limit");
        byte[] body = encode(out -> {
            lookup.reader().write(out);
            timestamp(out, lookup.revision());
            out.writeBoolean(lookup.expected() != null);
            if (lookup.expected() != null) uuid(out, lookup.expected());
            string(out, lookup.after() == null ? "" : lookup.after());
            out.writeShort(lookup.limit());
        });
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route).setStageDirectory(ByteString.copyFrom(body))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var reply = registry.read(request, deadline, workflow);
        if (reply.hasUnavailable()) return new Rejected<>(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        var value = reply.getStageDirectory();
        registry.requireCut(value.getCut(), deadline);
        if (!value.getRequestSha256().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(body)))
                || value.getGeneration().size() != 16 || value.getEntriesCount() > lookup.limit()
                || value.getObservedCount() < 0 || value.getObservedCount() > MAX_ENTRIES) throw invalid(INVALID);
        var bytes = value.getGeneration().asReadOnlyByteBuffer();
        var id = new UUID(bytes.getLong(), bytes.getLong());
        if (lookup.expected() != null && !lookup.expected().equals(id)) throw invalid(INVALID);
        var result = value.getEntriesList().stream().map(Entry::read).toList();
        return new Found<>(new Observation(id, value.getComplete(), value.getObservedCount(), result));
    }
}
