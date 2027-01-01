package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.CompactionPageClient.Page;
import org.pangrova.metastore.client.CompactionPageClient.Stage;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;

final class CompactionPageCodec {
    private static final String INVALID = "Invalid original compaction evidence";

    private CompactionPageCodec() {}

    static ByteString id(UUID uuid) {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).flip());
    }

    static void writeKey(DataOutputStream out, Key key) throws IOException {
        id(key.table()).writeTo(out);
        id(key.run()).writeTo(out);
        out.writeLong(key.epoch());
        out.writeLong(key.ordinal());
    }

    static void writePage(DataOutputStream out, Page page) throws IOException {
        writeKey(out, page.key());
        out.write(digestBytes(page.plan()));
        out.write(digestBytes(page.cursor()));
        optional(out, page.next());
        out.writeShort(page.attempts().size());
        for (var attempt : page.attempts()) id(attempt).writeTo(out);
        for (var inventory : page.inventories()) out.write(digestBytes(inventory));
        ImmutableRootRefCodec.writeObject(out, page.original());
        optional(out, page.settlement());
    }

    static void prepared(DataOutputStream out, CompactionPageClient.Prepared page) throws IOException {
        writeKey(out,page.key());out.write(digestBytes(page.plan()));out.write(digestBytes(page.cursor()));
        optional(out,page.next());out.writeShort(page.inventories().size());
        for(var original:page.inventories()) out.write(digestBytes(original));
        ImmutableRootRefCodec.writeObject(out,page.original());
    }

    static CompactionPageClient.Prepared prepared(ByteString raw, Key key) {
        try(var in=new DataInputStream(raw.newInput())) {
            requireKey(in,9,key);
            var plan=digest(in);var cursor=digest(in);var next=optional(in);
            int count=in.readUnsignedShort();
            if(count>256) throw invalid(INVALID);
            var inputs=new ArrayList<String>(count);
            for(int i=0;i<count;i++) inputs.add(digest(in));
            var row=new CompactionPageClient.Prepared(key,plan,cursor,next,inputs,ImmutableRootRefCodec.readObject(in));
            if(in.read()!=-1) throw invalid(INVALID);
            return row;
        }catch(IOException failure){throw invalid(INVALID);}
    }

    static CompactionPageClient.Prefix prefix(ByteString raw, Key key) {
        try(var in=new DataInputStream(raw.newInput())) {
            requireKey(in,10,key);
            var value=new CompactionPageClient.Prefix(key,digest(in),in.readLong(),in.readLong(),in.readLong(),optional(in),in.readLong());
            if(in.read()!=-1) throw invalid(INVALID);
            return value;
        }catch(IOException failure){throw invalid(INVALID);}
    }

    static void writeStage(DataOutputStream out, Key key, Stage stage) throws IOException {
        writeKey(out, key);
        out.writeLong(stage.group());
        id(stage.attempt()).writeTo(out);
        out.writeLong(stage.sequence());
        out.writeLong(stage.timestampMs());
        ImmutableRootRefCodec.writeObject(out, stage.original());
    }

    static Page page(ByteString raw, Key key) {
        try (var in = new DataInputStream(raw.newInput())) {
            requireKey(in, 1, key);
            var plan = digest(in);
            var cursor = digest(in);
            var next = optional(in);
            int count = in.readUnsignedShort();
            if (count > 256) throw invalid(INVALID);
            var attempts = new ArrayList<UUID>(count);
            for (int n = 0; n < count; n++) attempts.add(uuid(in));
            var inventories = new ArrayList<String>(count);
            for (int n = 0; n < count; n++) inventories.add(digest(in));
            var page = new Page(key, plan, cursor, next, attempts, inventories,
                    ImmutableRootRefCodec.readObject(in), optional(in));
            long previous = key.ordinal() == 0 ? -1 : in.readLong();
            if (key.ordinal() != 0 && (previous < 0 || previous >= key.ordinal() || key.ordinal() - previous > 256)) {
                throw invalid(INVALID);
            }
            var execution = text(in);
            var coordinator = text(in);
            var incarnation = text(in);
            long token = in.readLong();
            var certificate = digest(in);
            long enrollment = in.readLong();
            if (!execution.equals(key.run().toString()) || token <= 0 || enrollment <= 0) throw invalid(INVALID);
            var canonical = encode(out -> {
                out.writeByte(1);
                writePage(out, page);
                if (previous >= 0) out.writeLong(previous);
                SourceCatalogIntentCodec.writeOwner(out, execution, coordinator, incarnation, token,
                        certificate, enrollment);
            });
            if (!raw.equals(ByteString.copyFrom(canonical))) throw invalid(INVALID);
            return page;
        } catch (IOException malformed) {
            throw new IllegalStateException(INVALID, malformed);
        }
    }

    static Stage stage(ByteString raw, Key key, long group, UUID attempt) {
        try (var in = new DataInputStream(raw.newInput())) {
            requireKey(in, 2, key);
            var stage = new Stage(in.readLong(), uuid(in), in.readLong(), in.readLong(),
                    ImmutableRootRefCodec.readObject(in));
            var canonical = encode(out -> {
                out.writeByte(2);
                writeStage(out, key, stage);
            });
            if (!raw.equals(ByteString.copyFrom(canonical)) || stage.group() != group
                    || group < key.ordinal() || group - key.ordinal() >= 256 || !stage.attempt().equals(attempt)) {
                throw invalid(INVALID);
            }
            return stage;
        } catch (IOException malformed) {
            throw new IllegalStateException(INVALID, malformed);
        }
    }

    static void requireKey(DataInputStream in, int tag, Key key) throws IOException {
        if (in.readUnsignedByte() != tag || !uuid(in).equals(key.table()) || !uuid(in).equals(key.run())
                || in.readLong() != key.epoch() || in.readLong() != key.ordinal()) throw invalid(INVALID);
    }

    static String text(DataInputStream in) throws IOException {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(in.readNBytes(in.readUnsignedShort())))
                .toString();
    }

    static UUID uuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    static String digest(DataInputStream in) throws IOException {
        return HexFormat.of().formatHex(in.readNBytes(32));
    }

    private static void optional(DataOutputStream out, Optional<String> digest) throws IOException {
        out.writeBoolean(digest.isPresent());
        if (digest.isPresent()) out.write(digestBytes(digest.orElseThrow()));
    }

    private static Optional<String> optional(DataInputStream in) throws IOException {
        return in.readBoolean() ? Optional.of(digest(in)) : Optional.empty();
    }
}
