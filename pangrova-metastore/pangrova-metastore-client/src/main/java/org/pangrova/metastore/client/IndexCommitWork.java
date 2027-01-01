package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** A page exposes only immutable UUIDs; a checked lease holder alone can resolve working names. */
public final class IndexCommitWork {
    private IndexCommitWork() {}

    private static final UUID NIL = new UUID(0, 0);

    public record Index(UUID id, int generation) {}

    public record Table(UUID id, long revision, String proposal, List<Index> indices) {
        public Table {
            indices = List.copyOf(indices);
        }
    }

    public record Page(Optional<UUID> next, List<Table> tables) {
        public Page {
            tables = List.copyOf(tables);
        }
    }

    /**
     * Constructed only from the authenticated point-read response, never from an identity string.
     */
    public static final class Holder {
        private final UUID tableId, indexId;
        private final int generation;
        private final String tenant, catalog, incarnation, schema, table, principal;

        private Holder(
                UUID tableId,
                UUID indexId,
                int generation,
                String tenant,
                String catalog,
                String incarnation,
                String schema,
                String table,
                String principal) {
            this.tableId = tableId;
            this.indexId = indexId;
            this.generation = generation;
            this.tenant = tenant;
            this.catalog = catalog;
            this.incarnation = incarnation;
            this.schema = schema;
            this.table = table;
            this.principal = principal;
        }

        public UUID tableId() {
            return tableId;
        }

        public UUID indexId() {
            return indexId;
        }

        public int generation() {
            return generation;
        }

        public String tenant() {
            return tenant;
        }

        public String catalog() {
            return catalog;
        }

        public String incarnation() {
            return incarnation;
        }

        public String schema() {
            return schema;
        }

        public String table() {
            return table;
        }

        public String principal() {
            return principal;
        }
    }

    static Page page(ByteString raw, Optional<UUID> after, int limit) {
        try (var in = new DataInputStream(raw.newInput())) {
            require(in.readUnsignedByte() == 1);
            UUID next = id(in);
            var tables = new ArrayList<Table>();
            UUID prev = after.orElse(NIL);
            while (in.available() > 0) {
                UUID table = id(in);
                require(tables.size() < limit && compare(table, prev) > 0);
                prev = table;
                long revision = in.readLong();
                byte[] digest = in.readNBytes(32);
                require(
                        revision > 0
                                && digest.length == 32
                                && !java.util.Arrays.equals(digest, new byte[32]));
                int count = in.readUnsignedByte();
                require(count >= 1 && count <= 64);
                var indices = new ArrayList<Index>();
                UUID prior = NIL;
                for (int n = 0; n < count; n++) {
                    UUID index = id(in);
                    int gen = in.readInt();
                    require(compare(index, prior) > 0 && gen >= 0);
                    prior = index;
                    indices.add(new Index(index, gen));
                }
                tables.add(new Table(table, revision, HexFormat.of().formatHex(digest), indices));
            }
            require(
                    next.equals(NIL)
                            || compare(next, after.orElse(NIL)) > 0 && compare(next, prev) >= 0);
            return new Page(next.equals(NIL) ? Optional.empty() : Optional.of(next), tables);
        } catch (IOException ex) {
            throw new IllegalStateException("Invalid index discovery bytes", ex);
        }
    }

    /** Names are visible only after a real table lease and original commit/CREATE/publication are reselected by Meta. */
    public record TextHolder(Holder holder,String attempt,String roster,IcebergInputReader.Snapshot snapshot){}
    static TextHolder text(ByteString value,Table work,Index index){
        try(var in=new DataInputStream(value.newInput())){
            require(in.readUnsignedByte()==2);UUID t=id(in),i=id(in);int generation=in.readInt();
            require(t.equals(work.id())&&i.equals(index.id())&&generation==Math.incrementExact(index.generation()));
            var owner=new Holder(t,i,generation,text(in,256),text(in,256),text(in,256),text(in,256),text(in,256),text(in,1024));
            byte[] a=new byte[32],r=new byte[32],h=new byte[32];in.readFully(a);in.readFully(r);long head=in.readLong(),snap=in.readLong();in.readFully(h);
            var hex=java.util.HexFormat.of();for(byte[] raw:new byte[][]{a,r,h})SourceCatalogIntentCodec.digestBytes(hex.formatHex(raw));
            require(in.read()==-1&&head>0&&snap>0);
            return new TextHolder(owner,hex.formatHex(a),hex.formatHex(r),new IcebergInputReader.Snapshot(head,snap,hex.formatHex(h)));
        }catch(IOException ex){throw new IllegalStateException("Invalid original full corpus holder",ex);}
    }
    static Holder holder(ByteString value, Table work, Index index) {
        try (var in = new DataInputStream(value.newInput())) {
            require(in.readUnsignedByte() == 1);
            UUID t = id(in), i = id(in);
            int gen = in.readInt();
            require(
                    t.equals(work.id())
                            && i.equals(index.id())
                            && gen == Math.incrementExact(index.generation()));
            var result =
                    new Holder(
                            t,
                            i,
                            gen,
                            text(in, 256),
                            text(in, 256),
                            text(in, 256),
                            text(in, 256),
                            text(in, 256),
                            text(in, 1024));
            require(in.read() == -1);
            return result;
        } catch (IOException ex) {
            throw new IllegalStateException("Invalid authorized index locator", ex);
        }
    }

    private static int compare(UUID a, UUID b) {
        int high = Long.compareUnsigned(a.getMostSignificantBits(), b.getMostSignificantBits());
        return high == 0
                ? Long.compareUnsigned(a.getLeastSignificantBits(), b.getLeastSignificantBits())
                : high;
    }

    private static UUID id(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static String text(DataInputStream in, int max) throws IOException {
        int n = in.readUnsignedShort();
        require(n > 0 && n <= max);
        byte[] b = in.readNBytes(n);
        require(b.length == n);
        String s =
                StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(b)).toString();
        require(!s.isBlank() && s.chars().noneMatch(Character::isISOControl));
        return s;
    }

    private static void require(boolean ok) {
        if (!ok) throw new IllegalStateException("Invalid committed index observation");
    }
}
