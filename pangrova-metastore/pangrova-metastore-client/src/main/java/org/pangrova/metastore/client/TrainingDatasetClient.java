package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadTrainingDatasetRequest;
import org.pangrova.protocol.meta.v1.ReadTrainingDatasetResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One catalog version and the source holds on which publication depends. */
@Internal
public final class TrainingDatasetClient {
    private static final String INVALID = "Invalid Training Dataset record";
    private static final int MAX_TEXT = 1024;
    private static final int MAX_DOCUMENT = 48 * 1024;
    private static final int MAX_INTENT = 12 * 1024;
    private static final int MAX_ROW = 56 * 1024;
    private static final int MAX_FRAME = 72 * 1024;
    private static final int MAX_HOLDS = 16;
    private static final byte[] DOMAIN = ascii("PANGROVA-META-TRAINING-DATASET-V17\0");

    private final Channel channel;
    private final ReadRoute route;

    TrainingDatasetClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public record Key(String tenant, String catalog, String schema, String dataset, long version) {
        public Key {
            if (version <= 0) throw invalid(INVALID);
            for (var part : List.of(tenant, catalog, schema, dataset)) {
                if (part.isBlank() || "*".equals(part)) throw invalid(INVALID);
            }
        }
    }

    public enum Phase { ABSENT, INTENDED, ENTERED, PINNED }

    public record PaimonHold(String owner, UUID table, long snapshot, UUID reference, ByteString fingerprint) {
        public PaimonHold {
            fingerprint = MetaWireCodec.snapshot(fingerprint);
            SourceAuthorityChecks.requireNonzeroDigest(fingerprint.toByteArray(), "Dataset Paimon version");
            if (owner.isBlank() || table.equals(new UUID(0, 0)) || reference.equals(new UUID(0, 0)) || snapshot <= 0) throw invalid(INVALID);
        }
    }

    public record IcebergHold(String owner, UUID table, long snapshot, String incarnation, long catalogRevision,
            ByteString declaration, ByteString catalog, ByteString read, List<String> targets) {
        public IcebergHold(String owner,UUID table,long snapshot,String incarnation,long catalogRevision,
                ByteString declaration,ByteString catalog,ByteString read) {
            this(owner,table,snapshot,incarnation,catalogRevision,declaration,catalog,read,List.of());
        }
        public IcebergHold {
            targets=List.copyOf(targets);
            if(targets.size()>256 || !targets.equals(targets.stream().distinct().sorted(Utf8Order::compareUnsigned).toList())
                    || targets.stream().anyMatch(String::isBlank)) throw invalid(INVALID);
            for (var h : List.of(declaration, catalog, read)) SourceAuthorityChecks.requireNonzeroDigest(h.toByteArray(), "Dataset Iceberg source");
            if (owner.isBlank() || table.equals(new UUID(0, 0)) || snapshot <= 0 || incarnation.isBlank() || catalogRevision <= 0) throw invalid(INVALID);
        }
    }

    public record LanceHold(String owner, String physicalId, long snapshot,
            ByteString membership, ByteString manifest, ByteString schema, boolean coLocated) {
        public LanceHold(String owner, String physicalId, long snapshot,
                ByteString membership, ByteString manifest, ByteString schema) {
            this(owner, physicalId, snapshot, membership, manifest, schema, false);
        }

        private LanceHold withLocation(boolean installed) {
            return new LanceHold(owner, physicalId, snapshot, membership, manifest, schema, installed);
        }

        public LanceHold {
            if (owner.isBlank() || physicalId.isBlank() || snapshot <= 0) throw invalid(INVALID);
            for (var hash : List.of(membership, manifest, schema))
                SourceAuthorityChecks.requireNonzeroDigest(hash.toByteArray(), "Dataset ordinary Lance source");
        }
    }

    /** A positive native SDK head selected at Dataset CREATE, never a grant on its own. */
    public record OrdinaryIcebergHold(String owner, UUID table, long snapshot, String incarnation, long catalogRevision,
            long headRevision, ByteString head, ByteString metadata, ByteString catalog, ByteString read) {
        public OrdinaryIcebergHold {
            if (owner.isBlank() || table.equals(new UUID(0, 0)) || snapshot <= 0 || incarnation.isBlank()
                    || catalogRevision <= 0 || headRevision < 2) throw invalid(INVALID);
            for (var h : List.of(head, metadata, catalog, read)) {
                SourceAuthorityChecks.requireNonzeroDigest(h.toByteArray(), "Dataset retained Iceberg source");
            }
        }
    }

    public record Hold(String source, ByteString identity, Phase phase, Optional<PaimonHold> paimon,
            Optional<IcebergHold> iceberg, Optional<LanceHold> lance, Optional<OrdinaryIcebergHold> ordinaryIceberg) {
        public Hold(String source, ByteString identity, Phase phase, Optional<PaimonHold> paimon,
                Optional<IcebergHold> iceberg, Optional<LanceHold> lance) {
            this(source, identity, phase, paimon, iceberg, lance, Optional.empty());
        }
        public Hold(String source, ByteString identity, Phase phase, Optional<PaimonHold> paimon,
                Optional<IcebergHold> iceberg) { this(source, identity, phase, paimon, iceberg, Optional.empty()); }

        public Hold(String source, ByteString identity, Phase phase, Optional<PaimonHold> paimon) {
            this(source, identity, phase, paimon, Optional.empty());
        }

        public Hold {
            Objects.requireNonNull(paimon); Objects.requireNonNull(iceberg);
            Objects.requireNonNull(lance);
            if (phase != Phase.PINNED && lance.filter(LanceHold::coLocated).isPresent()) throw invalid(INVALID);
            if ((paimon.isPresent() ? 1 : 0) + (iceberg.isPresent() ? 1 : 0) + (lance.isPresent() ? 1 : 0) + (ordinaryIceberg.isPresent() ? 1 : 0) > 1) throw invalid(INVALID);
            if (source.isBlank() || phase == null) throw invalid(INVALID);
            identity = MetaWireCodec.snapshot(identity);
            SourceAuthorityChecks.requireNonzeroDigest(identity.toByteArray(), "Dataset source");
        }

        public Hold at(Phase next) {
            // The immutable definition precedes installation of the reverse hold.
            var original = next == Phase.ABSENT ? lance.map(v -> v.withLocation(false)) : lance;
            return new Hold(source, identity, next, paimon, iceberg, original, ordinaryIceberg);
        }

        public Hold pinOrdinaryLance() {
            if (phase != Phase.INTENDED || lance.isEmpty()) throw invalid(INVALID);
            return new Hold(source, identity, Phase.PINNED, paimon, iceberg,
                    lance.map(v -> v.withLocation(true)), ordinaryIceberg);
        }
    }

    public record Lease(String id, String principal, String owner, String incarnation,
            String worker, String workerIncarnation, long fence, Instant expires, int status, ByteString identity, ByteString request) {
        public Lease {
            if (id.isBlank() || principal.isBlank() || owner.isBlank() || incarnation.isBlank()
                    || worker.isEmpty() != workerIncarnation.isEmpty() || fence <= 0 || status < 0 || status > 3) {
                throw invalid(INVALID);
            }
            identity = MetaWireCodec.snapshot(identity);
            request = MetaWireCodec.snapshot(request);
            if (request.isEmpty() || request.size() > MAX_INTENT || !identity.equals(
                    ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray())))) throw invalid(INVALID);
            SourceAuthorityChecks.requireNonzeroDigest(identity.toByteArray(), "Dataset lease");
        }
    }

    public record MediaSource(String member, String source) {}

    public record MediaStage(UUID id, Instant updatedAt, UUID profile, long revision) {
        public MediaStage {
            if (id.equals(new UUID(0, 0)) || profile.equals(new UUID(0, 0)) || revision < 1 || updatedAt == null) {
                throw invalid(INVALID);
            }
        }
    }

    public record Control(int stage, String job, ByteString records, List<Lease> reads, List<MediaSource> media,
            List<MediaStage> stages, List<ByteString> pins, List<ByteString> reservations,
            Optional<TrainingMediaRelease> publication,boolean exportReleaseClaimed) {
        public Control(int stage,String job,ByteString records,List<Lease> reads,List<MediaSource> media,List<MediaStage> stages,
                List<ByteString> pins,List<ByteString> reservations,Optional<TrainingMediaRelease> publication){
            this(stage,job,records,reads,media,stages,pins,reservations,publication,false);
        }
        public Control {
            if(exportReleaseClaimed && (stage<5 || job.isEmpty())) throw invalid(INVALID);
            records = MetaWireCodec.snapshot(records);
            reads = List.copyOf(reads);
            media = List.copyOf(media);
            stages = List.copyOf(stages);
            if (stages.size() > 128 || stages.isEmpty() != pins.isEmpty()) throw invalid(INVALID);
            String last = "";
            for (var item : stages) {
                if (last.compareTo(item.id().toString()) >= 0) throw invalid(INVALID);
                last = item.id().toString();
            }
            if (publication.isPresent() && !(stage == 1 && !stages.isEmpty() || stage == 5 || stage == 6)) {
                throw invalid(INVALID);
            }
            pins = revisions(pins);
            reservations = revisions(reservations);
            if ((!pins.isEmpty() || !reservations.isEmpty()) && records.isEmpty()
                    || stage == 6 && !pins.isEmpty()
                    || !reservations.isEmpty() && (stage < 5 || job.isEmpty())
                    || !java.util.Collections.disjoint(pins, reservations)) throw invalid(INVALID);
            if (media.size() > 4096 || !media.isEmpty() && records.isEmpty()) throw invalid(INVALID);
            if (records.size() > MAX_DOCUMENT || reads.size() > 64 || stage < 0 || stage > 6
                    || stage != 0 && records.isEmpty() || stage < 5 && (stage >= 2) == job.isEmpty()) {
                throw invalid(INVALID);
            }
            String previous = "";
            for (var value : reads) {
                if (Utf8Order.compareUnsigned(previous, value.id()) >= 0) throw invalid(INVALID);
                previous = value.id();
            }
        }
        static List<ByteString> revisions(List<ByteString> values) {
            if (values.size() > 1024) throw invalid(INVALID);
            var result = values.stream().map(MetaWireCodec::snapshot).toList();
            var previous = ByteString.EMPTY;
            for (var value : result) {
                SourceAuthorityChecks.requireNonzeroDigest(value.toByteArray(), "Dataset object revision");
                if (ByteString.unsignedLexicographicalComparator().compare(previous, value) >= 0) throw invalid(INVALID);
                previous = value;
            }
            return result;
        }

        static Control initial() {
            return new Control(0, "", ByteString.EMPTY, List.of(), List.of(), List.of(), List.of(), List.of(),
                    Optional.empty());
        }
    }

    public record Row(Key key, String principal, Instant expires, ByteString document,
            List<Hold> holds, ByteString intent, Control control) {
        public Row(Key key, String principal, Instant expires, ByteString document,
                List<Hold> holds, ByteString intent) {
            this(key, principal, expires, document, holds, intent, Control.initial());
        }

        public Row withControl(Control next) {
            return new Row(key, principal, expires, document, holds, intent, next);
        }
        public Row {
            document = MetaWireCodec.snapshot(document);
            intent = MetaWireCodec.snapshot(intent);
            holds = List.copyOf(holds);
            if (key == null || expires == null || principal.isBlank() || document.isEmpty()
                    || document.size() > MAX_DOCUMENT || intent.size() > MAX_INTENT || holds.size() > MAX_HOLDS
                    || holds.isEmpty() && !intent.isEmpty()) throw invalid(INVALID);
            String previous = "";
            for (var hold : holds) {
                if (Utf8Order.compareUnsigned(previous, hold.source()) >= 0
                        || intent.isEmpty() != (hold.phase() == Phase.ABSENT)) throw invalid(INVALID);
                previous = hold.source();
            }
        }

        /** Binds this exact immutable candidate, including source proof, output, authorization, retention and destination. */
        public String privateCreateStatement() {
            var digest=org.pangrova.common.crypto.Sha256Digests.sha256();
            digest.update("PANGROVA-PRIVATE-DATASET-CREATE-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            return java.util.HexFormat.of().formatHex(digest.digest(canonical()));
        }

        byte[] canonical() {
            byte[] body = encode(out -> {
                out.writeByte(1);
                text(out, key.tenant(), MAX_TEXT);
                text(out, key.catalog(), MAX_TEXT);
                text(out, key.schema(), MAX_TEXT);
                text(out, key.dataset(), MAX_TEXT);
                out.writeLong(key.version());
                text(out, principal, MAX_TEXT);
                out.writeLong(expires.getEpochSecond());
                out.writeInt(expires.getNano());
                frame(out, document.toByteArray());
                out.writeByte(holds.size());
                for (var hold : holds) {
                    text(out, hold.source(), MAX_TEXT);
                    out.write(hold.identity().toByteArray());
                    int phase = switch (hold.phase()) {
                        case ABSENT -> 0;
                        case INTENDED -> 1;
                        case ENTERED -> 2;
                        case PINNED -> 3;
                    };
                    int kind = 0;
                    if (hold.paimon().isPresent()) kind = 0x80;
                    if (hold.iceberg().isPresent()) kind = hold.iceberg().orElseThrow().targets().isEmpty() ? 0x40 : 0x60;
                    if (hold.ordinaryIceberg().isPresent()) kind = 0xa0;
                    if (hold.lance().isPresent()) kind = hold.lance().orElseThrow().coLocated() ? 0xc0 : 0x20;
                    out.writeByte(phase | kind);
                    if (hold.paimon().isPresent()) {
                        var original = hold.paimon().orElseThrow();
                        text(out, original.owner(), MAX_TEXT);
                        out.writeLong(original.table().getMostSignificantBits());
                        out.writeLong(original.table().getLeastSignificantBits());
                        out.writeLong(original.snapshot());
                        out.writeLong(original.reference().getMostSignificantBits());
                        out.writeLong(original.reference().getLeastSignificantBits());
                        original.fingerprint().writeTo(out);
                    }
                    if (hold.iceberg().isPresent()) {
                        var original=hold.iceberg().orElseThrow();
                        text(out, original.owner(), MAX_TEXT);
                        out.writeLong(original.table().getMostSignificantBits()); out.writeLong(original.table().getLeastSignificantBits());
                        out.writeLong(original.snapshot()); text(out,original.incarnation(),MAX_TEXT);
                        out.writeLong(original.catalogRevision());
                        original.declaration().writeTo(out); original.catalog().writeTo(out); original.read().writeTo(out);
                        if(!original.targets().isEmpty()){
                            out.writeShort(original.targets().size());for(var target:original.targets())text(out,target,MAX_TEXT);
                        }
                    }
                    if (hold.ordinaryIceberg().isPresent()) {
                        var source = hold.ordinaryIceberg().orElseThrow();
                        text(out, source.owner(), MAX_TEXT);
                        out.writeLong(source.table().getMostSignificantBits()); out.writeLong(source.table().getLeastSignificantBits());
                        out.writeLong(source.snapshot()); text(out, source.incarnation(), MAX_TEXT);
                        out.writeLong(source.catalogRevision()); out.writeLong(source.headRevision());
                        for (var digest : List.of(source.head(), source.metadata(), source.catalog(), source.read())) digest.writeTo(out);
                    }
                    if (hold.lance().isPresent()) {
                        var original = hold.lance().orElseThrow();
                        text(out, original.owner(), MAX_TEXT);
                        text(out, original.physicalId(), MAX_TEXT);
                        out.writeLong(original.snapshot());
                        original.membership().writeTo(out); original.manifest().writeTo(out); original.schema().writeTo(out);
                    }
                }
                out.writeShort(intent.size());
                out.write(intent.toByteArray());
                boolean custody = !control.pins().isEmpty() || !control.reservations().isEmpty();
                int tag = control.stage() | (control.exportReleaseClaimed()?0x10:0) | (control.publication().isPresent() ? 0x20 : 0)
                        | (custody ? 0x40 : 0) | (control.media().isEmpty() ? 0 : 0x80);
                out.writeByte(tag);
                if (!control.media().isEmpty()) {
                    out.writeShort(control.media().size());
                    for (var entry : control.media()) {
                        text(out, entry.member(), MAX_TEXT);
                        text(out, entry.source(), MAX_TEXT);
                    }
                }
                if (custody) {
                    out.writeByte(control.stages().size());
                    for (var item : control.stages()) {
                        out.writeLong(item.id().getMostSignificantBits());
                        out.writeLong(item.id().getLeastSignificantBits());
                        out.writeLong(item.updatedAt().getEpochSecond());
                        out.writeInt(item.updatedAt().getNano());
                        out.writeLong(item.profile().getMostSignificantBits());
                        out.writeLong(item.profile().getLeastSignificantBits());
                        out.writeLong(item.revision());
                    }
                    for (var identities : List.of(control.pins(), control.reservations())) {
                        out.writeShort(identities.size());
                        for (var identity : identities) out.write(identity.toByteArray());
                    }
                }
                if (control.publication().isPresent()) control.publication().orElseThrow().write(out);
                if (control.job().isEmpty()) out.writeShort(0);
                else text(out, control.job(), MAX_TEXT);
                out.writeShort(control.records().size());
                out.write(control.records().toByteArray());
                out.writeByte(control.reads().size());
                for (var lease : control.reads()) {
                    text(out, lease.id(), MAX_TEXT);
                    text(out, lease.principal(), MAX_TEXT);
                    text(out, lease.owner(), MAX_TEXT);
                    text(out, lease.incarnation(), MAX_TEXT);
                    if (lease.worker().isEmpty()) out.writeInt(0);
                    else {
                        text(out, lease.worker(), MAX_TEXT);
                        text(out, lease.workerIncarnation(), MAX_TEXT);
                    }
                    out.writeLong(lease.fence());
                    out.writeLong(lease.expires().getEpochSecond());
                    out.writeInt(lease.expires().getNano());
                    out.writeByte(lease.status());
                    out.write(lease.identity().toByteArray());
                    frame(out, lease.request().toByteArray());
                }
            });
            if (body.length > MAX_ROW) throw invalid(INVALID);
            return body;
        }
    }

    public record Observed(long revision, Row row, boolean readAuthorized, boolean retired,
            long authorizationRevision, boolean lineageAvailable, boolean physicalReadAuthorized, OptionalInt cancelledReceiptCount,
            OptionalInt failedReceiptCount,boolean publishedExportDrained) {
        public Observed(long revision,Row row,boolean readAuthorized,boolean retired,long authorizationRevision,boolean lineageAvailable,
                boolean physicalReadAuthorized,OptionalInt cancelledReceiptCount){
            this(revision,row,readAuthorized,retired,authorizationRevision,lineageAvailable,physicalReadAuthorized,cancelledReceiptCount,
                    OptionalInt.empty(),false);
        }
    }

    /** Only a proven conflict permits IF NOT EXISTS to compare retained content. */
    public static final class Conflict extends IllegalStateException {
        private static final long serialVersionUID = 1L;
        private Conflict() { super("Training Dataset revision conflict"); }
    }

    private static ByteString bytes(DataInputStream in, int max) throws IOException {
        int length = in.readUnsignedShort();
        if (length > max) throw invalid(INVALID);
        var value = in.readNBytes(length);
        if (value.length != length) throw invalid(INVALID);
        return ByteString.copyFrom(value);
    }

    static String string(DataInputStream in) throws IOException {
        var value = bytes(in, MAX_TEXT);
        if (!value.isValidUtf8()) throw invalid(INVALID);
        return value.toStringUtf8();
    }

    private static List<String> targetColumns(DataInputStream in) throws IOException {
        int count=in.readUnsignedShort(); if(count==0 || count>256)throw invalid(INVALID);
        var cols=new ArrayList<String>();for(int i=0;i<count;i++)cols.add(string(in));return List.copyOf(cols);
    }

    /** Decodes previously obtained canonical business bytes; this method performs no read or authorization. */
    public static Row decodeExactRow(ByteString wire) {
        return decode(wire);
    }

    static Row decode(ByteString value) {
        try (var in = new DataInputStream(value.newInput())) {
            if (value.size() > MAX_ROW || in.readUnsignedByte() != 1) throw invalid(INVALID);
            var id = new Key(string(in), string(in), string(in), string(in), in.readLong());
            var principal = string(in);
            var expires = Instant.ofEpochSecond(in.readLong(), in.readInt());
            var document = bytes(in, MAX_DOCUMENT);
            int count = in.readUnsignedByte();
            if (count > MAX_HOLDS) throw invalid(INVALID);
            var holds = new ArrayList<Hold>();
            for (int i = 0; i < count; i++) {
                var source = string(in);
                var identity = ByteString.copyFrom(in.readNBytes(32));
                int phase = in.readUnsignedByte();
                int kind = phase & 0xe0;
                if (kind == 0xe0) throw invalid(INVALID);
                holds.add(new Hold(source, identity, switch (phase & 0x1f) {
                    case 0 -> Phase.ABSENT;
                    case 1 -> Phase.INTENDED;
                    case 2 -> Phase.ENTERED;
                    case 3 -> Phase.PINNED;
                    default -> throw invalid(INVALID);
                }, kind != 0x80 ? Optional.empty() : Optional.of(new PaimonHold(
                        string(in), new UUID(in.readLong(), in.readLong()), in.readLong(), new UUID(in.readLong(), in.readLong()),
                        ByteString.copyFrom(in.readNBytes(32)))), kind != 0x40 && kind != 0x60 ? Optional.empty() : Optional.of(new IcebergHold(
                        string(in),new UUID(in.readLong(),in.readLong()),in.readLong(),string(in),in.readLong(),
                        ByteString.copyFrom(in.readNBytes(32)),ByteString.copyFrom(in.readNBytes(32)),ByteString.copyFrom(in.readNBytes(32)),
                        (phase&0x20)==0?List.of():targetColumns(in))), kind != 0x20 && kind != 0xc0 ? Optional.empty() : Optional.of(
                                new LanceHold(string(in), string(in), in.readLong(), ByteString.copyFrom(in.readNBytes(32)),
                                        ByteString.copyFrom(in.readNBytes(32)), ByteString.copyFrom(in.readNBytes(32)), kind == 0xc0)),
                        kind != 0xa0 ? Optional.empty() : Optional.of(new OrdinaryIcebergHold(
                                string(in), new UUID(in.readLong(), in.readLong()), in.readLong(), string(in),
                                in.readLong(), in.readLong(), ByteString.copyFrom(in.readNBytes(32)), ByteString.copyFrom(in.readNBytes(32)),
                                ByteString.copyFrom(in.readNBytes(32)), ByteString.copyFrom(in.readNBytes(32))))));
            }
            var intent = bytes(in, MAX_INTENT);
            int tag = in.readUnsignedByte();
            int stage = tag & 0x0f;
            var media = new ArrayList<MediaSource>();
            if ((tag & 0x80) != 0) {
                int size = in.readUnsignedShort();
                if (size == 0 || size > 4096) throw invalid(INVALID);
                for (int i = 0; i < size; i++) media.add(new MediaSource(string(in), string(in)));
            }
            var stages = new ArrayList<MediaStage>();
            var pins = new ArrayList<ByteString>();
            var reservations = new ArrayList<ByteString>();
            if ((tag & 0x40) != 0) {
                int countStages = in.readUnsignedByte();
                if (countStages > 128) throw invalid(INVALID);
                for (int i = 0; i < countStages; i++) {
                    stages.add(new MediaStage(new UUID(in.readLong(), in.readLong()),
                            Instant.ofEpochSecond(in.readLong(), in.readInt()), new UUID(in.readLong(), in.readLong()),
                            in.readLong()));
                }
                for (var identities : List.of(pins, reservations)) {
                    int identityCount = in.readUnsignedShort();
                    if (identityCount > 1024) throw invalid(INVALID);
                    for (int i = 0; i < identityCount; i++) identities.add(ByteString.copyFrom(in.readNBytes(32)));
                }
                if (pins.isEmpty() && reservations.isEmpty()) throw invalid(INVALID);
            }
            Optional<TrainingMediaRelease> publication = (tag & 0x20) == 0
                    ? Optional.empty() : Optional.of(TrainingMediaRelease.read(in));
            String job = string(in);
            var records = bytes(in, MAX_DOCUMENT);
            int leases = in.readUnsignedByte();
            if (leases > 64) throw invalid(INVALID);
            var reads = new ArrayList<Lease>();
            for (int i = 0; i < leases; i++) {
                reads.add(new Lease(string(in), string(in), string(in), string(in), string(in), string(in),
                        in.readLong(), Instant.ofEpochSecond(in.readLong(), in.readInt()), in.readUnsignedByte(),
                        ByteString.copyFrom(in.readNBytes(32)), bytes(in, MAX_INTENT)));
            }
            var row = new Row(id, principal, expires, document, holds, intent,
                    new Control(stage, job, records, reads, media, stages, pins, reservations, publication,(tag&0x10)!=0));
            if (!value.equals(ByteString.copyFrom(row.canonical()))) throw invalid(INVALID);
            return row;
        } catch (IOException malformed) {
            throw new IllegalStateException(INVALID, malformed);
        }
    }

    /** A missing row is returned only from a successful and unexpired ReadIndex observation. */
    public Optional<Observed> find(Key key, Instant deadline, MetaCallDeadline workflow) {
        return select(at(key), deadline, workflow, row -> key.equals(row.key()));
    }

    /** The authoritative clock from the same ReadIndex as the selected original (not local wall time). */
    public record Timed(Observed value, Instant observedAt) {}
    public Optional<Timed> findAt(Key key, Instant deadline, MetaCallDeadline workflow) {
        return selectAt(at(key), deadline, workflow, row -> key.equals(row.key()));
    }

    /** Explicit expensive original-source authorization; ordinary reads never run this proof. */
    public Optional<Observed> findPhysical(Key key, Instant deadline, MetaCallDeadline workflow) {
        return select(at(key).setPhysicalSnapshot(true), deadline, workflow, row -> key.equals(row.key()));
    }

    private static ReadTrainingDatasetRequest.Builder at(Key key) {
        return ReadTrainingDatasetRequest.newBuilder().setTenant(key.tenant()).setCatalog(key.catalog())
                .setSchema(key.schema()).setDataset(key.dataset()).setVersion(key.version());
    }

    public Optional<Observed> paimonOwner(String id, Instant deadline, MetaCallDeadline workflow) {
        return select(ReadTrainingDatasetRequest.newBuilder().setPaimonOwner(id), deadline, workflow,
                row -> row.holds().stream().flatMap(h -> h.paimon().stream()).filter(h -> id.equals(h.owner())).count() == 1);
    }

    public Optional<Observed> findRead(String id, Instant deadline, MetaCallDeadline workflow) {
        return select(ReadTrainingDatasetRequest.newBuilder().setReadId(id), deadline, workflow,
                row -> row.control().reads().stream().anyMatch(lease -> lease.id().equals(id)));
    }

    public Optional<Observed> findJob(String tenant, String job, Instant deadline, MetaCallDeadline workflow) {
        return select(ReadTrainingDatasetRequest.newBuilder().setTenant(tenant).setExportJob(job), deadline, workflow,
                row -> tenant.equals(row.key().tenant()) && job.equals(row.control().job()));
    }

    public Optional<Observed> next(Optional<Key> after, Instant deadline, MetaCallDeadline workflow) {
        var selector = after.map(TrainingDatasetClient::at).orElseGet(ReadTrainingDatasetRequest::newBuilder);
        return select(selector.setNextRow(true), deadline, workflow,
                row -> after.isEmpty() || java.util.Arrays.compareUnsigned(
                        orderedKey(after.orElseThrow()), orderedKey(row.key())) < 0);
    }

    private static byte[] orderedKey(Key key) {
        return encode(out -> {
            for (String token : List.of(key.tenant(), key.catalog(), key.schema(), key.dataset())) {
                text(out, token, MAX_TEXT);
            }
            out.writeLong(key.version());
        });
    }

    /** Metadata-only proof of the requested retained ancestor of an already admitted normal Dataset read. */
    public void requireOriginalAncestor(Key ancestor, Key target, String execution, ByteString lease,
            ByteString targetManifest, ByteString ancestorManifest, ByteString ancestorHold, Instant deadline,
            MetaCallDeadline workflow) {
        AnchorIdentity.requireOrdinaryExecution(execution);
        if (target.equals(ancestor) || !target.tenant().equals(ancestor.tenant())) throw invalid(INVALID);
        for (var digest : List.of(lease, targetManifest, ancestorManifest, ancestorHold)) {
            SourceAuthorityChecks.requireNonzeroDigest(digest.toByteArray(), "Original Dataset scope");
        }
        var scope = org.pangrova.protocol.meta.v1.DatasetAncestorScope.newBuilder()
                .setOriginalTarget(org.pangrova.protocol.meta.v1.IcebergDatasetVersion.newBuilder()
                        .setTenant(target.tenant()).setCatalog(target.catalog()).setSchema(target.schema())
                        .setName(target.dataset()).setVersion(target.version()))
                .setExecutionId(execution).setOriginalLeaseSha256(lease).setOriginalTargetManifestSha256(targetManifest)
                .setAncestorManifestSha256(ancestorManifest).setAncestorSourceHoldSha256(ancestorHold);
        var request = at(ancestor).setOriginalAncestor(scope).setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadTrainingDatasetMethod(),
                ReadTrainingDatasetResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) throw new IllegalStateException("Dataset ancestor unavailable "
                + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        var result = response.getOriginalAncestor();
        if (!response.hasOriginalAncestor() || !result.getExactQualified() || !request.equals(result.getSelection())
                || result.getAuthorizationRevision() <= 0 || result.getAuthorizationRevision() > result.getApplied().getIndex()) {
            throw invalid(INVALID);
        }
        var observed = ReadObservationChecks.requireReadCut(route, result.getSelection().getRoute(),
                result.getApplied(), result.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, result.getValidThrough(), deadline, INVALID));
    }

    private Optional<Observed> select(ReadTrainingDatasetRequest.Builder selector, Instant deadline,
            MetaCallDeadline workflow, java.util.function.Predicate<Row> matches) {
        return selectAt(selector,deadline,workflow,matches).map(Timed::value);
    }

    private Optional<Timed> selectAt(ReadTrainingDatasetRequest.Builder selector, Instant deadline,
            MetaCallDeadline workflow, java.util.function.Predicate<Row> matches) {
        var request = selector.setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadTrainingDatasetMethod(),
                ReadTrainingDatasetResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) throw new IllegalStateException("Training Dataset unavailable "
                + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        var result = response.getObservation();
        if (!response.hasObservation() || !request.equals(result.getSelection())
                || result.getRevision() < 0 || result.getRevision() > result.getApplied().getIndex()) {
            throw invalid(INVALID);
        }
        var observed = ReadObservationChecks.requireReadCut(route, result.getSelection().getRoute(),
                result.getApplied(), result.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, result.getObservationExpiresAt(), deadline, INVALID));
        var value = result.getCanonicalRow();
        if (!request.hasReadId() && (result.getReadAuthorized() || result.getExecutionRetired())
                || request.getVersion() == 0 && result.getLineageAvailable()
                || !request.getPhysicalSnapshot() && result.getPhysicalReadAuthorized()) throw invalid(INVALID);
        int terminalProofs=(result.hasCancelledReceiptCount()?1:0)+(result.hasFailedReceiptCount()?1:0)+(result.getPublishedExportDrained()?1:0);
        if(terminalProofs>1 || terminalProofs>0 && (request.getSelectorCase()!=ReadTrainingDatasetRequest.SelectorCase.SELECTOR_NOT_SET
                || request.getVersion()<=0 || result.getRevision()<=0 || result.getCancelledReceiptCount()<0 || result.getFailedReceiptCount()<0)) {
            throw invalid(INVALID);
        }
        if (result.getRevision() == 0) {
            if (result.getReadAuthorized() || result.getExecutionRetired() || result.getLineageAvailable()
                    || result.getPhysicalReadAuthorized()) {
                throw invalid(INVALID);
            }
            if (!value.isEmpty() || !result.getRowSha256().isEmpty()) throw invalid(INVALID);
            return Optional.empty();
        }
        if (!result.getRowSha256().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(value.toByteArray())))) {
            throw invalid(INVALID);
        }
        var row = decode(value);
        if (!matches.test(row) || result.getPhysicalReadAuthorized() && (row.control().stage() != 1
                || row.holds().isEmpty() || row.holds().stream().anyMatch(hold -> hold.phase() != Phase.PINNED))
                || terminalProofs>0
                && (row.control().stage() < 5 || row.control().job().isEmpty())) throw invalid(INVALID);
        workflow.requireLive();
        if (result.getAuthorizationRevision() <= 0) throw invalid(INVALID);
        return Optional.of(new Timed(new Observed(result.getRevision(), row, result.getReadAuthorized(),
                result.getExecutionRetired(), result.getAuthorizationRevision(), result.getLineageAvailable(), result.getPhysicalReadAuthorized(),
                result.hasCancelledReceiptCount() ? OptionalInt.of(result.getCancelledReceiptCount()) : OptionalInt.empty(),
                result.hasFailedReceiptCount()?OptionalInt.of(result.getFailedReceiptCount()):OptionalInt.empty(),result.getPublishedExportDrained()),observed));
    }

    /** Conditional transitions. Only a fresh ENTERED response permits an external source pin. */
    public void apply(SourceCoordinatorActor actor, Optional<Observed> previous, Row next, Instant deadline,
            MetaCallDeadline workflow) {
        apply(actor, previous, next, Optional.empty(), deadline, workflow);
    }

    public void apply(SourceCoordinatorActor actor, Optional<Observed> previous, Row next,
            Optional<GenerationClient.Submission> build, Instant deadline, MetaCallDeadline workflow) {
        apply(actor, previous, next, build, ByteString.EMPTY, deadline, workflow);
    }

    /** Binds the physical release to one specific conditional lease transition. */
    public void apply(SourceCoordinatorActor actor, Optional<Observed> previous, Row next,
            Optional<GenerationClient.Submission> build, ByteString drain, Instant deadline, MetaCallDeadline workflow) {
        if (drain.size() > 4096 || !drain.isEmpty() && build.isPresent()) throw invalid(INVALID);
        var body = encode(out -> {
            actor.write(out);
            out.writeLong(previous.map(Observed::revision).orElse(0L));
            out.writeLong(previous.map(Observed::authorizationRevision).orElse(0L));
            out.write(next.canonical());
            if (!drain.isEmpty()) {
                out.writeByte(2);
                frame(out, drain.toByteArray());
            } else {
                out.writeBoolean(build.isPresent());
                if (build.isPresent()) out.write(build.orElseThrow().canonical());
            }
        });
        var operation = ByteString.copyFrom(hash(DOMAIN, body));
        var intent = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_TRAINING_DATASET_VALUE,
                operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, intent.intentSha256(), deadline)
                .setTrainingDataset(intent.envelope()).build();
        var mutation = new SourceMutationCall<Boolean>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!operation.equals(receipt.getTrainingDatasetSha256())) throw invalid(INVALID);
            return true;
        }, reason -> {
            if (reason == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.CONFLICT) throw new Conflict();
            throw new IllegalStateException("Training Dataset refused " + reason);
        }, false);
        if (previous.isPresent() && enters(previous.orElseThrow().row(), next)) {
            SourceEffectPermit.enter(mutation, SourceAuthorityEntered.Kind.TRAINING_DATASET, deadline, workflow);
        } else if (!mutation.mutate(deadline, workflow)) {
            throw new IllegalStateException("Training Dataset transition remains unresolved");
        }
    }

    private static boolean enters(Row old, Row next) {
        if (!old.key().equals(next.key()) || old.holds().size() != next.holds().size()) throw invalid(INVALID);
        for (int i = 0; i < old.holds().size(); i++) {
            if (old.holds().get(i).phase() == Phase.INTENDED && next.holds().get(i).phase() == Phase.ENTERED) {
                return true;
            }
        }
        return false;
    }
}
