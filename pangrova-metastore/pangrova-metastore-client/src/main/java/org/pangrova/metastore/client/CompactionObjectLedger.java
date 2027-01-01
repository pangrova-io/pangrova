package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.IcebergInputReader.Snapshot;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.CompactionPageCodec.digest;
import static org.pangrova.metastore.client.CompactionPageCodec.id;
import static org.pangrova.metastore.client.CompactionPageCodec.uuid;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Coordinator-side codec for one original admission or a single dispatched output inventory. */
@Internal
public record CompactionObjectLedger(Key key, Optional<Group> group, Input input,
        String fingerprint, String scope, String root, Phase phase, Optional<String> proof, List<ObjectSlot> slots) {
    private static final String INVALID = "Malformed compaction reservation";

    public enum Phase {
        ICEBERG, ADMITTED, WRITING, SEALED, LANCE_ADMITTED, LANCE_WRITING, LANCE_SEALED;

        private int family() {
            return switch (this) {
                case ICEBERG -> 0;
                case ADMITTED, WRITING, SEALED -> 2;
                case LANCE_ADMITTED, LANCE_WRITING, LANCE_SEALED -> 4;
            };
        }
    }

    public record Input(String tenant, String principal, String catalog, String incarnation, String schema,
            String table, long authorizationRevision, long catalogRevision, long headRevision, long snapshotId,
            String headSha256) {
        public Input {
            if (authorizationRevision <= 0 || catalogRevision <= 0 || headRevision <= 0 || snapshotId <= 0) {
                throw invalid(INVALID);
            }
            digestBytes(headSha256);
        }
    }

    public static CompactionObjectLedger iceberg(Key key, Optional<Group> group, Target target, Snapshot snapshot,
            String fingerprint, String scope, String root, List<ObjectSlot> slots) {
        if (snapshot.writePolicy().isPresent()) throw invalid(INVALID);
        var input = new Input(target.tenant(), target.principal(), target.catalog(), target.incarnation(),
                target.schema(), target.table(), target.authorizationRevision(), target.catalogRevision(),
                snapshot.headRevision(), snapshot.snapshotId(), snapshot.headSha256());
        return new CompactionObjectLedger(key, group, input, fingerprint, scope, root, Phase.ICEBERG,
                Optional.empty(), slots);
    }

    public static CompactionObjectLedger paimon(Key key, PaimonCatalogClient.Schema selected,
            String fingerprint, String scope) {
        var head = selected.published().orElseThrow();
        if (!key.table().equals(selected.uuid())) throw invalid(INVALID);
        var input = new Input(selected.tenant(), selected.actor(), selected.catalog(), selected.incarnation(),
                selected.schema(), selected.table(), selected.authorizationRevision(), selected.catalogRevision(),
                head.applied(), head.snapshot(), head.requestDigest());
        return new CompactionObjectLedger(key, Optional.empty(), input, fingerprint, scope, selected.root(),
                Phase.ADMITTED, Optional.empty(), List.of());
    }

    public static CompactionObjectLedger lance(Key key, LanceDeclarationClient.Name selected,
            LanceDeclarationClient.Observed head, String fingerprint) {
        if (!key.table().equals(head.uuid())) throw invalid(INVALID);
        var input = new Input(selected.tenant(), selected.principal(), selected.catalog(),
                selected.catalogIncarnation(), selected.schema(), selected.table(), selected.authorizationRevision(),
                selected.catalogRevision(), head.revision(), head.version(), head.parent().orElseThrow().fingerprint());
        return new CompactionObjectLedger(key, Optional.empty(), input, fingerprint, head.storageScope(),
                head.uri(), Phase.LANCE_ADMITTED, Optional.empty(), List.of());
    }

    public CompactionObjectLedger stage(long ordinal, Group stage) {
        if (group.isPresent()) throw invalid(INVALID);
        return new CompactionObjectLedger(new Key(key.table(), key.run(), key.epoch(), ordinal), Optional.of(stage),
                input, fingerprint, scope, root, switch (phase) {
                    case ICEBERG -> Phase.ICEBERG;
                    case ADMITTED, WRITING, SEALED -> Phase.ADMITTED;
                    case LANCE_ADMITTED, LANCE_WRITING, LANCE_SEALED -> Phase.LANCE_ADMITTED;
                },
                Optional.empty(), List.of());
    }

    public CompactionObjectLedger begin() {
        var writing = switch (phase) {
            case ADMITTED -> Phase.WRITING;
            case LANCE_ADMITTED -> Phase.LANCE_WRITING;
            default -> throw invalid(INVALID);
        };
        return new CompactionObjectLedger(key, group, input, fingerprint, scope, root, writing, Optional.empty(), slots);
    }

    public CompactionObjectLedger seal(String commitment) {
        if (phase != Phase.WRITING) throw invalid(INVALID);
        return new CompactionObjectLedger(key, group, input, fingerprint, scope, root, Phase.SEALED,
                Optional.of(commitment), slots);
    }

    /** The proof commits to the complete canonical WRITING record, including every original version. */
    public CompactionObjectLedger sealLance() {
        if (phase != Phase.LANCE_WRITING || slots.size() < 2) throw invalid(INVALID);
        var digest = java.util.HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(new byte[0], encode(this::write)));
        return new CompactionObjectLedger(key, group, input, fingerprint, scope, root, Phase.LANCE_SEALED,
                Optional.of(digest), slots);
    }

    public CompactionObjectLedger {
        slots = List.copyOf(slots);
        boolean sealed = phase == Phase.SEALED || phase == Phase.LANCE_SEALED;
        if (slots.size() > 60 || group.isEmpty() && key.ordinal() != 0
                || sealed != proof.isPresent()
                || sealed && slots.stream().anyMatch(s -> s.state() != 3)
                || (phase == Phase.ADMITTED || phase == Phase.LANCE_ADMITTED) && !slots.isEmpty()
                || group.filter(g -> g.number() < key.ordinal() || g.number() - key.ordinal() >= 256).isPresent()) {
            throw invalid(INVALID);
        }
        proof.ifPresent(SourceCatalogIntentCodec::digestBytes);
        digestBytes(fingerprint);
        digestBytes(scope);
    }

    public record Group(long number, UUID attempt, String requestSha256) {
        public Group {
            Objects.requireNonNull(attempt);
            digestBytes(requestSha256);
        }
    }

    public record ObjectSlot(UUID identity, String uri, long bytes, String sha256, int state, Optional<String> version,
            int kind) {
        public ObjectSlot(UUID identity, String uri, long bytes, String sha256, int state, Optional<String> version) {
            this(identity, uri, bytes, sha256, state, version, 0);
        }

        public ObjectSlot {
            Objects.requireNonNull(identity);
            digestBytes(sha256);
            if (kind < 0 || kind > 4 || bytes < 0 || state < 0 || state > 3 || (state >= 2) != version.isPresent()) {
                throw invalid(INVALID);
            }
        }
    }

    public record Admitted(CompactionObjectLedger ledger, Instant admittedAt) {}

    public CompactionObjectLedger withSlots(List<ObjectSlot> rows) {
        return new CompactionObjectLedger(key, group, input, fingerprint, scope, root, phase, proof, rows);
    }

    public Optional<Admitted> read(CompactionPageClient client, Instant deadline, MetaCallDeadline workflow) {
        return client.read(key, group.map(Group::number).orElse(null), true, deadline, workflow).map(this::decode);
    }

    public record Successor(long epoch, UUID attempt) {
        public Successor {
            if (epoch <= 0) throw invalid(INVALID);
            Objects.requireNonNull(attempt);
        }
    }

    public record IcebergCandidate(String metadata, String parent, long snapshot, long sequence, String membership,
            String versionAfter, String settlement, String manifestList, List<String> selected) {
        public IcebergCandidate {
            selected = List.copyOf(selected);
            if (selected.isEmpty() || selected.size() > 1025) throw invalid(INVALID);
        }
    }

    static void claim(DataOutputStream out, Optional<Successor> successor) throws IOException {
        out.writeBoolean(successor.isPresent());
        if (successor.isPresent()) {
            var value = successor.orElseThrow();
            out.writeLong(value.epoch());
            id(value.attempt()).writeTo(out);
        }
    }

    public void publish(CompactionPageClient client, DdlOwner owner, Optional<Successor> successor,
            Optional<IcebergCandidate> candidate, Instant deadline, MetaCallDeadline workflow) {
        if (phase != Phase.ICEBERG || group.isPresent() || key.ordinal() != 0) throw invalid(INVALID);
        client.commit(owner, key, encode(out -> {
            out.writeByte(6);
            CompactionPageCodec.writeKey(out, key);
            claim(out, successor);
            out.write(digestBytes(fingerprint));
            out.writeBoolean(candidate.isPresent());
            if (candidate.isPresent()) {
                var v = candidate.orElseThrow();
                text(out, v.metadata(), 8192);
                out.write(digestBytes(v.parent()));
                out.writeLong(v.snapshot());
                out.writeLong(v.sequence());
                out.write(digestBytes(v.membership()));
                text(out, v.versionAfter(), 8192);
                out.write(digestBytes(v.settlement()));
                text(out, v.manifestList(), 8192);
                out.writeShort(v.selected().size());
                for (String uri : v.selected()) text(out, uri, 8192);
            }
        }), deadline, workflow);
    }

    public void commit(CompactionPageClient client, DdlOwner owner, Optional<Successor> successor,
            boolean validateOnly, Instant deadline, MetaCallDeadline workflow) {
        commit(client, owner, successor, validateOnly, false, deadline, workflow);
    }

    public void commit(CompactionPageClient client, DdlOwner owner, Optional<Successor> successor,
            boolean validateOnly, boolean requiresPermit, Instant deadline, MetaCallDeadline workflow) {
        if (requiresPermit && (validateOnly || phase != Phase.LANCE_WRITING)) throw invalid(INVALID);
        client.commit(owner, key, encode(out -> {
            out.writeByte(5);
            out.writeBoolean(validateOnly);
            claim(out, successor);
            write(out);
        }), requiresPermit, deadline, workflow);
    }

    void write(DataOutputStream out) throws IOException {
        CompactionPageCodec.writeKey(out, key);
        out.writeByte(phase.family() + (group.isPresent() ? 1 : 0));
        if (group.isPresent()) {
            var stage = group.orElseThrow();
            out.writeLong(stage.number());
            id(stage.attempt()).writeTo(out);
            out.write(digestBytes(stage.requestSha256()));
        }
        if (phase != Phase.ICEBERG) {
            out.writeByte(switch (phase) {
                case ADMITTED, LANCE_ADMITTED -> 0;
                case WRITING, LANCE_WRITING -> 1;
                case SEALED, LANCE_SEALED -> 2;
                case ICEBERG -> throw invalid(INVALID);
            });
            if (proof.isPresent()) out.write(digestBytes(proof.orElseThrow()));
        }
        writeInput(out);
        out.writeByte(slots.size());
        for (var slot : slots) {
            if (phase != Phase.ICEBERG) out.writeByte(slot.kind());
            else if (slot.kind() != 0) throw invalid(INVALID);
            id(slot.identity()).writeTo(out);
            text(out, slot.uri(), 8192);
            out.writeLong(slot.bytes());
            out.write(digestBytes(slot.sha256()));
            out.writeByte(slot.state());
            if (slot.version().isPresent()) text(out, slot.version().orElseThrow(), 1024);
        }
    }

    private void writeInput(DataOutputStream out) throws IOException {
        for (var name : List.of(input.tenant(), input.principal(), input.catalog(), input.incarnation(),
                input.schema(), input.table(), root)) text(out, name, 8192);
        out.writeLong(input.authorizationRevision());
        out.writeLong(input.catalogRevision());
        out.writeLong(input.headRevision());
        out.writeLong(input.snapshotId());
        out.write(digestBytes(input.headSha256()));
        out.write(digestBytes(fingerprint));
        out.write(digestBytes(scope));
    }

    Admitted decode(ByteString raw) {
        try (var in = new DataInputStream(raw.newInput())) {
            CompactionPageCodec.requireKey(in, 6, key);
            int tag = in.readUnsignedByte();
            if ((tag & ~1) != phase.family()) throw invalid(INVALID);
            var actual = tag % 2 == 0 ? Optional.<Group>empty()
                    : Optional.of(new Group(in.readLong(), uuid(in), digest(in)));
            if (!actual.equals(group)) throw invalid(INVALID);
            Phase saved = tag < 2 ? Phase.ICEBERG : switch (in.readUnsignedByte()) {
                case 0 -> tag < 4 ? Phase.ADMITTED : Phase.LANCE_ADMITTED;
                case 1 -> tag < 4 ? Phase.WRITING : Phase.LANCE_WRITING;
                case 2 -> tag < 4 ? Phase.SEALED : Phase.LANCE_SEALED;
                default -> throw invalid(INVALID);
            };
            var sealed = saved == Phase.SEALED || saved == Phase.LANCE_SEALED
                    ? Optional.of(digest(in)) : Optional.<String>empty();
            byte[] expected = encode(this::writeInput);
            if (!java.util.Arrays.equals(expected, in.readNBytes(expected.length))) throw invalid(INVALID);
            var entries = new ArrayList<ObjectSlot>();
            for (int count = in.readUnsignedByte(); count > 0; count--) {
                int kind = saved == Phase.ICEBERG ? 0 : in.readUnsignedByte();
                var identity = uuid(in);
                var uri = CompactionPageCodec.text(in);
                var bytes = in.readLong();
                var digest = digest(in);
                var state = in.readUnsignedByte();
                var version = state < 2 ? Optional.<String>empty() : Optional.of(CompactionPageCodec.text(in));
                entries.add(new ObjectSlot(identity, uri, bytes, digest, state, version, kind));
            }
            var row = new CompactionObjectLedger(key, group, input, fingerprint, scope, root, saved, sealed, entries);
            if (saved == Phase.LANCE_SEALED) {
                var writing = new CompactionObjectLedger(key, group, input, fingerprint, scope, root,
                        Phase.LANCE_WRITING, Optional.empty(), entries);
                if (!writing.sealLance().equals(row)) throw invalid(INVALID);
            }
            long seconds = in.readLong();
            int nanos = in.readInt();
            if (nanos < 0 || nanos >= 1_000_000_000 || nanos % 1000 != 0 || in.read() != -1
                    || !raw.substring(1, raw.size() - 12).equals(ByteString.copyFrom(encode(row::write)))) {
                throw invalid(INVALID);
            }
            return new Admitted(row, Instant.ofEpochSecond(seconds, nanos));
        } catch (IOException malformed) {
            throw new IllegalStateException(INVALID, malformed);
        }
    }
}
