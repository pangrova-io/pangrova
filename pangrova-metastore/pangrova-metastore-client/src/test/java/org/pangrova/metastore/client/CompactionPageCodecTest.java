package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.CompactionPageClient.Page;
import org.pangrova.metastore.client.CompactionPageClient.Stage;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;

class CompactionPageCodecTest {
    private static final UUID TABLE = new UUID(0x0101010101010101L, 0x0101010101010101L);
    private static final UUID RUN = new UUID(0x0202020202020202L, 0x0202020202020202L);
    private static final UUID ATTEMPT = new UUID(0x0606060606060606L, 0x0606060606060606L);
    private static final Key FIRST = new Key(TABLE, RUN, 3, 0);
    private static final ObjectRef OBJECT = new ObjectRef(new ExactObjectRevision(StorageType.S3,
            "08".repeat(32), "key", "version", 123), "09".repeat(32));

    @Test
    void exactCellMatchesRustAndRequiresTheEntireRegistration() {
        var page = new Page(FIRST, "04".repeat(32), "05".repeat(32), Optional.empty(),
                List.of(ATTEMPT), List.of("07".repeat(32)), OBJECT, Optional.empty());
        var raw = ByteString.copyFrom(encode(out -> {
            out.writeByte(1);
            CompactionPageCodec.writePage(out, page);
            SourceCatalogIntentCodec.writeOwner(out, RUN.toString(), "coordinator", "incarnation",
                    11, "0c".repeat(32), 13);
        }));
        assertThat(Sha256Digests.sha256Hex(raw.toByteArray()))
                .isEqualTo("3f61f1324a3a576b510ac900290d7d0a4c1b501a24f89e52bd766f5cbff7e773");
        assertThat(CompactionPageCodec.page(raw, FIRST)).isEqualTo(page);
        assertThatThrownBy(() -> CompactionPageCodec.page(raw.substring(0, raw.size() - 1), FIRST))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> CompactionPageCodec.page(raw, new Key(TABLE, RUN, 4, 0)))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
        assertThatThrownBy(() -> CompactionPageCodec.page(raw.concat(raw), FIRST))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
    }

    @Test
    void cannotReadAnotherAttemptOrGroup() {
        var stage = new Stage(1, ATTEMPT, 10, 20, OBJECT);
        var raw = ByteString.copyFrom(encode(out -> {
            out.writeByte(2);
            CompactionPageCodec.writeStage(out, FIRST, stage);
        }));
        assertThat(CompactionPageCodec.stage(raw, FIRST, 1, ATTEMPT)).isEqualTo(stage);
        assertThatThrownBy(() -> CompactionPageCodec.stage(raw, FIRST, 0, ATTEMPT))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
        assertThatThrownBy(() -> CompactionPageCodec.stage(raw, FIRST, 1, TABLE))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
    }

    @Test
    void icebergObjectsRequireAnExactAttemptAdmissionAndCompleteVersion() {
        var target = new IcebergInputReader.Target("one", "alice", 4, "lake", "c1", 5, "db", "docs");
        var snapshot = new IcebergInputReader.Snapshot(10, 42, "08".repeat(32));
        var group = new CompactionObjectLedger.Group(1, ATTEMPT, "07".repeat(32));
        var slot = new CompactionObjectLedger.ObjectSlot(new UUID(0x0b0b0b0b0b0b0b0bL, 0x0b0b0b0b0b0b0b0bL),
                "s3://bucket/docs/data/a", 52, "0c".repeat(32), 3, Optional.of("opaque"));
        var row = CompactionObjectLedger.iceberg(FIRST, Optional.of(group), target, snapshot,
                "09".repeat(32), "0a".repeat(32), "s3://bucket/docs", List.of(slot));
        var raw = ByteString.copyFrom(encode(out -> {
            out.writeByte(6);
            row.write(out);
            out.writeLong(123);
            out.writeInt(456000);
        }));
        var value = row.withSlots(List.of()).decode(raw);
        assertThat(value.ledger()).isEqualTo(row);
        assertThat(value.admittedAt()).isEqualTo(java.time.Instant.ofEpochSecond(123, 456000));
        var other = CompactionObjectLedger.iceberg(FIRST, Optional.of(group), target, snapshot,
                "0d".repeat(32), row.scope(), row.root(), List.of());
        assertThatThrownBy(() -> other.decode(raw)).isInstanceOf(io.grpc.StatusRuntimeException.class);
        assertThatThrownBy(() -> row.decode(raw.substring(0, raw.size() - 1)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> row.decode(raw.concat(raw))).isInstanceOf(io.grpc.StatusRuntimeException.class);
    }

    @Test
    void paimonStageSealsOnlyTheOriginalAttemptAndVerifiedVersions() {
        var input = new CompactionObjectLedger.Input("one", "alice", "lake", "c1", "db", "docs",
                4, 5, 10, 42, "08".repeat(32));
        var owner = new CompactionObjectLedger(FIRST, Optional.empty(), input, "09".repeat(32), "0a".repeat(32),
                "s3://bucket/docs", CompactionObjectLedger.Phase.ADMITTED, Optional.empty(), List.of());
        var group = new CompactionObjectLedger.Group(1, ATTEMPT, "07".repeat(32));
        var stage = owner.stage(0, group);
        var issued = stage.begin();
        assertThatThrownBy(issued::begin).isInstanceOf(io.grpc.StatusRuntimeException.class);
        var slot = new CompactionObjectLedger.ObjectSlot(TABLE, "s3://bucket/docs/data/a", 52,
                "0c".repeat(32), 2, Optional.of("opaque"), 1);
        assertThatThrownBy(() -> issued.withSlots(List.of(slot)).seal("14".repeat(32)))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
        var verified = new CompactionObjectLedger.ObjectSlot(TABLE, slot.uri(), slot.bytes(), slot.sha256(),
                3, slot.version(), slot.kind());
        var sealed = issued.withSlots(List.of(verified)).seal("14".repeat(32));
        var raw = ByteString.copyFrom(encode(out -> {
            out.writeByte(6);
            sealed.write(out);
            out.writeLong(123);
            out.writeInt(456000);
        }));
        assertThat(stage.decode(raw).ledger()).isEqualTo(sealed);
        var foreign = owner.stage(0, new CompactionObjectLedger.Group(1, RUN, group.requestSha256()));
        assertThatThrownBy(() -> foreign.decode(raw)).isInstanceOf(io.grpc.StatusRuntimeException.class);
        assertThatThrownBy(() -> owner.decode(raw)).isInstanceOf(io.grpc.StatusRuntimeException.class);
    }

    @Test
    void lanceStageBindsEveryVersionAndRejectsAReplayUnderAnotherFormat() {
        var input = new CompactionObjectLedger.Input("one", "alice", "lake", "c1", "db", "docs",
                4, 5, 10, 9, "08".repeat(32));
        var parent = new CompactionObjectLedger(FIRST, Optional.empty(), input, "09".repeat(32), "0a".repeat(32),
                "s3://bucket/docs.lance", CompactionObjectLedger.Phase.LANCE_ADMITTED, Optional.empty(), List.of());
        var group = new CompactionObjectLedger.Group(1, ATTEMPT, "07".repeat(32));
        var issued = parent.stage(0, group).begin();
        var result = new CompactionObjectLedger.ObjectSlot(TABLE,
                parent.root() + "/_pangrova/maintenance/" + ATTEMPT + ".rewrite", 52, "0c".repeat(32),
                3, Optional.of("result"), 0);
        var data = new CompactionObjectLedger.ObjectSlot(RUN, parent.root() + "/data/b.lance", 65,
                "0d".repeat(32), 3, Optional.of("data"), 1);
        var unresolved = new CompactionObjectLedger.ObjectSlot(RUN, data.uri(), data.bytes(), data.sha256(),
                1, Optional.empty(), 1);
        assertThatThrownBy(() -> issued.withSlots(List.of(result, unresolved)).sealLance())
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
        var writing = issued.withSlots(List.of(result, data));
        var sealed = writing.sealLance();
        assertThat(sealed.proof()).contains(Sha256Digests.sha256Hex(encode(writing::write)));
        var raw = ByteString.copyFrom(encode(out -> {
            out.writeByte(6);
            sealed.write(out);
            out.writeLong(123);
            out.writeInt(456000);
        }));
        assertThat(issued.decode(raw).ledger()).isEqualTo(sealed);
        var foreign = new CompactionObjectLedger(FIRST, Optional.of(group), input, parent.fingerprint(),
                parent.scope(), parent.root(), CompactionObjectLedger.Phase.WRITING, Optional.empty(), List.of());
        assertThatThrownBy(() -> foreign.decode(raw)).isInstanceOf(io.grpc.StatusRuntimeException.class);
        var changed = raw.toByteArray();
        changed[changed.length - 13] ^= 1;
        assertThatThrownBy(() -> issued.decode(ByteString.copyFrom(changed)))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
    }

}
