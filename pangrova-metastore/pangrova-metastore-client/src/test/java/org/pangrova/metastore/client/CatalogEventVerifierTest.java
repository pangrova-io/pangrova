package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Matching original Rust WatchEvent and Current catalog at one fixed applied cut. */
class CatalogEventVerifierTest {
    private static final String EVENT = "001d000000000000000001200000000000000013000000600000000000000001000000000000000100000000"
            + "0000000100000000000000130200086c616b652de59cb0000b636174616c6f672d696e630000000000000007"
            + "1c8b9c3b5a068d957725f1419e1e4eef073d729c29ffa50c7790591f7c44c479213e3f5d70f1a7ab093c3034"
            + "f053c27937464f0f5e97d2284063557e05c0b8ed";

    @Test
    void exactRustCatalogEventMatchesSameSelectedDescriptor() {
        var event = CatalogEventVerifier.verify(golden());
        var descriptor = CatalogCellVerifier.verify(CatalogCellVerifierTest.golden());
        assertThat(event.name()).isEqualTo(descriptor.name());
        assertThat(event.incarnation()).isEqualTo(descriptor.incarnation());
        assertThat(event.descriptorRevision()).isEqualTo(descriptor.descriptorRevision());
        assertThat(event.descriptorSha256()).isEqualTo(descriptor.commitment());
        assertThat(event.position().getProducingLog().getIndex()).isEqualTo(descriptor.recordRevision());
    }

    @Test
    void rejectsWrongFullLogOrForeignDescriptorEvenWithValidCanonicalBytes() {
        var wire = golden();
        var foreignLog = wire.getPosition().getProducingLog().toBuilder().setNodeId(2);
        assertThatThrownBy(() -> CatalogEventVerifier.verify(wire.toBuilder()
                .setPosition(wire.getPosition().toBuilder().setProducingLog(foreignLog)).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CatalogEventVerifier.verify(wire.toBuilder().setCatalogName("other").build()))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] changed = wire.getCanonicalEvent().toByteArray();
        changed[changed.length - 1] ^= 1;
        assertThatThrownBy(() -> CatalogEventVerifier.verify(wire.toBuilder()
                .setCanonicalEvent(ByteString.copyFrom(changed)).build())).isInstanceOf(IllegalArgumentException.class);
    }

    static CoordinatorCatalogInvalidationRecord golden() {
        var descriptor = CatalogCellVerifierTest.golden();
        return CoordinatorCatalogInvalidationRecord.newBuilder()
                .setPosition(WorkerWatchPosition.newBuilder().setSequence(1)
                        .setProducingLog(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(19)))
                .setCatalogName(descriptor.getCatalogName()).setCatalogIncarnation(descriptor.getCatalogIncarnation())
                .setDescriptorRevision(descriptor.getDescriptorRevision()).setDescriptorSha256(descriptor.getDescriptorSha256())
                .setCanonicalEvent(ByteString.copyFrom(HexFormat.of().parseHex(EVENT))).build();
    }
}
