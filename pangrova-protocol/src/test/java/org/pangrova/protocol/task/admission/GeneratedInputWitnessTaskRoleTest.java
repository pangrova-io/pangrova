package org.pangrova.protocol.task.admission;

import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GeneratedInputWitnessTaskRoleTest {
    @Test
    void localAndVersionedRolesRequireTheExactWorkerInventoryAndCurrentProtocol(@TempDir Path root) {
        var enrolled = CapabilityInventory.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        var changed = enrolled.toBuilder().setUnknownFields(
                UnknownFieldSet.newBuilder().mergeVarintField(901, 1).build()).build();
        for (var role : roles(root, enrolled)) {
            assertThat(role.supports("worker", enrolled)).isTrue();
            assertThat(role.supports("other", enrolled)).isFalse();
            assertThat(role.supports("worker", null)).isFalse();
            assertThat(role.supports("worker", changed)).isFalse();
        }
        var unversioned = enrolled.toBuilder().clearProtocol().build();
        for (var role : roles(root, unversioned)) {
            assertThat(role.supports("worker", unversioned)).isFalse();
        }
    }

    private static List<GeneratedInputWitnessTaskRole> roles(Path root, CapabilityInventory inventory) {
        var digest = Sha256Digests.sha256Hex(inventory.toByteArray());
        return List.of(new GeneratedInputWitnessReadRole("worker", "tenant", root, "11".repeat(32), digest),
                new GeneratedInputWitnessVersionedRole("worker", "tenant", digest, "22".repeat(32),
                        100, (artifact, generation) -> {
                            throw new AssertionError("Inventory validation must not resolve storage");
                        }));
    }
}
