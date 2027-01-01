// SPDX-License-Identifier: Apache-2.0
package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.exception.ControlEpochFenceException;
import org.pangrova.worker.task.TaskManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class NativeScalarEpochTest {
    @Test
    void onlyAConfirmedOriginalCanArmTheFirstCommandAndNoOldEpochCanReturn() {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            manager.requireControlEpochHandshake();
            var authority = new NativeDatasetTaskAuthority(manager);
            long deadline = System.currentTimeMillis() + 30_000;
            var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX)
                    .setPayload(Any.pack(LanceScalarIndexPrepareRequest.newBuilder()
                            .setControlEpoch(7).setDeadlineEpochMs(deadline).build())).build();
            assertThrows(SecurityException.class, () -> authority.confirmOriginalCommand(() -> {
                throw new SecurityException("Unconfirmed original");
            }, deadline, 7));
            assertThrows(ControlEpochFenceException.class, () -> manager.verifyControlEpochForAdmission(7L));
            NativeScalarIndexControl.OriginalProof proof = (sent, until) -> {
                assertEquals(command, sent);
                assertEquals(deadline, until);
            };
            authority.confirmOriginalCommand(() -> proof.requireOriginal(command, deadline), deadline, 7);
            manager.verifyControlEpochForAdmission(7L);
            manager.observeControlEpoch(8);
            assertThrows(ControlEpochFenceException.class, () -> authority.confirmOriginalCommand(
                    () -> proof.requireOriginal(command, deadline), deadline, 7));
            manager.verifyControlEpochForAdmission(8L);
        }
    }
}
