package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaEnrollmentCommandTest {
    private static String[] worker() {
        return new String[] {"admin.yml", "8", "enroll", "worker", "00000000-0000-0000-0000-000000000002",
                "2026-01-01T00:00:00.123456Z", "3", "ab".repeat(32), "node-a",
                "00000000-0000-0000-0000-000000000003", "00000000-0000-0000-0000-000000000004"};
    }

    @Test
    void workerResolutionKeepsTheOriginalExpiredDeadlineAndIdentity() {
        var args = worker();
        var first = MetaEnrollmentCommand.enrollment(args);
        var actor = first.actor();
        assertEquals(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER, actor.getRole());
        assertEquals(3, actor.getRegistryAuthorityEpoch());
        assertEquals(1, actor.getAllowedScopeIdsCount());
        assertEquals("system/worker-registry/v1", actor.getAllowedScopeIds(0).toStringUtf8());
        assertEquals(args[10], actor.getWorkerAdmissionDomainId());
        assertFalse(first.resolve());
        args[2] = "resolve-enrollment";
        var status = MetaEnrollmentCommand.enrollment(args);
        assertTrue(status.resolve());
        assertEquals(first.operation(), status.operation());
        assertEquals(first.original(), status.original());
        assertEquals(actor, status.actor());
    }

    @Test
    void coordinatorReceivesOnlyItsFourSystemScopes() {
        var args = Arrays.copyOf(worker(), 10);
        args[3] = "coordinator";
        var actor = MetaEnrollmentCommand.enrollment(args).actor();
        assertEquals(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR, actor.getRole());
        assertFalse(actor.hasWorkerAdmissionDomainId());
        assertEquals(List.of("system/coordinator-registry/v1", "system/execution-owner/v1",
                "system/security-source-publication/v1", "system/worker-registry/v1"),
                actor.getAllowedScopeIdsList().stream().map(bytes -> bytes.toStringUtf8()).toList());
    }

    @Test
    void rejectAmbiguousInputsBeforeOpeningTheAdminChannel() {
        for (var invalid : List.of("administrator", "coordinator", "WORKER")) {
            var args = worker();
            args[3] = invalid;
            assertThrows(IllegalArgumentException.class, () -> MetaEnrollmentCommand.enrollment(args));
        }
        var changes = List.of("retry", "unknown", "0-0-0-0-0", "2026-01-01T00:00:00.123456789Z",
                "0", "00".repeat(32), "x\ny", "bad", "00000000-0000-0000-0000-000000000000");
        for (int index = 0; index < changes.size(); index++) {
            var args = worker();
            args[index + 2] = changes.get(index);
            assertThrows(IllegalArgumentException.class, () -> MetaEnrollmentCommand.enrollment(args));
        }
        assertThrows(IllegalArgumentException.class,
                () -> MetaEnrollmentCommand.enrollment(Arrays.copyOf(worker(), 10)));
    }
}
