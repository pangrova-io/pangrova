package org.pangrova.server.bootstrap;

import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION;
import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.REALTIME_EVENT_PUBLICATION;
import static org.pangrova.server.bootstrap.enums.TrustedReleaseRole.REALTIME_HISTORY_READ;

/** Explicit signed realtime grants. The Worker consumes only its independent history proof. */
public final class VerifiedRealtimeDeployment {
    private static final String KEY = "--realtime-trust-key";
    private static final String MANIFEST = "--realtime-release";
    private static final String COORDINATOR = "--realtime-coordinator-artifact";
    private static final Set<TrustedReleaseRole> ROLES = Set.of(
            REALTIME_EVENT_INITIALIZATION, REALTIME_EVENT_PUBLICATION, REALTIME_HISTORY_READ);

    private VerifiedRealtimeDeployment() {}

    /** Verify the signed role set against the running Coordinator and the declared Worker inventory. */
    public static Map<TrustedReleaseRole, VerifiedRole> coordinator(String[] args, Path runningCoordinator)
            throws IOException, GeneralSecurityException {
        if (VerifiedRoleDeployment.argument(args, COORDINATOR).isPresent()) {
            throw new IllegalArgumentException("Coordinator uses its running artifact for realtime verification");
        }
        return verify(args, Optional.of(runningCoordinator), Optional.empty());
    }

    /** Bind the independent retained-history reader to its actual running Worker. */
    public static Optional<VerifiedRole> workerHistory(String[] args, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var coordinator = VerifiedRoleDeployment.argument(args, COORDINATOR);
        var roles = verify(args, coordinator, Optional.of(runningWorker));
        if (!roles.isEmpty() && !roles.containsKey(REALTIME_HISTORY_READ)) {
            throw new IllegalArgumentException("Worker requires independent realtime history evidence");
        }
        return Optional.ofNullable(roles.get(REALTIME_HISTORY_READ));
    }

    private static Map<TrustedReleaseRole, VerifiedRole> verify(String[] args, Optional<Path> coordinator,
            Optional<Path> worker) throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, KEY);
        var manifest = VerifiedRoleDeployment.argument(args, MANIFEST);
        if (key.isEmpty() && manifest.isEmpty() && (worker.isEmpty() || coordinator.isEmpty())) return Map.of();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Realtime evidence requires key, manifest and Coordinator artifact");
        }
        var roles = VerifiedRoleDeployment.verify(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), worker, ROLES);
        for (var entry : roles.entrySet()) {
            var cohorts = entry.getValue().acceptance().cohorts();
            if (!cohorts.equals(Set.of("S3"))
                    && !(entry.getKey() == REALTIME_EVENT_INITIALIZATION && cohorts.equals(Set.of("OSS")))) {
                throw new IllegalArgumentException("Unexpected realtime storage cohort");
            }
        }
        return roles;
    }
}
